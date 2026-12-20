// Copyright(c) 2026. yasstake. All rights reserved.

//! Hyperliquid L1 action signing.
//!
//! An L1 action (order, cancel, leverage ...) is signed in three steps,
//! matching `hyperliquid-python-sdk` `utils/signing.py`:
//!
//! 1. `msgpack(action) || nonce (u64 BE) || vault flag [|| vault] [|| 0x00 || expiresAfter (u64 BE)]`
//! 2. keccak256 of those bytes is the `connectionId` of a phantom `Agent`
//!    (`source` = "a" on mainnet, "b" on testnet).
//! 3. The `Agent` is signed as EIP-712 typed data in the `Exchange` domain
//!    (chainId 1337, zero verifying contract).
//!
//! Field order matters for the msgpack bytes, so the wire structs below
//! keep the SDK's key order. Prices and sizes are sent as strings without
//! trailing zeros.

use alloy_primitives::{keccak256, Address, B256};
use alloy_sol_types::{eip712_domain, sol, Eip712Domain};
use anyhow::Context;
use rust_decimal::Decimal;
use serde::Serialize;

use crate::{EvmSignature, EvmWallet};

sol! {
    struct Agent {
        string source;
        bytes32 connectionId;
    }
}

const L1_DOMAIN: Eip712Domain = eip712_domain! {
    name: "Exchange",
    version: "1",
    chain_id: 1337,
    verifying_contract: Address::ZERO,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum Tif {
    /// Post only: cancelled instead of taking liquidity.
    Alo,
    /// Immediate or cancel. Market orders are IOC with a slippage price.
    Ioc,
    Gtc,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Tpsl {
    Tp,
    Sl,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum OrderTypeWire {
    Limit {
        tif: Tif,
    },
    Trigger {
        #[serde(rename = "isMarket")]
        is_market: bool,
        #[serde(rename = "triggerPx")]
        trigger_px: String,
        tpsl: Tpsl,
    },
}

/// One order. Keys are the single letters the API uses: asset, isBuy,
/// price, size, reduceOnly, type, cloid.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct OrderWire {
    pub a: u32,
    pub b: bool,
    pub p: String,
    pub s: String,
    pub r: bool,
    pub t: OrderTypeWire,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub c: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Grouping {
    Na,
    NormalTpsl,
    PositionTpsl,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CancelWire {
    pub a: u32,
    pub o: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CancelByCloidWire {
    pub asset: u32,
    pub cloid: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum Action {
    Order {
        orders: Vec<OrderWire>,
        grouping: Grouping,
    },
    Cancel {
        cancels: Vec<CancelWire>,
    },
    CancelByCloid {
        cancels: Vec<CancelByCloidWire>,
    },
    /// Dead man's switch: cancel every open order at `time` (ms, at least
    /// 5 s ahead). `None` clears it. Limited to 10 triggers a day.
    ScheduleCancel {
        #[serde(skip_serializing_if = "Option::is_none")]
        time: Option<u64>,
    },
    #[serde(rename_all = "camelCase")]
    UpdateLeverage {
        asset: u32,
        is_cross: bool,
        leverage: u32,
    },
}

/// Price or size as the API wants it: plain decimal, no trailing zeros.
pub fn wire_decimal(value: Decimal) -> String {
    if value.is_zero() {
        return "0".to_string();
    }
    value.normalize().to_string()
}

/// Maps any client order id to a Hyperliquid cloid (16 bytes of hex).
///
/// A valid cloid passes through in lower case. Anything else becomes the
/// first 16 bytes of its keccak256, so the same rbot id always maps to the
/// same cloid, also after a restart.
pub fn cloid_for(client_order_id: &str) -> String {
    let hex = client_order_id.strip_prefix("0x").unwrap_or("");
    if hex.len() == 32 && hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return format!("0x{}", hex.to_ascii_lowercase());
    }
    let digest = keccak256(client_order_id.as_bytes());
    format!("0x{}", alloy_primitives::hex::encode(&digest[..16]))
}

pub fn action_hash(
    action: &Action,
    vault: Option<Address>,
    nonce: u64,
    expires_after: Option<u64>,
) -> anyhow::Result<B256> {
    let mut data = rmp_serde::to_vec_named(action).context("failed to msgpack action")?;
    data.extend_from_slice(&nonce.to_be_bytes());
    match vault {
        None => data.push(0),
        Some(address) => {
            data.push(1);
            data.extend_from_slice(address.as_slice());
        }
    }
    if let Some(expires) = expires_after {
        data.push(0);
        data.extend_from_slice(&expires.to_be_bytes());
    }
    Ok(keccak256(&data))
}

pub fn sign_l1_action(
    wallet: &EvmWallet,
    action: &Action,
    vault: Option<Address>,
    nonce: u64,
    expires_after: Option<u64>,
    mainnet: bool,
) -> anyhow::Result<EvmSignature> {
    let agent = Agent {
        source: if mainnet { "a" } else { "b" }.to_string(),
        connectionId: action_hash(action, vault, nonce, expires_after)?,
    };
    wallet.sign_typed_data(&agent, &L1_DOMAIN)
}

/// Body for `POST /exchange`.
pub fn exchange_request(
    action: &Action,
    nonce: u64,
    signature: &EvmSignature,
    vault: Option<Address>,
    expires_after: Option<u64>,
) -> serde_json::Value {
    serde_json::json!({
        "action": action,
        "nonce": nonce,
        "signature": signature,
        "vaultAddress": vault.map(|a| format!("{a:#x}")),
        "expiresAfter": expires_after,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn wire_decimal_drops_trailing_zeros() {
        assert_eq!(wire_decimal(dec!(95000.000)), "95000");
        assert_eq!(wire_decimal(dec!(0.00100)), "0.001");
        assert_eq!(wire_decimal(dec!(-0.0)), "0");
        assert_eq!(wire_decimal(dec!(1e3)), "1000");
    }

    #[test]
    fn cloid_is_stable_16_bytes() {
        let id = "agent-abc0001";
        let c = cloid_for(id);
        assert_eq!(c.len(), 34);
        assert!(c.starts_with("0x"));
        assert_eq!(c, cloid_for(id));
        assert_ne!(c, cloid_for("agent-abc0002"));
        assert_eq!(
            cloid_for("0x0000000000000000000000000000ABCD"),
            "0x0000000000000000000000000000abcd"
        );
        // Near misses are hashed, not passed through.
        assert_ne!(cloid_for("0x1234"), "0x1234");
    }

    #[test]
    fn request_shape() {
        let action = Action::ScheduleCancel { time: None };
        let sig = EvmSignature {
            r: "0x1".into(),
            s: "0x2".into(),
            v: 27,
        };
        let body = exchange_request(&action, 7, &sig, None, None);
        assert_eq!(
            body,
            serde_json::json!({
                "action": {"type": "scheduleCancel"},
                "nonce": 7,
                "signature": {"r": "0x1", "s": "0x2", "v": 27},
                "vaultAddress": null,
                "expiresAfter": null,
            })
        );
    }
}
