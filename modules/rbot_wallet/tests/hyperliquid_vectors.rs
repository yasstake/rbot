//! Hyperliquid L1 signatures must match the official Python SDK byte for byte.
//!
//! `data/hyperliquid_l1_vectors.json` was generated with
//! `hyperliquid-python-sdk` 0.24.1 by `data/gen_hyperliquid_vectors.py`
//! using a throwaway test key. Regenerate it when the SDK changes signing.

use rbot_wallet::hyperliquid::*;
use rbot_wallet::EvmWallet;
use rust_decimal_macros::dec;
use serde_json::Value;

fn btc_gtc() -> OrderWire {
    OrderWire {
        a: 0,
        b: true,
        p: wire_decimal(dec!(95000.0)),
        s: wire_decimal(dec!(0.001)),
        r: false,
        t: OrderTypeWire::Limit { tif: Tif::Gtc },
        c: Some(cloid_for("0x00000000000000000000000000000001")),
    }
}

fn case_action(name: &str) -> Action {
    match name {
        "order_gtc_cloid_mainnet" | "order_vault_expires" => Action::Order {
            orders: vec![btc_gtc()],
            grouping: Grouping::Na,
        },
        "order_batch_testnet" => Action::Order {
            orders: vec![
                OrderWire {
                    a: 1,
                    b: false,
                    p: wire_decimal(dec!(3421.5)),
                    s: wire_decimal(dec!(1.25)),
                    r: true,
                    t: OrderTypeWire::Limit { tif: Tif::Alo },
                    c: None,
                },
                OrderWire {
                    a: 10000,
                    b: true,
                    p: wire_decimal(dec!(0.12345)),
                    s: wire_decimal(dec!(100)),
                    r: false,
                    t: OrderTypeWire::Limit { tif: Tif::Ioc },
                    c: None,
                },
            ],
            grouping: Grouping::Na,
        },
        "cancel" => Action::Cancel {
            cancels: vec![CancelWire { a: 0, o: 123456789 }],
        },
        "cancel_by_cloid" => Action::CancelByCloid {
            cancels: vec![CancelByCloidWire {
                asset: 110000,
                cloid: "0xffffffffffffffffffffffffffffffff".into(),
            }],
        },
        "schedule_cancel" => Action::ScheduleCancel {
            time: Some(1700000300000),
        },
        "schedule_cancel_clear" => Action::ScheduleCancel { time: None },
        "update_leverage" => Action::UpdateLeverage {
            asset: 0,
            is_cross: true,
            leverage: 5,
        },
        other => panic!("no Rust action for vector {other}"),
    }
}

#[test]
fn matches_python_sdk() {
    let data: Value =
        serde_json::from_str(include_str!("data/hyperliquid_l1_vectors.json")).unwrap();
    let wallet = EvmWallet::from_private_key(data["test_wallet"].as_str().unwrap()).unwrap();
    assert_eq!(
        wallet.address().to_checksum(None),
        data["address"].as_str().unwrap()
    );

    let cases = data["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 8);
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let action = case_action(name);
        assert_eq!(
            serde_json::to_value(&action).unwrap(),
            case["action"],
            "{name}: JSON shape"
        );

        let nonce = case["nonce"].as_u64().unwrap();
        let vault = case["vault"].as_str().map(|v| v.parse().unwrap());
        let expires = case["expires_after"].as_u64();
        let mainnet = case["mainnet"].as_bool().unwrap();

        let hash = action_hash(&action, vault, nonce, expires).unwrap();
        assert_eq!(format!("{hash:#x}"), case["hash"].as_str().unwrap(), "{name}: hash");

        let sig = sign_l1_action(&wallet, &action, vault, nonce, expires, mainnet).unwrap();
        assert_eq!(sig.r, case["r"].as_str().unwrap(), "{name}: r");
        assert_eq!(sig.s, case["s"].as_str().unwrap(), "{name}: s");
        assert_eq!(u64::from(sig.v), case["v"].as_u64().unwrap(), "{name}: v");
    }
}
