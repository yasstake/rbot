// Copyright(c) 2026. yasstake. All rights reserved.

use alloy_primitives::{Address, B256, U256};
use alloy_sol_types::{Eip712Domain, SolStruct};
use anyhow::Context;
use k256::ecdsa::SigningKey;
use serde::Serialize;

/// A local secp256k1 key. `Debug` shows the address only, never the key.
#[derive(Clone)]
pub struct EvmWallet {
    key: SigningKey,
    address: Address,
}

impl std::fmt::Debug for EvmWallet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EvmWallet")
            .field("address", &self.address())
            .finish()
    }
}

impl EvmWallet {
    /// Accepts a 32 byte hex key with or without the `0x` prefix.
    /// The error message never contains the key.
    pub fn from_private_key(key: &str) -> anyhow::Result<Self> {
        let key = key.trim();
        let hex = key.strip_prefix("0x").unwrap_or(key);
        anyhow::ensure!(
            hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()),
            "private key must be 32 bytes of hex"
        );
        let bytes = alloy_primitives::hex::decode(hex)
            .map_err(|_| anyhow::anyhow!("private key must be 32 bytes of hex"))?;
        let key = SigningKey::from_slice(&bytes)
            .map_err(|_| anyhow::anyhow!("private key is not a valid secp256k1 key"))?;
        let address = Address::from_public_key(key.verifying_key());
        Ok(Self { key, address })
    }

    pub fn address(&self) -> Address {
        self.address
    }

    /// Signs a 32 byte digest as is, without the EIP-191 prefix.
    pub fn sign_hash(&self, hash: &B256) -> anyhow::Result<EvmSignature> {
        // RFC 6979 deterministic nonce, low-s normalized, like eth_account.
        let (sig, recovery) = self
            .key
            .sign_prehash_recoverable(hash.as_slice())
            .context("failed to sign hash")?;
        let (r, s) = sig.split_bytes();
        Ok(EvmSignature {
            r: format!("{:#x}", U256::from_be_slice(&r)),
            s: format!("{:#x}", U256::from_be_slice(&s)),
            v: 27 + u8::from(recovery.is_y_odd()),
        })
    }

    pub fn sign_typed_data<T: SolStruct>(
        &self,
        message: &T,
        domain: &Eip712Domain,
    ) -> anyhow::Result<EvmSignature> {
        self.sign_hash(&message.eip712_signing_hash(domain))
    }
}

/// The `{r, s, v}` object that Hyperliquid and other EVM DEX APIs expect.
/// `r` and `s` are minimal hex without zero padding, as the official SDKs send.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct EvmSignature {
    pub r: String,
    pub s: String,
    pub v: u8,
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "0x0123456789012345678901234567890123456789012345678901234567890123";

    #[test]
    fn derives_checksummed_address() {
        let w = EvmWallet::from_private_key(KEY).unwrap();
        assert_eq!(
            w.address().to_checksum(None),
            "0x14791697260E4c9A71f18484C9f997B308e59325"
        );
        let no_prefix = EvmWallet::from_private_key(&KEY[2..]).unwrap();
        assert_eq!(no_prefix.address(), w.address());
    }

    #[test]
    fn rejects_bad_keys_without_echoing_them() {
        for bad in ["", "0x1234", &"zz".repeat(32), &"0".repeat(64)] {
            let err = EvmWallet::from_private_key(bad).unwrap_err().to_string();
            assert!(bad.is_empty() || !err.contains(bad), "{err}");
        }
    }

    #[test]
    fn debug_hides_key() {
        let w = EvmWallet::from_private_key(KEY).unwrap();
        let text = format!("{w:?}");
        assert!(!text.contains(&KEY[2..]));
        assert!(text.contains("EvmWallet"));
    }
}
