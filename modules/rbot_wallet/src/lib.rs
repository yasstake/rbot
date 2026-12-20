// Copyright(c) 2026. yasstake. All rights reserved.

//! Signing building blocks shared by DEX adapters.
//!
//! - [`EvmWallet`]: secp256k1 key, address and EIP-712 signing.
//! - [`NonceCounter`]: strictly increasing millisecond nonces per signer.
//! - [`hyperliquid`]: Hyperliquid L1 action hashing and signing.
//!
//! The crate never reads keys from the environment. Adapters pass the key
//! they loaded (for example from `{EXCHANGE}_API_SECRET`).

mod evm;
pub mod hyperliquid;
mod nonce;

pub use evm::{EvmSignature, EvmWallet};
pub use nonce::NonceCounter;
