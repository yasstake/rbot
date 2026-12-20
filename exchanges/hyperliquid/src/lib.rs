// Copyright(c) 2026. yasstake. All rights reserved.

//! Hyperliquid adapter. Phase 1: public market data (board, trades and
//! one-minute candles for gap filling). Orders come in a later phase on
//! top of `rbot_wallet`.

// `new()` here is a Python constructor (#[new]); a Default impl cannot live in #[pymethods].
#![allow(clippy::new_without_default)]

mod market;
mod message;
mod rest;
mod ws;

pub use market::*;
pub use message::*;
pub use rest::*;
pub use ws::*;

/// Catalog key in `exchange.json`.
pub const HYPERLIQUID: &str = "hyperliquid";
/// `l2Book` carries at most 20 levels a side.
pub const HYPERLIQUID_BOARD_DEPTH: u32 = 20;
