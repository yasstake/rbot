// Copyright(c) 2026. yasstake. All rights reserved.

//! Hyperliquid adapter. Public market data (board, trades and one-minute
//! candles for gap filling) and local trade history: recorded trades or
//! imported node fill files become archive days for backtests. Orders come
//! in a later phase on top of `rbot_wallet`.

// `new()` here is a Python constructor (#[new]); a Default impl cannot live in #[pymethods].
#![allow(clippy::new_without_default)]

mod market;
mod message;
pub mod node_fills;
mod rest;
pub mod trading;
mod ws;

pub use market::*;
pub use message::*;
pub use rest::*;
pub use ws::*;

/// Catalog key in `exchange.json`.
pub const HYPERLIQUID: &str = "hyperliquid";
/// `l2Book` carries at most 20 levels a side.
pub const HYPERLIQUID_BOARD_DEPTH: u32 = 20;
