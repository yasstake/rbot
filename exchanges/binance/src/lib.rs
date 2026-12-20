// `new()` here is usually a Python constructor (#[new]); a Default impl cannot live in #[pymethods].
#![allow(clippy::new_without_default)]


mod config;
mod rest;
mod message;
mod ws;
mod market;

pub use config::*;
pub use rest::*;
pub use message::*;
pub use ws::*;
pub use market::*;


const BINANCE_BOARD_DEPTH: u32 = 1000;

#[cfg(test)]
mod order_tests;
