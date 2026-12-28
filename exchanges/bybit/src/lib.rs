// `new()` here is usually a Python constructor (#[new]); a Default impl cannot live in #[pymethods].
#![allow(clippy::new_without_default)]


mod config;
mod market;
mod message;
mod rest;
mod ws;

pub use ws::BybitBoardFeed;
mod archive_test;

pub use config::*;
pub use market::*;

pub const BYBIT_BOARD_DEPTH: u32 = 200;

#[cfg(test)]
mod order_tests;
