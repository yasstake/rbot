mod config;
mod market;
mod message;
mod rest;
mod ws;
mod socket;

pub use config::*;
pub use market::*;
pub use message::*;
pub use rest::*;
pub use ws::*;
pub use socket::*;

pub const BITBANK_BOARD_DEPTH: u32 = 200;

#[cfg(test)]
mod order_tests;
