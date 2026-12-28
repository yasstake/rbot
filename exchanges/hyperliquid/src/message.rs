// Copyright(c) 2026. yasstake. All rights reserved.

//! Hyperliquid public REST (`POST /info`) and WebSocket payloads.
//!
//! Prices and sizes arrive as decimal strings. Times are Unix milliseconds.

use rbot_lib::common::{
    string_to_decimal, BoardItem, BoardTransfer, Kline, LogStatus, MicroSec, MultiMarketMessage,
    OrderSide, Trade,
};
use rust_decimal::Decimal;
use serde::Deserialize;

fn ms_to_us(ms: u64) -> MicroSec {
    (ms as MicroSec) * 1_000
}

#[derive(Debug, Clone, Deserialize)]
pub struct HyperliquidLevel {
    #[serde(deserialize_with = "string_to_decimal")]
    pub px: Decimal,
    #[serde(deserialize_with = "string_to_decimal")]
    pub sz: Decimal,
    /// Number of resting orders at this price.
    pub n: u64,
}

/// `l2Book`: a full snapshot of up to 20 levels a side, bids first.
/// The same shape comes from REST and from the WebSocket.
#[derive(Debug, Clone, Deserialize)]
pub struct HyperliquidBook {
    pub coin: String,
    pub time: u64,
    pub levels: (Vec<HyperliquidLevel>, Vec<HyperliquidLevel>),
}

impl From<HyperliquidBook> for BoardTransfer {
    fn from(book: HyperliquidBook) -> Self {
        let level = |l: &HyperliquidLevel| BoardItem::from_decimal(l.px, l.sz);
        BoardTransfer {
            last_update_time: ms_to_us(book.time),
            // Each push replaces the book. The block time orders them.
            first_update_id: book.time,
            last_update_id: book.time,
            bids_complete: book.levels.0.len() < crate::HYPERLIQUID_BOARD_DEPTH as usize,
            asks_complete: book.levels.1.len() < crate::HYPERLIQUID_BOARD_DEPTH as usize,
            bids: book.levels.0.iter().map(level).collect(),
            asks: book.levels.1.iter().map(level).collect(),
            snapshot: true,
        }
    }
}

/// One public trade. `side` is the aggressor: "B" bought, "A" sold.
#[derive(Debug, Clone, Deserialize)]
pub struct HyperliquidTrade {
    pub coin: String,
    pub side: String,
    #[serde(deserialize_with = "string_to_decimal")]
    pub px: Decimal,
    #[serde(deserialize_with = "string_to_decimal")]
    pub sz: Decimal,
    pub time: u64,
    pub tid: u64,
}

impl TryFrom<HyperliquidTrade> for Trade {
    type Error = anyhow::Error;

    fn try_from(t: HyperliquidTrade) -> anyhow::Result<Self> {
        let side = match t.side.as_str() {
            "B" => OrderSide::Buy,
            "A" => OrderSide::Sell,
            other => anyhow::bail!("unknown Hyperliquid trade side {other:?}"),
        };
        Ok(Trade::new(
            ms_to_us(t.time),
            side,
            t.px,
            t.sz,
            LogStatus::UnFix,
            &t.tid.to_string(),
        ))
    }
}

/// `candleSnapshot` item. Only the latest 5000 candles of an interval exist.
#[derive(Debug, Clone, Deserialize)]
pub struct HyperliquidCandle {
    /// Open time (ms).
    pub t: u64,
    #[serde(deserialize_with = "string_to_decimal")]
    pub o: Decimal,
    #[serde(deserialize_with = "string_to_decimal")]
    pub h: Decimal,
    #[serde(deserialize_with = "string_to_decimal")]
    pub l: Decimal,
    #[serde(deserialize_with = "string_to_decimal")]
    pub c: Decimal,
    /// Volume in the base asset.
    #[serde(deserialize_with = "string_to_decimal")]
    pub v: Decimal,
}

impl From<HyperliquidCandle> for Kline {
    fn from(c: HyperliquidCandle) -> Self {
        Kline::new(ms_to_us(c.t), c.o, c.h, c.l, c.c, c.v)
    }
}

/// Decodes one WebSocket text frame. `Ok(None)` for acks and pongs.
/// Data for another coin is an error: it means a wrong subscription.
pub fn parse_public_message(coin: &str, text: &str) -> anyhow::Result<Option<MultiMarketMessage>> {
    #[derive(Deserialize)]
    struct Envelope {
        channel: String,
        #[serde(default)]
        data: serde_json::Value,
    }
    let envelope: Envelope = serde_json::from_str(text)?;
    match envelope.channel.as_str() {
        "trades" => {
            let trades: Vec<HyperliquidTrade> = serde_json::from_value(envelope.data)?;
            let trades = trades
                .into_iter()
                .map(|t| {
                    anyhow::ensure!(t.coin == coin, "trade for unexpected coin {}", t.coin);
                    Trade::try_from(t)
                })
                .collect::<anyhow::Result<Vec<_>>>()?;
            Ok(Some(MultiMarketMessage::Trade(trades)))
        }
        "l2Book" => {
            let book: HyperliquidBook = serde_json::from_value(envelope.data)?;
            anyhow::ensure!(book.coin == coin, "book for unexpected coin {}", book.coin);
            Ok(Some(MultiMarketMessage::Orderbook(book.into())))
        }
        "subscriptionResponse" | "pong" => Ok(None),
        "error" => anyhow::bail!("Hyperliquid stream error: {}", envelope.data),
        other => anyhow::bail!("unexpected Hyperliquid channel {other:?}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    const BOOK: &str = r#"{"coin":"BTC","time":1754450974231,"levels":[
        [{"px":"113377.0","sz":"7.6699","n":17},{"px":"113376.0","sz":"0.1","n":1}],
        [{"px":"113397.0","sz":"0.11543","n":3}]]}"#;

    #[test]
    fn book_is_a_snapshot_with_bids_first() {
        let book: HyperliquidBook = serde_json::from_str(BOOK).unwrap();
        let board: BoardTransfer = book.into();
        assert!(board.snapshot);
        assert_eq!(board.last_update_id, 1754450974231);
        assert_eq!(board.last_update_time, 1754450974231000);
        assert_eq!(board.bids.len(), 2);
        assert_eq!(board.bids[0].price, dec!(113377.0));
        assert_eq!(board.asks[0].size, dec!(0.11543));
    }

    #[test]
    fn websocket_frames() {
        let trades = r#"{"channel":"trades","data":[
            {"coin":"BTC","side":"A","px":"113380.0","sz":"0.0011","hash":"0x00","time":1754450974000,"tid":89912,"users":["0x1","0x2"]},
            {"coin":"BTC","side":"B","px":"113381.0","sz":"0.5","hash":"0x00","time":1754450974001,"tid":89913,"users":["0x1","0x2"]}]}"#;
        let Some(MultiMarketMessage::Trade(t)) = parse_public_message("BTC", trades).unwrap() else {
            panic!("expected trades")
        };
        assert_eq!(t.len(), 2);
        assert_eq!(t[0].order_side, OrderSide::Sell);
        assert_eq!(t[1].order_side, OrderSide::Buy);
        assert_eq!(t[0].id, "89912");
        assert_eq!(t[0].time, 1754450974000000);
        assert_eq!(t[1].size, dec!(0.5));

        let book = format!(r#"{{"channel":"l2Book","data":{BOOK}}}"#);
        assert!(matches!(
            parse_public_message("BTC", &book).unwrap(),
            Some(MultiMarketMessage::Orderbook(b)) if b.snapshot
        ));

        let ack = r#"{"channel":"subscriptionResponse","data":{"method":"subscribe","subscription":{"type":"trades","coin":"BTC"}}}"#;
        assert!(parse_public_message("BTC", ack).unwrap().is_none());
        assert!(parse_public_message("BTC", r#"{"channel":"pong"}"#).unwrap().is_none());

        assert!(parse_public_message("ETH", trades).is_err(), "wrong coin");
        assert!(parse_public_message("ETH", &book).is_err(), "wrong coin");
        assert!(parse_public_message("BTC", r#"{"channel":"error","data":"bad"}"#).is_err());
        assert!(parse_public_message("BTC", &trades.replace("\"A\"", "\"X\"")).is_err());
    }

    #[test]
    fn candle_to_kline() {
        let c: HyperliquidCandle = serde_json::from_str(
            r#"{"t":1754450940000,"T":1754450999999,"s":"BTC","i":"1m","o":"113300.0","c":"113380.0","h":"113400.0","l":"113290.0","v":"12.5","n":321}"#,
        )
        .unwrap();
        let k: Kline = c.into();
        assert_eq!(k.timestamp, 1754450940000000);
        assert_eq!(k.high, dec!(113400.0));
        assert_eq!(k.volume, dec!(12.5));
    }
}
