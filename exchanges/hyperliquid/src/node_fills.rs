//! Import trades from Hyperliquid node fill files.
//!
//! Hyperliquid has no public trade archive. Its node data lives in the
//! requester-pays bucket `s3://hl-mainnet-node-data`, so rbot does not
//! download it: the user fetches the hourly files with their own AWS account
//! (`aws s3 cp ... --request-payer requester`) and imports them here.
//!
//! Two layouts are read, plain or `.lz4` (LZ4 frame):
//! - `node_fills_by_block/<YYYYMMDD>/<hour>.lz4`: one block per line,
//!   `{"local_time", "block_time", "block_number", "events": [[user, fill], ...]}`
//! - `node_fills/...`: one `[user, fill]` pair per line (older data)
//!
//! Each account in a match gets its own fill, so a trade appears once per side.
//! Only the taker fill (`crossed: true`) is kept, which gives one trade per
//! `tid` with the aggressor's side, like the public `trades` feed.
use std::{
    collections::HashSet,
    fs::File,
    io::{BufRead, BufReader, Read},
    path::Path,
};

use anyhow::Context;
use rbot_lib::common::{LogStatus, OrderSide, Trade};
use rust_decimal::Decimal;
use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct NodeFill {
    coin: String,
    px: Decimal,
    sz: Decimal,
    side: String,
    time: i64,
    tid: u64,
    crossed: bool,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum NodeLine {
    Block { events: Vec<(serde::de::IgnoredAny, NodeFill)> },
    Pair((serde::de::IgnoredAny, NodeFill)),
}

/// Collects the taker fills of one coin, dropping repeated `tid`s.
pub struct NodeFillReader {
    coin: String,
    seen: HashSet<u64>,
    trades: Vec<Trade>,
}

impl NodeFillReader {
    pub fn new(coin: &str) -> Self {
        Self { coin: coin.to_string(), seen: HashSet::new(), trades: Vec::new() }
    }

    /// Add one line of a node fill file. Blank lines are skipped.
    pub fn add_line(&mut self, line: &str) -> anyhow::Result<()> {
        let line = line.trim();
        if line.is_empty() {
            return Ok(());
        }
        let fills = match serde_json::from_str::<NodeLine>(line)? {
            NodeLine::Block { events } => events,
            NodeLine::Pair(pair) => vec![pair],
        };
        for (_, fill) in fills {
            if fill.crossed && fill.coin == self.coin && self.seen.insert(fill.tid) {
                let side = match fill.side.as_str() {
                    "B" => OrderSide::Buy,
                    "A" => OrderSide::Sell,
                    other => anyhow::bail!("unknown fill side {other:?} (tid {})", fill.tid),
                };
                self.trades.push(Trade::new(
                    fill.time * 1_000,
                    side,
                    fill.px,
                    fill.sz,
                    LogStatus::FixArchiveBlock,
                    &fill.tid.to_string(),
                ));
            }
        }
        Ok(())
    }

    pub fn add_reader(&mut self, reader: impl BufRead) -> anyhow::Result<()> {
        for (n, line) in reader.lines().enumerate() {
            self.add_line(&line?).with_context(|| format!("line {}", n + 1))?;
        }
        Ok(())
    }

    /// Read a node fill file; `.lz4` files are decompressed on the fly.
    pub fn add_file(&mut self, path: &Path) -> anyhow::Result<()> {
        let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
        let reader: Box<dyn Read> = if path.extension().is_some_and(|e| e == "lz4") {
            Box::new(lz4_flex::frame::FrameDecoder::new(file))
        } else {
            Box::new(file)
        };
        self.add_reader(BufReader::new(reader))
            .with_context(|| format!("read {}", path.display()))
    }

    pub fn into_trades(self) -> Vec<Trade> {
        self.trades
    }
}

/// Files to import: a file as is, or every file under a directory (recursive).
pub fn node_fill_files(path: &Path) -> anyhow::Result<Vec<std::path::PathBuf>> {
    if path.is_file() {
        return Ok(vec![path.to_path_buf()]);
    }
    let mut files = Vec::new();
    for entry in std::fs::read_dir(path).with_context(|| format!("read {}", path.display()))? {
        let p = entry?.path();
        if p.is_dir() {
            files.extend(node_fill_files(&p)?);
        } else if !p.file_name().is_some_and(|n| n.to_string_lossy().starts_with('.')) {
            files.push(p);
        }
    }
    files.sort();
    Ok(files)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    use std::io::Write;

    fn fill(coin: &str, side: &str, tid: u64, crossed: bool) -> String {
        format!(
            r#"{{"coin":"{coin}","px":"97000.5","sz":"0.01","side":"{side}","time":1766102400123,"startPosition":"0.0","dir":"Open Long","closedPnl":"0.0","hash":"0x00","oid":1,"crossed":{crossed},"fee":"0.1","tid":{tid},"feeToken":"USDC"}}"#
        )
    }

    #[test]
    fn keeps_one_taker_fill_per_trade() {
        let mut r = NodeFillReader::new("BTC");
        // by-block line: both sides of tid 7, an ETH fill, and a sell taker
        let block = format!(
            r#"{{"local_time":"2025-12-19T00:00:00.1","block_time":"2025-12-19T00:00:00.1","block_number":1,"events":[["0xa",{}],["0xb",{}],["0xc",{}],["0xd",{}]]}}"#,
            fill("BTC", "B", 7, true),
            fill("BTC", "A", 7, false),
            fill("ETH", "B", 8, true),
            fill("BTC", "A", 9, true),
        );
        r.add_line(&block).unwrap();
        // legacy pair line repeating tid 7 is dropped, blank line skipped
        r.add_line(&format!(r#"["0xa",{}]"#, fill("BTC", "B", 7, true))).unwrap();
        r.add_line("  ").unwrap();
        let trades = r.into_trades();
        assert_eq!(trades.len(), 2);
        assert_eq!(trades[0].time, 1_766_102_400_123_000);
        assert_eq!((trades[0].order_side, trades[0].id.as_str()), (OrderSide::Buy, "7"));
        assert_eq!((trades[1].order_side, trades[1].id.as_str()), (OrderSide::Sell, "9"));
        assert_eq!((trades[0].price, trades[0].size), (dec!(97000.5), dec!(0.01)));
    }

    #[test]
    fn rejects_bad_lines() {
        let mut r = NodeFillReader::new("BTC");
        assert!(r.add_line("{not json").is_err());
        assert!(r.add_line(&format!(r#"["0xa",{}]"#, fill("BTC", "X", 1, true))).is_err());
    }

    #[test]
    fn reads_plain_and_lz4_files() {
        let dir = tempfile::tempdir().unwrap();
        let hour = dir.path().join("20251219");
        std::fs::create_dir(&hour).unwrap();
        std::fs::write(hour.join("0"), format!("[\"0xa\",{}]\n", fill("BTC", "B", 1, true))).unwrap();
        let mut enc = lz4_flex::frame::FrameEncoder::new(File::create(hour.join("1.lz4")).unwrap());
        writeln!(enc, "[\"0xa\",{}]", fill("BTC", "A", 2, true)).unwrap();
        enc.finish().unwrap();

        let files = node_fill_files(dir.path()).unwrap();
        assert_eq!(files.len(), 2);
        let mut r = NodeFillReader::new("BTC");
        for f in &files {
            r.add_file(f).unwrap();
        }
        let ids: Vec<String> = r.into_trades().into_iter().map(|t| t.id).collect();
        assert_eq!(ids, vec!["1", "2"]);
    }
}
