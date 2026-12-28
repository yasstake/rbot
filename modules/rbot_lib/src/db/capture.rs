// Copyright(c) 2026. yasstake. All rights reserved.

//! Files of one order book capture: every change of the book, the trades and
//! the prices up to which the book is known. See `doc/board-capture-design.md`.
//! Captures never touch the trade history.
use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{anyhow, ensure, Context, Result};
use polars::prelude::{Column, DataFrame, NamedFrom, Series};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use super::{df_to_parquet, parquet_to_df};
use crate::common::{BoardTransfer, DepthRange, MarketConfig, MicroSec, OrderSide, Trade, MICRO_SECOND};

pub const CAPTURE_FORMAT: u32 = 1;
/// Write the rows in memory to a file. A crash loses at most this much.
const FLUSH_INTERVAL: MicroSec = 10 * MICRO_SECOND;
/// Write the whole book, so that a reader can start in the middle.
const FULL_INTERVAL: MicroSec = 60 * MICRO_SECOND;
const TABLES: [&str; 3] = ["board", "trades", "ranges"];

/// A time without a synchronized book.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CaptureGap {
    pub start: MicroSec,
    /// None: the book did not come back before the end.
    pub end: Option<MicroSec>,
    pub reason: String,
}

/// Prices and sizes are integers: value = integer / 10^scale.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CaptureScale {
    pub price: u32,
    pub size: u32,
}

/// `meta.json`. Never record anything about the computer or the user here.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CaptureMeta {
    pub format: u32,
    pub rbot_version: String,
    pub exchange: String,
    pub category: String,
    pub symbol: String,
    pub trade_symbol: String,
    pub production: bool,
    /// Which feed and how many levels were asked for.
    pub feed: String,
    pub started: MicroSec,
    pub ended: Option<MicroSec>,
    /// `recording` until the files are complete.
    pub status: String,
    /// `time` or `interrupt`.
    pub stopped_by: Option<String>,
    pub scale: CaptureScale,
    /// Scales of `<table>-<number>.parquet` while recording. Empty when complete.
    pub parts: Vec<CaptureScale>,
    pub gaps: Vec<CaptureGap>,
    pub updates: i64,
    pub board_rows: usize,
    pub trade_rows: usize,
    /// From the user, secrets masked.
    #[serde(default)]
    pub note: Option<String>,
}

impl CaptureMeta {
    pub fn new(config: &MarketConfig, production: bool, feed: &str, rbot_version: &str, started: MicroSec) -> Self {
        Self {
            format: CAPTURE_FORMAT,
            rbot_version: rbot_version.to_string(),
            exchange: config.exchange_name.to_lowercase(),
            category: config.trade_category.clone(),
            symbol: config.unified_symbol.clone(),
            trade_symbol: config.trade_symbol.clone(),
            production,
            feed: feed.to_string(),
            started,
            ended: None,
            status: "recording".to_string(),
            stopped_by: None,
            scale: CaptureScale::default(),
            parts: vec![],
            gaps: vec![],
            updates: 0,
            board_rows: 0,
            trade_rows: 0,
            note: None,
        }
    }
}

struct Level {
    recv_time: MicroSec,
    exch_time: Option<MicroSec>,
    seq: i64,
    update_id: i64,
    snapshot: bool,
    side: i32,
    price: Decimal,
    size: Decimal,
}

/// Writes a capture into `<folder>.partial` and renames it to `<folder>` at the end.
pub struct CaptureWriter {
    folder: PathBuf,
    partial: PathBuf,
    meta: CaptureMeta,
    /// What a reader of the rows so far has: bids, asks.
    book: [BTreeMap<Decimal, Decimal>; 2],
    synchronized: bool,
    exch_time: Option<MicroSec>,
    update_id: i64,
    range: Option<DepthRange>,
    levels: Vec<Level>,
    trades: Vec<(MicroSec, Trade)>,
    ranges: Vec<(MicroSec, i64, DepthRange)>,
    last_flush: MicroSec,
    last_full: MicroSec,
}

impl CaptureWriter {
    pub fn create(folder: &Path, meta: CaptureMeta) -> Result<Self> {
        // Without a separator at the end, which would put `.partial` into the folder.
        let folder: PathBuf = folder.components().collect();
        let mut partial = folder.file_name().with_context(|| format!("{} has no name", folder.display()))?.to_owned();
        partial.push(".partial");
        let partial = folder.with_file_name(partial);
        ensure!(!folder.exists(), "{} exists", folder.display());
        if let Some(parent) = folder.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::create_dir(&partial).with_context(|| format!("cannot create {}", partial.display()))?;
        let writer = Self {
            folder,
            partial,
            last_flush: meta.started,
            last_full: meta.started,
            meta,
            book: Default::default(),
            synchronized: false,
            exch_time: None,
            update_id: 0,
            range: None,
            levels: vec![],
            trades: vec![],
            ranges: vec![],
        };
        writer.write_meta()?;
        Ok(writer)
    }

    /// The first book after a connection. `exch_time` is None if the exchange gives no time.
    pub fn full(&mut self, recv_time: MicroSec, exch_time: Option<MicroSec>, book: &BoardTransfer, range: DepthRange) -> Result<()> {
        self.book = Self::sides(book);
        self.exch_time = exch_time;
        self.update_id = i64::try_from(book.last_update_id)?;
        self.synchronized = true;
        if let Some(gap) = self.meta.gaps.last_mut().filter(|gap| gap.end.is_none()) {
            gap.end = Some(recv_time);
        }
        self.write_full(recv_time);
        self.set_range(recv_time, range);
        self.tick(recv_time)
    }

    /// The exchange sent the full book again. Only the differences are written.
    pub fn replace(&mut self, recv_time: MicroSec, book: &BoardTransfer, range: DepthRange) -> Result<()> {
        let new = Self::sides(book);
        self.next(book)?;
        for side in 0..2 {
            let old = std::mem::take(&mut self.book[side]);
            for price in old.keys().filter(|price| !new[side].contains_key(price)) {
                self.push(recv_time, false, side, *price, Decimal::ZERO);
            }
            for (price, size) in new[side].iter().filter(|(price, size)| old.get(price) != Some(size)) {
                self.push(recv_time, false, side, *price, *size);
            }
        }
        self.book = new;
        self.set_range(recv_time, range);
        self.tick(recv_time)
    }

    pub fn delta(&mut self, recv_time: MicroSec, update: &BoardTransfer) -> Result<()> {
        self.next(update)?;
        for (side, levels) in [&update.bids, &update.asks].into_iter().enumerate() {
            for level in levels {
                if level.size.is_zero() {
                    self.book[side].remove(&level.price);
                } else {
                    self.book[side].insert(level.price, level.size);
                }
                self.push(recv_time, false, side, level.price, level.size);
            }
        }
        self.tick(recv_time)
    }

    pub fn trades(&mut self, recv_time: MicroSec, trades: Vec<Trade>) -> Result<()> {
        self.trades.extend(trades.into_iter().map(|trade| (recv_time, trade)));
        self.tick(recv_time)
    }

    /// The book is unknown from now until the next `full`.
    pub fn gap(&mut self, time: MicroSec, reason: &str) -> Result<()> {
        self.synchronized = false;
        self.meta.gaps.push(CaptureGap { start: time, end: None, reason: reason.to_string() });
        self.flush(time)
    }

    /// Does what is due. Call it also when nothing arrives.
    pub fn tick(&mut self, now: MicroSec) -> Result<()> {
        if self.synchronized && self.last_full + FULL_INTERVAL <= now {
            self.write_full(now);
        }
        if self.last_flush + FLUSH_INTERVAL <= now {
            self.flush(now)?;
        }
        Ok(())
    }

    /// Joins the parts and gives the folder its final name.
    pub fn finish(mut self, time: MicroSec, stopped_by: &str) -> Result<CaptureMeta> {
        self.flush(time)?;
        let parts = std::mem::take(&mut self.meta.parts);
        let scale = CaptureScale {
            price: parts.iter().map(|p| p.price).max().unwrap_or(0),
            size: parts.iter().map(|p| p.size).max().unwrap_or(0),
        };
        for table in TABLES {
            let mut all: Option<DataFrame> = None;
            for (number, part) in parts.iter().enumerate() {
                let mut df = parquet_to_df(&self.part(table, number))?;
                for name in ["price", "bid_to", "ask_to"] {
                    rescale(&mut df, name, scale.price - part.price)?;
                }
                rescale(&mut df, "size", scale.size - part.size)?;
                match all.as_mut() {
                    Some(all) => { all.vstack_mut(&df)?; }
                    None => all = Some(df),
                }
            }
            let mut all = all.ok_or_else(|| anyhow!("empty capture"))?;
            all.rechunk_mut();
            df_to_parquet(&mut all, &self.partial.join(table))?;
        }
        self.meta.ended = Some(time);
        self.meta.scale = scale;
        self.meta.stopped_by = Some(stopped_by.to_string());
        self.meta.status = "complete".to_string();
        self.write_meta()?;
        for table in TABLES {
            for number in 0..parts.len() {
                std::fs::remove_file(self.part(table, number))?;
            }
        }
        std::fs::rename(&self.partial, &self.folder)?;
        Ok(self.meta)
    }

    fn sides(book: &BoardTransfer) -> [BTreeMap<Decimal, Decimal>; 2] {
        [&book.bids, &book.asks].map(|side| side.iter().filter(|l| !l.size.is_zero()).map(|l| (l.price, l.size)).collect())
    }

    fn next(&mut self, update: &BoardTransfer) -> Result<()> {
        ensure!(self.synchronized, "update before a full book");
        self.meta.updates += 1;
        self.update_id = i64::try_from(update.last_update_id)?;
        self.exch_time = Some(update.last_update_time);
        Ok(())
    }

    fn push(&mut self, recv_time: MicroSec, snapshot: bool, side: usize, price: Decimal, size: Decimal) {
        self.levels.push(Level {
            recv_time,
            exch_time: self.exch_time,
            seq: self.meta.updates,
            update_id: self.update_id,
            snapshot,
            side: side as i32,
            price,
            size,
        });
    }

    fn write_full(&mut self, recv_time: MicroSec) {
        self.meta.updates += 1;
        self.last_full = recv_time;
        let book = std::mem::take(&mut self.book);
        for (side, levels) in book.iter().enumerate() {
            for (price, size) in levels {
                self.push(recv_time, true, side, *price, *size);
            }
        }
        self.book = book;
    }

    fn set_range(&mut self, recv_time: MicroSec, range: DepthRange) {
        if self.range != Some(range) {
            self.range = Some(range);
            self.ranges.push((recv_time, self.meta.updates, range));
        }
    }

    fn part(&self, table: &str, number: usize) -> PathBuf {
        self.partial.join(format!("{table}-{number:05}.parquet"))
    }

    fn flush(&mut self, now: MicroSec) -> Result<()> {
        self.last_flush = now;
        if !(self.levels.is_empty() && self.trades.is_empty() && self.ranges.is_empty()) {
            let levels = std::mem::take(&mut self.levels);
            let trades = std::mem::take(&mut self.trades);
            let ranges = std::mem::take(&mut self.ranges);
            let limits = ranges.iter().flat_map(|(_, _, r)| [r.bid, r.ask]).flatten();
            let prices = levels.iter().map(|l| l.price).chain(trades.iter().map(|(_, t)| t.price)).chain(limits);
            let sizes = levels.iter().map(|l| l.size).chain(trades.iter().map(|(_, t)| t.size));
            let scale = CaptureScale { price: decimals(prices), size: decimals(sizes) };
            let number = self.meta.parts.len();
            let price = |value: Decimal| integer(value, scale.price);
            let size = |value: Decimal| integer(value, scale.size);
            let mut tables = [
                table(vec![
                    Series::new("recv_time".into(), levels.iter().map(|l| l.recv_time).collect::<Vec<_>>()),
                    Series::new("exch_time".into(), levels.iter().map(|l| l.exch_time).collect::<Vec<_>>()),
                    Series::new("seq".into(), levels.iter().map(|l| l.seq).collect::<Vec<_>>()),
                    Series::new("update_id".into(), levels.iter().map(|l| l.update_id).collect::<Vec<_>>()),
                    Series::new("snapshot".into(), levels.iter().map(|l| l.snapshot).collect::<Vec<_>>()),
                    Series::new("side".into(), levels.iter().map(|l| l.side).collect::<Vec<_>>()),
                    Series::new("price".into(), levels.iter().map(|l| price(l.price)).collect::<Result<Vec<_>>>()?),
                    Series::new("size".into(), levels.iter().map(|l| size(l.size)).collect::<Result<Vec<_>>>()?),
                ])?,
                table(vec![
                    Series::new("recv_time".into(), trades.iter().map(|(time, _)| *time).collect::<Vec<_>>()),
                    Series::new("exch_time".into(), trades.iter().map(|(_, t)| t.time).collect::<Vec<_>>()),
                    // The side of the taker: 0 bought, 1 sold.
                    Series::new("side".into(), trades.iter().map(|(_, t)| match t.order_side {
                        OrderSide::Buy => Some(0),
                        OrderSide::Sell => Some(1),
                        OrderSide::Unknown => None,
                    }).collect::<Vec<Option<i32>>>()),
                    Series::new("price".into(), trades.iter().map(|(_, t)| price(t.price)).collect::<Result<Vec<_>>>()?),
                    Series::new("size".into(), trades.iter().map(|(_, t)| size(t.size)).collect::<Result<Vec<_>>>()?),
                    Series::new("id".into(), trades.iter().map(|(_, t)| t.id.clone()).collect::<Vec<_>>()),
                ])?,
                table(vec![
                    Series::new("recv_time".into(), ranges.iter().map(|(time, _, _)| *time).collect::<Vec<_>>()),
                    Series::new("seq".into(), ranges.iter().map(|(_, seq, _)| *seq).collect::<Vec<_>>()),
                    Series::new("bid_to".into(), ranges.iter().map(|(_, _, r)| r.bid.map(price).transpose()).collect::<Result<Vec<_>>>()?),
                    Series::new("ask_to".into(), ranges.iter().map(|(_, _, r)| r.ask.map(price).transpose()).collect::<Result<Vec<_>>>()?),
                ])?,
            ];
            for (name, df) in TABLES.into_iter().zip(tables.iter_mut()) {
                df_to_parquet(df, &self.part(name, number))?;
            }
            self.meta.parts.push(scale);
            self.meta.board_rows += levels.len();
            self.meta.trade_rows += trades.len();
        }
        self.write_meta()
    }

    fn write_meta(&self) -> Result<()> {
        let mut file = tempfile::NamedTempFile::new_in(&self.partial)?;
        file.write_all(serde_json::to_string_pretty(&self.meta)?.as_bytes())?;
        file.persist(self.partial.join("meta.json"))?;
        Ok(())
    }
}

fn table(columns: Vec<Series>) -> Result<DataFrame> {
    Ok(DataFrame::new_infer_height(columns.into_iter().map(Column::from).collect())?)
}

/// Decimal places needed to write every value as an integer.
fn decimals(values: impl Iterator<Item = Decimal>) -> u32 {
    values.map(|value| value.normalize().scale()).max().unwrap_or(0)
}

/// Exact, or an error. A rounded price would be another level.
fn integer(value: Decimal, scale: u32) -> Result<i64> {
    10i64
        .checked_pow(scale)
        .and_then(|factor| value.checked_mul(factor.into()))
        .filter(|value| value.fract().is_zero())
        .and_then(|value| value.to_i64())
        .ok_or_else(|| anyhow!("{value} does not fit with {scale} decimal places"))
}

fn rescale(df: &mut DataFrame, name: &str, places: u32) -> Result<()> {
    if places == 0 || df.column(name).is_err() {
        return Ok(());
    }
    let factor = 10i64.checked_pow(places).ok_or_else(|| anyhow!("too many decimal places"))?;
    let values = df
        .column(name)?
        .i64()?
        .iter()
        .map(|value| match value {
            Some(value) => value.checked_mul(factor).map(Some).ok_or_else(|| anyhow!("{name} is too large")),
            None => Ok(None),
        })
        .collect::<Result<Vec<Option<i64>>>>()?;
    df.with_column(Column::from(Series::new(name.into(), values)))?;
    Ok(())
}

#[cfg(test)]
#[path = "capture_tests.rs"]
mod tests;
