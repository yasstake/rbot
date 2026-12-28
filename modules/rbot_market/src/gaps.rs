//! Stores the trades that a market stream missed while it was reconnecting.
//!
//! Real trades come from REST as far back as the exchange returns them. What is left is made from
//! candles, less what is stored of the same candle, so that nothing is counted twice. They are
//! stored only: the agent of a running bot must not get trades that are over.
use anyhow::ensure;
use rbot_lib::{
    common::{time_string, Kline, LogStatus, MarketConfig, MicroSec, OrderSide, Trade, FLOOR_SEC, NOW, SEC},
    db::{StreamGap, MISSING, TradeDataFrame, TradeDb, TradeSender},
    net::{Capability, RestApi, RestPage},
};
use rust_decimal::Decimal;
use std::{
    collections::{BTreeMap, HashSet},
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender},
    time::{sleep, sleep_until, Instant},
};

/// Seconds to wait before each try. The first one lets the replies of the exchange catch up.
const TRIES: [u64; 5] = [3, 10, 30, 60, 120];
/// Seconds after which a cached reply of the exchange is new, and a finished candle is complete.
const SETTLE: i64 = 5;

/// Notices the gaps of one stream. The task that fills them ends when this is dropped.
pub struct StreamGaps {
    /// Everything up to here was received, or is in a gap that was reported.
    since: Mutex<Option<MicroSec>>,
    found: UnboundedSender<StreamGap>,
    task: tokio::task::AbortHandle,
}

impl Drop for StreamGaps {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl StreamGaps {
    /// `filler` makes the future of `GapFiller::run`. The caller calls it, because only there the
    /// compiler knows that the requests of the adapter are `Send`.
    pub fn start<F>(filler: impl FnOnce(UnboundedReceiver<StreamGap>) -> F) -> Self
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let (found, gaps) = unbounded_channel();
        Self { since: Mutex::new(None), found, task: tokio::spawn(filler(gaps)).abort_handle() }
    }

    /// Call it when the subscriptions of a connection are confirmed.
    pub fn connected(&self) {
        let now = NOW();
        if let Some(since) = self.since.lock().unwrap().replace(now) {
            let _ = self.found.send(StreamGap::new(since, now));
        }
    }

    /// Call it when a connection ended, with the time of its last trade. The loss begins there and
    /// not now, because a dead connection is noticed late.
    pub fn disconnected(&self, last_trade: Option<MicroSec>) {
        if last_trade.is_some() {
            *self.since.lock().unwrap() = last_trade;
        }
    }
}

struct Open {
    gap: StreamGap,
    /// What is missing ends here. Moves back as real trades are found.
    end: MicroSec,
    page: RestPage,
    tries: usize,
    due: Instant,
    warned: bool,
}

pub struct GapFiller<T> {
    pub api: T,
    pub config: MarketConfig,
    pub production: bool,
    pub db: Arc<Mutex<TradeDataFrame>>,
    pub writer: TradeSender,
}

impl<T: RestApi> GapFiller<T> {
    pub async fn run(self, mut gaps: UnboundedReceiver<StreamGap>) {
        let after = |tries: usize| Instant::now() + Duration::from_secs(TRIES[tries]);
        let mut open: Vec<Open> = Vec::new();
        loop {
            let due = open.iter().filter(|one| one.tries < TRIES.len()).map(|one| one.due).min();
            tokio::select! {
                gap = gaps.recv() => {
                    let Some(gap) = gap else { return };
                    // Before the first try, because the process can end at any time.
                    self.record(&gap);
                    // The exchange can be reached again: also try those that were given up.
                    for one in open.iter_mut().filter(|one| one.tries == TRIES.len()) {
                        (one.tries, one.due) = (0, after(0));
                    }
                    open.push(Open { end: gap.end_time, gap, page: RestPage::New, tries: 0, due: after(0), warned: false });
                }
                _ = sleep_until(due.unwrap_or_else(Instant::now)), if due.is_some() => {
                    for one in open.iter_mut().filter(|one| one.tries < TRIES.len() && one.due <= Instant::now()) {
                        let result = self.fill(one).await;
                        self.record(&one.gap);
                        let market = format!("{} {}", self.config.exchange_name, self.config.trade_symbol);
                        let Err(error) = result else {
                            log::info!("{market}: filled the gap of the stream {}", one.gap);
                            continue;
                        };
                        log::warn!("{market}: gap of the stream {} not filled yet: {error:#}", one.gap);
                        one.tries += 1;
                        if one.tries < TRIES.len() {
                            one.due = after(one.tries);
                        } else if !std::mem::replace(&mut one.warned, true) {
                            // Printed, because nobody sees the log of rbot without `init_log`.
                            println!("WARNING: {market} missed trades from {} to {} while the stream was reconnecting, \
                                and could not get all of them ({error:#}). Bars of this time are incomplete",
                                time_string(one.gap.start_time), time_string(one.gap.end_time));
                        }
                    }
                    open.retain(|one| one.gap.filled == MISSING);
                }
            }
        }
    }

    fn record(&self, gap: &StreamGap) {
        if let Err(error) = TradeDb::open(&self.config, self.production).and_then(|db| db.save_stream_gap(gap)) {
            log::error!("could not record the gap of a stream: {error:#}");
        }
    }

    async fn fill(&self, open: &mut Open) -> anyhow::Result<()> {
        // Days in the archive are complete.
        let archived = self.db.lock().map_err(|_| anyhow::anyhow!("trade data lock failed"))?.get_archive_end_time();
        let start = open.gap.start_time.max(archived);
        if open.end <= start {
            open.gap.filled = "trades".into();
            return Ok(());
        }
        let caps = self.api.capabilities(Some(&self.config));
        if caps.require(Capability::RecentTrades).is_ok() {
            let mut trades = self.api.get_recent_trades(&self.config).await?;
            if trades.iter().all(|t| t.time < open.gap.end_time) {
                // A quiet market, or a reply from before the stream was back.
                sleep(Duration::from_secs(SETTLE as u64)).await;
                trades = self.api.get_recent_trades(&self.config).await?;
            }
            let oldest = trades.iter().map(|t| t.time).min();
            open.gap.trades += self.store(trades, start).await?;
            open.end = open.end.min(oldest.unwrap_or(open.end));
        }
        if open.end <= start + 1 {
            open.gap.filled = "trades".into();
        } else if caps.backfill()? == Capability::TradesRange {
            while open.page != RestPage::Done {
                let (trades, page) = self.api.get_trades(&self.config, start, 0, &open.page).await?;
                open.gap.trades += self.store(trades, start).await?;
                ensure!(page != open.page, "trade cursor did not advance");
                open.page = page;
                sleep(Duration::from_millis(250)).await;
            }
            open.gap.filled = "trades".into();
        } else {
            self.fill_from_candles(open, start + 1).await?;
        }
        Ok(())
    }

    async fn fill_from_candles(&self, open: &mut Open, start: MicroSec) -> anyhow::Result<()> {
        ensure!(0 < self.api.klines_width(), "this exchange has no candles to fill a gap");
        let width = SEC(self.api.klines_width());
        let first = FLOOR_SEC(start, self.api.klines_width());
        let last = FLOOR_SEC(open.end + width - 1, self.api.klines_width());
        // The last candle must be over: the stream stores the rest of its trades.
        let wait = last + SEC(SETTLE) - NOW();
        if 0 < wait {
            sleep(Duration::from_micros(wait as u64)).await;
        }

        let mut candles = BTreeMap::new();
        let mut page = RestPage::New;
        while page != RestPage::Done {
            let (rows, next) = self.api.get_klines(&self.config, first, last, &page).await?;
            candles.extend(rows.into_iter()
                .filter(|k| first <= k.timestamp && k.timestamp < last)
                .map(|k| (k.timestamp, k)));
            ensure!(next != page, "kline cursor did not advance");
            page = next;
        }

        self.writer.flush().await?;
        let stored = self.stored(first, last)?;
        let (made, complete) = missing_part(&candles, &stored, (start, open.end), width);
        if !made.is_empty() {
            self.writer.send(made)?;
            self.writer.flush().await?;
            self.clear_cache()?;
        }
        ensure!(complete, "the exchange has no candle yet for a minute with trades");
        open.gap.filled = "candles".into();
        (open.gap.candles_from, open.gap.candles_to) = (start, open.end);
        Ok(())
    }

    fn stored(&self, start: MicroSec, end: MicroSec) -> anyhow::Result<Vec<Trade>> {
        let mut trades = Vec::new();
        TradeDb::open(&self.config, self.production)?.select(start, end, |t| {
            trades.push(t.clone());
            Ok(())
        })?;
        Ok(trades)
    }

    /// Adds the trades from `start` that are not stored, and returns their number.
    async fn store(&self, mut trades: Vec<Trade>, start: MicroSec) -> anyhow::Result<i64> {
        trades.retain(|t| start <= t.time);
        trades.sort_by_key(|t| t.time);
        let (Some(first), Some(last)) = (trades.first(), trades.last()) else { return Ok(0) };
        self.writer.flush().await?;
        let known: HashSet<String> = self.stored(first.time, last.time + 1)?.into_iter().map(|t| t.id).collect();
        trades.retain(|t| !known.contains(&t.id));
        let count = trades.len() as i64;
        if 0 < count {
            self.writer.send(trades)?;
            self.writer.flush().await?;
            self.clear_cache()?;
        }
        Ok(count)
    }

    /// So that `ohlcv` of the running bot reads the past again.
    fn clear_cache(&self) -> anyhow::Result<()> {
        self.db.lock().map_err(|_| anyhow::anyhow!("trade data lock failed"))?.clear_cache();
        Ok(())
    }
}

/// Trades for `gap` that complete the stored ones to their candle. False if there are stored trades
/// without a candle, which means that the exchange has not made it yet.
fn missing_part(
    candles: &BTreeMap<MicroSec, Kline>,
    stored: &[Trade],
    gap: (MicroSec, MicroSec),
    width: MicroSec,
) -> (Vec<Trade>, bool) {
    let mut made = Vec::new();
    let prefix = format!("GAP{}", NOW());
    for (&begin, candle) in candles {
        let (from, to) = (gap.0.max(begin), gap.1.min(begin + width));
        if to <= from {
            continue;
        }
        let known = &stored[stored.partition_point(|t| t.time < begin)..stored.partition_point(|t| t.time < begin + width)];
        let volume = (candle.volume - known.iter().map(|t| t.size).sum::<Decimal>()).round_dp(8);
        if volume <= Decimal::ZERO {
            continue;
        }
        // An extreme that the stored trades did not reach was reached in the gap.
        let mut prices = Vec::new();
        if known.first().is_none_or(|t| from <= t.time) {
            prices.push((OrderSide::Buy, candle.open));
        }
        if known.iter().all(|t| t.price < candle.high) {
            prices.push((OrderSide::Buy, candle.high));
        }
        if known.iter().all(|t| candle.low < t.price) {
            prices.push((OrderSide::Sell, candle.low));
        }
        if known.last().is_none_or(|t| t.time < to) {
            prices.push((OrderSide::Sell, candle.close));
        }
        if prices.is_empty() {
            let before = known.iter().rev().find(|t| t.time < from);
            prices.push((OrderSide::Buy, before.map_or(candle.open, |t| t.price)));
        }
        let count = prices.len() as i64;
        let part = (volume / Decimal::from(count)).round_dp(8);
        for (n, (side, price)) in (0..).zip(prices) {
            let size = if n + 1 == count { volume - part * Decimal::from(n) } else { part };
            let time = from + (to - from) * n / count;
            made.push(Trade::new(time, side, price, size, LogStatus::Virtual, &format!("{prefix}-{}", made.len())));
        }
    }
    let complete = stored.iter().all(|t| candles.contains_key(&(t.time - t.time.rem_euclid(width))));
    (made, complete)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    const MINUTE: MicroSec = 60_000_000;

    fn candle(minute: i64, ohlc: [i64; 4], volume: Decimal) -> (MicroSec, Kline) {
        let [open, high, low, close] = ohlc.map(Decimal::from);
        (minute * MINUTE, Kline::new(minute * MINUTE, open, high, low, close, volume))
    }

    fn trade(second: i64, price: i64, size: Decimal) -> Trade {
        Trade::new(SEC(second), OrderSide::Buy, price.into(), size, LogStatus::UnFix, &second.to_string())
    }

    fn prices(made: &[Trade]) -> Vec<Decimal> {
        made.iter().map(|t| t.price).collect()
    }

    #[test]
    fn candles_complete_the_stored_trades() {
        let candles = BTreeMap::from([
            candle(1, [100, 110, 90, 95], dec!(10)),
            candle(2, [95, 99, 80, 81], dec!(8)),
            candle(3, [81, 85, 70, 84], dec!(6)),
        ]);
        // The high of minute 1 and the low of minute 3 were received. The gap is 90 s to 200 s.
        let mut stored = vec![trade(60, 100, dec!(1)), trade(89, 110, dec!(3)), trade(200, 70, dec!(2)), trade(230, 84, dec!(1))];
        let gap = (SEC(90), SEC(200));
        let (made, complete) = missing_part(&candles, &stored, gap, MINUTE);
        assert!(complete);
        assert_eq!(prices(&made), [90, 95, 95, 99, 80, 81, 81, 85].map(Decimal::from));
        assert!(made.iter().all(|t| t.status == LogStatus::Virtual && gap.0 <= t.time && t.time < gap.1));
        assert!(made.windows(2).all(|w| w[0].time < w[1].time));
        stored.extend(made);
        stored.sort_by_key(|t| t.time);
        for (begin, candle) in &candles {
            let volume: Decimal = stored.iter().filter(|t| *begin <= t.time && t.time < begin + MINUTE).map(|t| t.size).sum();
            assert_eq!(volume, candle.volume);
        }
        // Once more: nothing is counted twice.
        assert_eq!(missing_part(&candles, &stored, gap, MINUTE), (vec![], true));
    }

    #[test]
    fn a_candle_that_is_not_there_yet_is_no_quiet_minute() {
        let candles = BTreeMap::from([candle(1, [100, 100, 100, 100], dec!(2))]);
        let stored = [trade(60, 100, dec!(1)), trade(130, 100, dec!(1))];
        let (made, complete) = missing_part(&candles, &stored, (SEC(61), SEC(130)), MINUTE);
        assert!(!complete);
        assert_eq!((made.len(), made[0].size), (1, dec!(1)));
        // Without trades in it, a minute without a candle was quiet.
        assert!(missing_part(&candles, &stored[..1], (SEC(61), SEC(180)), MINUTE).1);
    }

    #[tokio::test]
    async fn a_gap_begins_at_the_last_trade() {
        let (tx, mut rx) = unbounded_channel();
        let gaps = StreamGaps::start(|mut found| async move {
            while let Some(gap) = found.recv().await {
                tx.send(gap).unwrap();
            }
        });
        gaps.connected();
        gaps.disconnected(Some(50));
        gaps.connected();
        let first = rx.recv().await.unwrap();
        assert_eq!(first.start_time, 50);
        // Nothing arrived on this connection, so the next gap goes on where this one ended.
        gaps.disconnected(None);
        gaps.connected();
        assert_eq!(rx.recv().await.unwrap().start_time, first.end_time);
        drop(gaps);
        assert!(rx.recv().await.is_none());
    }

    /// Trades of one second each. REST has the last ones only.
    struct Mock {
        begin: MicroSec,
        oldest: i64,
        /// Requests that fail before the exchange answers.
        failures: std::sync::atomic::AtomicI64,
        /// Pages of real trades instead of candles.
        ranges: bool,
    }

    impl Mock {
        fn trades(&self, ids: std::ops::Range<i64>) -> Vec<Trade> {
            ids.map(|n| Trade::new(self.begin + SEC(n), OrderSide::Buy, dec!(100), dec!(1), LogStatus::UnFix, &n.to_string())).collect()
        }
    }

    impl RestApi for Mock {
        fn get_exchange(&self) -> rbot_lib::common::ExchangeConfig {
            rbot_lib::common::ExchangeConfig::new("gaptest", false, "", "", "", "", "")
        }
        fn capabilities(&self, config: Option<&MarketConfig>) -> rbot_lib::net::Capabilities {
            let caps = rbot_lib::net::Capabilities::new("gaptest", config);
            let backfill = if self.ranges { Capability::TradesRange } else { Capability::Klines };
            let other = if self.ranges { Capability::Klines } else { Capability::TradesRange };
            caps.enable(&[Capability::RecentTrades, backfill]).reject(other, "not in this test")
        }
        async fn send_get_recent_trades(&self, _: rbot_lib::net::RestDispatch, _: &MarketConfig) -> anyhow::Result<Vec<Trade>> {
            use std::sync::atomic::Ordering::SeqCst;
            ensure!(self.failures.fetch_sub(1, SeqCst) <= 0, "offline");
            Ok(self.trades(self.oldest..200))
        }
        async fn send_get_trades(&self, _: rbot_lib::net::RestDispatch, _: &MarketConfig, _: MicroSec, _: MicroSec, page: &RestPage)
            -> anyhow::Result<(Vec<Trade>, RestPage)> {
            let end = if let RestPage::Int(end) = page { *end } else { 200 };
            let first = (end - 40).max(0);
            Ok((self.trades(first..end), if first == 0 { RestPage::Done } else { RestPage::Int(first) }))
        }
    }

    async fn filled(symbol: &str, oldest: i64, failures: i64, ranges: bool) -> (Vec<String>, StreamGap) {
        let config = MarketConfig {
            exchange_name: "gaptest".into(),
            trade_category: "spot".into(),
            trade_symbol: symbol.into(),
            ..Default::default()
        };
        let api = Mock { begin: FLOOR_SEC(NOW(), 60) - SEC(600), oldest, failures: failures.into(), ranges };
        let db = TradeDataFrame::get(&config, false).unwrap();
        let writer = db.lock().unwrap().open_channel().unwrap();
        writer.send(api.trades(0..50)).unwrap();
        writer.send(api.trades(150..200)).unwrap();
        writer.flush().await.unwrap();
        let gap = StreamGap::new(api.begin + SEC(49), api.begin + SEC(150));
        let (found, gaps) = unbounded_channel();
        let filler = GapFiller { api, config: config.clone(), production: false, db, writer: writer.clone() };
        let task = tokio::spawn(filler.run(gaps));
        found.send(gap).unwrap();
        let rows = || TradeDb::open(&config, false).unwrap();
        // The clock of tokio is paused, so waiting costs no time. The thread that writes to the DB
        // needs some.
        for _ in 0..100 {
            sleep(Duration::from_secs(5)).await;
            std::thread::sleep(Duration::from_millis(5));
        }
        task.abort();
        let mut ids = Vec::new();
        rows().select(0, 0, |t| { ids.push(t.id.clone()); Ok(()) }).unwrap();
        (ids, rows().stream_gaps(0, 0).unwrap().remove(0))
    }

    #[tokio::test(start_paused = true)]
    async fn real_trades_fill_the_gap_after_failures_and_a_failure_is_recorded() {
        let root = tempfile::tempdir().unwrap();
        rbot_lib::db::set_data_root(root.path().to_str().unwrap());
        let all: Vec<String> = (0..200).map(|n| n.to_string()).collect();

        let (ids, gap) = filled("recent", 30, 2, false).await;
        assert_eq!(ids, all);
        assert_eq!((gap.filled.as_str(), gap.trades), ("trades", 100));

        // More than the recent trades: page by page.
        let (ids, gap) = filled("pages", 120, 0, true).await;
        assert_eq!(ids, all);
        assert_eq!((gap.filled.as_str(), gap.trades), ("trades", 100));

        let (ids, gap) = filled("offline", 30, 1000, false).await;
        assert_eq!(ids.len(), 100);
        assert_eq!((gap.filled.as_str(), gap.trades), (MISSING, 0));
    }
}
