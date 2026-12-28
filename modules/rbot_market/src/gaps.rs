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

/// Without candles to check, a reply that ends before the stream was back is asked again for this
/// time. After it, the market was quiet.
const QUIET: Duration = Duration::from_secs(60);

type Period = (MicroSec, MicroSec);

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
    found: Instant,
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
                    open.push(Open { end: gap.end_time, gap, page: RestPage::New, tries: 0, due: after(0), found: Instant::now(), warned: false });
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
        if open.gap.end_time <= start {
            open.gap.filled = "trades".into();
            return Ok(());
        }
        let caps = self.api.capabilities(Some(&self.config));
        let recent = caps.require(Capability::RecentTrades).is_ok();
        let mut reply = None;
        if recent {
            reply = self.recent(open, start).await?;
            if !reaches_end(reply, open) {
                // A quiet market, or a reply from before the stream was back.
                sleep(Duration::from_secs(SETTLE as u64)).await;
                reply = self.recent(open, start).await?;
            }
        }
        if caps.backfill()? == Capability::TradesRange {
            // The pages go back from the end, so it has to be known first.
            ensure!(!recent || reaches_end(reply, open) || QUIET <= open.found.elapsed(),
                "the recent trades end before the stream was back");
            if start + 1 < open.end {
                while open.page != RestPage::Done {
                    let (trades, page) = self.api.get_trades(&self.config, start, 0, &open.page).await?;
                    open.gap.trades += self.store(trades, start).await?;
                    ensure!(page != open.page, "trade cursor did not advance");
                    open.page = page;
                    sleep(Duration::from_millis(250)).await;
                }
            }
            open.gap.filled = "trades".into();
            return Ok(());
        }

        let width = self.api.klines_width();
        if recent && !reaches_end(reply, open) && 0 < width {
            // The candles are needed for the end, and only when the last one is over. By then the
            // exchange may have the real trades.
            self.wait_for(FLOOR_SEC(open.end + SEC(width) - 1, width)).await;
            reply = self.recent(open, start).await?;
        }
        let missing = match reply {
            Some((oldest, _)) if reaches_end(reply, open) => vec![(start + 1, open.end.min(oldest))],
            Some((oldest, newest)) => vec![(start + 1, open.end.min(oldest)), (start.max(newest) + 1, open.end)],
            None => vec![(start + 1, open.end)],
        };
        self.fit_to_candles(open, missing.into_iter().filter(|(from, to)| from < to).collect()).await
    }

    /// Stores the recent trades. Returns the times of the first and the last one.
    async fn recent(&self, open: &mut Open, start: MicroSec) -> anyhow::Result<Option<Period>> {
        let trades = self.api.get_recent_trades(&self.config).await?;
        let times = trades.iter().map(|t| t.time);
        let reply = times.clone().min().zip(times.max());
        open.gap.trades += self.store(trades, start).await?;
        if let (Some((oldest, _)), true) = (reply, reaches_end(reply, open)) {
            // Only now: with an older reply, a later one could leave a hole between the two.
            open.end = open.end.min(oldest);
        }
        Ok(reply)
    }

    async fn wait_for(&self, candle_end: MicroSec) {
        let wait = candle_end + SEC(SETTLE) - NOW();
        if 0 < wait {
            sleep(Duration::from_micros(wait as u64)).await;
        }
    }

    /// Makes trades for `missing`, so that every minute in it adds up to its candle. A minute that
    /// already has such trades of this or another gap is made again, because real trades that were
    /// added since are in its candle too.
    async fn fit_to_candles(&self, open: &mut Open, missing: Vec<Period>) -> anyhow::Result<()> {
        let sec = self.api.klines_width();
        ensure!(0 < sec, "this exchange has no candles to fill a gap");
        let width = SEC(sec);
        let whole = |(from, to): Period| (FLOOR_SEC(from, sec), FLOOR_SEC(to + width - 1, sec));
        let gap = whole((open.gap.start_time, open.gap.end_time));
        let mut parts = missing;
        let mut periods: Vec<Period> = parts.iter().map(|part| whole(*part)).collect();
        for other in TradeDb::open(&self.config, self.production)?.stream_gaps(gap.0, gap.1)? {
            if other.candles_to == 0 {
                continue;
            }
            let part = (other.candles_from, other.candles_to);
            let (from, to) = whole(part);
            periods.push((from.max(gap.0), to.min(gap.1)));
            if other.start_time != open.gap.start_time {
                parts.push(part);
            }
        }
        periods.retain(|(from, to)| from < to);
        let (Some(first), Some(last)) = (periods.iter().map(|p| p.0).min(), periods.iter().map(|p| p.1).max()) else {
            open.gap.filled = "trades".into();
            return Ok(());
        };
        // The last candle must be over: the stream stores the rest of its trades.
        self.wait_for(last).await;

        let mut candles = BTreeMap::new();
        let mut page = RestPage::New;
        while page != RestPage::Done {
            let (rows, next) = self.api.get_klines(&self.config, first, last, &page).await?;
            candles.extend(rows.into_iter()
                .filter(|k| periods.iter().any(|(from, to)| *from <= k.timestamp && k.timestamp < *to))
                .map(|k| (k.timestamp, k)));
            ensure!(next != page, "kline cursor did not advance");
            page = next;
        }

        self.writer.flush().await?;
        let (mut real, mut old) = (Vec::new(), Vec::new());
        for trade in self.stored(first, last)? {
            if periods.iter().any(|(from, to)| *from <= trade.time && trade.time < *to) {
                if trade.status == LogStatus::Virtual { old.push(trade) } else { real.push(trade) }
            }
        }
        let (made, complete) = missing_part(&candles, &real, &parts, width);
        if !made.is_empty() || !old.is_empty() {
            self.writer.replace_virtual(candles.keys().map(|t| (*t, t + width)).collect(), made.clone())?;
            self.writer.flush().await?;
            self.clear_cache()?;
        }
        let own = (open.gap.start_time, open.gap.end_time);
        let times = made.iter().map(|t| t.time).filter(|t| own.0 < *t && *t < own.1);
        (open.gap.candles_from, open.gap.candles_to) = match times.clone().min().zip(times.max()) {
            // The parts that they stand for.
            Some((from, to)) => (
                parts.iter().filter(|p| p.0 <= from && from < p.1).map(|p| p.0.max(own.0 + 1)).min().unwrap_or(from),
                parts.iter().filter(|p| p.0 <= to && to < p.1).map(|p| p.1.min(own.1)).max().unwrap_or(to + 1),
            ),
            None => (0, 0),
        };
        ensure!(complete, "the exchange has no candle yet for a minute with trades");
        open.gap.filled = if open.gap.candles_to == 0 { "trades" } else { "candles" }.into();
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

/// Whether the recent trades go on to the time when the stream was back.
fn reaches_end(reply: Option<Period>, open: &Open) -> bool {
    reply.is_some_and(|(_, newest)| open.gap.end_time <= newest)
}

/// Trades in the `parts` that complete the real ones to their candle. False if there are real trades
/// without a candle, which means that the exchange has not made it yet.
fn missing_part(
    candles: &BTreeMap<MicroSec, Kline>,
    real: &[Trade],
    parts: &[Period],
    width: MicroSec,
) -> (Vec<Trade>, bool) {
    let mut made = Vec::new();
    let prefix = format!("GAP{}", NOW());
    for (&begin, candle) in candles {
        let mut parts: Vec<Period> = parts.iter()
            .map(|(from, to)| (begin.max(*from), (begin + width).min(*to)))
            .filter(|(from, to)| from < to)
            .collect();
        parts.sort();
        let (Some(from), Some(to)) = (parts.first().map(|p| p.0), parts.iter().map(|p| p.1).max()) else { continue };
        let known = &real[real.partition_point(|t| t.time < begin)..real.partition_point(|t| t.time < begin + width)];
        let volume = (candle.volume - known.iter().map(|t| t.size).sum::<Decimal>()).round_dp(8);
        if volume <= Decimal::ZERO {
            continue;
        }
        // An extreme that the real trades did not reach was reached in the gap.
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
        let length: MicroSec = parts.iter().map(|(from, to)| to - from).sum();
        for (n, (side, price)) in (0..).zip(prices) {
            let last = n + 1 == count;
            let size = if last { volume - part * Decimal::from(n) } else { part };
            // Spread over the parts, the close at the end of the last one if there are several.
            let mut rest = if last && 1 < parts.len() { length - 1 } else { length * n / count };
            let mut time = from;
            for (from, to) in &parts {
                time = from + rest;
                if time < *to {
                    break;
                }
                rest -= to - from;
            }
            made.push(Trade::new(time.min(to - 1), side, price, size, LogStatus::Virtual, &format!("{prefix}-{}", made.len())));
        }
    }
    let complete = real.iter().all(|t| candles.contains_key(&(t.time - t.time.rem_euclid(width))));
    (made, complete)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rbot_lib::net::RestDispatch;
    use rust_decimal_macros::dec;
    use std::ops::Range;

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
        let (made, complete) = missing_part(&candles, &stored, &[gap], MINUTE);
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
        assert_eq!(missing_part(&candles, &stored, &[gap], MINUTE), (vec![], true));
    }

    #[test]
    fn a_candle_that_is_not_there_yet_is_no_quiet_minute() {
        let candles = BTreeMap::from([candle(1, [100, 100, 100, 100], dec!(2))]);
        let stored = [trade(60, 100, dec!(1)), trade(130, 100, dec!(1))];
        let (made, complete) = missing_part(&candles, &stored, &[(SEC(61), SEC(130))], MINUTE);
        assert!(!complete);
        assert_eq!((made.len(), made[0].size), (1, dec!(1)));
        // Without trades in it, a minute without a candle was quiet.
        assert!(missing_part(&candles, &stored[..1], &[(SEC(61), SEC(180))], MINUTE).1);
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

    /// One trade of size 1 every second. REST answers with some of the last ones.
    struct Mock {
        begin: MicroSec,
        /// Number of trades of this market.
        count: i64,
        /// Replies for recent trades. `None` is an error, and the last one is repeated.
        replies: Mutex<Vec<Option<Range<i64>>>>,
        /// Pages of real trades instead of candles.
        ranges: bool,
        /// Number of requests for candles. The second one fails.
        candles: std::sync::atomic::AtomicUsize,
    }

    impl Mock {
        fn new(count: i64, replies: &[Option<Range<i64>>], ranges: bool) -> Self {
            Self { begin: FLOOR_SEC(NOW(), 60) - SEC(600), count, replies: Mutex::new(replies.to_vec()), ranges, candles: 0.into() }
        }

        fn trades(&self, ids: Range<i64>) -> Vec<Trade> {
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
        async fn send_get_recent_trades(&self, _: RestDispatch, _: &MarketConfig) -> anyhow::Result<Vec<Trade>> {
            let mut replies = self.replies.lock().unwrap();
            let reply = if 1 < replies.len() { replies.remove(0) } else { replies[0].clone() };
            Ok(self.trades(reply.ok_or_else(|| anyhow::anyhow!("offline"))?))
        }
        async fn send_get_trades(&self, _: RestDispatch, _: &MarketConfig, _: MicroSec, _: MicroSec, page: &RestPage)
            -> anyhow::Result<(Vec<Trade>, RestPage)> {
            let end = if let RestPage::Int(end) = page { *end } else { self.count };
            let first = (end - 40).max(0);
            Ok((self.trades(first..end), if first == 0 { RestPage::Done } else { RestPage::Int(first) }))
        }
        async fn send_get_klines(&self, _: RestDispatch, _: &MarketConfig, _: MicroSec, _: MicroSec, _: &RestPage)
            -> anyhow::Result<(Vec<Kline>, RestPage)> {
            ensure!(self.candles.fetch_add(1, std::sync::atomic::Ordering::SeqCst) != 1, "offline");
            let price = dec!(100);
            let candles = (0..self.count).step_by(60).map(|n| {
                Kline::new(self.begin + SEC(n), price, price, price, price, Decimal::from((self.count - n).min(60)))
            });
            Ok((candles.collect(), RestPage::Done))
        }
        fn klines_width(&self) -> i64 {
            60
        }
    }

    /// Stores what the stream received, and fills the gaps one after the other.
    async fn filled(symbol: &str, api: Mock, received: &[Range<i64>], gaps: &[(i64, i64)]) -> (Vec<Trade>, Vec<StreamGap>) {
        let config = MarketConfig {
            exchange_name: "gaptest".into(),
            trade_category: "spot".into(),
            trade_symbol: symbol.into(),
            ..Default::default()
        };
        let begin = api.begin;
        let db = TradeDataFrame::get(&config, false).unwrap();
        let writer = db.lock().unwrap().open_channel().unwrap();
        for ids in received {
            writer.send(api.trades(ids.clone())).unwrap();
        }
        writer.flush().await.unwrap();
        let (found, queue) = unbounded_channel();
        let filler = GapFiller { api, config: config.clone(), production: false, db, writer: writer.clone() };
        let task = tokio::spawn(filler.run(queue));
        for (from, to) in gaps {
            found.send(StreamGap::new(begin + SEC(*from), begin + SEC(*to))).unwrap();
            // The clock of tokio is paused, so waiting costs no time. The thread that writes to the
            // DB needs some.
            for _ in 0..100 {
                sleep(Duration::from_secs(5)).await;
                std::thread::sleep(Duration::from_millis(3));
            }
        }
        task.abort();
        let db = TradeDb::open(&config, false).unwrap();
        let mut rows = Vec::new();
        db.select(0, 0, |t| { rows.push(t.clone()); Ok(()) }).unwrap();
        (rows, db.stream_gaps(0, 0).unwrap())
    }

    fn real(rows: &[Trade]) -> Vec<i64> {
        rows.iter().filter(|t| t.status != LogStatus::Virtual).map(|t| t.id.parse().unwrap()).collect()
    }

    /// Volume of each minute.
    fn volumes(rows: &[Trade]) -> Vec<Decimal> {
        let mut bars = BTreeMap::new();
        for t in rows {
            *bars.entry(FLOOR_SEC(t.time, 60)).or_insert(Decimal::ZERO) += t.size;
        }
        bars.into_values().map(|v| v.normalize()).collect()
    }

    fn what(gap: &StreamGap) -> (&str, i64) {
        (gap.filled.as_str(), gap.trades)
    }

    #[tokio::test(start_paused = true)]
    async fn gaps_are_filled_without_loss_or_double_count() {
        let root = tempfile::tempdir().unwrap();
        rbot_lib::db::set_data_root(root.path().to_str().unwrap());
        let all: Vec<i64> = (0..200).collect();
        let one = [(49, 150)];
        let received = [0..50, 150..200];

        let api = Mock::new(200, &[None, None, Some(30..200)], false);
        let (rows, gaps) = filled("recent", api, &received, &one).await;
        assert_eq!((real(&rows), what(&gaps[0])), (all.clone(), ("trades", 100)));

        // More than the recent trades: page by page.
        let (rows, gaps) = filled("pages", Mock::new(200, &[Some(120..200)], true), &received, &one).await;
        assert_eq!((real(&rows), what(&gaps[0])), (all.clone(), ("trades", 100)));

        let (rows, gaps) = filled("offline", Mock::new(200, &[None], false), &received, &one).await;
        assert_eq!((rows.len(), what(&gaps[0])), (100, (MISSING, 0)));

        // The stream is lost again in the minute that the candle of the first gap completes. The
        // real trades of the second gap must take the place of what was made for them, also when the
        // candles can only be read at a later try.
        let api = Mock::new(200, &[Some(70..101), Some(90..200)], false);
        let (rows, gaps) = filled("again", api, &[0..50, 80..101, 105..200], &[(49, 80), (100, 105)]).await;
        assert_eq!(real(&rows), (0..50).chain(70..200).collect::<Vec<_>>());
        assert_eq!(volumes(&rows), [60, 60, 60, 20].map(Decimal::from));
        assert_eq!([what(&gaps[0]), what(&gaps[1])], [("candles", 10), ("trades", 4)]);

        // Every reply ends before the stream was back. The candles show the rest.
        let (rows, gaps) = filled("old", Mock::new(200, &[Some(30..120)], false), &received, &one).await;
        assert_eq!(real(&rows), (0..120).chain(150..200).collect::<Vec<_>>());
        assert_eq!(volumes(&rows), [60, 60, 60, 20].map(Decimal::from));
        assert_eq!(what(&gaps[0]), ("candles", 70));
        assert!(gaps[0].start_time + SEC(70) < gaps[0].candles_from && gaps[0].candles_to == gaps[0].end_time);

        // The same replies when there was no trade.
        let (rows, gaps) = filled("quiet", Mock::new(50, &[Some(30..50)], false), &[0..50], &one).await;
        assert_eq!((rows.len(), what(&gaps[0]), gaps[0].candles_to), (50, ("trades", 0), 0));

        // Without candles, an old reply is asked again, and a quiet market is no failure.
        let api = Mock::new(200, &[Some(30..100), Some(30..100), Some(120..200)], true);
        let (rows, gaps) = filled("old pages", api, &received, &one).await;
        assert_eq!((real(&rows), what(&gaps[0])), (all, ("trades", 100)));
        let (rows, gaps) = filled("quiet pages", Mock::new(50, &[Some(30..50)], true), &[0..50], &one).await;
        assert_eq!((rows.len(), what(&gaps[0])), (50, ("trades", 0)));
    }
}
