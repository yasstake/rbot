//! Record the public order book of one market into a folder, away from the trade
//! history. It opens its own connection: a market object would write trades to the DB.
use crate::{DepthChange, LiveDepth};
use anyhow::{anyhow, Context, Result};
use pyo3::prelude::*;
use rbot_lib::{
    common::{BoardTransfer, DepthPolicy, DepthRange, ExchangeConfig, MarketConfig, MicroSec, MultiMarketMessage, OrderBook, Trade, NOW},
    db::{CaptureMeta, CaptureWriter},
    net::{Capability, RestApi},
};
use std::{
    path::Path,
    sync::{mpsc, Arc, Mutex, RwLock},
    time::Duration,
};
use tokio::time::{sleep, timeout, Instant};
use tokio_stream::{Stream, StreamExt};

/// The deepest public order book of an exchange, with its trades.
pub trait BoardFeed: Sized {
    const POLICY: DepthPolicy;
    /// Written to `meta.json`.
    const NAME: &'static str;
    /// False if `last_update_time` of `full_book` is not the time of the exchange.
    const FULL_BOOK_HAS_TIME: bool = true;
    /// Levels a side the exchange promises. It may send more, which are recorded
    /// but do not count as known.
    const PROMISED_LEVELS: usize = usize::MAX;

    async fn connect(server: &ExchangeConfig, config: &MarketConfig) -> Result<Self>;

    async fn events<'a>(&'a mut self) -> impl Stream<Item = Result<MultiMarketMessage, String>> + 'a;

    /// Needed for `DepthPolicy::InclusiveRange` only.
    async fn full_book(_server: &ExchangeConfig, _config: &MarketConfig) -> Result<BoardTransfer> {
        Err(anyhow!("this feed sends the full book itself"))
    }
}

/// Connecting includes the first full book. Quiet markets need a change before it.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(200);

enum Event {
    Full(MicroSec, Option<MicroSec>, BoardTransfer, DepthRange),
    Replace(MicroSec, BoardTransfer, DepthRange),
    Delta(MicroSec, BoardTransfer),
    Trades(MicroSec, Vec<Trade>),
    Gap(MicroSec, String),
    Finish(MicroSec, &'static str),
}

/// Writes on its own thread, so that a slow disk does not delay `recv_time`.
struct Recorder {
    events: mpsc::Sender<Event>,
    thread: std::thread::JoinHandle<Result<CaptureMeta>>,
}

impl Recorder {
    fn start(folder: &Path, meta: CaptureMeta) -> Result<Self> {
        let mut writer = CaptureWriter::create(folder, meta)?;
        let (events, queue) = mpsc::channel();
        let thread = std::thread::spawn(move || loop {
            match queue.recv_timeout(Duration::from_secs(1)) {
                Ok(Event::Full(time, exch_time, book, range)) => writer.full(time, exch_time, &book, range)?,
                Ok(Event::Replace(time, book, range)) => writer.replace(time, &book, range)?,
                Ok(Event::Delta(time, update)) => writer.delta(time, &update)?,
                Ok(Event::Trades(time, trades)) => writer.trades(time, trades)?,
                Ok(Event::Gap(time, reason)) => writer.gap(time, &reason)?,
                Ok(Event::Finish(time, stopped_by)) => return writer.finish(time, stopped_by),
                Err(mpsc::RecvTimeoutError::Timeout) => writer.tick(NOW())?,
                Err(mpsc::RecvTimeoutError::Disconnected) => return Err(anyhow!("capture was abandoned")),
            }
        });
        Ok(Self { events, thread })
    }

    /// False once the writer has failed. `finish` tells why.
    fn send(&self, event: Event) -> bool {
        self.events.send(event).is_ok()
    }

    /// The writer can also fail while nothing is sent.
    fn failed(&self) -> bool {
        self.thread.is_finished()
    }

    fn finish(self, stopped_by: &'static str) -> Result<CaptureMeta> {
        self.send(Event::Finish(NOW(), stopped_by));
        self.thread.join().map_err(|_| anyhow!("the capture writer crashed"))?
    }
}

/// Record for `duration` from the first full book, or until `stop` returns true.
/// Reconnects by itself. Nothing is written if the first connection fails.
pub async fn capture_board<F: BoardFeed>(
    server: &ExchangeConfig,
    config: &MarketConfig,
    folder: &Path,
    duration: Duration,
    rbot_version: &str,
    note: Option<String>,
    mut stop: impl FnMut() -> bool,
) -> Result<CaptureMeta> {
    let mut recorder: Option<Recorder> = None;
    let mut deadline: Option<Instant> = None;
    let mut delay = 1;
    // Asked in every wait. After "error", `finish` returns the error of the writer.
    let mut ended = |recorder: Option<&Recorder>, deadline: Option<Instant>| {
        if recorder.is_some_and(Recorder::failed) {
            Some("error")
        } else if stop() {
            Some("interrupt")
        } else {
            deadline.filter(|end| *end <= Instant::now()).map(|_| "time")
        }
    };
    let stopped_by = 'connection: loop {
        let book = Arc::new(RwLock::new(OrderBook::unregistered(config, server.is_production())));
        // Trades that arrive before the book is ready keep their own time.
        let early = Mutex::new(Vec::new());
        let connected = {
            let connecting = timeout(CONNECT_TIMEOUT, async {
                let mut feed = F::connect(server, config).await?;
                let mut depth = LiveDepth::new(book.clone(), F::POLICY).promise(F::PROMISED_LEVELS);
                let events = feed.events().await.map(|message| {
                    if let Ok(MultiMarketMessage::Trade(trades)) = &message {
                        early.lock().unwrap().push((NOW(), trades.clone()));
                    }
                    message
                });
                depth.initialize(events, || F::full_book(server, config)).await?;
                anyhow::Ok((feed, depth))
            });
            tokio::pin!(connecting);
            loop {
                tokio::select! {
                    result = &mut connecting => break result.unwrap_or_else(|_| Err(anyhow!("no order book within {} seconds", CONNECT_TIMEOUT.as_secs()))),
                    _ = sleep(POLL) => if let Some(reason) = ended(recorder.as_ref(), deadline) {
                        break 'connection reason;
                    },
                }
            }
        };
        let (mut feed, mut depth) = match connected {
            Ok(connected) => connected,
            Err(err) if recorder.is_none() => return Err(err.context("cannot start the capture")),
            Err(err) => {
                log::warn!("capture: {err:#}. Retrying in {delay}s");
                let retry = Instant::now() + Duration::from_secs(delay);
                delay = (delay * 2).min(30);
                while Instant::now() < retry {
                    if let Some(reason) = ended(recorder.as_ref(), deadline) {
                        break 'connection reason;
                    }
                    sleep(POLL).await;
                }
                continue;
            }
        };
        delay = 1;
        let now = NOW();
        let output = match recorder.as_ref() {
            Some(output) => output,
            None => {
                let mut meta = CaptureMeta::new(config, server.is_production(), F::NAME, rbot_version, now);
                meta.note = note.clone();
                deadline = Some(Instant::now() + duration);
                recorder.insert(Recorder::start(folder, meta)?)
            }
        };
        let full = book.read().unwrap().get_board_trasnfer();
        let range = depth.range().context("full book without a range")?;
        let exch_time = F::FULL_BOOK_HAS_TIME.then_some(full.last_update_time);
        let mut writing = output.send(Event::Full(now, exch_time, full, range));
        for (time, trades) in early.into_inner().unwrap() {
            writing &= output.send(Event::Trades(time, trades));
        }

        let events = feed.events().await;
        tokio::pin!(events);
        let mut poll = tokio::time::interval(POLL);
        let lost = loop {
            if !writing {
                break 'connection "error";
            }
            let message = tokio::select! {
                biased;
                _ = poll.tick() => match ended(Some(output), deadline) {
                    Some(reason) => break 'connection reason,
                    None => continue,
                },
                message = events.next() => message,
            };
            let now = NOW();
            match message {
                Some(Ok(MultiMarketMessage::Orderbook(update))) => match depth.apply(update.clone()) {
                    Ok(DepthChange::Ignored) => {}
                    Ok(DepthChange::Delta) => writing = output.send(Event::Delta(now, update)),
                    Ok(DepthChange::Replaced) => {
                        let full = book.read().unwrap().get_board_trasnfer();
                        let range = depth.range().context("full book without a range")?;
                        writing = output.send(Event::Replace(now, full, range));
                    }
                    Err(err) => break err.to_string(),
                },
                Some(Ok(MultiMarketMessage::Trade(trades))) => writing = output.send(Event::Trades(now, trades)),
                Some(Ok(MultiMarketMessage::Control(control))) if !control.status => break "subscription rejected".to_string(),
                Some(Ok(_)) => {}
                Some(Err(err)) => break err,
                None => break "stream ended".to_string(),
            }
        };
        log::warn!("capture: {lost}. Reconnecting");
        output.send(Event::Gap(NOW(), lost));
    };
    recorder.ok_or_else(|| anyhow!("stopped before the first order book"))?.finish(stopped_by)
}

/// Python entry of the exchange classes. Ctrl-C ends the capture and keeps it.
/// Returns `meta.json`.
pub fn run_capture<F: BoardFeed>(py: Python, api: &(impl RestApi + Sync), symbol: &str, folder: &Path, seconds: u64, note: Option<String>) -> Result<String> {
    let server = api.get_exchange();
    let config = crate::generate_market_config(&server.get_exchange_name(), symbol)?;
    let supported = api.capabilities(Some(&config));
    supported.require(Capability::BoardStream)?;
    supported.require(Capability::TradeStream)?;
    let version: String = py.import("rbot")?.getattr("__version__")?.extract()?;
    let meta = py.detach(|| {
        rbot_blockon::BLOCK_ON(capture_board::<F>(&server, &config, folder, Duration::from_secs(seconds), &version, note, || {
            Python::attach(|py| py.check_signals()).is_err()
        }))
    })?;
    Ok(serde_json::to_string(&meta)?)
}
