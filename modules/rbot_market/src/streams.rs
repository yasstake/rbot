use rbot_lib::{
    common::{FeedState, MarketConfig, MarketMessage, MicroSec, MultiMarketMessage, MARKET_HUB},
    db::TradeSender,
    net::BroadcastMessage,
};
use std::sync::Arc;
use tokio_stream::{Stream, StreamExt};

/// Returns the time of the last trade when the stream ends.
pub async fn publish_market_stream(
    config: MarketConfig,
    db: TradeSender,
    mut depth: crate::LiveDepth,
    stream: impl Stream<Item = Result<MultiMarketMessage, String>>,
) -> Option<MicroSec> {
    let mut last_trade = None;
    let production = depth.production();
    let trades = depth.take_trades();
    let backlog = (!trades.is_empty()).then_some(Ok(MultiMarketMessage::Trade(trades)));
    let stream = tokio_stream::iter(backlog).chain(stream);
    tokio::pin!(stream);
    while let Some(message) = stream.next().await {
        match message {
            Ok(MultiMarketMessage::Trade(trades)) => {
                last_trade = last_trade.max(trades.iter().map(|t| t.time).max());
                if let Err(err) = db.send(trades.clone()) {
                    log::error!("DB channel: {err}");
                }
                for trade in trades {
                    if let Err(err) = MARKET_HUB.publish(BroadcastMessage {
                        exchange: config.exchange_name.clone(),
                        category: config.trade_category.clone(),
                        symbol: config.trade_symbol.clone(),
                        production,
                        source: 0,
                        msg: MarketMessage::Trade(trade),
                    }) {
                        log::error!("Market hub: {err}");
                    }
                }
            }
            Ok(MultiMarketMessage::Orderbook(update)) => {
                if let Err(err) = depth.apply(update) {
                    log::warn!("{} {}: {err}. Resynchronizing depth", config.exchange_name, config.unified_symbol);
                    break;
                }
            }
            Ok(MultiMarketMessage::Control(control)) if !control.status => {
                log::error!("Market subscription rejected");
                break;
            }
            Err(err) => {
                log::error!("Market stream: {err}");
                break;
            }
            _ => {}
        }
    }
    last_trade
}

pub async fn publish_user_stream(
    feed: rbot_lib::common::UserFeed,
    stream: impl Stream<Item = Result<MultiMarketMessage, String>>,
) {
    tokio::pin!(stream);
    while let Some(message) = stream.next().await {
        match message {
            Ok(MultiMarketMessage::Fees(fees)) => {
                for fee in fees {
                    feed.publish(MarketMessage::Fee(fee));
                }
            }
            Ok(MultiMarketMessage::Order(orders)) => {
                for order in orders {
                    feed.publish(MarketMessage::Order(order));
                }
            }
            Ok(MultiMarketMessage::Account(account)) => {
                feed.publish(MarketMessage::Account(account))
            }
            Ok(MultiMarketMessage::Control(control)) if !control.status => break,
            Err(_) => {
                log::error!("User stream interrupted");
                break;
            }
            _ => {}
        }
    }
}

use std::{
    future::Future,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

/// Owns one feed. A successful connect includes authentication and subscriptions.
pub struct ManagedStream {
    ready: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for ManagedStream {
    fn drop(&mut self) {
        self.ready.store(false, Ordering::Release);
        self.task.abort();
    }
}

impl ManagedStream {
    pub fn ready(&self) -> bool {
        !self.task.is_finished() && self.ready.load(Ordering::Acquire)
    }

    /// False once the feed has ended for good. Stays true while it reconnects.
    pub fn alive(&self) -> bool {
        !self.task.is_finished()
    }

    /// Tells the state from now on, also after this stream is dropped.
    pub fn probe(&self) -> impl Fn() -> FeedState + Send + 'static {
        let (ready, task) = (self.ready.clone(), self.task.abort_handle());
        move || match (task.is_finished(), ready.load(Ordering::Acquire)) {
            (true, _) => FeedState::Ended,
            (false, true) => FeedState::Connected,
            (false, false) => FeedState::Reconnecting,
        }
    }

    pub fn running(slot: &Option<Self>) -> anyhow::Result<bool> {
        match slot {
            Some(feed) if feed.ready() => Ok(true),
            Some(feed) if !feed.task.is_finished() => anyhow::bail!("stream reconnecting"),
            _ => Ok(false),
        }
    }

    pub async fn start<C, F, T, P, R>(connect: C, publish: P) -> anyhow::Result<Self>
    where
        C: Fn() -> F + Send + 'static,
        F: Future<Output = anyhow::Result<T>> + Send,
        T: Send + 'static,
        P: Fn(T) -> R + Send + 'static,
        R: Future<Output = ()> + Send,
    {
        use tokio::time::{sleep, timeout};
        const DEADLINE: Duration = Duration::from_secs(30);
        let mut client = timeout(DEADLINE, connect())
            .await
            .map_err(|_| anyhow::anyhow!("stream subscription timed out"))??;
        let ready = Arc::new(AtomicBool::new(true));
        let state = ready.clone();
        let task = tokio::spawn(async move {
            let mut delay = 1;
            loop {
                let started = tokio::time::Instant::now();
                publish(client).await;
                state.store(false, Ordering::Release);
                if started.elapsed() >= Duration::from_secs(60) {
                    delay = 1;
                }
                loop {
                    log::warn!("Stream offline. Retrying in {delay}s");
                    sleep(Duration::from_secs(delay)).await;
                    delay = (delay * 2).min(30);
                    if let Ok(Ok(connected)) = timeout(DEADLINE, connect()).await {
                        client = connected;
                        state.store(true, Ordering::Release);
                        break;
                    }
                }
            }
        });
        Ok(Self { ready, task })
    }
}

#[macro_export]
macro_rules! managed_user_stream {
    ($owner:expr, $client:ty) => {{
        if !$crate::ManagedStream::running(&$owner.user_handler)? {
            let server = $owner.server_config.clone();
            anyhow::ensure!(
                !server.get_api_key().is_empty() && !server.get_api_secret().is_empty(),
                "missing private stream credentials"
            );
            let feed = $owner.user_feed.clone();
            $owner.user_handler = Some(
                $crate::ManagedStream::start(
                    move || {
                        let server = server.clone();
                        async move {
                            let mut ws = <$client>::new(&server).await;
                            ws.connect().await?;
                            Ok(ws)
                        }
                    },
                    move |mut ws| {
                        let feed = feed.clone();
                        async move {
                            $crate::publish_user_stream(feed, ws.open_stream().await).await;
                        }
                    },
                )
                .await?,
            );
        }
        Ok(())
    }};
}

#[cfg(test)]
#[tokio::test]
async fn a_reconnecting_stream_is_alive_and_a_crashed_one_is_not() {
    async fn wait(done: impl Fn() -> bool) {
        for _ in 0..500 {
            if done() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("timed out");
    }
    let connect = || async { anyhow::Ok(()) };
    let offline = ManagedStream::start(connect, |_| async {}).await.unwrap();
    wait(|| !offline.ready()).await;
    assert!(offline.alive());
    let probe = offline.probe();
    assert_eq!(probe(), FeedState::Reconnecting);
    drop(offline);
    wait(|| probe() == FeedState::Ended).await;
    let crashed = ManagedStream::start(connect, |_| async { panic!("expected by this test") }).await.unwrap();
    wait(|| !crashed.alive()).await;
    assert!(!crashed.ready());
    assert_eq!(crashed.probe()(), FeedState::Ended);
    let online = ManagedStream::start(connect, |_| std::future::pending()).await.unwrap();
    assert_eq!(online.probe()(), FeedState::Connected);
}
