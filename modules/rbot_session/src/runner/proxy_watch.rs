use std::{cell::Cell, sync::Arc};

use rbot_lib::{common::FeedState, net::ProxyStatus};

/// Seconds without a sign of the proxy before the first warning.
const WARN_AFTER: u64 = 3;

/// What the user should know about the source of the trades.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Situation {
    Fine,
    NotStarted,
    ProxyEnded,
    ProxyGone,
    /// The proxy runs, but never had this market.
    NotRelayed,
    Reconnecting,
    /// The proxy runs, but gets no more data of this market, or has it no more.
    MarketGone,
}
use Situation::*;

/// Warns when `start_proxy` is gone or gets no more data, and ends the run when this lasts.
/// Without this both look like a quiet market.
/// Prints its warnings, because nobody sees the log of rbot without `init_log`.
pub(super) struct ProxyWatch {
    status: Arc<ProxyStatus>,
    market: String,
    /// Seconds, 0: warn, but wait without a limit.
    timeout: u64,
    last: Cell<Situation>,
}

impl ProxyWatch {
    pub fn new(status: Arc<ProxyStatus>, market: String, timeout: u64) -> Self {
        Self { status, market, timeout, last: Cell::new(Fine) }
    }

    fn situation(&self) -> Situation {
        let (proxy, market) = (&self.status.proxy, &self.status.market);
        let feed = self.status.feed();
        if self.status.ended() {
            ProxyEnded
        } else if WARN_AFTER <= proxy.silent() {
            if proxy.seen() { ProxyGone } else { NotStarted }
        } else if feed == FeedState::Ended || WARN_AFTER <= market.silent() {
            match (market.seen(), proxy.seen()) {
                (true, _) => MarketGone,
                (false, true) => NotRelayed,
                (false, false) => self.last.get(),
            }
        } else if !market.seen() {
            self.last.get()
        } else if feed == FeedState::Reconnecting {
            Reconnecting
        } else {
            Fine
        }
    }

    /// Call it about once per second, also while messages wait in the queue: they are old when
    /// the proxy is gone. What has not been there yet is no failure, nor is a stream that
    /// reconnects: a run without a proxy waits for it too.
    pub fn check(&self) -> anyhow::Result<()> {
        let market = &self.market;
        let situation = self.situation();
        let over = |signs: &rbot_lib::net::Signs| signs.seen() && 0 < self.timeout && self.timeout <= signs.silent();
        let rest = "Orders and positions at the exchange stay as they are";
        if over(&self.status.proxy) || (over(&self.status.market) && matches!(situation, ProxyEnded | ProxyGone)) {
            anyhow::bail!("start_proxy is gone: no sign of it for {} seconds. {rest}", self.timeout);
        }
        if over(&self.status.market) {
            anyhow::bail!("start_proxy runs, but has had no stream of {market} for {} seconds. {rest}", self.timeout);
        }

        let before = self.last.replace(situation);
        if before == situation {
            return Ok(());
        }
        let plan = match self.timeout {
            0 => "Waiting until it is back".to_string(),
            limit => format!("This run ends after {limit} seconds without it"),
        };
        match situation {
            Fine if matches!(before, NotStarted | NotRelayed) => println!("start_proxy relays {market} now"),
            Fine => println!("WARNING: start_proxy relays {market} again. Trades in between may be missing"),
            NotStarted => println!("WARNING: start_proxy is not running yet. Waiting for it"),
            ProxyEnded => println!("WARNING: start_proxy ended. {plan}"),
            ProxyGone => println!("WARNING: no sign of start_proxy. {plan}"),
            NotRelayed => println!("WARNING: start_proxy does not relay {market}. Waiting for it"),
            Reconnecting => println!("WARNING: start_proxy lost its connection for {market} and reconnects. Waiting for it"),
            MarketGone => println!("WARNING: start_proxy gets no more data of {market}. {plan}"),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn watch(timeout: u64) -> (Arc<ProxyStatus>, ProxyWatch) {
        let status = Arc::new(ProxyStatus::default());
        (status.clone(), ProxyWatch::new(status, "A".into(), timeout))
    }

    #[test]
    fn only_a_proxy_that_was_there_can_be_gone() {
        let (status, watch) = watch(10);
        let patient = ProxyWatch::new(status.clone(), "A".into(), 0);
        let silence = |seconds: u64| (0..seconds).for_each(|_| status.add_silent_second());
        silence(100);
        watch.check().expect("not started yet");
        assert_eq!(watch.last.get(), NotStarted);
        for running in [true, false, true] {
            status.sign_proxy(running);
            status.sign_market(FeedState::Connected);
            watch.check().unwrap();
            assert_eq!(watch.last.get(), if running { Fine } else { ProxyEnded });
            silence(9);
            watch.check().expect("it may come back");
        }
        assert_eq!(watch.last.get(), ProxyGone);
        silence(1);
        assert!(watch.check().unwrap_err().to_string().contains("start_proxy is gone"));
        patient.check().unwrap();
    }

    /// The proxy runs all the time.
    #[test]
    fn a_market_can_be_gone_while_its_proxy_runs() {
        let (status, watch) = watch(10);
        let second = |feed: Option<FeedState>| {
            status.add_silent_second();
            status.sign_proxy(true);
            if let Some(feed) = feed {
                status.sign_market(feed);
            }
            watch.check().map(|_| watch.last.get()).map_err(|e| e.to_string())
        };
        for _ in 0..100 {
            second(None).expect("never relayed yet");
        }
        assert_eq!(second(None), Ok(NotRelayed));
        assert_eq!(second(Some(FeedState::Connected)), Ok(Fine));
        for _ in 0..100 {
            assert_eq!(second(Some(FeedState::Reconnecting)), Ok(Reconnecting));
        }
        assert_eq!(second(Some(FeedState::Connected)), Ok(Fine));
        // Ended, or missing in a new proxy.
        for feed in [Some(FeedState::Ended), None] {
            let seconds = (1..).find_map(|i| second(feed).err().map(|error| (i, error))).unwrap();
            assert_eq!(seconds.0, 10);
            assert!(seconds.1.contains("no stream of A"), "{}", seconds.1);
            assert_eq!(watch.last.get(), MarketGone);
            assert_eq!(second(Some(FeedState::Connected)), Ok(Fine));
        }
    }
}
