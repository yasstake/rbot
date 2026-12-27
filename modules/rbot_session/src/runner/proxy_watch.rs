use std::{cell::Cell, sync::Arc};

use rbot_lib::net::ProxyStatus;

/// Seconds without a sign of the proxy before the first warning.
const WARN_AFTER: u64 = 3;

/// Warns when `start_proxy` is gone, and ends the run when it stays away. Without this a dead
/// proxy looks like a quiet market.
/// Prints its warnings, because nobody sees the log of rbot without `init_log`.
pub(super) struct ProxyWatch {
    status: Arc<ProxyStatus>,
    /// Seconds, 0: warn, but wait without a limit.
    timeout: u64,
    /// After a warning, whether the proxy was there before.
    warned: Cell<Option<bool>>,
}

impl ProxyWatch {
    pub fn new(status: Arc<ProxyStatus>, timeout: u64) -> Self {
        Self { status, timeout, warned: Cell::new(None) }
    }

    /// Call it about once per second, also while messages wait in the queue: they are old when
    /// the proxy is gone. A proxy that has not been started yet is no failure.
    pub fn check(&self) -> anyhow::Result<()> {
        let seen = self.status.seen();
        let silent = self.status.silent();
        if seen && 0 < self.timeout && self.timeout <= silent {
            anyhow::bail!("start_proxy is gone: no sign of it for {} seconds. \
                Orders and positions at the exchange stay as they are", self.timeout);
        }
        let ended = self.status.ended();
        if !ended && silent < WARN_AFTER {
            match self.warned.take() {
                Some(true) => println!("WARNING: start_proxy is running again. Trades in between may be missing"),
                Some(false) if seen => println!("start_proxy is running now"),
                _ => {}
            }
        } else if self.warned.get().is_none() {
            self.warned.set(Some(seen));
            let plan = match self.timeout {
                0 => "Waiting until it is back".to_string(),
                limit => format!("This run ends after {limit} seconds without it"),
            };
            match (ended, seen) {
                (true, _) => println!("WARNING: start_proxy ended. {plan}"),
                (false, true) => println!("WARNING: no sign of start_proxy. {plan}"),
                (false, false) => println!("WARNING: start_proxy is not running yet. Waiting for it"),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_proxy_that_was_there_can_be_gone() {
        let status = Arc::new(ProxyStatus::default());
        let watch = ProxyWatch::new(status.clone(), 10);
        let patient = ProxyWatch::new(status.clone(), 0);
        let silence = |seconds: u64| (0..seconds).for_each(|_| status.add_silent_second());
        silence(100);
        watch.check().expect("not started yet");
        for running in [true, false, true] {
            status.sign(running);
            watch.check().unwrap();
            silence(9);
            watch.check().expect("it may come back");
        }
        silence(1);
        assert!(watch.check().unwrap_err().to_string().contains("start_proxy is gone"));
        patient.check().unwrap();
    }
}
