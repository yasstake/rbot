use std::cell::Cell;

/// Checks without a sign of the proxy before the first warning.
const WARN_AFTER: i64 = 3;

/// Notices that `start_proxy` ended, from its beats (one every second) and its last message.
/// Without them a dead proxy looks like a quiet market.
///
/// Prints its warnings, because nobody sees the log of rbot without `init_log`.
/// Counts checks, not time: after the computer slept, the clock may be far ahead although no
/// beat had a chance to arrive.
pub(super) struct ProxyWatch {
    /// In checks, about one per second. 0: warn, but wait without a limit.
    timeout: i64,
    silent: Cell<i64>,
    seen: Cell<bool>,
    warned: Cell<bool>,
}

impl ProxyWatch {
    pub fn new(timeout: i64) -> Self {
        Self { timeout, silent: Cell::new(0), seen: Cell::new(false), warned: Cell::new(false) }
    }

    /// Any message of a proxy. `running` is false in the last one.
    pub fn sign(&self, running: bool) {
        self.silent.set(0);
        if !running {
            println!("WARNING: start_proxy ended. {}", self.plan());
        } else if self.warned.get() {
            if self.seen.get() {
                println!("WARNING: start_proxy is running again. Trades in between may be missing");
            } else {
                println!("start_proxy is running now");
            }
        }
        self.seen.set(true);
        self.warned.set(!running);
    }

    /// Call it once per second while waiting. Fails when the proxy stays away for too long.
    /// A proxy that has not been started yet is no failure.
    pub fn check(&self) -> anyhow::Result<()> {
        let silent = self.silent.get() + 1;
        self.silent.set(silent);
        if self.seen.get() && 0 < self.timeout && self.timeout < silent {
            anyhow::bail!("start_proxy is gone: no sign of it for {} seconds. \
                Orders and positions at the exchange stay as they are", self.timeout);
        }
        if WARN_AFTER <= silent && !self.warned.replace(true) {
            if self.seen.get() {
                println!("WARNING: no sign of start_proxy. {}", self.plan());
            } else {
                println!("WARNING: start_proxy is not running yet. Waiting for it");
            }
        }
        Ok(())
    }

    fn plan(&self) -> String {
        match self.timeout {
            0 => "Waiting until it is back".into(),
            limit => format!("This run ends after {limit} seconds without it"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_proxy_that_was_there_can_be_gone() {
        let checks = |watch: &ProxyWatch, count: i64| (0..count).all(|_| watch.check().is_ok());
        let watch = ProxyWatch::new(10);
        assert!(checks(&watch, 100), "not started yet");
        for running in [true, false, true] {
            watch.sign(running);
            assert!(checks(&watch, 10), "it may come back");
        }
        assert!(watch.check().unwrap_err().to_string().contains("start_proxy is gone"));

        let patient = ProxyWatch::new(0);
        patient.sign(true);
        assert!(checks(&patient, 100));
    }
}
