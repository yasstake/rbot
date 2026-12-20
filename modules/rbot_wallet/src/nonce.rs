// Copyright(c) 2026. yasstake. All rights reserved.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Strictly increasing nonces for one signer.
///
/// Hyperliquid keeps the 100 highest nonces per signer and rejects reuse,
/// so each nonce is the current Unix time in milliseconds, bumped by one
/// when two requests land in the same millisecond. Use one counter (and one
/// API wallet) per process: two processes sharing a key can collide.
#[derive(Debug, Default)]
pub struct NonceCounter {
    last: AtomicU64,
}

impl NonceCounter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn next(&self) -> anyhow::Result<u64> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or_default();
        self.next_at(now)
    }

    /// Returns `max(now_ms, last + 1)` and records it. Fails instead of
    /// repeating a nonce once `u64::MAX` has been handed out.
    pub fn next_at(&self, now_ms: u64) -> anyhow::Result<u64> {
        let mut current = self.last.load(Ordering::Relaxed);
        loop {
            let next = current
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("nonce counter exhausted"))?;
            let candidate = now_ms.max(next);
            match self.last.compare_exchange_weak(
                current,
                candidate,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(candidate),
                Err(actual) => current = actual,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::sync::Arc;

    #[test]
    fn follows_clock_and_never_repeats() {
        let c = NonceCounter::new();
        assert_eq!(c.next_at(1_000).unwrap(), 1_000);
        assert_eq!(c.next_at(1_000).unwrap(), 1_001);
        assert_eq!(c.next_at(999).unwrap(), 1_002, "clock going back must not reuse");
        assert_eq!(c.next_at(5_000).unwrap(), 5_000);
    }

    #[test]
    fn fails_instead_of_repeating_at_max() {
        let c = NonceCounter::new();
        assert_eq!(c.next_at(u64::MAX).unwrap(), u64::MAX);
        assert!(c.next_at(42).is_err());
        assert!(c.next_at(u64::MAX).is_err());
    }

    #[test]
    fn unique_across_threads() {
        let c = Arc::new(NonceCounter::new());
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let c = c.clone();
                std::thread::spawn(move || (0..1_000).map(|_| c.next_at(42).unwrap()).collect::<Vec<_>>())
            })
            .collect();
        let all: Vec<u64> = handles.into_iter().flat_map(|h| h.join().unwrap()).collect();
        let unique: HashSet<_> = all.iter().copied().collect();
        assert_eq!(unique.len(), all.len());
    }

    #[test]
    fn real_clock_is_milliseconds() {
        let n = NonceCounter::new().next().unwrap();
        // 2023-11-14 .. 2100-01-01 in milliseconds.
        assert!((1_700_000_000_000..4_102_444_800_000).contains(&n));
    }
}
