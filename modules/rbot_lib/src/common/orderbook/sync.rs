use super::{BoardTransfer, OrderBook, OrderBookRaw};
use anyhow::{ensure, Result};
use rust_decimal::Decimal;

/// The adapter declares the sequence guarantees of its depth feed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DepthPolicy {
    /// Bootstrap with REST. Each delta covers an inclusive range [U,u].
    InclusiveRange,
    /// Replay newer deltas over periodic WebSocket snapshots. IDs may skip.
    BufferedSnapshot,
    /// The WebSocket supplies the initial snapshot and subsequent resets.
    StreamSnapshot,
}

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub(super) enum BookState {
    #[default]
    Standalone,
    Syncing,
    Live,
}

impl OrderBookRaw {
    pub(super) fn ensure_readable(&self) -> Result<()> {
        ensure!(
            self.state != BookState::Syncing,
            "order book is not synchronized"
        );
        Ok(())
    }

    fn invalidate(&mut self) {
        self.clear();
        self.last_update_time = 0;
        self.first_update_id = 0;
        self.last_update_id = 0;
        self.state = BookState::Syncing;
    }

    fn apply_checked(&mut self, policy: DepthPolicy, update: &BoardTransfer) -> Result<()> {
        let end = update.last_update_id;
        ensure!(end > 0, "missing depth update ID");
        if !update.snapshot {
            ensure!(self.state == BookState::Live, "delta before snapshot");
            if end <= self.last_update_id {
                return Ok(());
            }
            if policy == DepthPolicy::InclusiveRange {
                let start = update.first_update_id;
                ensure!(start > 0 && start <= end, "invalid depth range");
                ensure!(
                    start <= self.last_update_id.saturating_add(1),
                    "depth gap after {}: received [{start},{end}]",
                    self.last_update_id
                );
            }
        }
        ensure!(
            update
                .bids
                .iter()
                .chain(&update.asks)
                .all(|item| item.price > Decimal::ZERO && item.size >= Decimal::ZERO),
            "invalid depth level"
        );
        self.update(update);
        let bid = self.bids.board.keys().max();
        let ask = self.asks.board.keys().min();
        ensure!(
            matches!((bid,ask), (Some(b),Some(a)) if b < a),
            "empty, locked or crossed depth"
        );
        self.state = BookState::Live;
        Ok(())
    }
}

impl OrderBook {
    pub fn depth_update_id(&self) -> Option<u64> {
        let book = self.board.lock().unwrap();
        (book.state == BookState::Live).then_some(book.last_update_id)
    }

    pub fn depth_ready(&self) -> bool {
        self.board.lock().unwrap().state == BookState::Live
    }

    pub fn depth_managed(&self) -> bool {
        self.board.lock().unwrap().state != BookState::Standalone
    }

    pub fn invalidate_depth(&self) {
        self.board.lock().unwrap().invalidate();
    }

    /// Hold the inner lock over the entire replay so global registry readers
    /// cannot observe an intermediate snapshot or a partially applied delta.
    pub fn install_depth(
        &self,
        policy: DepthPolicy,
        snapshot: &BoardTransfer,
        pending: &[BoardTransfer],
    ) -> Result<()> {
        let mut book = self.board.lock().unwrap();
        book.invalidate();
        let result = (|| {
            ensure!(snapshot.snapshot, "expected full depth snapshot");
            book.apply_checked(policy, snapshot)?;
            for update in pending {
                book.apply_checked(policy, update)?;
            }
            Ok(())
        })();
        if result.is_err() {
            book.invalidate();
        }
        result
    }

    pub fn apply_depth(&self, policy: DepthPolicy, update: &BoardTransfer) -> Result<()> {
        let mut book = self.board.lock().unwrap();
        let result = book.apply_checked(policy, update);
        if result.is_err() {
            book.invalidate();
        }
        result
    }
}
