//! A synchronized book belongs to exactly one public socket connection.
use anyhow::{anyhow, ensure, Context};
use rbot_lib::common::{BoardTransfer, DepthPolicy, DepthRange, MultiMarketMessage, OrderBook, Trade};
use std::{
    future::Future,
    sync::{Arc, RwLock},
};
use tokio_stream::{Stream, StreamExt};

const MAX_PENDING: usize = 4096;

/// What an update did to the book.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DepthChange {
    /// Older than the book.
    Ignored,
    /// The levels of the update were set.
    Delta,
    /// A full book took the place of the old one.
    Replaced,
}

pub struct LiveDepth {
    book: Arc<RwLock<OrderBook>>,
    policy: DepthPolicy,
    trades: Vec<Trade>,
    whole_id: u64,
    retained: Vec<BoardTransfer>,
    range: Option<DepthRange>,
    promised_levels: usize,
}

impl Drop for LiveDepth {
    fn drop(&mut self) {
        // Includes disconnects, stream errors, task cancellation, and failed bootstrap.
        self.book.read().unwrap().invalidate_depth();
    }
}

impl LiveDepth {
    pub fn new(book: Arc<RwLock<OrderBook>>, policy: DepthPolicy) -> Self {
        book.read().unwrap().invalidate_depth();
        Self {
            book,
            policy,
            trades: Vec::new(),
            whole_id: 0,
            retained: Vec::new(),
            range: None,
            promised_levels: usize::MAX,
        }
    }

    /// Limits `range` to the best levels of each full book, before later changes.
    pub fn promise(mut self, levels: usize) -> Self {
        self.promised_levels = levels;
        self
    }

    /// How far the last full book of the exchange reached.
    pub fn range(&self) -> Option<DepthRange> {
        self.range
    }

    pub(crate) fn production(&self) -> Option<bool> {
        self.book.read().unwrap().production()
    }

    pub(crate) fn take_trades(&mut self) -> Vec<Trade> {
        std::mem::take(&mut self.trades)
    }

    pub fn apply(&mut self, update: BoardTransfer) -> anyhow::Result<DepthChange> {
        let book = self.book.read().unwrap();
        if self.policy != DepthPolicy::BufferedSnapshot {
            let old = !update.snapshot
                && book.depth_update_id().is_some_and(|id| update.last_update_id <= id);
            book.apply_depth(self.policy, &update)?;
            return Ok(if update.snapshot {
                self.range = Some(DepthRange::of_best(&update, self.promised_levels));
                DepthChange::Replaced
            } else if old {
                DepthChange::Ignored
            } else {
                DepthChange::Delta
            });
        }
        let id = update.last_update_id;
        if id == 0 {
            book.invalidate_depth();
            anyhow::bail!("missing depth update ID");
        }
        if update.snapshot {
            if id <= self.whole_id {
                return Ok(DepthChange::Ignored);
            }
            self.retained.retain(|d| d.last_update_id > id);
            book.install_depth(self.policy, &update, &self.retained)?;
            self.whole_id = id;
            self.range = Some(DepthRange::of_best(&update, self.promised_levels));
            return Ok(DepthChange::Replaced);
        } else if id
            > self
                .retained
                .last()
                .map_or(self.whole_id, |d| d.last_update_id)
        {
            if self.retained.len() >= MAX_PENDING {
                book.invalidate_depth();
                anyhow::bail!("depth backlog limit exceeded");
            }
            if self.whole_id != 0 {
                book.apply_depth(self.policy, &update)?;
            }
            self.retained.push(update);
            return Ok(DepthChange::Delta);
        }
        Ok(DepthChange::Ignored)
    }

    fn collect(
        &mut self,
        incoming: Option<Result<MultiMarketMessage, String>>,
    ) -> anyhow::Result<Option<BoardTransfer>> {
        match incoming
            .context("socket ended during depth synchronization")?
            .map_err(anyhow::Error::msg)?
        {
            MultiMarketMessage::Orderbook(update) => {
                ensure!(update.last_update_id != 0, "missing depth update ID");
                Ok(Some(update))
            }
            MultiMarketMessage::Trade(mut trades) => {
                ensure!(
                    self.trades.len() + trades.len() <= MAX_PENDING,
                    "trade backlog during depth synchronization"
                );
                self.trades.append(&mut trades);
                Ok(None)
            }
            MultiMarketMessage::Control(c) if !c.status => {
                Err(anyhow!("depth subscription rejected"))
            }
            _ => Ok(None),
        }
    }

    /// The caller keeps the socket alive and resumes polling it after this returns.
    pub async fn initialize<F, Fut>(
        &mut self,
        stream: impl Stream<Item = Result<MultiMarketMessage, String>>,
        mut fetch: F,
    ) -> anyhow::Result<()>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = anyhow::Result<BoardTransfer>>,
    {
        tokio::pin!(stream);
        if self.policy == DepthPolicy::BufferedSnapshot {
            while self.whole_id == 0 {
                if let Some(update) = self.collect(stream.next().await)? {
                    self.apply(update)?;
                }
            }
            return Ok(());
        }
        let first = loop {
            if let Some(update) = self.collect(stream.next().await)? {
                break update;
            }
        };
        if self.policy == DepthPolicy::StreamSnapshot {
            self.range = Some(DepthRange::of_best(&first, self.promised_levels));
            return self
                .book
                .read()
                .unwrap()
                .install_depth(self.policy, &first, &[]);
        }
        let min_id = first.first_update_id;
        ensure!(
            min_id > 0 && min_id <= first.last_update_id,
            "invalid first depth range"
        );
        let mut pending = vec![first];
        // Keep consuming the same socket while REST is in flight, including retry delays.
        for attempt in 0..3 {
            let request = async {
                if attempt > 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(250 * attempt)).await;
                }
                fetch().await
            };
            tokio::pin!(request);
            let snapshot = loop {
                tokio::select! {
                    biased;
                    result = &mut request => break result?,
                    next = stream.next() => {
                        if let Some(update) = self.collect(next)? {
                            ensure!(pending.len() < MAX_PENDING, "depth backlog limit exceeded");
                            pending.push(update);
                        }
                    }
                }
            };
            ensure!(
                snapshot.snapshot && snapshot.last_update_id > 0,
                "invalid REST depth snapshot"
            );
            if snapshot.last_update_id >= min_id {
                self.range = Some(DepthRange::of_best(&snapshot, self.promised_levels));
                return self
                    .book
                    .read()
                    .unwrap()
                    .install_depth(self.policy, &snapshot, &pending);
            }
        }
        anyhow::bail!("depth snapshot older than first buffered update {min_id}")
    }
}
