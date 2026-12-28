use super::{
    journal::Journal,
    lifecycle::{Finished, Lifecycle},
    *,
};
use pyo3::exceptions::PyRuntimeError;
use serde_derive::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};

#[derive(Debug, Default)]
pub(super) struct Recovery {
    journal: Option<Journal>,
    pub(super) unverified: HashSet<String>,
    pub(super) failed: bool,
    pub(super) checked_at: Option<i64>,
    #[cfg(test)]
    pub(super) directory: Option<tempfile::TempDir>,
}

// Whitelist persisted fields. Never serialize the exchange, credentials, errors or raw responses.
#[derive(Serialize, Deserialize)]
struct Snapshot {
    lifecycle: Lifecycle,
    ids: HashMap<String, String>,
    open: Vec<Order>,
    position: Decimal,
    average: Decimal,
    profit: Decimal,
    net: Decimal,
    fees: BTreeMap<String, Decimal>,
    checked_at: Option<i64>,
}

impl Session {
    pub(super) fn start_recovery(&mut self) -> PyResult<()> {
        #[cfg(test)]
        let root = {
            let dir = tempfile::tempdir()?;
            let path = dir.path().to_owned();
            self.recovery.directory = Some(dir);
            path
        };
        #[cfg(not(test))]
        let root = std::env::var_os("RBOT_ORDER_DIR")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| {
                std::path::PathBuf::from(rbot_lib::db::project_dir()).join("orders")
            });
        self.open_recovery(&root)
    }

    pub(super) fn open_recovery(&mut self, root: &std::path::Path) -> PyResult<()> {
        if !root.is_absolute() {
            return Err(PyRuntimeError::new_err(
                "RBOT_ORDER_DIR must be an absolute path",
            ));
        }
        let account = match std::env::var("RBOT_ORDER_ACCOUNT") {
            Ok(alias) => alias,
            Err(std::env::VarError::NotPresent) => "default".to_owned(),
            Err(_) => return Err(PyRuntimeError::new_err("invalid order account alias")),
        };
        let config = &self.market_config;
        let scope = serde_json::to_string(&(
            &config.trade_category,
            &config.trade_symbol,
            &config.unified_symbol,
            &self.session_name,
        ))
        .map_err(|_| PyRuntimeError::new_err("invalid order scope"))?;
        let journal = Journal::open(
            root,
            &config.exchange_name,
            self.production,
            &account,
            scope,
        )?;
        if let Some(payload) = journal.load()? {
            let saved: Snapshot = serde_json::from_str(&payload).map_err(|_| {
                PyRuntimeError::new_err("unreadable order state; restore journal before trading")
            })?;
            self.lifecycle = saved.lifecycle;
            self.local_order_ids = saved.ids;
            self.psudo_position = saved.position;
            self.average_price = saved.average;
            self.profit = saved.profit;
            self.total_profit = saved.net;
            self.fees_by_currency = saved.fees;
            self.recovery.checked_at = saved.checked_at;
            for order in saved.open {
                self.sync_open(&order);
            }
            // An order missing from the open list is not necessarily closed.
            self.recovery
                .unverified
                .extend(self.local_order_ids.keys().cloned());
        }
        self.recovery.journal = Some(journal);
        Ok(())
    }

    pub(super) fn checkpoint(&mut self, event: &str, reference: &str) -> PyResult<()> {
        if self.execute_mode != ExecuteMode::Real {
            return Ok(());
        }
        if self.recovery.failed {
            return Err(PyRuntimeError::new_err("order journal unavailable"));
        }
        let mut open = self.buy_orders.get();
        open.extend(self.sell_orders.get());
        for order in &mut open {
            order.message.clear();
        }
        let active = !self.local_order_ids.is_empty()
            || !self.pending_ids().is_empty()
            || !self.cancel_ids().is_empty();
        let (lifecycle, finished) = self.lifecycle.split_finished();
        let state = Snapshot {
            lifecycle,
            ids: self.local_order_ids.clone(),
            open,
            position: self.psudo_position,
            average: self.average_price,
            profit: self.profit,
            net: self.total_profit,
            fees: self.fees_by_currency.clone(),
            checked_at: self.recovery.checked_at,
        };
        let result = (|| -> anyhow::Result<()> {
            let db = self
                .recovery
                .journal
                .as_ref()
                .ok_or_else(|| anyhow!("missing order journal"))?;
            let finished = finished
                .iter()
                .map(|(id, order)| Ok((id.clone(), serde_json::to_string(order)?)))
                .collect::<anyhow::Result<Vec<_>>>()?;
            let payload = serde_json::to_string(&state)?;
            db.save(&payload, &finished, active, event, reference)
        })();
        if result.is_err() {
            self.recovery.failed = true;
            log::error!("Order journal write failed; trading suspended");
            return Err(PyRuntimeError::new_err(
                "order journal write failed; trading suspended",
            ));
        }
        self.lifecycle = state.lifecycle;
        Ok(())
    }

    /// Brings a finished order back into `lifecycle`, so that a late or repeated notice is
    /// compared with it. The next `checkpoint` moves it out again. False if it cannot be read:
    /// the notice must not be booked then, because it may have been counted already.
    pub(super) fn recall_finished(&mut self, id: &str) -> bool {
        if self.execute_mode != ExecuteMode::Real || self.lifecycle.tracks(id) {
            return true;
        }
        let Some(journal) = self.recovery.journal.as_ref() else {
            return true;
        };
        let found = journal.finished(id).and_then(|saved| {
            Ok(saved
                .map(|order| serde_json::from_str::<Finished>(&order))
                .transpose()?)
        });
        match found {
            Ok(Some(order)) => self.lifecycle.restore(id, order),
            Ok(None) => {}
            Err(_) => {
                self.recovery.failed = true;
                log::error!("Order journal read failed; trading suspended");
                return false;
            }
        }
        true
    }

    pub(super) fn verify_startup(&mut self, py: Python<'_>) -> PyResult<()> {
        if self.has_unresolved() {
            // A transient lookup failure must leave the session available for read-only recovery.
            if self.reconcile_pending(py, None).is_err() {
                log::warn!("Order reconciliation incomplete; new orders blocked");
            }
        }
        self.checkpoint("startup", "")
    }

    pub(super) fn has_unresolved(&self) -> bool {
        self.recovery.failed
            || !self.recovery.unverified.is_empty()
            || !self.pending_ids().is_empty()
            || !self.cancel_ids().is_empty()
    }
}
