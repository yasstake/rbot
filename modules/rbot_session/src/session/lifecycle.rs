// Real orders only. One tracker per Session (exchange and CCXT market).
use super::*;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use serde_derive::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

#[derive(Debug, PartialEq, Clone, Serialize, Deserialize)]
struct Intent {
    side: OrderSide,
    price: Option<Decimal>,
    size: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Pending {
    intent: Intent,
    wire_id: bool,
    exchange_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Progress {
    status: OrderStatus,
    filled: Decimal,
    value: Decimal,
    fees: std::collections::BTreeMap<String, Decimal>,
    side: OrderSide,
    // Whether the psudo account locked funds for this order when it was first seen as New.
    // Later fills and cancels release a lock only if one was taken, whatever fee side
    // (maker/taker) the exchange reports for them.
    #[serde(default)]
    locked: bool,
}

#[derive(Default, Debug, Clone, Serialize, Deserialize)]
pub(super) struct Lifecycle {
    submissions: HashMap<String, Pending>,
    cancellations: HashSet<String>,
    // Final REST replies bar retries while we wait for accounting via stream.
    closed: HashSet<String>,
    // Open orders, and finished ones until the next checkpoint moves them to the journal's
    // `finished` table. Call `recall_finished` before asking whether an order is known.
    events: HashMap<String, Progress>,
    seen_fees: HashSet<(String, String)>,
    // Finished orders read back only for a comparison. Their rows are still right, so the next
    // checkpoint drops them without writing, unless a late fee changed them.
    #[serde(skip)]
    recalled: HashSet<String>,
}

/// What is needed to recognize a repeated notice of a finished order.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct Finished {
    progress: Progress,
    fee_trades: Vec<String>,
}

impl Lifecycle {
    pub(super) fn tracks(&self, id: &str) -> bool {
        self.events.contains_key(id)
    }

    /// The state without its finished orders, and those of them that have to be saved.
    pub(super) fn split_finished(&self) -> (Self, HashMap<String, Finished>) {
        let mut open = self.clone();
        let (done, events): (HashMap<_, _>, _) = std::mem::take(&mut open.events)
            .into_iter()
            .partition(|(_, p)| terminal(p.status));
        open.events = events;
        let mut finished: HashMap<_, _> = done
            .into_iter()
            .map(|(id, progress)| {
                let fee_trades = vec![];
                let order = Finished {
                    progress,
                    fee_trades,
                };
                (id, order)
            })
            .collect();
        if !finished.is_empty() {
            open.seen_fees
                .retain(|(id, trade)| match finished.get_mut(id) {
                    Some(order) => {
                        order.fee_trades.push(trade.clone());
                        false
                    }
                    None => true,
                });
        }
        finished.retain(|id, _| !self.recalled.contains(id));
        open.recalled.clear();
        (open, finished)
    }

    pub(super) fn restore(&mut self, id: &str, order: Finished) {
        self.events.insert(id.to_owned(), order.progress);
        self.seen_fees
            .extend(order.fee_trades.into_iter().map(|t| (id.to_owned(), t)));
        self.recalled.insert(id.to_owned());
    }
}

fn terminal(status: OrderStatus) -> bool {
    matches!(
        status,
        OrderStatus::Filled | OrderStatus::Canceled | OrderStatus::Rejected
    )
}

impl Session {
    // Bitbank sends spot_trade separately from spot_order, including after a cancel.
    pub(super) fn apply_trade_fee(&mut self, fee: &rbot_lib::common::TradeFee) {
        if self.execute_mode != ExecuteMode::Real
            || !self
                .market_config
                .exchange_name
                .eq_ignore_ascii_case("bitbank")
            || self.market_config.trade_category != "spot"
            || self.market_config.trade_symbol != fee.symbol
            || !self.recall_finished(&fee.order_id)
            || !(self.local_order_ids.contains_key(&fee.order_id)
                || self.lifecycle.events.contains_key(&fee.order_id))
            || !self
                .lifecycle
                .seen_fees
                .insert((fee.order_id.clone(), fee.trade_id.clone()))
        {
            return;
        }
        self.lifecycle.recalled.remove(&fee.order_id);
        self.begin_real_event();
        self.record_fee(&self.market_config.home_currency.clone(), fee.quote);
        self.record_fee(&self.market_config.foreign_currency.clone(), fee.base);
        self.total_profit -= fee.quote + fee.base * fee.price;
        self.value_real_event();
        let _ = self.checkpoint("trade_fee", &fee.order_id);
    }

    pub(super) fn submit_real(
        &mut self,
        side: String,
        price: Option<Decimal>,
        size: Decimal,
    ) -> PyResult<Vec<Order>> {
        let intent = Intent {
            side: OrderSide::from(&side),
            price,
            size,
        };
        if intent.side == OrderSide::Unknown {
            return Err(PyValueError::new_err("unknown order side"));
        }
        Python::attach(|py| {
            self.check_real_order_permission(py)?;
            let market = self
                .live_market
                .as_ref()
                .ok_or_else(|| PyRuntimeError::new_err("missing live market"))?;
            Self::require_streams(self.exchange.bind(py), market.bind(py))?;
            self.market_config
                .check_live_order(intent.side, price, size, self.production)
                .map_err(|e| rbot_lib::common::OrderValidationError::new_err(e.to_string()))?;
            if let Some((id, _)) = self
                .lifecycle
                .submissions
                .iter()
                .find(|(_, p)| p.intent == intent)
            {
                return Err(PyRuntimeError::new_err(format!(
                    "order outcome pending: {id}; duplicate blocked"
                )));
            }
            if self.has_unresolved() {
                return Err(PyRuntimeError::new_err(
                    "unresolved order or journal failure; new orders blocked",
                ));
            }
            let id = self.new_order_id();
            let client = self.wire_client_id(py, &id)?;
            let config = self.market_config.clone();
            self.lifecycle.submissions.insert(
                id.clone(),
                Pending {
                    intent,
                    wire_id: client.is_some(),
                    exchange_id: None,
                },
            );
            let record = serde_json::json!({
                "local_id": id, "side": OrderSide::from(&side), "price": price, "size": size,
                "wire_id": client.is_some()
            });
            self.recovery.checked_at = None;
            self.checkpoint("submit", &record.to_string())?;
            let result = match price {
                Some(p) => {
                    self.exchange
                        .call_method1(py, "limit_order", (config, side, p, size, client))
                }
                None => {
                    self.exchange
                        .call_method1(py, "market_order", (config, side, size, client))
                }
            }
            .and_then(|r| r.extract::<Vec<Order>>(py))
            .and_then(|mut orders| {
                for o in &mut orders {
                    self.market_config.normalize_order_symbol(o);
                }
                if orders.is_empty()
                    || orders.iter().any(|o| {
                        !self.same_market(o)
                            || o.order_id.is_empty()
                            || o.order_id != orders[0].order_id
                            || (client.is_some() && o.client_order_id != id)
                            || !matches!(
                                o.status,
                                OrderStatus::New
                                    | OrderStatus::PendingNew
                                    | OrderStatus::PartiallyFilled
                                    | OrderStatus::Filled
                                    | OrderStatus::Rejected
                                    | OrderStatus::Canceled
                            )
                    })
                {
                    return Err(PyRuntimeError::new_err(
                        "missing or mismatched order acknowledgement",
                    ));
                }
                Ok(orders)
            });
            let mut orders = match result {
                Ok(orders) => orders,
                Err(error) => {
                    if error.is_instance_of::<rbot_lib::common::OrderValidationError>(py) {
                        self.lifecycle.submissions.remove(&id);
                        self.checkpoint("validation_rejected", &id)?;
                        return Err(error);
                    }
                    // A read is safe after a lost response. Never retry the POST.
                    if client.is_some() {
                        if let Ok(found) = self.reconcile_pending(py, Some((&id, true))) {
                            if !found.is_empty() {
                                return Ok(found);
                            }
                        }
                    }
                    return Err(error);
                }
            };
            self.remember_local_ids(&mut orders, &id);
            let last = orders.last().unwrap();
            if last.status == OrderStatus::PendingNew {
                self.lifecycle.submissions.get_mut(&id).unwrap().exchange_id =
                    Some(last.order_id.clone());
            } else {
                self.lifecycle.submissions.remove(&id);
                if terminal(last.status) {
                    self.lifecycle.closed.insert(last.order_id.clone());
                }
                self.sync_open(last);
            }
            let ack = serde_json::json!({
                "local_id": id, "exchange_id": last.order_id, "status": last.status
            });
            self.checkpoint("acknowledged", &ack.to_string())?;
            Ok(orders)
        })
    }

    fn same_market(&self, order: &Order) -> bool {
        order.symbol == self.market_config.unified_symbol
            && order.category == self.market_config.trade_category
    }

    pub(super) fn sync_open(&mut self, order: &Order) {
        // `Simulation` holds unfilled market orders itself. They have no price to rest at.
        if self.delays_fills() && order.order_type == OrderType::Market {
            return;
        }
        if terminal(order.status) {
            self.buy_orders.remove(&order.order_id);
            self.sell_orders.remove(&order.order_id);
        } else if matches!(
            order.status,
            OrderStatus::New | OrderStatus::PartiallyFilled
        ) {
            match order.order_side {
                OrderSide::Buy => self.buy_orders.update_or_insert(order),
                OrderSide::Sell => self.sell_orders.update_or_insert(order),
                _ => {}
            }
        }
    }

    /// Whether an event of this exchange order id was already accepted.
    pub(super) fn seen_order(&mut self, id: &str) -> bool {
        self.recall_finished(id) && self.lifecycle.tracks(id)
    }

    pub(super) fn pending_ids(&self) -> Vec<String> {
        let mut ids: Vec<_> = self.lifecycle.submissions.keys().cloned().collect();
        ids.sort();
        ids
    }

    pub(super) fn cancel_in_flight(&self, id: &str) -> bool {
        self.lifecycle.cancellations.contains(id)
    }

    pub(super) fn cancel_ids(&self) -> Vec<String> {
        let mut ids: Vec<_> = self.lifecycle.cancellations.iter().cloned().collect();
        ids.sort();
        ids
    }

    // An absent order could be filled, canceled, not yet visible, or on a later page.
    pub(super) fn reconcile_pending(
        &mut self,
        py: Python<'_>,
        only: Option<(&str, bool)>,
    ) -> PyResult<Vec<Order>> {
        if self.execute_mode != ExecuteMode::Real {
            return Err(PyRuntimeError::new_err(
                "order reconciliation requires Real mode",
            ));
        }
        let mut found = vec![];
        if !self.has_unresolved() {
            return Ok(found);
        }
        let orders = if self.exchange.bind(py).hasattr("get_order_status")? {
            let mut snapshots = vec![];
            let mut queries = self
                .lifecycle
                .submissions
                .iter()
                .filter(|(id, _)| only.is_none_or(|(key, submit)| submit && key == *id))
                .filter_map(|(id, p)| match &p.exchange_id {
                    Some(native) => Some((native, false)),
                    None if p.wire_id => Some((id, true)),
                    _ => None,
                })
                .collect::<Vec<_>>();
            queries.extend(
                self.lifecycle
                    .cancellations
                    .iter()
                    .filter(|id| only.is_none_or(|(key, submit)| !submit && key == *id))
                    .map(|id| (id, false)),
            );
            if only.is_none() {
                queries.extend(self.recovery.unverified.iter().map(|id| (id, false)));
            }
            queries.sort_unstable();
            queries.dedup();
            for (key, by_client) in queries {
                let result = self
                    .exchange
                    .call_method1(
                        py,
                        "get_order_status",
                        (self.market_config.clone(), key.as_str(), by_client),
                    )?
                    .extract::<Option<Order>>(py)?;
                if let Some(order) = result {
                    let actual = if by_client {
                        &order.client_order_id
                    } else {
                        &order.order_id
                    };
                    if actual == key {
                        snapshots.push(order);
                    }
                }
            }
            snapshots
        } else {
            self.exchange
                .call_method1(py, "get_open_orders", (self.market_config.clone(),))?
                .extract::<Vec<Order>>(py)?
        };
        for mut o in orders {
            self.market_config.normalize_order_symbol(&mut o);
            if !self.same_market(&o) || o.order_id.is_empty() {
                continue;
            }
            if o.client_order_id.is_empty() {
                if let Some(local) = self.local_order_ids.get(&o.order_id) {
                    o.client_order_id = local.clone();
                }
            }
            let id = &o.client_order_id;
            if only.is_some_and(|(key, submit)| if submit { key != id } else { key != o.order_id })
            {
                continue;
            }
            let submit = self.lifecycle.submissions.get(id).is_some_and(|p| {
                p.exchange_id
                    .as_ref()
                    .map_or(p.wire_id, |v| v == &o.order_id)
            });
            let cancel = self.lifecycle.cancellations.contains(&o.order_id);
            if (submit || cancel || self.recovery.unverified.contains(&o.order_id))
                && self.apply_order_event(&mut o, true)
            {
                found.push(o);
            }
        }
        if only.is_none() {
            self.recovery.checked_at = Some(NOW());
        }
        self.checkpoint("reconcile", "")?;
        Ok(found)
    }

    pub(super) fn request_real_cancel(&mut self, py: Python<'_>, id: &str) -> PyResult<Py<PyAny>> {
        self.check_real_order_permission(py)?;
        if !self.recall_finished(id) {
            return Err(PyRuntimeError::new_err("order journal unavailable"));
        }
        if self
            .lifecycle
            .events
            .get(id)
            .is_some_and(|p| terminal(p.status))
            || self.lifecycle.closed.contains(id)
            || !self.lifecycle.cancellations.insert(id.to_owned())
        {
            return Err(PyRuntimeError::new_err(
                "cancel pending or order already closed",
            ));
        }
        self.recovery.checked_at = None;
        self.checkpoint("cancel", id)?;
        let reply =
            match self
                .exchange
                .call_method1(py, "cancel_order", (self.market_config.clone(), id))
            {
                Ok(reply) => reply,
                Err(err) => {
                    if err.is_instance_of::<PyValueError>(py) {
                        self.lifecycle.cancellations.remove(id);
                        self.checkpoint("cancel_rejected", id)?;
                    } else {
                        if let Ok(orders) = self.reconcile_pending(py, Some((id, false))) {
                            if let Some(confirmed) = orders.into_iter().find(|o| terminal(o.status))
                            {
                                return Ok(Py::new(py, confirmed)?.into_any());
                            }
                        }
                    }
                    return Err(err);
                }
            };
        let mut order = reply.extract::<Order>(py)?;
        self.market_config.normalize_order_symbol(&mut order);
        if order.order_id != id || !self.same_market(&order) {
            return Err(PyRuntimeError::new_err("mismatched cancel acknowledgement"));
        }
        if terminal(order.status) {
            self.sync_open(&order);
            self.lifecycle.cancellations.remove(id);
            self.lifecycle.closed.insert(id.to_owned());
            self.lifecycle
                .submissions
                .retain(|_, p| p.exchange_id.as_deref() != Some(id));
        }
        self.checkpoint("cancel_ack", id)?;
        Ok(reply)
    }

    // Only accepted updates reach position accounting, logging and agent callbacks.
    pub(super) fn accept_real_event(&mut self, order: &mut Order, snapshot: bool) -> bool {
        use OrderStatus::*;
        if !self.same_market(order)
            || order.order_id.is_empty()
            || order.order_side == OrderSide::Unknown
            || !matches!(
                order.status,
                New | PartiallyFilled | Filled | Canceled | Rejected
            )
        {
            return false;
        }
        let id = &order.order_id;
        if !self.recall_finished(id) {
            return false;
        }
        if let Some(p) = self.lifecycle.submissions.get(&order.client_order_id) {
            if (!p.wire_id && p.exchange_id.is_none())
                || p.exchange_id.as_ref().is_some_and(|v| v != id)
                || p.intent.side != order.order_side
            {
                return false;
            }
        }
        if self
            .local_order_ids
            .get(id)
            .is_some_and(|local| *local != order.client_order_id)
        {
            return false;
        }
        if self.lifecycle.closed.contains(id) && !terminal(order.status) {
            return false;
        }
        let prev = self.lifecycle.events.get(id);
        // A resting order takes its lock when first seen open (New, or PartiallyFilled with
        // the rest still on the book); every later event of the order follows that decision.
        // An order first seen already closed never locked.
        let locked = prev.map_or(
            matches!(order.status, New | PartiallyFilled) && order.locks_funds,
            |p| p.locked,
        );
        order.locks_funds = locked;
        // REST lookups and Bybit/Bitbank streams carry cumulative quantities.
        // Binance executionReport carries the last fill plus total remaining.
        // Adapter constructors and CCXT catalog lookups use different casing.
        let exchange = &self.market_config.exchange_name;
        let bybit = exchange.eq_ignore_ascii_case("bybit");
        let cumulative = snapshot || bybit || exchange.eq_ignore_ascii_case("bitbank");
        let filled = if cumulative {
            order.execute_size
        } else {
            order.order_size - order.remain_size
        };
        let value = if cumulative {
            filled * order.execute_price
        } else {
            prev.map_or(Decimal::ZERO, |p| p.value) + order.execute_size * order.execute_price
        };
        // Normalize legacy Bybit fees before differencing, including when a
        // later response changes from the legacy scalar to cumFeeDetail.
        if bybit && order.fee_detail.is_empty() && !order.commission.is_zero() {
            if order.commission_asset.is_empty() {
                order.commission_asset = if self.market_config.trade_category == "spot"
                    && order.order_side == OrderSide::Buy
                {
                    self.market_config.foreign_currency.clone()
                } else {
                    self.market_config.home_currency.clone()
                };
            }
            order
                .fee_detail
                .insert(order.commission_asset.clone(), order.commission);
        }
        let mut fees = order.fee_detail.clone();
        if let Some(p) = prev {
            if snapshot
                && p.side == order.order_side
                && p.status == order.status
                && p.filled == filled
            {
                self.recovery.unverified.remove(id);
            }
            if terminal(p.status)
                || p.side != order.order_side
                || (order.status == New && p.status != New)
                || (p.status == order.status && filled <= p.filled)
                || (!terminal(order.status) && filled < p.filled)
            {
                return false;
            }
            if order.status == Canceled && filled <= p.filled {
                order.execute_size = Decimal::ZERO;
                order.quote_vol = Decimal::ZERO;
                order.commission = Decimal::ZERO;
                order.fee_detail.clear();
            } else if cumulative && matches!(order.status, Filled | PartiallyFilled | Canceled) {
                let delta = filled - p.filled;
                if delta <= Decimal::ZERO {
                    return false;
                }
                order.execute_size = delta;
                order.quote_vol = value - p.value;
                order.execute_price = order.quote_vol / delta;
                if fees.is_empty() {
                    fees.clone_from(&p.fees);
                } else {
                    for (asset, amount) in &p.fees {
                        if let Some(current) = order.fee_detail.get_mut(asset) {
                            *current -= amount;
                        } else {
                            fees.insert(asset.clone(), *amount);
                        }
                    }
                    order.commission = if order.fee_detail.len() == 1 {
                        *order.fee_detail.values().next().unwrap()
                    } else {
                        Decimal::ZERO
                    };
                }
            }
        }
        self.lifecycle.recalled.remove(id);
        self.lifecycle.events.insert(
            id.clone(),
            Progress {
                status: order.status,
                filled,
                value,
                fees,
                side: order.order_side,
                locked,
            },
        );
        self.lifecycle.submissions.remove(&order.client_order_id);
        self.recovery.unverified.remove(id);
        if !terminal(order.status) {
            self.local_order_ids
                .insert(id.clone(), order.client_order_id.clone());
        }
        if terminal(order.status) {
            self.lifecycle.cancellations.remove(id);
            self.lifecycle.closed.remove(id);
            self.local_order_ids.remove(id);
        }
        true
    }
}

impl Session {
    pub(super) fn recovery_report(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let report = pyo3::types::PyDict::new(py);
        let mut pending = Vec::new();
        for (key, p) in &self.lifecycle.submissions {
            let reason = match (&p.exchange_id, p.wire_id) {
                (Some(_), _) => "pending_new",
                (None, true) => "submission_unknown",
                (None, false) => "missing_exchange_id",
            };
            pending.push((key, reason));
        }
        for id in &self.lifecycle.cancellations {
            pending.push((id, "pending_cancel"));
        }
        for id in &self.recovery.unverified {
            pending.push((id, "unverified_order"));
        }
        pending.sort_unstable();
        report.set_item("pending", pending)?;
        report.set_item("blocked", self.has_unresolved())?;
        report.set_item("journal_failed", self.recovery.failed)?;
        report.set_item("last_checked_us", self.recovery.checked_at)?;
        Ok(report.into_any().unbind())
    }

    pub(super) fn resolve_manually(
        &mut self,
        py: Python<'_>,
        id: &str,
        action: &str,
        evidence: &str,
        native: Option<&str>,
    ) -> PyResult<()> {
        if self.execute_mode != ExecuteMode::Real || self.recovery.failed {
            return Err(PyRuntimeError::new_err(
                "manual resolution requires a healthy Real journal",
            ));
        }
        // Accept a case reference only. No account details, credentials or response text.
        if !evidence
            .strip_prefix("case-")
            .is_some_and(|n| (1..=18).contains(&n.len()) && n.bytes().all(|b| b.is_ascii_digit()))
        {
            return Err(PyValueError::new_err(
                "evidence must be a case number, e.g. case-123",
            ));
        }
        let record =
            serde_json::json!({"id":id,"action":action,"evidence":evidence,"exchange_id":native});
        match (action, native) {
            ("not_accepted", None)
                if self
                    .lifecycle
                    .submissions
                    .get(id)
                    .is_some_and(|p| p.exchange_id.is_none()) =>
            {
                self.lifecycle.submissions.remove(id);
            }
            ("cancel_failed", None) if self.lifecycle.cancellations.contains(id) => {
                self.lifecycle.cancellations.remove(id);
                self.recovery.unverified.insert(id.to_owned());
            }
            ("closed_no_new_fills", None)
                if self.recovery.unverified.contains(id)
                    || self.lifecycle.cancellations.contains(id) =>
            {
                self.lifecycle.cancellations.remove(id);
                self.lifecycle
                    .submissions
                    .retain(|_, p| p.exchange_id.as_deref() != Some(id));
                self.recovery.unverified.remove(id);
                self.local_order_ids.remove(id);
                self.buy_orders.remove(id);
                self.sell_orders.remove(id);
                self.lifecycle.closed.insert(id.to_owned());
            }
            ("link", Some(key)) => {
                if !self.recall_finished(key) {
                    return Err(PyRuntimeError::new_err("order journal unavailable"));
                }
                let p = self
                    .lifecycle
                    .submissions
                    .get(id)
                    .filter(|p| !p.wire_id && p.exchange_id.is_none())
                    .ok_or_else(|| PyValueError::new_err("no submission missing its native ID"))?;
                if key.is_empty()
                    || self.local_order_ids.contains_key(key)
                    || self.lifecycle.events.contains_key(key)
                    || self.lifecycle.closed.contains(key)
                {
                    return Err(PyValueError::new_err(
                        "invalid or already tracked exchange ID",
                    ));
                }
                let mut order = self
                    .exchange
                    .call_method1(
                        py,
                        "get_order_status",
                        (self.market_config.clone(), key, false),
                    )?
                    .extract::<Option<Order>>(py)?
                    .ok_or_else(|| PyValueError::new_err("exchange order not found"))?;
                self.market_config.normalize_order_symbol(&mut order);
                if !self.same_market(&order)
                    || order.order_id != key
                    || !order.client_order_id.is_empty()
                    || order.order_side != p.intent.side
                    || order.order_size != p.intent.size
                    || match p.intent.price {
                        Some(price) => {
                            order.order_type != OrderType::Limit || order.order_price != price
                        }
                        None => order.order_type != OrderType::Market,
                    }
                {
                    return Err(PyValueError::new_err(
                        "order does not match the recorded intent",
                    ));
                }
                self.lifecycle.submissions.get_mut(id).unwrap().exchange_id = Some(key.to_owned());
                self.local_order_ids.insert(key.to_owned(), id.to_owned());
                self.checkpoint("manual", &record.to_string())?;
                self.apply_order_event(&mut order, true);
                return self.checkpoint("linked", key);
            }
            _ => {
                return Err(PyValueError::new_err(
                    "invalid resolution for pending order",
                ))
            }
        }
        self.checkpoint("manual", &record.to_string())
    }
}
