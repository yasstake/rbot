// Copyright(c) 2026. yasstake. All rights reserved.

//! Orders and account data: request building and response parsing, kept
//! free of I/O so they can be tested against recorded responses.
//!
//! Response shapes follow the Hyperliquid API docs (exchange endpoint, info
//! endpoint, WebSocket subscriptions).
use std::collections::HashMap;
use std::sync::Mutex;

use anyhow::Context as _;
use once_cell::sync::Lazy;
use rbot_lib::common::{AccountCoins, Coin, Order, OrderSide, OrderStatus, OrderType, MicroSec};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;

/// Market orders are IOC limits this far through the best price (SDK default).
pub const MARKET_SLIPPAGE: Decimal = Decimal::from_parts(5, 0, 0, false, 2);

// ---------------------------------------------------------------------------
// cloid <-> rbot client order id

/// Hyperliquid only takes 128-bit hex cloids, so rbot ids are hashed
/// (`rbot_wallet::hyperliquid::cloid_for`). This table maps them back for
/// replies and the user stream. It lives for the process: after a restart,
/// orders placed earlier report the raw cloid.
static CLOIDS: Lazy<Mutex<HashMap<String, String>>> = Lazy::new(Default::default);

pub fn register_client_id(client_order_id: &str) -> String {
    let cloid = rbot_wallet::hyperliquid::cloid_for(client_order_id);
    // Also when the id already is a cloid: only ids seen here come back.
    CLOIDS.lock().unwrap().insert(cloid.clone(), client_order_id.to_string());
    cloid
}

pub fn client_id_for(cloid: Option<&str>) -> String {
    match cloid {
        None => String::new(),
        // Unknown after a restart: left empty so the session fills in the id
        // it saved for this exchange order id.
        Some(c) => CLOIDS.lock().unwrap().get(c).cloned().unwrap_or_default(),
    }
}

// ---------------------------------------------------------------------------
// markets

/// Category of a Hyperliquid coin name: spot pairs are `@<index>` or `BASE/QUOTE`.
pub fn category_of(coin: &str) -> &'static str {
    if coin.starts_with('@') || coin.contains('/') {
        "spot"
    } else {
        "linear"
    }
}

#[derive(Debug, Deserialize)]
struct PerpMeta {
    universe: Vec<PerpAsset>,
}

#[derive(Debug, Deserialize)]
struct PerpAsset {
    name: String,
}

#[derive(Debug, Deserialize)]
struct SpotMeta {
    universe: Vec<SpotPair>,
}

#[derive(Debug, Deserialize)]
struct SpotPair {
    name: String,
    index: u32,
}

/// Asset ids from `meta` (perps: position in the universe) and `spotMeta`
/// (spot: 10000 + pair index), keyed by coin name.
pub fn asset_ids(meta: Value, spot_meta: Value) -> anyhow::Result<HashMap<String, u32>> {
    let meta: PerpMeta = serde_json::from_value(meta).context("meta response")?;
    let spot: SpotMeta = serde_json::from_value(spot_meta).context("spotMeta response")?;
    let mut ids = HashMap::new();
    for (i, asset) in meta.universe.into_iter().enumerate() {
        ids.insert(asset.name, i as u32);
    }
    for pair in spot.universe {
        ids.insert(format!("@{}", pair.index), 10_000 + pair.index);
        ids.insert(pair.name, 10_000 + pair.index);
    }
    Ok(ids)
}

/// IOC price for a market order: best price moved by `MARKET_SLIPPAGE`.
pub fn market_order_price(side: OrderSide, best: Decimal) -> anyhow::Result<Decimal> {
    anyhow::ensure!(best > Decimal::ZERO, "no price to place a market order");
    Ok(match side {
        OrderSide::Buy => best * (Decimal::ONE + MARKET_SLIPPAGE),
        OrderSide::Sell => best * (Decimal::ONE - MARKET_SLIPPAGE),
        OrderSide::Unknown => anyhow::bail!("unknown order side"),
    })
}

// ---------------------------------------------------------------------------
// orders

fn ms(t: i64) -> MicroSec {
    t * 1_000
}

fn side_of(side: &str) -> OrderSide {
    match side {
        "B" => OrderSide::Buy,
        "A" => OrderSide::Sell,
        _ => OrderSide::Unknown,
    }
}

/// Order fields shared by `orderStatus`, `frontendOpenOrders` and `orderUpdates`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HlOrder {
    pub coin: String,
    pub side: String,
    pub limit_px: Decimal,
    /// Remaining size.
    pub sz: Decimal,
    pub oid: u64,
    pub timestamp: i64,
    pub orig_sz: Decimal,
    #[serde(default)]
    pub cloid: Option<String>,
    #[serde(default)]
    pub order_type: Option<String>,
}

pub fn order_status(status: &str, remain: Decimal, orig: Decimal) -> OrderStatus {
    match status {
        "open" | "triggered" if remain < orig => OrderStatus::PartiallyFilled,
        "open" | "triggered" => OrderStatus::New,
        "filled" => OrderStatus::Filled,
        s if s.ends_with("anceled") => OrderStatus::Canceled,
        s if s.ends_with("ejected") => OrderStatus::Rejected,
        _ => OrderStatus::Unknown,
    }
}

impl HlOrder {
    pub fn to_order(&self, status: OrderStatus, update_ms: i64) -> Order {
        let order_type = match self.order_type.as_deref() {
            Some("Market") => OrderType::Market,
            _ => OrderType::Limit,
        };
        let mut o = Order::new(
            category_of(&self.coin),
            &self.coin,
            ms(self.timestamp),
            &self.oid.to_string(),
            &client_id_for(self.cloid.as_deref()),
            side_of(&self.side),
            order_type,
            status,
            self.limit_px,
            self.orig_sz,
        );
        o.remain_size = self.sz;
        o.execute_size = self.orig_sz - self.sz;
        o.transaction_id = self.oid.to_string();
        o.update_time = ms(update_ms.max(self.timestamp));
        o
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StatusEntry {
    order: HlOrder,
    status: String,
    status_timestamp: i64,
}

/// `orderStatus` info response. `None` for an unknown order.
pub fn parse_order_status(raw: Value) -> anyhow::Result<Option<Order>> {
    match raw["status"].as_str() {
        Some("unknownOid") => Ok(None),
        Some("order") => {
            let e: StatusEntry = serde_json::from_value(raw["order"].clone())?;
            let status = order_status(&e.status, e.order.sz, e.order.orig_sz);
            Ok(Some(e.order.to_order(status, e.status_timestamp)))
        }
        _ => anyhow::bail!("unexpected orderStatus response {raw}"),
    }
}

/// `frontendOpenOrders` info response, only the orders for `coin`.
pub fn parse_open_orders(raw: Value, coin: &str) -> anyhow::Result<Vec<Order>> {
    let orders: Vec<HlOrder> = serde_json::from_value(raw).context("open orders response")?;
    Ok(orders
        .into_iter()
        .filter(|o| o.coin == coin)
        .map(|o| {
            let status = order_status("open", o.sz, o.orig_sz);
            o.to_order(status, o.timestamp)
        })
        .collect())
}

/// `orderUpdates` WebSocket data.
pub fn parse_order_updates(data: Value) -> anyhow::Result<Vec<Order>> {
    let entries: Vec<StatusEntry> = serde_json::from_value(data).context("orderUpdates")?;
    Ok(entries
        .into_iter()
        .map(|e| e.order.to_order(order_status(&e.status, e.order.sz, e.order.orig_sz), e.status_timestamp))
        .collect())
}

/// The `response` of a successful `/exchange` call, or the error it carries.
fn exchange_statuses(raw: &Value) -> anyhow::Result<&Vec<Value>> {
    anyhow::ensure!(raw["status"] == "ok", "Hyperliquid rejected the request: {}", raw["response"]);
    raw["response"]["data"]["statuses"]
        .as_array()
        .with_context(|| format!("no statuses in {raw}"))
}

/// The order an `order` action placed, from its request and the reply.
pub struct PlacedOrder<'a> {
    pub coin: &'a str,
    pub side: OrderSide,
    pub order_type: OrderType,
    pub price: Decimal,
    pub size: Decimal,
    pub client_order_id: &'a str,
    pub now: MicroSec,
}

pub fn parse_order_reply(raw: &Value, placed: &PlacedOrder) -> anyhow::Result<Order> {
    let statuses = exchange_statuses(raw)?;
    anyhow::ensure!(statuses.len() == 1, "expected one order status: {raw}");
    let s = &statuses[0];
    if let Some(error) = s["error"].as_str() {
        anyhow::bail!("Hyperliquid rejected the order: {error}");
    }
    let mut o = Order::new(
        category_of(placed.coin),
        placed.coin,
        placed.now,
        "",
        placed.client_order_id,
        placed.side,
        placed.order_type,
        OrderStatus::New,
        placed.price,
        placed.size,
    );
    o.update_time = placed.now;
    let oid = if let Some(resting) = s.get("resting") {
        resting["oid"].as_u64()
    } else if let Some(filled) = s.get("filled") {
        let total: Decimal = filled["totalSz"].as_str().context("totalSz")?.parse()?;
        let avg: Decimal = filled["avgPx"].as_str().context("avgPx")?.parse()?;
        o.execute_size = total;
        o.remain_size = placed.size - total;
        o.execute_price = avg;
        o.quote_vol = total * avg;
        o.status = if o.remain_size.is_zero() {
            OrderStatus::Filled
        } else if placed.order_type == OrderType::Market {
            // the IOC rest was cancelled
            OrderStatus::Canceled
        } else {
            OrderStatus::PartiallyFilled
        };
        filled["oid"].as_u64()
    } else {
        anyhow::bail!("unexpected order status {s}");
    };
    o.order_id = oid.context("missing oid")?.to_string();
    o.transaction_id = o.order_id.clone();
    Ok(o)
}

/// Reply to a `cancel` action with one cancel.
pub fn check_cancel_reply(raw: &Value) -> anyhow::Result<()> {
    let statuses = exchange_statuses(raw)?;
    match statuses.first() {
        Some(s) if s == "success" => Ok(()),
        Some(s) => anyhow::bail!("Hyperliquid rejected the cancel: {}", s["error"].as_str().unwrap_or(&s.to_string())),
        None => anyhow::bail!("no cancel status: {raw}"),
    }
}

// ---------------------------------------------------------------------------
// account

/// Perps margin (`clearinghouseState`) plus spot balances
/// (`spotClearinghouseState`). Perps USDC is reported as `USDC` with the
/// account value as volume and the withdrawable part as free; it is added
/// to any spot USDC.
pub fn parse_account(perp: Value, spot: Value) -> anyhow::Result<AccountCoins> {
    let mut coins: Vec<Coin> = Vec::new();
    let mut add = |symbol: &str, volume: Decimal, free: Decimal| {
        if let Some(c) = coins.iter_mut().find(|c| c.symbol == symbol) {
            c.volume += volume;
            c.free += free;
            c.locked = c.volume - c.free;
        } else {
            coins.push(Coin { symbol: symbol.to_string(), volume, free, locked: volume - free });
        }
    };
    let dec = |v: &Value| -> anyhow::Result<Decimal> {
        Ok(v.as_str().with_context(|| format!("expected a decimal string, got {v}"))?.parse()?)
    };
    for b in spot["balances"].as_array().context("spot balances")? {
        let total = dec(&b["total"])?;
        let hold = dec(&b["hold"])?;
        add(b["coin"].as_str().context("coin")?, total, total - hold);
    }
    let value = dec(&perp["marginSummary"]["accountValue"])?;
    let free = dec(&perp["withdrawable"])?;
    add("USDC", value, free);
    let mut account = AccountCoins::new();
    account.coins = coins;
    Ok(account)
}

// ---------------------------------------------------------------------------
// user stream

/// Running totals of an order's fills. `tids` keeps a fill replayed after a
/// reconnect from being counted twice.
#[derive(Debug, Default, Clone)]
pub struct FillSum {
    size: Decimal,
    quote: Decimal,
    fee: Decimal,
    fee_token: String,
    maker: bool,
    tids: std::collections::HashSet<u64>,
}

impl FillSum {
    fn add(&mut self, f: &HlFill) -> bool {
        if !self.tids.insert(f.tid) {
            return false;
        }
        self.size += f.sz;
        self.quote += f.sz * f.px;
        self.fee += f.fee;
        self.fee_token = f.fee_token.clone();
        self.maker = !f.crossed;
        true
    }

    /// Put the totals on an order: average price, value and fees, as the
    /// cumulative figures rbot's Session differences per update.
    pub fn apply(&self, order: &mut Order) {
        if self.size > Decimal::ZERO {
            order.quote_vol = self.quote;
            order.execute_price = self.quote / self.size;
            order.commission = self.fee;
            order.commission_asset = self.fee_token.clone();
            order.fee_detail = [(self.fee_token.clone(), self.fee)].into_iter().collect();
            order.is_maker = self.maker;
        }
    }
}

/// Apply fill totals to a looked-up order, failing unless they cover its
/// whole filled size (missing or partial history would give wrong prices).
pub fn complete_fills(sum: FillSum, order: &mut Order) -> anyhow::Result<()> {
    anyhow::ensure!(
        sum.size == order.execute_size,
        "fills of order {} cover {} of {} filled; history incomplete",
        order.order_id,
        sum.size,
        order.execute_size
    );
    sum.apply(order);
    Ok(())
}

/// Start time (ms) of the next `userFillsByTime` page, or `None` if `page`
/// was the last one. A full page whose fills all share `start` cannot be
/// paged past by time, so it is an error rather than a short history.
pub fn next_fills_page(page: &Value, start: i64, page_size: usize) -> anyhow::Result<Option<i64>> {
    let fills = page.as_array().context("userFillsByTime response")?;
    if fills.len() < page_size {
        return Ok(None);
    }
    let last = fills.last().and_then(|f| f["time"].as_i64()).context("fill without time")?;
    anyhow::ensure!(last > start, "{} fills at {start} ms; cannot page further", fills.len());
    Ok(Some(last))
}

/// Concatenate fill pages, dropping fills repeated at page boundaries.
pub fn merge_fill_pages(pages: Vec<Value>) -> anyhow::Result<Value> {
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::new();
    for page in pages {
        let Value::Array(fills) = page else { anyhow::bail!("userFillsByTime response") };
        for f in fills {
            let key = (f["coin"].as_str().unwrap_or_default().to_string(), f["tid"].as_u64().context("fill without tid")?);
            if seen.insert(key) {
                out.push(f);
            }
        }
    }
    Ok(Value::Array(out))
}

/// Fill in price and fees of the partly filled orders in an open-orders
/// list from one `userFillsByTime` response. Fails if any falls short.
pub fn complete_open_orders(fills: Value, orders: &mut [Order]) -> anyhow::Result<()> {
    let fills: Vec<HlFill> = serde_json::from_value(fills).context("userFills response")?;
    for o in orders.iter_mut().filter(|o| !o.execute_size.is_zero()) {
        let oid: u64 = o.order_id.parse()?;
        let mut sum = FillSum::default();
        for f in fills.iter().filter(|f| f.oid == oid) {
            sum.add(f);
        }
        complete_fills(sum, o)?;
    }
    Ok(())
}

/// Totals of one order's fills in a `userFills` / `userFillsByTime` response.
pub fn fills_of(fills: Value, oid: u64) -> anyhow::Result<FillSum> {
    let fills: Vec<HlFill> = serde_json::from_value(fills).context("userFills response")?;
    let mut sum = FillSum::default();
    for f in fills.iter().filter(|f| f.oid == oid) {
        sum.add(f);
    }
    Ok(sum)
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HlFill {
    px: Decimal,
    sz: Decimal,
    oid: u64,
    tid: u64,
    #[serde(default)]
    fee: Decimal,
    #[serde(default)]
    fee_token: String,
    #[serde(default)]
    crossed: bool,
}

/// Turns `orderUpdates` and `userFills` into rbot orders. `orderUpdates`
/// carries status and sizes; fills add the average price and fees, which
/// rbot keeps on the order. Either may arrive first.
#[derive(Debug, Default)]
pub struct UserStreamState {
    orders: HashMap<u64, (Option<Order>, FillSum)>,
    /// Fills from the latest snapshot whose order has not been seen yet.
    /// The snapshot can arrive before the order's first update, so these
    /// are folded in when it does. Replaced by each new snapshot, which
    /// bounds it to one snapshot's worth of fills.
    replayed: HashMap<u64, Vec<HlFill>>,
}

impl UserStreamState {
    /// The order with its fill totals, once both sides agree on the filled
    /// size. An update that runs ahead of its fills (or the reverse) is held
    /// back, so rbot never sees a fill without its price and fees.
    fn settle(&mut self, oid: u64) -> Option<Order> {
        let (order, sum) = self.orders.get(&oid)?;
        let mut order = order.clone()?;
        if order.execute_size != sum.size {
            return None;
        }
        sum.apply(&mut order);
        if matches!(order.status, OrderStatus::Filled | OrderStatus::Canceled | OrderStatus::Rejected) {
            self.orders.remove(&oid);
        }
        Some(order)
    }

    /// Decode one private WebSocket frame.
    pub fn on_text(&mut self, text: &str) -> anyhow::Result<Option<rbot_lib::common::MultiMarketMessage>> {
        use rbot_lib::common::MultiMarketMessage;
        let frame: Value = serde_json::from_str(text)?;
        let data = frame["data"].clone();
        let orders = match frame["channel"].as_str() {
            Some("subscriptionResponse") | Some("pong") => return Ok(None),
            Some("error") => anyhow::bail!("Hyperliquid stream error: {data}"),
            Some("orderUpdates") => {
                let mut out = Vec::new();
                for order in parse_order_updates(data)? {
                    let oid: u64 = order.order_id.parse()?;
                    let entry = self.orders.entry(oid).or_default();
                    for f in self.replayed.remove(&oid).unwrap_or_default() {
                        entry.1.add(&f);
                    }
                    entry.0 = Some(order);
                    out.extend(self.settle(oid));
                }
                out
            }
            Some("userFills") => {
                // The first frame after (re)connecting replays recent fills.
                // They count towards orders' totals but are not announced
                // again on their own. Fills of orders not seen yet are kept aside until
                // the order's update arrives, whichever comes first.
                let snapshot = data["isSnapshot"].as_bool().unwrap_or(false);
                let fills: Vec<HlFill> = serde_json::from_value(data["fills"].clone()).context("userFills")?;
                if snapshot {
                    self.replayed.clear();
                }
                let mut touched = Vec::new();
                for f in &fills {
                    if snapshot && !self.orders.contains_key(&f.oid) {
                        self.replayed.entry(f.oid).or_default().push(f.clone());
                        continue;
                    }
                    if self.orders.entry(f.oid).or_default().1.add(f) && !touched.contains(&f.oid) {
                        touched.push(f.oid);
                    }
                }
                // Only orders that gained new fills are settled, and only an
                // update still held back can match the new total, so a replay
                // never repeats an order that has already gone out.
                touched.into_iter().filter_map(|oid| self.settle(oid)).collect()
            }
            other => anyhow::bail!("unexpected Hyperliquid private channel {other:?}"),
        };
        Ok((!orders.is_empty()).then_some(MultiMarketMessage::Order(orders)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    use serde_json::json;

    fn placed(order_type: OrderType) -> PlacedOrder<'static> {
        PlacedOrder {
            coin: "ETH",
            side: OrderSide::Buy,
            order_type,
            price: dec!(1900),
            size: dec!(0.02),
            client_order_id: "bot-1",
            now: 1_700_000_000_000_000,
        }
    }

    #[test]
    fn asset_ids_from_meta() {
        let ids = asset_ids(
            json!({"universe": [{"name": "BTC", "szDecimals": 5}, {"name": "ETH", "szDecimals": 4}]}),
            json!({"tokens": [], "universe": [{"name": "PURR/USDC", "tokens": [1, 0], "index": 0}, {"name": "@107", "tokens": [150, 0], "index": 107}]}),
        )
        .unwrap();
        assert_eq!((ids["BTC"], ids["ETH"]), (0, 1));
        assert_eq!((ids["PURR/USDC"], ids["@0"], ids["@107"]), (10_000, 10_000, 10_107));
        assert!(asset_ids(json!({}), json!({})).is_err());
    }

    #[test]
    fn categories_and_market_price() {
        assert_eq!((category_of("BTC"), category_of("@107"), category_of("PURR/USDC")), ("linear", "spot", "spot"));
        assert_eq!(market_order_price(OrderSide::Buy, dec!(100)).unwrap(), dec!(105));
        assert_eq!(market_order_price(OrderSide::Sell, dec!(100)).unwrap(), dec!(95));
        assert!(market_order_price(OrderSide::Buy, dec!(0)).is_err());
    }

    #[test]
    fn cloids_map_back_to_rbot_ids() {
        let cloid = register_client_id("agent-xyz0001");
        assert_eq!(cloid.len(), 34);
        assert_eq!(client_id_for(Some(&cloid)), "agent-xyz0001");
        assert_eq!(client_id_for(Some("0x00000000000000000000000000000002")), "");
        let raw = "0x00000000000000000000000000000001";
        assert_eq!(register_client_id(raw), raw);
        assert_eq!(client_id_for(Some(raw)), raw);
        assert_eq!(client_id_for(None), "");
    }

    #[test]
    fn order_replies() {
        let resting = json!({"status": "ok", "response": {"type": "order", "data": {"statuses": [{"resting": {"oid": 77738308}}]}}});
        let o = parse_order_reply(&resting, &placed(OrderType::Limit)).unwrap();
        assert_eq!((o.order_id.as_str(), o.status, o.remain_size), ("77738308", OrderStatus::New, dec!(0.02)));
        assert_eq!((o.symbol.as_str(), o.category.as_str(), o.client_order_id.as_str()), ("ETH", "linear", "bot-1"));

        let filled = json!({"status": "ok", "response": {"type": "order", "data": {"statuses": [{"filled": {"totalSz": "0.02", "avgPx": "1891.4", "oid": 77747314}}]}}});
        let o = parse_order_reply(&filled, &placed(OrderType::Market)).unwrap();
        assert_eq!((o.status, o.execute_size, o.execute_price, o.quote_vol), (OrderStatus::Filled, dec!(0.02), dec!(1891.4), dec!(37.828)));

        let partial = json!({"status": "ok", "response": {"type": "order", "data": {"statuses": [{"filled": {"totalSz": "0.01", "avgPx": "1891", "oid": 5}}]}}});
        assert_eq!(parse_order_reply(&partial, &placed(OrderType::Market)).unwrap().status, OrderStatus::Canceled);
        assert_eq!(parse_order_reply(&partial, &placed(OrderType::Limit)).unwrap().status, OrderStatus::PartiallyFilled);

        let error = json!({"status": "ok", "response": {"type": "order", "data": {"statuses": [{"error": "Order must have minimum value of $10."}]}}});
        assert!(parse_order_reply(&error, &placed(OrderType::Limit)).unwrap_err().to_string().contains("minimum value"));
        let err = json!({"status": "err", "response": "User or API Wallet 0x0 does not exist."});
        assert!(parse_order_reply(&err, &placed(OrderType::Limit)).unwrap_err().to_string().contains("does not exist"));
    }

    #[test]
    fn cancel_replies() {
        assert!(check_cancel_reply(&json!({"status": "ok", "response": {"type": "cancel", "data": {"statuses": ["success"]}}})).is_ok());
        let e = check_cancel_reply(&json!({"status": "ok", "response": {"type": "cancel", "data": {"statuses": [{"error": "Order was never placed, already canceled, or filled."}]}}}));
        assert!(e.unwrap_err().to_string().contains("never placed"));
    }

    #[test]
    fn order_status_and_open_orders() {
        let raw = json!({"status": "order", "order": {"order": {"coin": "ETH", "side": "A", "limitPx": "2412.7", "sz": "0.0", "oid": 1, "timestamp": 1724361546645_i64, "triggerCondition": "N/A", "isTrigger": false, "triggerPx": "0.0", "children": [], "isPositionTpsl": false, "reduceOnly": true, "orderType": "Market", "origSz": "0.0076", "tif": "FrontendMarket", "cloid": null}, "status": "filled", "statusTimestamp": 1724361546700_i64}});
        let o = parse_order_status(raw).unwrap().unwrap();
        assert_eq!((o.status, o.order_side, o.order_type), (OrderStatus::Filled, OrderSide::Sell, OrderType::Market));
        assert_eq!((o.execute_size, o.remain_size, o.order_size), (dec!(0.0076), dec!(0), dec!(0.0076)));
        assert_eq!((o.create_time, o.update_time), (1724361546645000, 1724361546700000));
        assert!(parse_order_status(json!({"status": "unknownOid"})).unwrap().is_none());
        assert!(parse_order_status(json!({"status": "?"})).is_err());

        let open = json!([
            {"coin": "BTC", "isPositionTpsl": false, "isTrigger": false, "limitPx": "29792.0", "oid": 91490942, "orderType": "Limit", "origSz": "5.0", "reduceOnly": false, "side": "A", "sz": "4.0", "timestamp": 1681247412573_i64, "triggerCondition": "N/A", "triggerPx": "0.0"},
            {"coin": "ETH", "limitPx": "1.0", "oid": 2, "origSz": "1.0", "side": "B", "sz": "1.0", "timestamp": 1_i64}
        ]);
        let orders = parse_open_orders(open, "BTC").unwrap();
        assert_eq!(orders.len(), 1);
        assert_eq!((orders[0].status, orders[0].execute_size), (OrderStatus::PartiallyFilled, dec!(1)));
    }

    #[test]
    fn status_names() {
        for (s, remain, expected) in [
            ("open", dec!(1), OrderStatus::New),
            ("open", dec!(0.5), OrderStatus::PartiallyFilled),
            ("filled", dec!(0), OrderStatus::Filled),
            ("canceled", dec!(1), OrderStatus::Canceled),
            ("marginCanceled", dec!(1), OrderStatus::Canceled),
            ("rejected", dec!(1), OrderStatus::Rejected),
            ("tickRejected", dec!(1), OrderStatus::Rejected),
            ("scheduledCancel", dec!(1), OrderStatus::Unknown),
        ] {
            assert_eq!(order_status(s, remain, dec!(1)), expected, "{s}");
        }
    }

    fn orders(m: Option<rbot_lib::common::MultiMarketMessage>) -> Vec<Order> {
        match m {
            Some(rbot_lib::common::MultiMarketMessage::Order(o)) => o,
            None => vec![],
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn user_stream_merges_updates_and_fills() {
        let mut st = UserStreamState::default();
        let update = |status: &str, sz: &str, t: i64| {
            json!({"channel": "orderUpdates", "data": [{"order": {"coin": "BTC", "side": "B", "limitPx": "100", "sz": sz, "oid": 9, "timestamp": 1000_i64, "origSz": "1"}, "status": status, "statusTimestamp": t}]}).to_string()
        };
        let fill = |tid: u64, sz: &str, px: &str, snapshot: bool| {
            json!({"channel": "userFills", "data": {"isSnapshot": snapshot, "user": "0xabc", "fills": [{"coin": "BTC", "px": px, "sz": sz, "side": "B", "time": 2000_i64, "startPosition": "0", "dir": "Open Long", "closedPnl": "0", "hash": "0x0", "oid": 9, "crossed": false, "fee": "0.01", "tid": tid, "feeToken": "USDC"}]}}).to_string()
        };
        assert!(st.on_text(r#"{"channel":"subscriptionResponse","data":{}}"#).unwrap().is_none());
        // replayed fills of unknown orders are kept aside, not announced
        assert!(st.on_text(&fill(1, "1", "50", true)).unwrap().is_none());
        assert!(st.orders.is_empty());
        // the next snapshot replaces them
        assert!(st.on_text(&json!({"channel": "userFills", "data": {"isSnapshot": true, "user": "0xabc", "fills": []}}).to_string()).unwrap().is_none());
        assert!(st.replayed.is_empty());

        let o = orders(st.on_text(&update("open", "1", 1000)).unwrap());
        assert_eq!((o[0].status, o[0].execute_size, o[0].quote_vol), (OrderStatus::New, dec!(0), dec!(0)));

        // fill first: held until the update reports the same size
        assert!(st.on_text(&fill(2, "0.4", "99", false)).unwrap().is_none());
        let o = orders(st.on_text(&update("open", "0.6", 2000)).unwrap());
        assert_eq!((o[0].status, o[0].execute_size, o[0].execute_price, o[0].quote_vol), (OrderStatus::PartiallyFilled, dec!(0.4), dec!(99), dec!(39.6)));
        assert_eq!((o[0].commission, o[0].fee_detail["USDC"]), (dec!(0.01), dec!(0.01)));
        assert!(o[0].is_maker);

        // update first: held until its fill arrives; a replayed fill is not counted twice
        assert!(st.on_text(&update("filled", "0", 3000)).unwrap().is_none());
        assert!(st.on_text(&fill(2, "0.4", "99", true)).unwrap().is_none());
        let o = orders(st.on_text(&fill(3, "0.6", "101", false)).unwrap());
        assert_eq!((o[0].status, o[0].execute_size, o[0].quote_vol, o[0].commission), (OrderStatus::Filled, dec!(1), dec!(100.2), dec!(0.02)));
        assert_eq!(o[0].execute_price, dec!(100.2));
        assert!(st.orders.is_empty(), "terminal orders are forgotten");

        // a cancel without fills goes out at once
        let o = orders(st.on_text(&update("canceled", "1", 4000)).unwrap());
        assert_eq!((o[0].status, o[0].execute_size), (OrderStatus::Canceled, dec!(0)));
        assert!(st.on_text(r#"{"channel":"error","data":"bad"}"#).is_err());
        assert!(st.on_text(r#"{"channel":"other","data":{}}"#).is_err());
    }

    #[test]
    fn user_stream_snapshot_before_first_update() {
        // 0.4 filled before connecting; the snapshot arrives before the order's update
        let mut st = UserStreamState::default();
        let update = |status: &str, sz: &str| {
            json!({"channel": "orderUpdates", "data": [{"order": {"coin": "BTC", "side": "B", "limitPx": "100", "sz": sz, "oid": 9, "timestamp": 1000_i64, "origSz": "1"}, "status": status, "statusTimestamp": 2000_i64}]}).to_string()
        };
        let fill = |tid: u64, sz: &str, snapshot: bool| {
            json!({"channel": "userFills", "data": {"isSnapshot": snapshot, "user": "0xabc", "fills": [{"coin": "BTC", "px": "100", "sz": sz, "side": "B", "time": 2000_i64, "oid": 9, "crossed": false, "fee": "0.01", "tid": tid, "feeToken": "USDC"}]}}).to_string()
        };
        assert!(st.on_text(&fill(1, "0.4", true)).unwrap().is_none());
        let o = orders(st.on_text(&update("open", "0.6")).unwrap());
        assert_eq!((o[0].status, o[0].execute_size), (OrderStatus::PartiallyFilled, dec!(0.4)));
        assert!(st.replayed.is_empty());
        assert!(st.on_text(&update("filled", "0")).unwrap().is_none());
        let o = orders(st.on_text(&fill(2, "0.6", false)).unwrap());
        assert_eq!((o[0].status, o[0].execute_size, o[0].quote_vol, o[0].commission), (OrderStatus::Filled, dec!(1), dec!(100), dec!(0.02)));
        assert!(st.orders.is_empty());

        // the update arrives first and the snapshot completes it
        let mut st = UserStreamState::default();
        assert!(st.on_text(&update("filled", "0")).unwrap().is_none());
        let o = orders(st.on_text(&json!({"channel": "userFills", "data": {"isSnapshot": true, "user": "0xabc", "fills": [
            {"coin": "BTC", "px": "100", "sz": "0.4", "oid": 9, "crossed": false, "fee": "0.01", "tid": 1, "feeToken": "USDC"},
            {"coin": "BTC", "px": "100", "sz": "0.6", "oid": 9, "crossed": false, "fee": "0.01", "tid": 2, "feeToken": "USDC"}]}}).to_string()).unwrap());
        assert_eq!((o[0].status, o[0].execute_size, o[0].commission), (OrderStatus::Filled, dec!(1), dec!(0.02)));
        assert!(st.orders.is_empty());
        // replaying the same fills again announces nothing
        assert!(st.on_text(&fill(1, "0.4", true)).unwrap().is_none());
    }

    #[test]
    fn fill_pages() {
        let page = |tids: std::ops::Range<u64>, time: i64| -> Value {
            Value::Array(tids.map(|tid| json!({"coin": "BTC", "tid": tid, "time": time + tid as i64})).collect())
        };
        // a short page is the last; a full one continues from its last fill's time
        assert_eq!(next_fills_page(&page(0..2, 100), 100, 3).unwrap(), None);
        assert_eq!(next_fills_page(&page(0..3, 100), 100, 3).unwrap(), Some(102));
        // a full page that does not move forward in time is an error
        let stuck = Value::Array((0..3).map(|tid| json!({"coin": "BTC", "tid": tid, "time": 100})).collect());
        assert!(next_fills_page(&stuck, 100, 3).is_err());
        // the boundary fill is read twice but kept once
        let merged = merge_fill_pages(vec![page(0..3, 100), page(2..4, 100)]).unwrap();
        assert_eq!(merged.as_array().unwrap().len(), 4);
    }

    #[test]
    fn open_orders_get_fill_prices() {
        let open = json!([
            {"coin": "BTC", "side": "B", "limitPx": "100", "sz": "0.4", "oid": 1, "timestamp": 1000_i64, "origSz": "1"},
            {"coin": "BTC", "side": "A", "limitPx": "200", "sz": "1", "oid": 2, "timestamp": 1000_i64, "origSz": "1"}
        ]);
        let fills = json!([
            {"coin": "BTC", "px": "99", "sz": "0.6", "oid": 1, "tid": 1, "fee": "0.1", "feeToken": "USDC", "crossed": false}
        ]);
        let mut orders = parse_open_orders(open.clone(), "BTC").unwrap();
        complete_open_orders(fills, &mut orders).unwrap();
        assert_eq!((orders[0].execute_size, orders[0].execute_price, orders[0].commission), (dec!(0.6), dec!(99), dec!(0.1)));
        assert_eq!((orders[1].execute_size, orders[1].execute_price), (dec!(0), dec!(0)));
        // a partly filled order without its fills is an error, not a zero price
        let mut orders = parse_open_orders(open, "BTC").unwrap();
        assert!(complete_open_orders(json!([]), &mut orders).is_err());
    }

    #[test]
    fn fill_totals_for_lookups() {
        let fills = json!([
            {"coin": "BTC", "px": "100", "sz": "0.5", "oid": 1, "tid": 1, "fee": "0.1", "feeToken": "USDC", "crossed": true},
            {"coin": "BTC", "px": "102", "sz": "0.5", "oid": 1, "tid": 2, "fee": "0.1", "feeToken": "USDC", "crossed": true},
            {"coin": "BTC", "px": "1", "sz": "9", "oid": 2, "tid": 3, "fee": "0", "feeToken": "USDC", "crossed": true}
        ]);
        let mut o = Order::new("linear", "BTC", 0, "1", "", OrderSide::Buy, OrderType::Limit, OrderStatus::Filled, dec!(105), dec!(1));
        o.execute_size = dec!(1);
        complete_fills(fills_of(fills.clone(), 1).unwrap(), &mut o).unwrap();
        assert_eq!((o.execute_price, o.quote_vol, o.commission), (dec!(101), dec!(101), dec!(0.2)));
        assert!(!o.is_maker);
        // no fills, or only part of them: an error instead of a zero or partial price
        let mut missing = o.clone();
        missing.order_id = "7".into();
        assert!(complete_fills(fills_of(fills.clone(), 7).unwrap(), &mut missing).is_err());
        let mut partial = o.clone();
        partial.execute_size = dec!(2);
        assert!(complete_fills(fills_of(fills, 1).unwrap(), &mut partial).unwrap_err().to_string().contains("incomplete"));
    }

    #[test]
    fn account_merges_perp_margin_and_spot() {
        let perp = json!({"marginSummary": {"accountValue": "1000.5", "totalNtlPos": "0.0", "totalRawUsd": "1000.5", "totalMarginUsed": "100.0"}, "withdrawable": "900.5", "assetPositions": [], "time": 1_i64});
        let spot = json!({"balances": [{"coin": "USDC", "token": 0, "hold": "1.0", "total": "10.0", "entryNtl": "0.0"}, {"coin": "PURR", "token": 1, "hold": "0.0", "total": "5", "entryNtl": "1"}]});
        let a = parse_account(perp, spot).unwrap();
        let usdc = a.coins.iter().find(|c| c.symbol == "USDC").unwrap();
        assert_eq!((usdc.volume, usdc.free, usdc.locked), (dec!(1010.5), dec!(909.5), dec!(101.0)));
        let purr = a.coins.iter().find(|c| c.symbol == "PURR").unwrap();
        assert_eq!((purr.volume, purr.free, purr.locked), (dec!(5), dec!(5), dec!(0)));
    }
}
