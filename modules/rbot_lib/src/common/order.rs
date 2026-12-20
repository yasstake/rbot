use polars::prelude::IntoColumn;
// Copyright(c) 2022-4. yasstake. All rights reserved.
// ABSOLUTELY NO WARRANTY.

use core::time;
use std::path::Display;
use std::str::FromStr as _;

use super::time::MicroSec;
use super::FeeType;
use super::MarketConfig;
use super::MarketMessage;
use super::SEC;
use crate::common::time::time_string;
use crate::db::get_data_root;
use crate::db::KEY;

use csv::StringRecord;
use log::Log;
use polars::prelude::DataFrame;
use polars::prelude::NamedFrom;
use polars::prelude::TimeUnit;
use polars::series::Series;

use pyo3::pyclass;
use pyo3::pymethods;
use reqwest::Proxy;
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::de;
use serde_derive::Deserialize;
use serde_derive::Serialize;

use strum::EnumString;
use strum_macros::Display;

#[derive(Debug, Clone)]
pub struct TimeChunk {
    pub start: MicroSec,
    pub end: MicroSec,
}

#[pyclass(from_py_object)]
#[derive(Debug, Clone, Copy, PartialEq, Display, EnumString, Serialize, Deserialize)]
pub enum OrderStatus {
    #[strum(ascii_case_insensitive)]
    New, // 処理中
    #[strum(ascii_case_insensitive)]
    PartiallyFilled, // 一部約定
    #[strum(ascii_case_insensitive)]
    Filled,
    #[strum(ascii_case_insensitive)]
    Canceled, // ユーザによるキャンセル
    #[strum(ascii_case_insensitive)]
    Rejected, // システムからの拒否（指値範囲外、数量不足など）
    #[strum(ascii_case_insensitive)]
    Error, // エラー
    #[strum(ascii_case_insensitive)]
    Unknown, // その他未定義状態
    PendingNew,
    PendingCancel,
}

pub fn orderstatus_deserialize<'de, D>(deserializer: D) -> Result<OrderStatus, D::Error>
where
    D: de::Deserializer<'de>,
{
    let s: String = de::Deserialize::deserialize(deserializer)?;
    Ok(string_to_status(&s))
}

pub fn string_to_status(s: &str) -> OrderStatus {
    match s {
        "PARTIALLY_FILLED" => return OrderStatus::PartiallyFilled,
        "EXPIRED" | "EXPIRED_IN_MATCH" => return OrderStatus::Canceled,
        _ => {}
    }
    let order_status: OrderStatus = s.parse().unwrap_or(OrderStatus::Unknown);

    order_status
}


#[pymethods]
impl OrderStatus {
    pub fn __str__(&self) -> String {
        self.to_string()
    }

    pub fn __repr__(&self) -> String {
        self.to_string()
    }

    pub fn _html_repr_(&self) -> String {
        self.to_string()
    }

    fn __eq__(&self, other: &str) -> bool {
        let status = OrderStatus::from_str(other).unwrap_or(OrderStatus::Unknown);

        *self == status
    }
    
}

#[pyclass(from_py_object)]
#[derive(Debug, Clone, Copy, PartialEq, Display, Serialize, Deserialize)]
/// Enum representing the side of an order, either Buy or Sell.
/// Buy is represented by the value "Buy", "BUY", "buy", "B",
/// Sell is represented by the value "Sell", "SELL", "sell", "b"
pub enum OrderSide {
    #[strum(ascii_case_insensitive)]
    Buy,
    #[strum(ascii_case_insensitive)]
    Sell,
    /// Represents an unknown order side.
    #[strum(ascii_case_insensitive)]
    Unknown,
}


impl OrderSide {
    pub fn from_buy_side(buy_side: bool) -> Self {
        match buy_side {
            true => OrderSide::Buy,
            _ => OrderSide::Sell,
        }
    }

    pub fn is_buy_side(&self) -> bool {
        match &self {
            OrderSide::Buy => true,
            _ => false,
        }
    }
}

pub fn orderside_deserialize<'de, D>(deserializer: D) -> Result<OrderSide, D::Error>
where
    D: de::Deserializer<'de>,
{
    let s: String = de::Deserialize::deserialize(deserializer)?;
    Ok(string_to_side(&s))
}

pub fn string_to_side(side: &str) -> OrderSide {
    match side.to_uppercase().as_str() {
        "BUY" | "B" => OrderSide::Buy,
        "SELL" | "S" => OrderSide::Sell,
        _ => {
            log::error!("Unknown order side: {:?}", side);
            OrderSide::Unknown
        }
    }
}

impl From<&String> for OrderSide {
    fn from(side: &String) -> Self {
        string_to_side(side)
    }
}

impl From<&str> for OrderSide {
    fn from(side: &str) -> Self {
        string_to_side(side)
    }
}

#[pymethods]
impl OrderSide {
    pub fn __repr__(&self) -> String {
        self.to_string()
    }
    pub fn _html_repr_(&self) -> String {
        self.to_string()
    }

    pub fn __eq__(&self, other: &str) -> bool {
        let side = OrderSide::from(other);

        *self == side
    }
}

#[pyclass(from_py_object)]
#[derive(Debug, Clone, Copy, PartialEq, Display, Serialize, Deserialize)]
/// enum order type
pub enum OrderType {
    Limit,
    Market,
    Unknown,
}
#[pymethods]
impl OrderType {
    // Exposed to Python as `to_string()`; returns the same text as Display.
    #[allow(clippy::inherent_to_string_shadow_display)]
    pub fn to_string(&self) -> String {
        match self {
            OrderType::Limit => "Limit".to_string(),
            OrderType::Market => "Market".to_string(),
            OrderType::Unknown => "Unknown".to_string(),
        }
    }

    pub fn __str__(&self) -> String {
        self.to_string()
    }

    pub fn __repr__(&self) -> String {
        self.to_string()
    }

    pub fn __eq__(&self, other: &str) -> bool {
        let other = OrderType::from(other);

        *self == other
    }
}

impl OrderType {
    pub fn is_maker(&self) -> bool {
        match self {
            OrderType::Limit => true,
            _ => false,
        }
    }
}

pub fn ordertype_deserialize<'de, D>(deserializer: D) -> Result<OrderType, D::Error>
where
    D: de::Deserializer<'de>,
{
    let s: String = de::Deserialize::deserialize(deserializer)?;
    Ok(str_to_order_type(&s))
}

fn str_to_order_type(order_type: &str) -> OrderType {
    match order_type.to_uppercase().as_str() {
        "LIMIT" => OrderType::Limit,
        "MARKET" => OrderType::Market,
        _ => {
            log::error!("Unknown order type: {:?}", order_type);
            // OrderType::Limit
            // TODO: for debuging purpose
            OrderType::Unknown
        }
    }
}

impl From<&str> for OrderType {
    fn from(order_type: &str) -> Self {
        str_to_order_type(order_type)
    }
}

impl From<&String> for OrderType {
    fn from(order_type: &String) -> Self {
        str_to_order_type(order_type)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Display, Serialize, Deserialize)]
#[pyclass(eq, eq_int, from_py_object)]
#[derive(Default)]
pub enum LogStatus {
    UnFixStart,       // WebSocketデータの取得開始ポイント
    #[default]
    UnFix,           // データはWebSocketなどから取得されたが、まだ確定していない
    Virtual,           // 4本足から作成したデータ
    FixArchiveBlock,   // アーカイブから取得されたデータ
    ExpireControlForce, // 削除指示（アーカイブ意外は強制削除）
    ExpireControl,      // 削除指示(通常：WSデータのみ削除)
    Unknown,            // 未知のステータス / 未確定のステータス
}


impl From<&str> for LogStatus {
    fn from(status: &str) -> Self {
        match status {
            "Us" => LogStatus::UnFixStart,
            "U" => LogStatus::UnFix,
            "V" => LogStatus::Virtual,
            "A" => LogStatus::FixArchiveBlock,
            "XX" => LogStatus::ExpireControlForce,
            "X" => LogStatus::ExpireControl,
            _ => {
                log::error!("Unknown log status: {:?}", status);
                LogStatus::Unknown
            }
        }
    }
}

impl LogStatus {
    // Short storage code ("Us", "U", ...), the inverse of `From<&str>`.
    // Display (strum) still prints the variant name, so keep both as they are.
    #[allow(clippy::inherent_to_string_shadow_display)]
    pub fn to_string(&self) -> String {
        match self {
            LogStatus::UnFixStart => "Us".to_string(),
            LogStatus::UnFix => "U".to_string(),
            LogStatus::Virtual => "V".to_string(),
            LogStatus::FixArchiveBlock => "A".to_string(),
            LogStatus::ExpireControlForce => "XX".to_string(),
            LogStatus::ExpireControl => "X".to_string(),
            LogStatus::Unknown => "???".to_string(),
        }
    }
}

// Represent one Trade execution.
#[pyclass(from_py_object)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
/// Represents a trade made on an exchange.
pub struct Trade {
    /// The time the trade was executed, in microseconds since the epoch.
    #[pyo3(get)]
    pub time: MicroSec,
    /// The side of the order that was filled.
    #[pyo3(get)]
    pub order_side: OrderSide,
    /// The price at which the trade was executed.
    #[pyo3(get)]
    pub price: Decimal,
    /// The size of the trade.
    #[pyo3(get)]
    pub size: Decimal,
    /// trade status
    #[pyo3(get)]
    pub status: LogStatus,
    /// The unique identifier for the trade.
    #[pyo3(get)]
    pub id: String,
}

#[pymethods]
impl Trade {
    #[new]
    pub fn new(
        time_microsecond: MicroSec,
        order_side: OrderSide,
        price: Decimal,
        size: Decimal,
        status: LogStatus,
        id: &str,
    ) -> Self {
        Trade {
            time: time_microsecond,
            order_side,
            price,
            size,
            status,
            id: id.to_string(),
        }
    }


    pub fn __str__(&self) -> String {
        format!(
            "{{timestamp:{}({:?}), order_side:{:?}, price:{:?}, size:{:?}, id:{:?}, status:{:?}}}",
            time_string(self.time),
            self.time,
            self.order_side,
            self.price,
            self.size,
            self.id,
            self.status
        )
    }

    pub fn __repr__(&self) -> String {
        format!(
            "{{timestamp:{:?}, order_side:{:?}, price:{:?}, size:{:?}, id:{:?}, status:{:?}}}",
            self.time, self.order_side, self.price, self.size, self.id, self.status
        )
    }

    pub fn _html_repr_(&self) -> String {
    format!(
        "<tr><td>{}({})</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
        time_string(self.time),
        self.time,
        self.order_side,
        self.price,
        self.size,
        self.id,
        self.status
    )
    }
}

impl Trade {
    pub fn to_csv(&self) -> String {
        format!(
            "{},{},{},{},{}\n",
            self.time, self.order_side, self.price, self.size, self.id
        )
    }

    pub fn from_csv(csv: String) -> Self {
        let csv: Vec<&str> = csv.split(",").collect();

        let timestamp: MicroSec = csv[0].parse().unwrap();
        let order_side = csv[1];
        let price: f64 = csv[2].parse().unwrap();
        let size: f64 = csv[3].parse().unwrap();
        let id = csv[4];

        Self {
            time: timestamp,
            order_side: OrderSide::from(order_side),
            price: Decimal::from_f64(price).unwrap(),
            size: Decimal::from_f64(size).unwrap(),
            status: LogStatus::FixArchiveBlock,
            id: id.to_string()
        }
    }

    pub fn from_record(rec: &StringRecord) -> Trade{
        let time_stamp: MicroSec = rec.get(0).unwrap().parse().unwrap();
        
        let order_side = rec.get(1).unwrap();
        let order_side = OrderSide::from(order_side);

        let price: f64 = rec.get(2).unwrap().parse().unwrap();
        let price = Decimal::from_f64(price).unwrap();

        let size: f64 = rec.get(3).unwrap().parse().unwrap();
        let size = Decimal::from_f64(size).unwrap();

        let id = rec.get(4).unwrap();

        Trade::new(time_stamp, order_side, price, size, LogStatus::FixArchiveBlock, id)
    }


    pub fn csv_header() -> String {
        format!(
            "{},{},{},{},{}\n",
            KEY::timestamp,
            KEY::order_side,
            KEY::price,
            KEY::size,
            KEY::id
        )
    }

}


impl From<&Trade> for String {
    fn from(val: &Trade) -> Self {
        val.__str__()
    }
}

impl From<&Trade> for MarketMessage {
    fn from(val: &Trade) -> Self {
        MarketMessage::Trade(val.clone())
    }
}

impl Default for Trade {
    fn default() -> Self {
        Trade {
            time: 0,
            order_side: OrderSide::Buy,
            price: dec![0.0],
            size: dec![0.0],
            status: LogStatus::UnFix,
            id: "".to_string(),
        }
    }
}

#[pyclass(from_py_object)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AccountChange {
    pub commission_home: Decimal,    // in home currency
    pub commission_foreign: Decimal, // in foreign currency
    pub home_change: Decimal,
    pub foreign_change: Decimal,
    pub free_home_change: Decimal,
    pub free_foreign_change: Decimal,
    pub lock_home_change: Decimal,
    pub lock_foreign_change: Decimal,
}

impl AccountChange {
    pub fn new() -> Self {
        AccountChange {
            commission_home: Decimal::new(0, 0),
            commission_foreign: Decimal::new(0, 0),
            home_change: Decimal::new(0, 0),
            foreign_change: Decimal::new(0, 0),
            free_home_change: Decimal::new(0, 0),
            free_foreign_change: Decimal::new(0, 0),
            lock_home_change: Decimal::new(0, 0),
            lock_foreign_change: Decimal::new(0, 0),
        }
    }
}

impl Default for AccountChange {
    fn default() -> Self {
        AccountChange::new()
    }
}

#[pyclass(from_py_object)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Coin {
    pub symbol: String,
    pub volume: Decimal,
    pub free: Decimal,
    pub locked: Decimal,
}

impl Default for Coin {
    fn default() -> Self {
        Coin {
            symbol: "".to_string(),
            volume: dec![0.0],
            free: dec![0.0],
            locked: dec![0.0],
        }
    }
}

impl Coin {
    fn new(symbol: &str) -> Self {
        Coin {
            symbol: symbol.to_string(),
            volume: dec![0.0],
            free: dec![0.0],
            locked: dec![0.0],
        }
    }
}

#[pymethods]
impl Coin {
    #[getter]
    pub fn get_symbol(&self) -> String {
        self.symbol.clone()
    }

    #[getter]
    pub fn get_volume(&self) -> f64 {
        self.volume.to_f64().unwrap()
    }

    #[getter]
    pub fn get_free(&self) -> f64 {
        self.free.to_f64().unwrap()
    }

    #[getter]
    pub fn get_locked(&self) -> f64 {
        self.locked.to_f64().unwrap()
    }

    pub fn __repr__(&self) -> String {
        serde_json::to_string(&self).unwrap()
    }

    pub fn __str__(&self) -> String {
        self.__repr__()
    }
}

#[pyclass(from_py_object)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AccountCoins {
    pub coins: Vec<Coin>,
}

impl Default for AccountCoins {
    fn default() -> Self {
        AccountCoins::new()
    }
}

#[pymethods]
impl AccountCoins {
    #[new]
    pub fn new() -> Self {
        AccountCoins { coins: Vec::new() }
    }

    pub fn push(&mut self, coin: Coin) {
        self.coins.push(coin);
    }

    pub fn append(&mut self, mut coins: AccountCoins) {
        self.coins.append(&mut coins.coins);
    }

    pub fn update(&mut self, coins: &AccountCoins) {
        for coin in coins.coins.iter() {
            let mut found = false;
            for my_coin in self.coins.iter_mut() {
                if my_coin.symbol == coin.symbol {
                    my_coin.volume = coin.volume;
                    my_coin.free = coin.free;
                    my_coin.locked = coin.locked;
                    found = true;
                    break;
                }
            }
            if !found {
                self.coins.push(coin.clone());
            }
        }
    }

    pub fn extract_pair(&self, config: &MarketConfig) -> AccountPair {
        let mut home = Coin::default();
        let mut foreign = Coin::default();

        for coin in self.coins.iter() {
            if coin.symbol == config.home_currency {
                home = coin.clone();
            } else if coin.symbol == config.foreign_currency {
                foreign = coin.clone();
            }
        }

        AccountPair { home, foreign }
    }

    pub fn diff_update(&mut self, symbol: &str, volume: Decimal, free: Decimal, locked: Decimal) {
        for coin in self.coins.iter_mut() {
            if coin.symbol == symbol {
                coin.volume += volume;
                coin.free += free;
                coin.locked += locked;
                return;
            }
        }
        let coin = Coin {
            symbol: symbol.to_string(),
            volume,
            free,
            locked,
        };
        self.coins.push(coin);
    }

    pub fn apply_order(&mut self, config: &MarketConfig, order: &Order) {
        self.diff_update(
            &config.home_currency,
            order.home_change,
            order.free_home_change,
            order.lock_home_change,
        );

        self.diff_update(
            &config.foreign_currency,
            order.foreign_change,
            order.free_foreign_change,
            order.lock_foreign_change,
        );
    }

    pub fn __repr__(&self) -> String {
        serde_json::to_string(&self).unwrap()
    }

    pub fn __str__(&self) -> String {
        self.__repr__()
    }

    pub fn __getitem__(&self, key: &str) -> anyhow::Result<Coin> {
        for coin in self.coins.iter() {
            if coin.symbol == key {
                return Ok(coin.clone());
            }
        }

        Ok(Coin::new(key))
    }
}

#[pyclass(from_py_object)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[derive(Default)]
pub struct AccountPair {
    pub home: Coin,
    pub foreign: Coin,
}


#[pymethods]
impl AccountPair {
    pub fn apply_order(&mut self, order: &Order) {
        self.foreign.volume += order.foreign_change;
        self.foreign.free += order.free_foreign_change;
        self.foreign.locked += order.lock_foreign_change;

        self.home.volume += order.home_change;
        self.home.free += order.free_home_change;
        self.home.locked += order.lock_home_change;
    }

    pub fn __str__(&self) -> String {
        self.__repr__()
    }

    pub fn __repr__(&self) -> String {
        serde_json::to_string(&self).unwrap()
    }
    #[getter]
    pub fn get_home(&self) -> f64 {
        self.home.volume.to_f64().unwrap()
    }
    #[getter]
    pub fn get_home_free(&self) -> f64 {
        self.home.free.to_f64().unwrap()
    }
    #[getter]
    pub fn get_home_locked(&self) -> f64 {
        self.home.locked.to_f64().unwrap()
    }
    #[getter]
    pub fn get_foreign(&self) -> f64 {
        self.foreign.volume.to_f64().unwrap()
    }
    #[getter]
    pub fn get_foreign_free(&self) -> f64 {
        self.foreign.free.to_f64().unwrap()
    }
    #[getter]
    pub fn get_foreign_locked(&self) -> f64 {
        self.foreign.locked.to_f64().unwrap()
    }
}

#[pyclass(from_py_object)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Order {
    // オーダー作成時に必須のデータ。以後変化しない。
    #[pyo3(get)]
    pub category: String,
    #[pyo3(get)]
    pub symbol: String,
    #[pyo3(get)]
    pub create_time: MicroSec, // in us
    #[pyo3(get)]
    pub status: OrderStatus,
    #[pyo3(get)]
    pub order_id: String,
    #[pyo3(get)]
    pub client_order_id: String,
    #[pyo3(get)]
    pub order_side: OrderSide,
    #[pyo3(get)]
    pub order_type: OrderType,
    // #[pyo3(get)]
    pub order_price: Decimal, // in Market order, price is 0.0
    //#[pyo3(get)]
    pub order_size: Decimal, // in foreign

    // 以後オーダーの状況に応じてUpdateされる。
    #[pyo3(get)]
    pub remain_size: Decimal, // 残数
    #[pyo3(get)]
    pub transaction_id: String,
    #[pyo3(get)]
    pub update_time: MicroSec,
    //#[pyo3(get)]
    pub execute_price: Decimal,
    //#[pyo3(get)]
    pub execute_size: Decimal,
    //#[pyo3(get)]
    pub quote_vol: Decimal,
    //#[pyo3(get)]
    pub commission: Decimal,
    #[pyo3(get)]
    pub commission_asset: String,
    /// Fee side of this update, as reported by the exchange (maker or taker fee).
    #[pyo3(get)]
    pub is_maker: bool,
    /// Whether this order locked funds for its unfilled part when it was accepted
    /// (a resting limit order). Fills and cancels release a lock only when this is set,
    /// so a limit order filled at the taker fee still releases what it locked.
    #[serde(default)]
    #[pyo3(get)]
    pub locks_funds: bool,
    #[pyo3(get)]
    pub message: String,
    pub commission_home: Decimal,    // in home currency
    pub commission_foreign: Decimal, // in foreign currency
    pub home_change: Decimal,
    pub foreign_change: Decimal,
    pub free_home_change: Decimal,
    pub free_foreign_change: Decimal,
    pub lock_home_change: Decimal,
    pub lock_foreign_change: Decimal,
    pub open_position: Decimal,
    pub close_position: Decimal,
    pub position: Decimal,
    pub profit: Decimal,
    pub fee: Decimal,
    pub total_profit: Decimal,

    pub log_id: i64,
    /// Cumulative at the adapter boundary, incremental after session reconciliation.
    #[serde(default)]
    #[pyo3(get)]
    pub fee_detail: std::collections::BTreeMap<String, Decimal>,
}

#[pymethods]
impl Order {
    #[new]
    pub fn new(
        category: &str,
        symbol: &str,
        create_time: MicroSec,
        order_id: &str,
        client_order_id: &str,
        order_side: OrderSide,
        order_type: OrderType,
        order_status: OrderStatus,
        price: Decimal,
        size: Decimal,
    ) -> Self {
        Order {
            category: category.to_string(),
            symbol: symbol.to_string(),
            create_time,
            status: order_status,
            order_id: order_id.to_string(),
            client_order_id: client_order_id.to_string(),
            order_side,
            order_type,
            order_price: price,
            order_size: size,
            remain_size: size,
            transaction_id: "".to_string(),
            update_time: 0,
            execute_price: dec![0.0],
            execute_size: dec![0.0],
            quote_vol: dec![0.0],
            commission: dec![0.0],
            commission_asset: "".to_string(),
            fee_detail: Default::default(),
            is_maker: false,
            locks_funds: order_type.is_maker(),
            message: "".to_string(),
            commission_home: dec![0.0],
            commission_foreign: dec![0.0],
            home_change: dec![0.0],
            foreign_change: dec![0.0],
            free_home_change: dec![0.0],
            free_foreign_change: dec![0.0],
            lock_home_change: dec![0.0],
            lock_foreign_change: dec![0.0],
            log_id: 0,
            open_position: dec![0.0],
            close_position: dec![0.0],
            position: dec![0.0],
            profit: dec![0.0],
            fee: dec![0.0],
            total_profit: dec![0.0],
        }
    }

    pub fn __str__(&self) -> String {
        self.__repr__()
    }

    pub fn __repr__(&self) -> String {
        serde_json::to_string(&self).unwrap()
    }

    pub fn is_my_order(&self, agent_id: &str) -> bool {
        // Client order ids are "{agent}-{session}{seq}". Match the separator too,
        // so agent "bot" does not claim orders of agent "bot2". "" matches all.
        if agent_id.is_empty() {
            return true;
        }
        self.client_order_id
            .strip_prefix(agent_id)
            .is_some_and(|rest| rest.starts_with('-'))
    }

    pub fn update(&mut self, order: &Order) {
        /* unchange feild
        order_id,
        client_order_id,
        order_side,
        order_type,
        order_price: price,
        order_size: size,
        */

        self.remain_size = order.remain_size;
        self.status = order.status;
        self.transaction_id = order.transaction_id.clone();
        self.update_time = order.update_time;
        self.execute_price = order.execute_price;
        self.execute_size = order.execute_size;
        self.quote_vol = order.quote_vol;
        self.fee_detail.clone_from(&order.fee_detail);
        self.commission_home = order.commission_home;
        self.commission_foreign = order.commission_foreign;
        self.commission = order.commission;
        self.commission_asset = order.commission_asset.clone();
        self.is_maker = order.is_maker;
        self.locks_funds = order.locks_funds;

        if !order.message.is_empty() {
            self.message = order.message.clone();
        }
    }

    #[getter]
    pub fn get_order_price(&self) -> f64 {
        self.order_price.to_f64().unwrap()
    }
    //#[pyo3(get)]
    #[getter]
    pub fn get_order_size(&self) -> f64 {
        self.order_size.to_f64().unwrap()
    }

    #[getter]
    pub fn get_remain_size(&self) -> f64 {
        self.remain_size.to_f64().unwrap()
    }

    #[getter]
    pub fn get_execute_price(&self) -> f64 {
        self.execute_price.to_f64().unwrap()
    }

    #[getter]
    pub fn get_execute_size(&self) -> f64 {
        self.execute_size.to_f64().unwrap()
    }

    #[getter]
    pub fn get_quote_vol(&self) -> f64 {
        self.quote_vol.to_f64().unwrap()
    }

    #[getter]
    pub fn get_commission(&self) -> f64 {
        self.commission.to_f64().unwrap()
    }
    #[getter]
    pub fn get_commission_home(&self) -> f64 {
        self.commission_home.to_f64().unwrap()
    }

    #[getter]
    pub fn get_commission_foreign(&self) -> f64 {
        self.commission_foreign.to_f64().unwrap()
    }
    #[getter]
    pub fn home_change(&self) -> f64 {
        self.home_change.to_f64().unwrap()
    }
    #[getter]
    pub fn get_foreign_change(&self) -> f64 {
        self.foreign_change.to_f64().unwrap()
    }
    #[getter]
    pub fn get_free_home_change(&self) -> f64 {
        self.free_home_change.to_f64().unwrap()
    }

    #[getter]
    pub fn get_free_foreign_change(&self) -> f64 {
        self.free_foreign_change.to_f64().unwrap()
    }

    #[getter]
    pub fn get_lock_home_change(&self) -> f64 {
        self.lock_home_change.to_f64().unwrap()
    }
    #[getter]
    pub fn get_lock_foreign_change(&self) -> f64 {
        self.lock_foreign_change.to_f64().unwrap()
    }
}

impl From<&Order> for MarketMessage {
    fn from(val: &Order) -> Self {
        MarketMessage::Order(val.clone())
    }
}

pub fn ordervec_to_dataframe(orders: Vec<Order>) -> DataFrame {
    let mut log_id = Vec::<i64>::new();
    let mut symbol = Vec::<String>::new();
    let mut create_time = Vec::<MicroSec>::new();
    let mut status = Vec::<String>::new();
    let mut order_id = Vec::<String>::new();
    let mut client_order_id = Vec::<String>::new();
    let mut order_side = Vec::<String>::new();
    let mut order_type = Vec::<String>::new();
    let mut order_price = Vec::<f64>::new();
    let mut order_size = Vec::<f64>::new();
    let mut remain_size = Vec::<f64>::new();
    let mut transaction_id = Vec::<String>::new();
    let mut update_time = Vec::<MicroSec>::new();
    let mut execute_price = Vec::<f64>::new();
    let mut execute_size = Vec::<f64>::new();
    let mut quote_vol = Vec::<f64>::new();
    let mut commission = Vec::<f64>::new();
    let mut commission_asset = Vec::<String>::new();
    let mut is_maker = Vec::<bool>::new();
    let mut message = Vec::<String>::new();
    let mut commission_home = Vec::<f64>::new();
    let mut commission_foreign = Vec::<f64>::new();
    let mut home_change = Vec::<f64>::new();
    let mut foreign_change = Vec::<f64>::new();
    let mut free_home_change = Vec::<f64>::new();
    let mut free_foreign_change = Vec::<f64>::new();
    let mut lock_home_change = Vec::<f64>::new();
    let mut lock_foreign_change = Vec::<f64>::new();
    let mut open_position = Vec::<f64>::new();
    let mut close_position = Vec::<f64>::new();
    let mut position = Vec::<f64>::new();
    let mut profit = Vec::<f64>::new();
    let mut fee = Vec::<f64>::new();
    let mut total_profit = Vec::<f64>::new();

    for order in orders {
        log_id.push(order.log_id);
        symbol.push(order.symbol.clone());
        create_time.push(order.create_time);
        status.push(order.status.to_string());
        order_id.push(order.order_id.clone());
        client_order_id.push(order.client_order_id.clone());
        order_side.push(order.order_side.to_string());
        order_type.push(order.order_type.to_string());
        order_price.push(order.order_price.to_f64().unwrap());
        order_size.push(order.order_size.to_f64().unwrap());
        remain_size.push(order.remain_size.to_f64().unwrap());
        transaction_id.push(order.transaction_id.clone());
        update_time.push(order.update_time);
        execute_price.push(order.execute_price.to_f64().unwrap());
        execute_size.push(order.execute_size.to_f64().unwrap());
        quote_vol.push(order.quote_vol.to_f64().unwrap());
        commission.push(order.commission.to_f64().unwrap());
        commission_asset.push(order.commission_asset.clone());
        is_maker.push(order.is_maker);
        message.push(order.message.clone());

        commission_home.push(order.commission_home.to_f64().unwrap());
        commission_foreign.push(order.commission_foreign.to_f64().unwrap());
        home_change.push(order.home_change.to_f64().unwrap());
        foreign_change.push(order.foreign_change.to_f64().unwrap());
        free_home_change.push(order.free_home_change.to_f64().unwrap());
        free_foreign_change.push(order.free_foreign_change.to_f64().unwrap());
        lock_home_change.push(order.lock_home_change.to_f64().unwrap());
        lock_foreign_change.push(order.lock_foreign_change.to_f64().unwrap());

        open_position.push(order.open_position.to_f64().unwrap());
        close_position.push(order.close_position.to_f64().unwrap());
        position.push(order.position.to_f64().unwrap());
        profit.push(order.profit.to_f64().unwrap());
        fee.push(order.fee.to_f64().unwrap());
        total_profit.push(order.total_profit.to_f64().unwrap());
    }

    let log_id = Series::new("log_id".into(), log_id);
    let symbol = Series::new("symbol".into(), symbol);
    let create_time = Series::new("create_time".into(), create_time);
    let status = Series::new("status".into(), status);
    let order_id = Series::new("order_id".into(), order_id);
    let client_order_id = Series::new("client_order_id".into(), client_order_id);
    let order_side = Series::new("order_side".into(), order_side);
    let order_type = Series::new("order_type".into(), order_type);
    let order_price = Series::new("order_price".into(), order_price);
    let order_size = Series::new("order_size".into(), order_size);
    let remain_size = Series::new("remain_size".into(), remain_size);
    let transaction_id = Series::new("transaction_id".into(), transaction_id);
    let update_time = Series::new("update_time".into(), update_time);
    let execute_price = Series::new("execute_price".into(), execute_price);
    let execute_size = Series::new("execute_size".into(), execute_size);
    let quote_vol = Series::new("quote_vol".into(), quote_vol);
    let commission = Series::new("commission".into(), commission);
    let commission_asset = Series::new("commission_asset".into(), commission_asset);
    let is_maker = Series::new("is_maker".into(), is_maker);
    let message = Series::new("message".into(), message);
    let commission_home = Series::new("commission_home".into(), commission_home);
    let commission_foreign = Series::new("commission_foreign".into(), commission_foreign);
    let home_change = Series::new("home_change".into(), home_change);
    let foreign_change = Series::new("foreign_change".into(), foreign_change);
    let free_home_change = Series::new("free_home_change".into(), free_home_change);
    let free_foreign_change = Series::new("free_foreign_change".into(), free_foreign_change);
    let lock_home_change = Series::new("lock_home_change".into(), lock_home_change);
    let lock_foreign_change = Series::new("lock_foreign_change".into(), lock_foreign_change);
    let open_position = Series::new("open_position".into(), open_position);
    let close_position = Series::new("close_position".into(), close_position);
    let position = Series::new("position".into(), position);
    let profit = Series::new("profit".into(), profit);
    let fee = Series::new("fee".into(), fee);
    let total_profit = Series::new("total_profit".into(), total_profit);

    let mut df = DataFrame::new_infer_height(vec![
        log_id.into(),
        symbol.into(),
        update_time.into(),
        create_time.into(),
        status.into(),
        order_id.into(),
        client_order_id.into(),
        order_side.into(),
        order_type.into(),
        order_price.into(),
        order_size.into(),
        remain_size.into(),
        transaction_id.into(),
        execute_price.into(),
        execute_size.into(),
        quote_vol.into(),
        commission.into(),
        commission_asset.into(),
        is_maker.into(),
        message.into(),
        commission_home.into(),
        commission_foreign.into(),
        home_change.into(),
        foreign_change.into(),
        free_home_change.into(),
        free_foreign_change.into(),
        lock_home_change.into(),
        lock_foreign_change.into(),
        open_position.into(),
        close_position.into(),
        position.into(),
        profit.into(),
        fee.into(),
        total_profit.into(),
    ])
    .unwrap();

    let time = df.column("create_time").unwrap().i64().unwrap().clone();
    let date_time = time.into_datetime(TimeUnit::Microseconds, None);
    let df = df.with_column(date_time.into_column()).unwrap();

    let time = df.column("update_time").unwrap().i64().unwrap().clone();
    let date_time = time.into_datetime(TimeUnit::Microseconds, None);
    let df = df.with_column(date_time.into_column()).unwrap();

    df.clone()
}

impl Order {
    pub fn update_balance(&mut self, config: &MarketConfig) {
        match self.status {
            OrderStatus::New => {
                self.update_balance_new(config);
            }
            OrderStatus::PartiallyFilled | OrderStatus::Filled => {
                self.update_balance_filled(config);
            }
            OrderStatus::Canceled | OrderStatus::Rejected | OrderStatus::Error => {
                self.update_balance_canceled(config);
            }
            _ => {
                log::warn!(
                    "Order.update_balance: Unknown order status. order={:?}",
                    self
                );
            }
        }
    }

    fn calc_quote_vol(&self) -> Decimal {
        self.order_price * self.order_size
    }

    fn calc_home_lock_size_new(&self) -> Decimal {
        match self.locks_funds {
            true => self.calc_quote_vol() + self.commission_home,
            false => dec![0.0],
        }
    }

    fn calc_foreign_lock_size_new(&self) -> Decimal {
        match self.locks_funds {
            true => self.order_size + self.commission_foreign,
            false => dec![0.0],
        }
    }

    /// Charge the configured maker/taker fee on a simulated (backtest / dry-run) fill,
    /// in the asset `config.fee_type` names, so the simulated balance pays it.
    pub fn apply_simulated_fee(&mut self, config: &MarketConfig) {
        if !matches!(self.status, OrderStatus::Filled | OrderStatus::PartiallyFilled) {
            return;
        }
        let rate = if self.is_maker { config.maker_fee } else { config.taker_fee };
        let in_home = match config.fee_type {
            FeeType::Home => true,
            FeeType::Foreign => false,
            FeeType::Both => self.order_side == OrderSide::Buy,
        };
        if in_home {
            self.commission = self.execute_price * self.execute_size * rate;
            self.commission_asset = config.home_currency.clone();
        } else {
            self.commission = self.execute_size * rate;
            self.commission_asset = config.foreign_currency.clone();
        }
        self.fee_detail.clear();
    }

    // TODO: BackTest時の計算を追加する。
    // 通常は、約定時にサーバからのデータで確定するが、
    // BackTest時は、ローカルで計算する必要がある。
    fn update_commision(&mut self, config: &MarketConfig) {
        if !self.fee_detail.is_empty() {
            self.commission_home = self.fee_detail.get(&config.home_currency).copied().unwrap_or_default();
            self.commission_foreign = self.fee_detail.get(&config.foreign_currency).copied().unwrap_or_default();
            return;
        }
        let commission = self.commission;
        let commission_asset = self.commission_asset.clone();

        if self.commission_asset.is_empty() {
            match config.fee_type {
                FeeType::Home => {
                    self.commission_home = commission;
                    self.commission_foreign = dec![0.0];
                    self.commission_asset = config.home_currency.clone();
                }
                FeeType::Foreign => {
                    self.commission_home = dec![0.0];
                    self.commission_foreign = commission;
                    self.commission_asset = config.foreign_currency.clone();
                }
                FeeType::Both => match self.order_side {
                    OrderSide::Buy => {
                        self.commission_home = commission;
                        self.commission_foreign = dec![0.0];
                        self.commission_asset = config.home_currency.clone();
                    }
                    OrderSide::Sell => {
                        self.commission_home = dec![0.0];
                        self.commission_foreign = commission;
                        self.commission_asset = config.foreign_currency.clone();
                    }
                    _ => {
                        log::error!("Unknown order side: {:?}", self.order_side);
                    }
                },
            }
        } else if commission_asset == config.home_currency {
            self.commission_home = commission;
            self.commission_foreign = dec![0.0];
        } else if commission_asset == config.foreign_currency {
            self.commission_home = Decimal::ZERO;
            self.commission_foreign = commission;
        } else {
            self.commission_home = Decimal::ZERO;
            self.commission_foreign = Decimal::ZERO;
        }
    }

    /// in order book, accout locked the size of order
    /// order bookでは、オーダーのサイズがロックされる。
    /// このロックサイズは、約定時に解除される。
    /// home, foreignは変化しない。
    fn update_balance_new(&mut self, config: &MarketConfig) {
        self.update_commision(config);

        let home_lock_size = self.calc_home_lock_size_new();
        let foreign_lock_size = self.calc_foreign_lock_size_new();

        //let home_change = self.calc_quote_vol();
        //let foreign_change = self.execute_size;

        if self.order_side == OrderSide::Buy {
            //self.commission_home = dec![0.0];
            //self.commission_foreign = dec![0.0];
            self.home_change = dec![0.0];
            self.free_home_change = -home_lock_size;
            self.lock_home_change = home_lock_size;

            self.foreign_change = dec![0.0];
            self.free_foreign_change = dec![0.0];
            self.lock_foreign_change = dec![0.0];
        } else {
            //self.commission_home = dec![0.0];
            //self.commission_foreign = dec![0.0];
            self.home_change = dec![0.0];
            self.free_home_change = dec![0.0];
            self.lock_home_change = dec![0.0];

            self.foreign_change = dec![0.0];
            self.free_foreign_change = -foreign_lock_size;
            self.lock_foreign_change = foreign_lock_size;
        }
    }

    /// The lock is freed and shift the balance.
    /// Lockが解除され、残高が移動する。
    ///
    /// Invariant for every update: `*_change == free_*_change + lock_*_change`.
    /// Only orders that locked funds (`locks_funds`) release a lock, and only what `update_balance_new`
    /// locked for the filled part: `order_price * execute_size` on buy, `execute_size` on sell.
    /// Fees reported for this fill are paid from the asset they are charged in.
    fn update_balance_filled(&mut self, config: &MarketConfig) {
        self.update_commision(config);

        let (home_release, foreign_release) = if self.locks_funds {
            (self.order_price * self.execute_size, self.execute_size)
        } else {
            (Decimal::ZERO, Decimal::ZERO)
        };

        let quote = self.execute_price * self.execute_size;

        if self.order_side == OrderSide::Buy {
            self.home_change = -quote - self.commission_home;
            self.lock_home_change = -home_release;
            // Free gets back any price improvement and pays for taker fills.
            self.free_home_change = self.home_change + home_release;

            self.foreign_change = self.execute_size - self.commission_foreign;
            self.free_foreign_change = self.foreign_change;
            self.lock_foreign_change = dec![0.0];
        } else {
            self.home_change = quote - self.commission_home;
            self.free_home_change = self.home_change;
            self.lock_home_change = dec![0.0];

            self.foreign_change = -self.execute_size - self.commission_foreign;
            self.lock_foreign_change = -foreign_release;
            self.free_foreign_change = self.foreign_change + foreign_release;
        }
    }

    /// For a resting order first seen already partly filled (its New was never seen):
    /// after `update_balance`, make the filled part paid from free (it was never locked)
    /// and lock the remainder, so later fills and the cancel release exactly that.
    pub fn lock_remaining_on_first_sight(&mut self) {
        let (home, foreign) = if self.order_side == OrderSide::Buy {
            (self.order_price * (self.execute_size + self.remain_size), Decimal::ZERO)
        } else {
            (Decimal::ZERO, self.execute_size + self.remain_size)
        };
        self.lock_home_change += home;
        self.free_home_change -= home;
        self.lock_foreign_change += foreign;
        self.free_foreign_change -= foreign;
    }

    /// Releases what is still locked for the unfilled part. Orders that never locked
    /// (`locks_funds == false`) release nothing.
    fn update_balance_canceled(&mut self, config: &MarketConfig) {
        self.update_commision(config);
        let (remain_size, order_quote_vol) = if self.locks_funds {
            (self.remain_size, self.order_price * self.remain_size)
        } else {
            (Decimal::ZERO, Decimal::ZERO)
        };

        self.commission_home = dec![0.0];
        self.commission_foreign = dec![0.0];
        self.home_change = dec![0.0];
        self.foreign_change = dec![0.0];

        if self.order_side == OrderSide::Buy {
            self.free_home_change = order_quote_vol;
            self.free_foreign_change = dec![0.0];
            self.lock_home_change = -order_quote_vol;
            self.lock_foreign_change = dec![0.0];
        } else {
            self.free_home_change = dec![0.0];
            self.free_foreign_change = remain_size;
            self.lock_home_change = dec![0.0];
            self.lock_foreign_change = -remain_size;
        }
    }
}

impl Default for Order {
    fn default() -> Self {
        Order {
            category: "".to_string(),
            symbol: "".to_string(),
            create_time: 0,
            status: OrderStatus::Unknown,
            order_id: "".to_string(),
            client_order_id: "".to_string(),
            order_side: OrderSide::Unknown,
            order_type: OrderType::Unknown,
            order_price: dec![0.0],
            order_size: dec![0.0],
            remain_size: dec![0.0],
            transaction_id: "".to_string(),
            update_time: 0,
            execute_price: dec![0.0],
            execute_size: dec![0.0],
            quote_vol: dec![0.0],
            commission: dec![0.0],
            commission_asset: "".to_string(),
            fee_detail: Default::default(),
            is_maker: false,
            locks_funds: false,
            message: "".to_string(),
            commission_home: dec![0.0],
            commission_foreign: dec![0.0],
            home_change: dec![0.0],
            foreign_change: dec![0.0],
            free_home_change: dec![0.0],
            free_foreign_change: dec![0.0],
            lock_home_change: dec![0.0],
            lock_foreign_change: dec![0.0],
            log_id: 0,
            open_position: dec![0.0],
            close_position: dec![0.0],
            position: dec![0.0],
            profit: dec![0.0],
            fee: dec![0.0],
            total_profit: dec![0.0],
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Kline {
    pub timestamp: MicroSec,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: Decimal,
}

impl Kline {
    pub fn new(
        timestamp: MicroSec,
        open: Decimal,
        high: Decimal,
        low: Decimal,
        close: Decimal,
        volume: Decimal,
    ) -> Self {
        Kline {
            timestamp,
            open,
            high,
            low,
            close,
            volume,
        }
    }

    /// OHLCをTradeに4分割する。
    pub fn extract_to_trades(&self, window_sec: i64) -> Vec<Trade> {
        let mut trades = Vec::new();

        let vol = self.volume / Decimal::from(4);
        let vol = vol.round_dp(2);
        let remain_vol = self.volume - (vol * dec![3.0]);
        let tick = SEC(window_sec / 4);

        let t = Trade::new(
            self.timestamp,
            OrderSide::Buy,
            self.open,
            vol,
            LogStatus::Virtual,
            &format!("KLINE{}-{}", self.timestamp, 0),
        );
        trades.push(t);


        let t = Trade::new(
            self.timestamp + tick,
            OrderSide::Buy,
            self.high,
            vol,
            LogStatus::Virtual,
            &format!("KLINE{}-{}", self.timestamp, 1),
        );
        trades.push(t);

        let t = Trade::new(
            self.timestamp + tick * 2,
            OrderSide::Sell,
            self.low,
            vol,
            LogStatus::Virtual,
            &format!("KLINE{}-{}", self.timestamp, 2),
        );
        trades.push(t);

        let t = Trade::new(
            self.timestamp + tick * 3,
            OrderSide::Sell,
            self.close,
            remain_vol,
            LogStatus::Virtual,
            &format!("KLINE{}-{}", self.timestamp, 3),
        );
        trades.push(t);

        trades
    }
}


pub fn convert_klines_to_trades(klines: Vec<Kline>, window_sec: i64) -> Vec<Trade> {
    let mut trades = Vec::new();
    for kline in klines {
        let mut kline_trades = kline.extract_to_trades(window_sec);
        trades.append(&mut kline_trades);
    }
    trades
}

///----------------------------- TEST ----------------------------------------------------------
#[cfg(test)]
mod order_tests {
    use std::str::FromStr;

    #[test]
    fn test_is_my_order_requires_separator() {
        let mut order = Order::default();
        order.client_order_id = "bot-AbC0001".to_string();
        assert!(order.is_my_order("bot"));
        assert!(order.is_my_order(""));
        assert!(!order.is_my_order("bo"));
        assert!(!order.is_my_order("bot-AbC0001x"));
        order.client_order_id = "bot2-AbC0001".to_string();
        assert!(!order.is_my_order("bot"));
        assert!(order.is_my_order("bot2"));
    }

    use crate::common::{init_debug_log, ExchangeConfig};

    use super::*;
    fn create_config() -> MarketConfig {
        let exchange = ExchangeConfig::open("binance", true).unwrap();
        

        exchange.open_market("BTC/USDT").unwrap()
    }

    fn create_order() -> Order {
        let mut order = Order::new(
            "",
            "",
            0,
            "",
            "",
            OrderSide::Buy,
            OrderType::Limit,
            OrderStatus::New,
            dec![1234.5],
            dec![0.0001],
        );
        order.update_time = 0;
        order
    }


    #[test]
    fn test_order_status_from_str() {
        let status = OrderStatus::from_str("neW").unwrap_or(OrderStatus::Unknown);
        println!("{:?}", status);

        assert!(OrderStatus::New.__eq__("new"));
        assert!(! OrderStatus::New.__eq__("Filled"));
        assert!(OrderStatus::PartiallyFilled.__eq__("PartiallyFilled"));
        assert!(OrderStatus::Filled.__eq__("Filled"));
        assert!(OrderStatus::Canceled.__eq__("Canceled"));
        assert!(OrderStatus::Rejected.__eq__("Rejected"));
        assert!(OrderStatus::Error.__eq__("error"));
        assert!(OrderStatus::Unknown.__eq__("???"));
        // let status = OrderStatus::from_str("New");

        
//        assert_eq!(OrderStatus::from("new".to_string()), OrderStatus::New);
//        assert_eq!(OrderStatus::__eq__(OrderStatus::New, "new"), true);
    }

    #[test]
    fn test_order_type_from_str() {
        assert!(OrderType::Limit.__eq__("Limit"));
        assert!(OrderType::Market.__eq__("Market"));
    }

    #[test]
    fn test_update_balance_filled() {
        let mut order = create_order();
        let market_config = create_config();

        //// ＊＊＊＊Limit Orderの場合＊＊＊＊
        // Newの場合は、Lockが増える。
        order.order_side = OrderSide::Buy;
        order.status = OrderStatus::New;
        order.is_maker = true;
        order.update_balance(&market_config);

        println!("order={:?}", order);
        assert_eq!(order.home_change, dec![0.0], "Incorrect home_lock value");
        assert_eq!(
            order.lock_home_change,
            dec![0.12345],
            "Incorrect home_lock value"
        );
        assert_eq!(order.foreign_change, dec![0.0], "Incorrect home_lock value");
        assert_eq!(
            order.lock_foreign_change,
            dec![0.0],
            "Incorrect lock-home_lock value"
        );

        order.order_side = OrderSide::Sell;
        order.status = OrderStatus::New;
        order.is_maker = true;
        order.update_balance(&market_config);

        println!("order={:?}", order);
        assert_eq!(order.home_change, dec![0.0], "Incorrect home_lock value");
        assert_eq!(
            order.lock_home_change,
            dec![0.0],
            "Incorrect home_lock value"
        );
        assert_eq!(order.foreign_change, dec![0.0], "Incorrect home_lock value");
        assert_eq!(
            order.lock_foreign_change,
            dec![0.0001],
            "Incorrect lock-home_lock value"
        );
    }

    #[test]
    fn test_order_fill_update_balance() {
        let mut order = create_order();

        let market_config = create_config();

        //------------------FILLED-----------------
        // Filledの場合は、残高が移動する。
        // &Makerの場合は、Lockが減り、Freeが増える。

        // buy side
        order.status = OrderStatus::Filled;
        order.order_side = OrderSide::Buy;
        order.execute_price = dec![1234.5];
        order.execute_size = dec![0.0001];
        order.locks_funds = true;
        order.update_balance(&market_config);

        println!("order={:?}", order);
        assert_eq!(order.home_change, dec![-0.12345]);
        assert_eq!(order.foreign_change, dec![0.0001]);

        assert_eq!(order.lock_home_change, dec![-0.12345]);
        assert_eq!(order.lock_foreign_change, dec![0.0]);

        // sell side
        order.status = OrderStatus::Filled;
        order.order_side = OrderSide::Sell;
        order.execute_price = dec![1234.5];
        order.execute_size = dec![0.0001];
        order.locks_funds = true;
        order.update_balance(&market_config);

        println!("order={:?}", order);
        assert_eq!(order.home_change, dec![0.12345]);
        assert_eq!(order.foreign_change, dec![-0.0001]);

        assert_eq!(order.lock_home_change, dec![0.0]);
        assert_eq!(order.lock_foreign_change, dec![-0.0001]);

        assert_eq!(order.free_foreign_change, dec!(0));

        // maker ではない場合はLockしないのでLockの数は変化しない。
        order.locks_funds = false;
        order.update_balance(&market_config);
        assert_eq!(order.free_foreign_change, dec!(-0.0001));
        assert_eq!(order.lock_home_change, dec![0.0]);
        assert_eq!(order.lock_foreign_change, dec![0.0]);
    }

    fn assert_balanced(o: &Order) {
        assert_eq!(o.home_change, o.free_home_change + o.lock_home_change, "home: {:?}", o);
        assert_eq!(o.foreign_change, o.free_foreign_change + o.lock_foreign_change, "foreign: {:?}", o);
    }

    /// `locked`: a resting limit order (locks funds, maker fee) or not (no lock, taker fee).
    fn order_100(side: OrderSide, locked: bool) -> Order {
        let mut o = Order::new("", "", 0, "", "", side, OrderType::Limit, OrderStatus::New, dec![100], dec![1]);
        o.is_maker = locked;
        o.locks_funds = locked;
        o
    }

    #[test]
    fn test_limit_filled_at_taker_fee_releases_its_lock() {
        let c = create_config();
        // Locked at New, then the exchange reports the fill at the taker fee.
        let mut o = order_100(OrderSide::Buy, true);
        o.update_balance(&c);
        assert_eq!(o.lock_home_change, dec![100]);
        o.is_maker = false;
        o.status = OrderStatus::Filled;
        o.execute_price = dec![100];
        o.execute_size = dec![1];
        o.update_balance(&c);
        assert_eq!(o.lock_home_change, dec![-100]);
        assert_eq!(o.free_home_change, dec![0]);
        assert_balanced(&o);
    }

    #[test]
    fn test_new_limit_order_locks_funds_by_default() {
        let o = Order::new("", "", 0, "", "", OrderSide::Buy, OrderType::Limit, OrderStatus::New, dec![100], dec![1]);
        assert!(o.locks_funds);
        let o = Order::new("", "", 0, "", "", OrderSide::Buy, OrderType::Market, OrderStatus::New, dec![0], dec![1]);
        assert!(!o.locks_funds);
    }

    #[test]
    fn test_fill_releases_exactly_what_was_locked() {
        let c = create_config();
        // Maker buy, fee charged in home currency.
        let mut o = order_100(OrderSide::Buy, true);
        o.update_balance(&c);
        assert_eq!(o.lock_home_change, dec![100]);
        o.status = OrderStatus::Filled;
        o.execute_price = dec![100];
        o.execute_size = dec![1];
        o.commission = dec![0.1];
        o.commission_asset = c.home_currency.clone();
        o.update_balance(&c);
        assert_eq!(o.lock_home_change, dec![-100]);
        assert_eq!(o.home_change, dec![-100.1]);
        assert_eq!(o.free_home_change, dec![-0.1]);
        assert_balanced(&o);
    }

    #[test]
    fn test_taker_buy_fill_spends_free_home() {
        let c = create_config();
        let mut o = order_100(OrderSide::Buy, false);
        o.status = OrderStatus::Filled;
        o.execute_price = dec![99];
        o.execute_size = dec![1];
        o.update_balance(&c);
        assert_eq!(o.home_change, dec![-99]);
        assert_eq!(o.free_home_change, dec![-99]);
        assert_eq!(o.lock_home_change, dec![0]);
        assert_balanced(&o);
    }

    #[test]
    fn test_maker_buy_price_improvement_returns_to_free() {
        let c = create_config();
        let mut o = order_100(OrderSide::Buy, true);
        o.status = OrderStatus::PartiallyFilled;
        o.execute_price = dec![99];
        o.execute_size = dec![0.5];
        o.update_balance(&c);
        assert_eq!(o.lock_home_change, dec![-50]);
        assert_eq!(o.home_change, dec![-49.5]);
        assert_eq!(o.free_home_change, dec![0.5]);
        assert_balanced(&o);
    }

    #[test]
    fn test_sell_fill_fee_in_foreign() {
        let c = create_config();
        let mut o = order_100(OrderSide::Sell, true);
        o.status = OrderStatus::Filled;
        o.execute_price = dec![100];
        o.execute_size = dec![1];
        o.commission = dec![0.001];
        o.commission_asset = c.foreign_currency.clone();
        o.update_balance(&c);
        assert_eq!(o.foreign_change, dec![-1.001]);
        assert_eq!(o.lock_foreign_change, dec![-1]);
        assert_eq!(o.free_foreign_change, dec![-0.001]);
        assert_eq!(o.home_change, dec![100]);
        assert_balanced(&o);
    }

    #[test]
    fn test_taker_cancel_releases_nothing() {
        let c = create_config();
        let mut o = order_100(OrderSide::Buy, false);
        o.status = OrderStatus::Canceled;
        o.remain_size = dec![0.4];
        o.update_balance(&c);
        assert_eq!(o.lock_home_change, dec![0]);
        assert_eq!(o.free_home_change, dec![0]);
        assert_balanced(&o);
    }

    #[test]
    fn test_simulated_fee_is_paid_from_balance() {
        let mut c = create_config();
        c.taker_fee = dec![0.001];
        c.fee_type = FeeType::Home;
        let mut o = order_100(OrderSide::Buy, false);
        o.status = OrderStatus::Filled;
        o.execute_price = dec![100];
        o.execute_size = dec![1];
        o.apply_simulated_fee(&c);
        o.update_balance(&c);
        assert_eq!(o.commission_home, dec![0.1]);
        assert_eq!(o.home_change, dec![-100.1]);
        assert_eq!(o.free_home_change, dec![-100.1]);
        assert_balanced(&o);

        c.fee_type = FeeType::Foreign;
        let mut o = order_100(OrderSide::Buy, false);
        o.status = OrderStatus::Filled;
        o.execute_price = dec![100];
        o.execute_size = dec![1];
        o.apply_simulated_fee(&c);
        o.update_balance(&c);
        assert_eq!(o.commission_foreign, dec![0.001]);
        assert_eq!(o.foreign_change, dec![0.999]);
        assert_balanced(&o);

        // New and canceled orders pay nothing.
        let mut o = order_100(OrderSide::Buy, true);
        o.apply_simulated_fee(&c);
        assert_eq!(o.commission, dec![0]);
    }

    #[test]
    fn test_order_calncel_update_balance() {
        let mut order = create_order();
        let market_config = create_config();

        order.status = OrderStatus::Canceled;
        order.order_side = OrderSide::Buy;
        order.order_price = dec![1234.5];
        order.order_size = dec![0.0001];
        order.is_maker = true;
        order.update_balance(&market_config);

        assert_eq!(order.home_change, dec![0.0]);
        assert_eq!(order.foreign_change, dec![0.0]);

        assert_eq!(order.free_home_change, dec![0.12345]);
        assert_eq!(order.free_foreign_change, dec![0.0]);

        assert_eq!(order.lock_home_change, dec![-0.12345]);
        assert_eq!(order.lock_foreign_change, dec![0.0]);

        order.order_side = OrderSide::Sell;
        order.update_balance(&market_config);
        assert_eq!(order.free_home_change, dec![0.0]);
        assert_eq!(order.free_foreign_change, dec![0.0001]);

        assert_eq!(order.lock_home_change, dec![0.0]);
        assert_eq!(order.lock_foreign_change, dec![-0.0001]);
    }


    #[test]
    fn test_csv() {
        init_debug_log();

        let price: f64 = "0.0".parse().unwrap();
        log::debug!("price {}", price);

        let header = Trade::csv_header();
        log::debug!("header = {}", header);

        let mut trade = Trade::default();
        trade.id = "test id".to_string();

        let csv = trade.to_csv();

        log::debug!("trade= {}", csv);
        
        let csv2 = Trade::from_csv(csv);
        log::debug!("csv= {} {:?}", csv2.to_csv(), csv2);

    }
    
    #[test]
    fn test_log_status() {
        let log_status = LogStatus::UnFixStart.to_string();
        println!("{}", log_status);

        assert_eq!(LogStatus::UnFixStart, LogStatus::from(log_status.as_str()));

    }

    #[test]
    fn test_convert_klines() {
        let kline = Kline::new(
            1_000_000_000,
            dec![10.0],
            dec![12.5],
            dec![9.3],
            dec![10.1],
            dec![39.1]
        );

        let v_trade = kline.extract_to_trades(40);

        println!("{:?}", v_trade);

        println!("{:?}", v_trade[0].size +v_trade[1].size +v_trade[2].size +v_trade[3].size);
    }
}

