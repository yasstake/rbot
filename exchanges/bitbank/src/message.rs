use std::str::FromStr as _;

use rbot_lib::common::{
    string_to_decimal, AccountCoins, BoardItem, BoardTransfer, Coin, Kline, LogStatus, MicroSec, MultiMarketMessage, Order, OrderSide, OrderStatus, OrderType, Trade
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{self, Deserialize, Serialize};
use serde_json::{self, Value};

// {"transaction_id":1173302044,"side":"sell","price":"9097038","amount":"0.1000","executed_at":1724716801484}

pub fn bitbank_timestamp_to_microsec(timestamp: i64) -> MicroSec {
    timestamp * 1_000
}

pub fn bitbank_order_status_to_order_status(status: &str) -> OrderStatus {
    match status {
        "FULLY_FILLED" => OrderStatus::Filled,
        "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
        "UNFILLED" | "WAITING" => OrderStatus::New,
        "CANCELED_UNFILLED" | "CANCELED_PARTIALLY_FILLED" => OrderStatus::Canceled,
        "REJECTED" => OrderStatus::Rejected,
        _ => OrderStatus::Unknown,
    }
}

#[derive(Serialize, Deserialize, Debug)]
pub struct BitbankRestResponse {
    pub success: i64,
    pub data: Value,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct BitbankWithdrawalFee {
    #[serde(default)]
    pub min: Option<String>,
    #[serde(default)]
    pub max: Option<String>,
    #[serde(default)]
    pub under: Option<String>,
    #[serde(default)]
    pub over: Option<String>,
    #[serde(default)]
    pub threshold: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct BitbankNetwork {
    pub asset: String,
    pub network: String,
    pub stop_deposit: bool,
    pub stop_withdrawal: bool,
    pub withdrawal_fee: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct BitbankAsset {
    pub asset: String,
    #[serde(deserialize_with = "string_to_decimal")]
    pub free_amount: Decimal,
    pub amount_precision: i64,
    #[serde(deserialize_with = "string_to_decimal")]
    pub onhand_amount: Decimal,
    #[serde(deserialize_with = "string_to_decimal")]
    pub locked_amount: Decimal,
    #[serde(deserialize_with = "string_to_decimal")]
    pub withdrawing_amount: Decimal,
    pub withdrawal_fee: BitbankWithdrawalFee,
    pub stop_deposit: bool,
    pub stop_withdrawal: bool,
    #[serde(default)]
    pub network_list: Option<Vec<BitbankNetwork>>,
    pub collateral_ratio: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct BitbankAssets {
    pub assets: Vec<BitbankAsset>,
}

impl From<BitbankAsset> for Coin {
    fn from(val: BitbankAsset) -> Self {
        Coin {
            symbol: val.asset,
            volume: val.free_amount + val.locked_amount,
            free: val.free_amount,
            locked: val.locked_amount,
        }
    }
}

impl From<BitbankAssets> for AccountCoins {
    fn from(val: BitbankAssets) -> Self {
        let mut coins: Vec<Coin> = vec![];

        for asset in val.assets {
            coins.push(asset.into());
        }

        AccountCoins{coins}
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct BitbankOrder {
    pub order_id: i64,
    pub pair: String,
    pub side: String,
    pub position_side: Option<String>,
    #[serde(rename = "type")]
    pub order_type: String,
    #[serde(deserialize_with = "string_to_decimal")]
    pub start_amount: Decimal,
    #[serde(deserialize_with = "string_to_decimal")]
    pub remaining_amount: Decimal,
    #[serde(deserialize_with = "string_to_decimal")]
    pub executed_amount: Decimal,
    #[serde(default, deserialize_with = "string_to_decimal")]
    pub price: Decimal,
    #[serde(default)]
    pub post_only: bool,
    pub user_cancelable: bool,
    #[serde(deserialize_with = "string_to_decimal")]
    pub average_price: Decimal,
    pub ordered_at: i64,
    pub executed_at: Option<i64>,
    pub canceled_at: Option<i64>,
    pub expire_at: Option<i64>,
    //#[serde(deserialize_with = "string_to_decimal")]
    // pub trigger_price: Decimal,
    pub status: String,
}

pub fn bitbank_order_status(status: &str) -> OrderStatus {
    match status {
        //注文ステータス: INACTIVE 非アクティブ, UNFILLED 注文中, PARTIALLY_FILLED 注文中(一部約定), FULLY_FILLED 約定済み, CANCELED_UNFILLED 取消済, CANCELED_PARTIALLY_FILLED 取消済(一部約定)
        "INACTIVE" | "WAITING" => OrderStatus::New,
        "REJECTED" => OrderStatus::Rejected,
        "UNFILLED" => OrderStatus::New,
        "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
        "FULLY_FILLED" => OrderStatus::Filled,
        "CANCELED_UNFILLED" => OrderStatus::Canceled,
        "CANCELED_PARTIALLY_FILLED" => OrderStatus::Canceled,
        _ => {
            log::error!("unknown order status: {:?}", status);
            OrderStatus::Unknown
        }
    }
}

impl From<BitbankOrder> for Order {
    fn from(val: BitbankOrder) -> Self {
        let order_type = OrderType::from(&val.order_type);
        let order_side = OrderSide::from(&val.side);

        Order {
            category: "spot".to_string(),
            symbol: val.pair,
            create_time: bitbank_timestamp_to_microsec(val.ordered_at),
            status: bitbank_order_status(&val.status),
            order_id: val.order_id.to_string(),
            client_order_id: "".to_string(),
            order_side,
            order_type,
            order_price: val.price,
            order_size: val.start_amount,
            remain_size: val.remaining_amount,
            transaction_id: val.order_id.to_string(),
            update_time: bitbank_timestamp_to_microsec(val.canceled_at.or(val.executed_at).unwrap_or(val.ordered_at)),
            execute_price: val.average_price,
            execute_size: val.executed_amount,
            quote_vol: val.average_price * val.executed_amount,
            commission: dec![0.0],
            fee_detail: Default::default(),
            commission_asset: "".to_string(),
            is_maker: order_type.is_maker(),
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
}

#[derive(Serialize, Deserialize, Debug)]
pub struct BitbankCancelOrderData {
    pub success: i64,
    pub data: Value,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct BitbankDepth {
    pub asks: Vec<BoardItem>,
    pub bids: Vec<BoardItem>,
    #[serde(deserialize_with = "string_to_decimal")]
    pub asks_over: Decimal,
    #[serde(deserialize_with = "string_to_decimal")]
    pub bids_under: Decimal,
    #[serde(deserialize_with = "string_to_decimal")]
    pub asks_under: Decimal,
    #[serde(deserialize_with = "string_to_decimal")]
    pub bids_over: Decimal,
    #[serde(deserialize_with = "string_to_decimal")]
    pub ask_market: Decimal,
    #[serde(deserialize_with = "string_to_decimal")]
    pub bid_market: Decimal,
    pub timestamp: i64,
    #[serde(rename = "sequenceId")]
    #[serde(deserialize_with = "depth_id")]
    pub sequence_id: u64,
}

fn depth_id<'de, D: serde::Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
    match Value::deserialize(d)? {
        Value::String(s) => s.parse().map_err(serde::de::Error::custom),
        Value::Number(n) => n.as_u64().ok_or_else(|| serde::de::Error::custom("invalid depth ID")),
        _ => Err(serde::de::Error::custom("missing depth ID")),
    }
}

impl From<BitbankDepth> for BoardTransfer {
    fn from(val: BitbankDepth) -> Self {
        BoardTransfer {
            snapshot: true,
            last_update_time: bitbank_timestamp_to_microsec(val.timestamp),
            first_update_id: val.sequence_id,
            last_update_id: val.sequence_id,
            // The size of the orders beyond the levels sent.
            bids_complete: val.bids_under.is_zero(),
            asks_complete: val.asks_over.is_zero(),
            bids: val.bids,
            asks: val.asks,
        }
    }
}

impl From<BitbankRestResponse> for BoardTransfer {
    fn from(val: BitbankRestResponse) -> Self {
        let depth = serde_json::from_value::<BitbankDepth>(val.data.clone()).unwrap();
        depth.into()
    }
}

#[derive(Serialize, Deserialize, Debug)]
pub struct BitbankTransaction {
    transaction_id: i64,
    side: String,
    #[serde(deserialize_with = "string_to_decimal")]
    price: Decimal,
    #[serde(deserialize_with = "string_to_decimal")]
    #[serde(rename = "amount")]
    size: Decimal,
    #[serde(rename = "executed_at")]
    timestamp: i64,
}

impl From<BitbankRestResponse> for Vec<Trade> {
    fn from(val: BitbankRestResponse) -> Self {
        let transactions =
            serde_json::from_value::<Vec<BitbankTransaction>>(val.data["transactions"].clone())
                .unwrap();
        transactions
            .into_iter()
            .map(|t| t.into())
            .collect::<Vec<Trade>>()
    }
}

impl From<BitbankTransaction> for Trade {
    fn from(val: BitbankTransaction) -> Self {
        let timestamp = bitbank_timestamp_to_microsec(val.timestamp);
        let order_side = OrderSide::from(&val.side);
        let id = format!("{:?}", val.transaction_id);

        Trade {
            time: timestamp,
            order_side,
            price: val.price,
            size: val.size,
            status: LogStatus::FixArchiveBlock,
            id,
        }
    }
}

impl From<BitbankRestResponse> for Vec<Kline> {
    fn from(val: BitbankRestResponse) -> Self {
        let candlestick = &val.data["candlestick"][0]["ohlcv"];
        let mut klines: Vec<Kline> = Vec::new();

        for kline in candlestick.as_array().unwrap() {
            let open = Decimal::from_str(kline[0].as_str().unwrap()).unwrap();
            let high = Decimal::from_str(kline[1].as_str().unwrap()).unwrap();
            let low = Decimal::from_str(kline[2].as_str().unwrap()).unwrap();
            let close = Decimal::from_str(kline[3].as_str().unwrap()).unwrap();
            let volume = Decimal::from_str(kline[4].as_str().unwrap()).unwrap();
            let timestamp = bitbank_timestamp_to_microsec(kline[5].as_i64().unwrap());

            klines.push(Kline {
                open,
                high,
                low,
                close,
                volume,
                timestamp,
            });
        }

        klines
    }
}


#[derive(Debug, Serialize, Deserialize)]
pub struct BitbankPrivateStreamKey {
    pub pubnub_channel: String,
    pub pubnub_token: String,
}


#[derive(Debug, Serialize, Deserialize)]
pub struct BitbankPublicWsMessage {
    pub room_name: String,
    pub data: BitbankPublicWsMessageData,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum BitbankPublicWsMessageData {
    Board(BitbankDepth),
    Snapshot(BitbankSnapshot),
    Transactions(BitbankTransactions),
}

impl BitbankPublicWsMessage {
    pub fn from_str(message: &str) -> anyhow::Result<Self> {
        let message: Vec<Value> = json5::from_str(message)?;

        let message = message.get(1).ok_or_else(|| anyhow::anyhow!("missing event"))?;
        let room_name = message["room_name"].as_str()
            .ok_or_else(|| anyhow::anyhow!("missing room name"))?;
        let data = &message["message"]["data"];

        if room_name.starts_with("depth_diff_") {
            let depth_diff = serde_json::from_value::<BitbankSnapshot>(data.clone())?;
            Ok(
                BitbankPublicWsMessage {
                    room_name: room_name.to_string(),
                    data: BitbankPublicWsMessageData::Snapshot(depth_diff),
                }
            )
        }
        else if room_name.starts_with("depth_whole_") {
            let depth_whole = serde_json::from_value::<BitbankDepth>(data.clone())?;
            Ok(
                BitbankPublicWsMessage {
                    room_name: room_name.to_string(),
                    data: BitbankPublicWsMessageData::Board(depth_whole),
                }
            )
        }
        else if room_name.starts_with("transactions_") {
            let transactions = serde_json::from_value::<BitbankTransactions>(data.clone())?;
            Ok(
                BitbankPublicWsMessage {
                    room_name: room_name.to_string(),
                    data: BitbankPublicWsMessageData::Transactions(transactions),
                }
            )
        }
        else {
            Err(anyhow::anyhow!("Invalid room name: {}", room_name))
        }
    }
}




#[derive(Debug, Serialize, Deserialize)]
pub struct BitbankTransactions{
    pub transactions: Vec<BitbankTransaction>,
}


#[derive(Debug, Serialize, Deserialize)]

pub struct BitbankSnapshot {
    #[serde(rename = "b")]
    pub bids: Vec<BoardItem>,
    #[serde(rename = "a")]
    pub asks: Vec<BoardItem>,
    #[serde(rename = "ao")]
    pub asks_over: Option<String>,
    #[serde(rename = "bu")]
    pub bids_under: Option<String>,
    #[serde(rename = "am")]
    pub ask_market: Option<String>,
    #[serde(rename = "bm")]
    pub bid_market: Option<String>,
    #[serde(rename = "t")]
    pub timestamp: i64,
    #[serde(rename = "s")]
    #[serde(deserialize_with = "depth_id")]
    pub sequence_id: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct BitbankAssetUpdate {
    pub asset: String,
    #[serde(rename = "amountPrecision")]
    pub amount_precision: i64,
    #[serde(rename = "freeAmount")]
    #[serde(deserialize_with = "string_to_decimal")]
    pub free_amount: Decimal,
    #[serde(rename = "lockedAmount")]
    #[serde(deserialize_with = "string_to_decimal")]
    pub locked_amount: Decimal,
    #[serde(rename = "onhandAmount")]
    #[serde(deserialize_with = "string_to_decimal")]
    pub onhand_amount: Decimal,
    #[serde(rename = "withdrawingAmount")]
    #[serde(deserialize_with = "string_to_decimal")]
    pub withdrawing_amount: Decimal,
}

impl From<BitbankAssetUpdate> for Coin {
    fn from(val: BitbankAssetUpdate) -> Self {
        Coin {
            symbol: val.asset,
            volume: val.free_amount + val.locked_amount,
            free: val.free_amount,
            locked: val.locked_amount,
        }
    }
}


pub type BitbankSpotOrder = BitbankOrder;

#[derive(Debug, Serialize, Deserialize)]
pub struct BitbankOrderInvalidation {
    pub order_id: Vec<i64>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct BitbankSpotTrade {
    pub amount: String,
    pub executed_at: i64,
    pub fee_amount_base: Decimal,
    pub fee_amount_quote: Decimal,
    pub fee_occurred_amount_quote: String,
    pub maker_taker: String,
    pub order_id: i64,
    pub pair: String,
    pub price: Decimal,
    pub position_side: Option<String>,
    pub side: String,
    pub trade_id: i64,
    #[serde(rename = "type")]
    pub trade_type: String,
    pub profit_loss: Option<String>,
    pub interest: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "method")]
pub enum BitbankPrivateWsMessage {
    #[serde(rename = "asset_update")]
    AssetUpdate { params: Vec<BitbankAssetUpdate> },
    
    #[serde(rename = "spot_order_new")]
    SpotOrderNew { params: Vec<BitbankSpotOrder> },
    
    #[serde(rename = "spot_order")]
    SpotOrder { params: Vec<BitbankSpotOrder> },
    
    #[serde(rename = "spot_trade")]
    SpotTrade { params: Vec<BitbankSpotTrade> },

    #[serde(rename = "spot_order_invalidation")]
    SpotOrderInvalidation { params: BitbankOrderInvalidation },
}


impl From<BitbankPublicWsMessage> for MultiMarketMessage {
    fn from(val: BitbankPublicWsMessage) -> Self {
        match val.data {
            BitbankPublicWsMessageData::Board(board) => MultiMarketMessage::Orderbook(board.into()),
            BitbankPublicWsMessageData::Snapshot(diff) => MultiMarketMessage::Orderbook(BoardTransfer {
                snapshot: false,
                last_update_time: bitbank_timestamp_to_microsec(diff.timestamp),
                first_update_id: diff.sequence_id,
                last_update_id: diff.sequence_id,
                bids: diff.bids,
                asks: diff.asks,
                ..Default::default()
            }),
            BitbankPublicWsMessageData::Transactions(transactions) => {
                let trades: Vec<Trade> = transactions.transactions.into_iter()
                    .map(|t| Trade {
                        time: bitbank_timestamp_to_microsec(t.timestamp),
                        order_side: OrderSide::from(&t.side),
                        price: t.price,
                        size: t.size,
                        status: LogStatus::UnFix,
                        id: format!("{:?}", t.transaction_id),
                    })
                    .collect();
                MultiMarketMessage::Trade(trades)
            }
        }
    }
}



impl From<BitbankPrivateWsMessage> for MultiMarketMessage {
    fn from(val: BitbankPrivateWsMessage) -> Self {
        match val {
            BitbankPrivateWsMessage::AssetUpdate { params } => {
                let coins = params.into_iter()
                    .map(|a| Coin {
                        symbol: a.asset,
                        volume: a.free_amount + a.locked_amount,
                        free: a.free_amount,
                        locked: a.locked_amount,
                    })
                    .collect();
                MultiMarketMessage::Account(AccountCoins { coins })
            },
            BitbankPrivateWsMessage::SpotOrderNew { params }
            | BitbankPrivateWsMessage::SpotOrder { params } => {
                MultiMarketMessage::Order(params.into_iter().map(Into::into).collect())
            }
            BitbankPrivateWsMessage::SpotTrade { params } => {
                MultiMarketMessage::Fees(params.into_iter().map(|t| rbot_lib::common::TradeFee {
                    symbol: t.pair,
                    order_id: t.order_id.to_string(),
                    trade_id: t.trade_id.to_string(),
                    price: t.price,
                    base: t.fee_amount_base,
                    quote: t.fee_amount_quote,
                }).collect())
            }
            BitbankPrivateWsMessage::SpotOrderInvalidation { params } => {
                let orders = params.order_id.into_iter()
                    .map(|order_id| Order {
                        category: "spot".to_string(),
                        symbol: "".to_string(),
                        create_time: 0,
                        status: OrderStatus::Canceled,
                        order_id: order_id.to_string(),
                        client_order_id: "".to_string(),
                        order_side: OrderSide::Buy, // default value, actual value unknown
                        order_type: OrderType::Limit, // default value, actual value unknown
                        order_price: Decimal::ZERO,
                        order_size: Decimal::ZERO,
                        remain_size: Decimal::ZERO,
                        transaction_id: "".to_string(),
                        update_time: 0,
                        execute_price: Decimal::ZERO,
                        execute_size: Decimal::ZERO,
                        quote_vol: Decimal::ZERO,
                        commission: Decimal::ZERO,
                        fee_detail: Default::default(),
                        commission_asset: "".to_string(),
                        is_maker: false,
                        locks_funds: false,
                        message: "Order invalidated".to_string(),
                        commission_home: Decimal::ZERO,
                        commission_foreign: Decimal::ZERO,
                        home_change: Decimal::ZERO,
                        foreign_change: Decimal::ZERO,
                        free_home_change: Decimal::ZERO,
                        free_foreign_change: Decimal::ZERO,
                        lock_home_change: Decimal::ZERO,
                        lock_foreign_change: Decimal::ZERO,
                        open_position: Decimal::ZERO,
                        close_position: Decimal::ZERO,
                        position: Decimal::ZERO,
                        profit: Decimal::ZERO,
                        fee: Decimal::ZERO,
                        total_profit: Decimal::ZERO,
                        log_id: 0,
                    })
                    .collect();
                MultiMarketMessage::Order(orders)
            }
        }
    }
}





#[cfg(test)]
mod test_bitbank_message {
    use anyhow::anyhow;
    use rbot_lib::common::{BoardTransfer, Kline, Trade};
    use rust_decimal::Decimal;

    use crate::{
        BitbankAssets, BitbankPublicWsMessage, BitbankRestResponse
    };

    const MESSAGE: &str = r#"
    {"success":1,"data":{"transactions":[{"transaction_id":1173386862,"side":"buy","price":"8613303","amount":"0.0001","executed_at":1724803202489},{"transaction_id":1173386863,"side":"buy","price":"8613303","amount":"0.0006","executed_at":1724803203116}]}}
"#;

    #[test]
    fn test_parse_response() -> anyhow::Result<()> {
        let message = serde_json::from_str::<BitbankRestResponse>(MESSAGE)?;

        let trades: Vec<Trade> = message.into();
        println!("{:?}", trades);

        Ok(())
    }

    #[test]
    fn test_parse_board_snapshot() -> anyhow::Result<()> {
        const MESSAGE: &str = r#"
        {
            "success": 1,
            "data": {
                "asks": [["8613303", "0.0001"], ["8613302", "0.0002"]],
                "bids": [["8613304", "0.0003"], ["8613305", "0.0004"]],
                "asks_over": "0.0",
                "bids_under": "0.0",
                "asks_under": "0.0",
                "bids_over": "0.0",
                "ask_market": "0.0",
                "bid_market": "0.0",
                "timestamp": 1749634400000,
                "sequenceId": "1234567890"
            }
        }
        "#;
        let message = serde_json::from_str::<BitbankRestResponse>(MESSAGE)?;

        let board: BoardTransfer = message.into();

        println!("{:?}", board);

        Ok(())
    }

    #[tokio::test]
    async fn test_parse_klines() -> anyhow::Result<()> {
        const MESSAGE: &str = r#"
{"success":1,"data":{"candlestick":
    [{"type":"1min","ohlcv":[
        ["15479864","15502282","15479864","15501110","0.0910",1747612800000],
        ["15501109","15501109","15468579","15468579","0.1250",1747612860000],
        ["15311163","15311163","15311163","15311163","0.0000",1747699140000]]}],"timestamp":1747699143282}}
"#;

        let message = serde_json::from_str::<BitbankRestResponse>(MESSAGE)?;

        if message.success == 0 {
            return Err(anyhow!("get_klines error: {:?}", message.data));
        }

        let klines: Vec<Kline> = message.into();
        println!("{:?}", klines);

        Ok(())
    }

    const EVENT_MESSAGE: &str = r#"
        ["message",{"room_name":"depth_diff_xrp_jpy","message":{"data":{"a":[["328.342","200"],["328.437","0"],["328.442","0"],["328.340","560.4881"],["328.374","78.5429"],["328.459","9253.7732"],["328.454","371.4093"]],"b":[["328.245","200"],["328.253","0"],["328.251","1000"],["328.216","0"],["317.001","0"],["328.202","0"]],"t":1748176124581,"s":"25555832386","ao":"20249010.0488","bu":"56926540.4967"}}}]
    "#;

    #[test]
    fn test_parse_ws_depth() -> anyhow::Result<()> {
        let message = BitbankPublicWsMessage::from_str(EVENT_MESSAGE)?;
        println!("{:?}", message);
        Ok(())
    }

    #[test]
    fn test_parse_ws_room_message() -> anyhow::Result<()> {
        const EVENT_MESSAGE: &str = r#"
        ["message",{"room_name":"transactions_xrp_jpy","message":{"pid":851205254,"data":{"transactions":[{"transaction_id":34745047,"side":"sell","price":"26.930","amount":"4703.5671","executed_at":1570080162855},{"transaction_id":34745046,"side":"sell","price":"26.930","amount":"500.0000","executed_at":1570080162829},{"transaction_id":34745045,"side":"sell","price":"26.930","amount":"378.0000","executed_at":1570080162802},{"transaction_id":34745044,"side":"sell","price":"26.930","amount":"12.0000","executed_at":1570080162758},{"transaction_id":34745043,"side":"sell","price":"26.930","amount":"301.4874","executed_at":1570080162725}]}}}]
    "#;

        let message = BitbankPublicWsMessage::from_str(EVENT_MESSAGE)?;
        println!("{:?}", message);
        Ok(())
    }

    #[test]
    fn test_parse_ws_board_whole() -> anyhow::Result<()> {
        const EVENT_MESSAGE: &str = r#"
[
    "message",
    {
        "room_name": "depth_whole_xrp_jpy",
        "message": {
            "data": {
                "bids": [
                    [
                        "27.537",
                        "6211.6210"
                    ],
                    [
                        "27.523",
                        "875.3413"
                    ],
                ],
                "asks": [
                    [
                        "27.538",
                        "7233.6837"
                    ],
                    [
                        "27.540",
                        "19.4551"
                    ],
                ],
                "asks_over": "0.123",
                "bids_under": "0.123",
                "asks_under": "0",
                "bids_over": "0",
                "ask_market": "0",
                "bid_market": "0",
                "timestamp": 1568344476514,
                "sequenceId": "1234567890"
            }
        }
    }
]        
"#;

        let message = BitbankPublicWsMessage::from_str(EVENT_MESSAGE)?;
        println!("{:?}", message);
        Ok(())
    }

    #[test]
    fn test_parse_ws_snapshot() -> anyhow::Result<()> {
        const EVENT_MESSAGE: &str = r#"
["message",{"room_name":"depth_diff_xrp_jpy","message":{"data":{"a":[],"b":[["26.212","1000.0000"],["26.815","0"]],"t":1570080270100,"s":"1234567893"}}}]
        "#;
        let message = BitbankPublicWsMessage::from_str(EVENT_MESSAGE)?;
        println!("{:?}", message);
        Ok(())
    }


    #[test]
    fn test_parse_assets() -> anyhow::Result<()> {
        const ASSETS_JSON: &str = r#"{
            "assets": [
                {
                    "asset": "btc",
                    "free_amount": "0.0",
                    "amount_precision": 4,
                    "onhand_amount": "0.0",
                    "locked_amount": "0.0",
                    "withdrawing_amount": "0.0",
                    "withdrawal_fee": {
                        "min": "20.0",
                        "max": "50.0"
                    },
                    "stop_deposit": false,
                    "stop_withdrawal": false,
                    "network_list": [
                        {
                            "asset": "jpy",
                            "network": "jpy",
                            "stop_deposit": false,
                            "stop_withdrawal": false,
                            "withdrawal_fee": "0.0"
                        }
                    ],
                    "collateral_ratio": "0.0"
                },
                {
                    "asset": "jpy", 
                    "free_amount": "0.0",
                    "amount_precision": 4,
                    "onhand_amount": "0.0",
                    "locked_amount": "0.0", 
                    "withdrawing_amount": "0.0",
                    "withdrawal_fee": {
                        "under": "0.0",
                        "over": "0.0",
                        "threshold": "100000.0"
                    },
                    "stop_deposit": false,
                    "stop_withdrawal": false,
                    "collateral_ratio": "0.0"
                }
            ]
        }"#;

        let assets: BitbankAssets = serde_json::from_str(ASSETS_JSON)?;
        
        assert_eq!(assets.assets.len(), 2);
        let btc_asset = &assets.assets[0];
        assert_eq!(btc_asset.asset, "btc");
        assert_eq!(btc_asset.free_amount, Decimal::ZERO);
        assert_eq!(btc_asset.amount_precision, 4);
        assert_eq!(btc_asset.onhand_amount, Decimal::ZERO);
        assert_eq!(btc_asset.locked_amount, Decimal::ZERO);
        assert_eq!(btc_asset.withdrawing_amount, Decimal::ZERO);
        assert_eq!(btc_asset.withdrawal_fee.min, Some("20.0".to_string()));
        assert_eq!(btc_asset.withdrawal_fee.max, Some("50.0".to_string()));
        assert!(!btc_asset.stop_deposit);
        assert!(!btc_asset.stop_withdrawal);
        
        let network = btc_asset.network_list.as_ref().unwrap().first().unwrap();
        assert_eq!(network.asset, "jpy");
        assert_eq!(network.network, "jpy");
        assert_eq!(network.withdrawal_fee, "0.0");
        
        let jpy_asset = &assets.assets[1];
        assert_eq!(jpy_asset.asset, "jpy");
        assert_eq!(jpy_asset.free_amount, Decimal::ZERO);
        assert_eq!(jpy_asset.withdrawal_fee.under, Some("0.0".to_string()));
        assert_eq!(jpy_asset.withdrawal_fee.over, Some("0.0".to_string()));
        assert_eq!(jpy_asset.withdrawal_fee.threshold, Some("100000.0".to_string()));
        
        Ok(())
    }

}



#[test]
fn capabilities_bitbank_depth_sequence() {
    for id in [serde_json::json!("12345"),serde_json::json!(12345)] {
        let diff: BitbankSnapshot = serde_json::from_value(serde_json::json!({
            "s":id,"t":100,"b":[["10","0"]],"a":[]
        })).unwrap();
        assert_eq!(diff.sequence_id,12345);
        assert_eq!(diff.bids[0].size, Decimal::ZERO);
    }
    assert!(serde_json::from_str::<BitbankSnapshot>(r#"{"s":"bad","t":100,"b":[],"a":[]}"#).is_err());
}

#[test]
fn capabilities_bitbank_partial_cancel_and_trade_fee() {
    let raw = serde_json::json!({"order_id":42,"pair":"btc_jpy","side":"buy","type":"limit",
        "price":"100","start_amount":"1","executed_amount":"0.4","remaining_amount":"0.6",
        "average_price":"99","ordered_at":10,"executed_at":12,"canceled_at":14,
        "status":"CANCELED_PARTIALLY_FILLED","user_cancelable":false});
    let rest: BitbankOrder = serde_json::from_value(raw.clone()).unwrap();
    let ws: BitbankPrivateWsMessage = serde_json::from_value(serde_json::json!({
        "method":"spot_order","params":[raw]
    })).unwrap();
    let MultiMarketMessage::Order(orders) = ws.into() else { panic!() };
    let o = &orders[0];
    assert_eq!(o, &Into::<Order>::into(rest));
    assert_eq!(o.status, OrderStatus::Canceled);
    assert_eq!(o.update_time, 14000);
    assert_eq!(o.quote_vol, dec!(39.6));
    assert_eq!(o.remain_size, dec!(0.6));
    let ws: BitbankPrivateWsMessage = serde_json::from_value(serde_json::json!({
        "method":"spot_trade","params":[{"order_id":42,"trade_id":55,"pair":"btc_jpy",
            "side":"buy","type":"limit","executed_at":12,"price":"99","amount":"0.4",
            "fee_amount_base":"0.001","fee_amount_quote":"-0.1",
            "fee_occurred_amount_quote":"-0.1","maker_taker":"maker"}]
    })).unwrap();
    let MultiMarketMessage::Fees(fees) = ws.into() else { panic!() };
    assert_eq!(fees[0].base, dec!(0.001));
    assert_eq!(fees[0].quote, dec!(-0.1));
    assert_eq!(fees[0].trade_id, "55");
}
