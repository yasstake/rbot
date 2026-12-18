use crossbeam_channel::Sender;
use rbot_lib::{
    common::{MarketConfig, MarketMessage, MultiMarketMessage, OrderBook, Trade, MARKET_HUB},
    net::BroadcastMessage,
};
use std::sync::{Arc, RwLock};
use tokio_stream::{Stream, StreamExt};

pub async fn publish_market_stream(
    config: MarketConfig,
    db: Sender<Vec<Trade>>,
    board: Arc<RwLock<OrderBook>>,
    stream: impl Stream<Item = Result<MultiMarketMessage, String>>,
) {
    let hub = MARKET_HUB.open_channel();
    tokio::pin!(stream);
    while let Some(message) = stream.next().await {
        match message {
            Ok(MultiMarketMessage::Trade(trades)) => {
                if let Err(err) = db.send(trades.clone()) {
                    log::error!("DB channel: {err}");
                }
                for trade in trades {
                    if let Err(err) = hub.send(BroadcastMessage {
                        exchange: config.exchange_name.clone(),
                        category: config.trade_category.clone(),
                        symbol: config.trade_symbol.clone(),
                        msg: MarketMessage::Trade(trade),
                    }) {
                        log::error!("Market hub: {err}");
                    }
                }
            }
            Ok(MultiMarketMessage::Orderbook(update)) => {
                board.write().unwrap().update(&update);
            }
            Ok(MultiMarketMessage::Control(control)) if !control.status => {
                log::error!("Market stream: {control:?}");
            }
            Err(err) => log::error!("Market stream: {err}"),
            _ => {}
        }
    }
}

pub async fn publish_user_stream(
    exchange: String,
    stream: impl Stream<Item = Result<MultiMarketMessage, String>>,
) {
    let hub = MARKET_HUB.open_channel();
    tokio::pin!(stream);
    while let Some(message) = stream.next().await {
        match message {
            Ok(MultiMarketMessage::Order(orders)) => {
                for order in orders {
                    let _ = hub.send(BroadcastMessage {
                        exchange: exchange.clone(),
                        category: order.category.clone(),
                        symbol: order.symbol.clone(),
                        msg: MarketMessage::Order(order),
                    });
                }
            }
            Ok(MultiMarketMessage::Account(account)) => {
                let _ = hub.send(BroadcastMessage {
                    exchange: exchange.clone(),
                    category: String::new(),
                    symbol: String::new(),
                    msg: MarketMessage::Account(account),
                });
            }
            Err(err) => log::error!("User stream: {err}"),
            _ => {}
        }
    }
}
