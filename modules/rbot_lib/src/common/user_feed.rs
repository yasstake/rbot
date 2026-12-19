//! Exchange-instance scoped delivery. Private messages must not go to the public hub or UDP.
use super::{MarketConfig, MarketMessage};
use crossbeam_channel::{Receiver, Sender};
use std::sync::{Arc, Mutex, Weak};

struct Listener {
    category: String,
    symbol: String,
    sender: Sender<MarketMessage>,
}

pub struct UserSubscription {
    _listener: Arc<Listener>,
    pub receiver: Receiver<MarketMessage>,
}

#[derive(Clone, Default)]
#[pyo3::pyclass(skip_from_py_object)]
pub struct UserFeed {
    listeners: Arc<Mutex<Vec<Weak<Listener>>>>,
}

impl UserFeed {
    pub fn subscribe(&self, market: &MarketConfig) -> UserSubscription {
        let (sender, receiver) = crossbeam_channel::unbounded();
        let listener = Arc::new(Listener {
            category: market.trade_category.clone(),
            symbol: market.trade_symbol.clone(),
            sender,
        });
        let mut listeners = self.listeners.lock().unwrap();
        listeners.retain(|l| l.strong_count() != 0);
        listeners.push(Arc::downgrade(&listener));
        UserSubscription {
            _listener: listener,
            receiver,
        }
    }

    pub fn publish(&self, message: MarketMessage) {
        self.listeners.lock().unwrap().retain(|weak| {
            let Some(listener) = weak.upgrade() else {
                return false;
            };
            let matches = match &message {
                // Client ID checks happen in Session, which also knows Bitbank's local IDs.
                MarketMessage::Order(o) => {
                    o.category == listener.category && o.symbol == listener.symbol
                }
                MarketMessage::Fee(f) => listener.category == "spot" && f.symbol == listener.symbol,
                MarketMessage::Account(_) => true,
                _ => false,
            };
            !matches || listener.sender.send(message.clone()).is_ok()
        });
    }
}

#[test]
fn capabilities_private_feed_isolates_accounts_and_markets() {
    use super::{AccountCoins, Order};
    let a = UserFeed::default();
    let b = UserFeed::default();
    let mut cfg = MarketConfig::default();
    cfg.trade_category = "spot".into();
    let btc = a.subscribe(&cfg);
    let other_account = b.subscribe(&cfg);
    let order = Order {
        symbol: cfg.trade_symbol.clone(),
        category: cfg.trade_category.clone(),
        ..Default::default()
    };
    cfg.trade_category = "other".into();
    let other_market = a.subscribe(&cfg);
    a.publish(MarketMessage::Order(order));
    assert!(matches!(
        btc.receiver.try_recv(),
        Ok(MarketMessage::Order(_))
    ));
    a.publish(MarketMessage::Fee(super::TradeFee {
        symbol: cfg.trade_symbol.clone(),
        order_id: "42".into(),
        trade_id: "99".into(),
        price: 100.into(),
        base: 0.into(),
        quote: 1.into(),
    }));
    assert!(matches!(btc.receiver.try_recv(), Ok(MarketMessage::Fee(_))));
    assert!(other_market.receiver.is_empty());
    a.publish(MarketMessage::Account(AccountCoins::default()));
    assert!(matches!(
        btc.receiver.try_recv(),
        Ok(MarketMessage::Account(_))
    ));
    assert!(matches!(
        other_market.receiver.try_recv(),
        Ok(MarketMessage::Account(_))
    ));
    assert!(other_account.receiver.is_empty());
}
