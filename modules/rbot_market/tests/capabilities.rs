#[path = "../examples/read_only.rs"]
mod read_only;

use rbot_lib::{
    common::{ExchangeConfig, MarketConfig, Order, OrderSide, OrderType},
    net::{
        Capabilities, Capability::*, RestApi, RestDispatch, RestPage, Support, UnsupportedOperation,
    },
};
use rbot_market::{OrderInterfaceImpl, StreamDispatch};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::cell::Cell;

async fn check_snapshot_adapter(api: &impl RestApi, config: &MarketConfig) -> anyhow::Result<()> {
    let caps = api.capabilities(Some(config));
    for &op in rbot_lib::net::Capability::ALL {
        assert_eq!(
            caps.support(op) == Support::Supported,
            op == BoardSnapshot,
            "{op:?}"
        );
    }
    let board = api.get_board_snapshot(config).await?;
    assert!(board.snapshot);
    assert_eq!(board.bids[0].price, dec!(100));
    assert_eq!(board.asks[0].price, dec!(101));
    for kind in [OrderType::Limit, OrderType::Market] {
        let err = api
            .new_order(config, OrderSide::Buy, dec!(100), dec!(1), kind, None)
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<UnsupportedOperation>().unwrap().support,
            Support::Unverified
        );
    }
    assert!(api
        .get_account()
        .await
        .unwrap_err()
        .is::<UnsupportedOperation>());
    assert!(api
        .cancel_order(config, "42")
        .await
        .unwrap_err()
        .is::<UnsupportedOperation>());
    assert!(api
        .open_orders(config)
        .await
        .unwrap_err()
        .is::<UnsupportedOperation>());
    Ok(())
}

#[tokio::test]
async fn read_only_contract() -> anyhow::Result<()> {
    check_snapshot_adapter(&read_only::ReadOnly, &read_only::market()).await
}

// The hooks are the transport boundary. There is no HTTP or WS client in this fixture.
#[derive(Default)]
struct Probe {
    enabled: bool,
    stream: bool,
    sends: Cell<u32>,
    connections: u32,
}
impl RestApi for Probe {
    fn get_exchange(&self) -> ExchangeConfig {
        read_only::ReadOnly.get_exchange()
    }
    fn capabilities(&self, config: Option<&MarketConfig>) -> Capabilities {
        let caps = Capabilities::new("example", config)
            .enable(&[LimitOrder, Klines])
            .reject(ClientOrderId, "no client IDs")
            .reject(TradesRange, "use candles");
        if self.stream {
            caps.enable(&[UserStream])
        } else {
            caps
        }
    }
    async fn send_new_order(
        &self,
        _: RestDispatch,
        config: &MarketConfig,
        side: OrderSide,
        price: Decimal,
        size: Decimal,
        kind: OrderType,
        client_id: Option<&str>,
    ) -> anyhow::Result<Vec<Order>> {
        self.sends.set(self.sends.get() + 1);
        assert_eq!(config.trade_symbol, "btc_jpy");
        assert_eq!(
            (side, price, size, kind, client_id),
            (OrderSide::Buy, dec!(100), dec!(1), OrderType::Limit, None)
        );
        Ok(vec![])
    }
    async fn send_get_trades(
        &self,
        _: RestDispatch,
        _: &MarketConfig,
        _: i64,
        _: i64,
        _: &RestPage,
    ) -> anyhow::Result<(Vec<rbot_lib::common::Trade>, RestPage)> {
        self.sends.set(self.sends.get() + 1);
        Ok((vec![], RestPage::Done))
    }
}

impl OrderInterfaceImpl<Probe> for Probe {
    fn get_restapi(&self) -> &Probe {
        self
    }
    fn set_enable_order_feature(&mut self, value: bool) {
        self.enabled = value;
    }
    fn get_enable_order_feature(&self) -> bool {
        self.enabled
    }
    async fn connect_user_stream(&mut self, _: StreamDispatch) -> anyhow::Result<()> {
        self.connections += 1;
        Ok(())
    }
}

#[tokio::test]
async fn refusal_precedes_transport_and_retry() -> anyhow::Result<()> {
    let mut probe = Probe::default();
    let config = read_only::market();
    probe.set_enable_order_feature(true);
    let err = probe
        .limit_order(&config, "Buy", dec!(100), dec!(1), Some("id"))
        .await
        .unwrap_err();
    let refusal = err.downcast_ref::<UnsupportedOperation>().unwrap();
    assert_eq!(refusal.operation, ClientOrderId);
    assert!(err
        .to_string()
        .contains("BTC/JPY client_order_id [unsupported] no client IDs"));
    assert!(probe
        .market_order(&config, "Buy", dec!(1), None)
        .await
        .unwrap_err()
        .is::<UnsupportedOperation>());
    assert!(probe
        .get_trades(&config, 0, 1, &RestPage::New)
        .await
        .unwrap_err()
        .is::<UnsupportedOperation>());
    assert!(probe
        .async_start_user_stream()
        .await
        .unwrap_err()
        .is::<UnsupportedOperation>());
    let err = probe
        .new_order(
            &config,
            OrderSide::Unknown,
            dec!(100),
            dec!(1),
            OrderType::Limit,
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "unknown order side");
    assert_eq!((probe.sends.get(), probe.connections), (0, 0));
    let caps = probe.capabilities(Some(&config));
    assert_eq!(caps.backfill()?, Klines);
    assert_eq!(caps.enable(&[TradesRange]).backfill()?, TradesRange);
    probe
        .limit_order(&config, "Buy", dec!(100), dec!(1), None)
        .await?;
    probe.stream = true;
    probe.async_start_user_stream().await?;
    assert_eq!((probe.sends.get(), probe.connections), (1, 1));
    Ok(())
}

#[tokio::test]
async fn subscription_failure_does_not_start_publisher() {
    let result = rbot_market::ManagedStream::start(
        || async { anyhow::bail!("subscription refused") },
        |_: ()| async { panic!("unconfirmed feed was published") },
    )
    .await;
    assert!(matches!(result, Err(err) if err.to_string() == "subscription refused"));
}

#[tokio::test]
async fn disconnected_feed_waits_for_another_ack() -> anyhow::Result<()> {
    use std::{sync::Arc, time::Duration};
    use tokio::sync::{Notify, Semaphore};
    let permits = Arc::new(Semaphore::new(1));
    let disconnect = Arc::new(Notify::new());
    let feed = rbot_market::ManagedStream::start(
        {
            let permits = permits.clone();
            move || {
                let permits = permits.clone();
                async move {
                    permits.acquire().await?.forget();
                    Ok(())
                }
            }
        },
        {
            let disconnect = disconnect.clone();
            move |_| {
                let disconnect = disconnect.clone();
                async move { disconnect.notified().await }
            }
        },
    )
    .await?;
    assert!(feed.ready());
    disconnect.notify_one();
    tokio::time::timeout(Duration::from_secs(2), async {
        while feed.ready() {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    let slot = Some(feed);
    assert!(rbot_market::ManagedStream::running(&slot).is_err());
    permits.add_permits(1);
    tokio::time::timeout(Duration::from_secs(4), async {
        while !slot.as_ref().unwrap().ready() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert!(rbot_market::ManagedStream::running(&slot)?);
    Ok(())
}

mod depth {
    use super::*;
    use rbot_lib::common::{BoardTransfer, DepthPolicy, MultiMarketMessage, OrderBook};
    use rbot_market::{LiveDepth, ManagedStream};
    use std::sync::{Arc, RwLock};
    use tokio_stream::StreamExt;

    fn book(symbol: &str) -> Arc<RwLock<OrderBook>> {
        let mut config = MarketConfig::default();
        config.trade_symbol = symbol.into();
        Arc::new(RwLock::new(OrderBook::new(&config, 200)))
    }

    fn snapshot(id: u64) -> BoardTransfer {
        let mut b = delta(id, id);
        b.snapshot = true;
        b.insert_ask(&(dec!(105), dec!(2)));
        b
    }

    fn delta(start: u64, end: u64) -> BoardTransfer {
        let mut b = BoardTransfer::new();
        b.first_update_id = start;
        b.last_update_id = end;
        b.insert_bid(&(dec!(100), dec!(1)));
        b
    }

    fn updates(
        messages: Vec<BoardTransfer>,
    ) -> impl tokio_stream::Stream<Item = Result<MultiMarketMessage, String>> {
        tokio_stream::iter(
            messages
                .into_iter()
                .map(|m| Ok(MultiMarketMessage::Orderbook(m))),
        )
        .chain(tokio_stream::pending())
    }

    #[tokio::test]
    async fn range_replay_discards_stale_and_applies_overlap() -> anyhow::Result<()> {
        let board = book("range");
        let mut depth = LiveDepth::new(board.clone(), DepthPolicy::InclusiveRange);
        let first = delta(99, 100);
        let mut stale = delta(100, 101);
        stale.insert_ask(&(dec!(104), dec!(10)));
        let mut next = delta(101, 103);
        next.insert_bid(&(dec!(100), Decimal::ZERO));
        next.insert_bid(&(dec!(99), dec!(5)));
        let requests = Cell::new(0);
        depth
            .initialize(updates(vec![first, stale, next]), || async {
                requests.set(requests.get() + 1);
                assert!(board.read().unwrap().get_board_vec().is_err());
                if requests.get() == 1 {
                    Ok(snapshot(98))
                } else {
                    Ok(snapshot(102))
                }
            })
            .await?;
        assert_eq!(requests.get(), 2);
        {
            let b = board.read().unwrap();
            assert_eq!(b.get_last_update_id(), 103);
            assert_eq!(b.get_edge_price()?, (dec!(99), dec!(105)));
            b.apply_depth(DepthPolicy::InclusiveRange, &delta(101, 103))?;
            assert_eq!(b.get_edge_price()?, (dec!(99), dec!(105)));
        }
        drop(depth);
        assert!(board.read().unwrap().get_json(1).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn stream_snapshot_resets_and_allows_non_contiguous_ids() -> anyhow::Result<()> {
        let board = book("reset");
        let mut depth = LiveDepth::new(board.clone(), DepthPolicy::StreamSnapshot);
        depth
            .initialize(updates(vec![snapshot(55)]), || async {
                panic!("REST must not be used")
            })
            .await?;
        let b = board.read().unwrap();
        let mut next = delta(80, 80);
        next.insert_bid(&(dec!(102), dec!(5)));
        b.apply_depth(DepthPolicy::StreamSnapshot, &next)?;
        assert_eq!(b.get_edge_price()?.0, dec!(102));
        b.apply_depth(DepthPolicy::StreamSnapshot, &snapshot(1))?;
        assert_eq!(b.get_last_update_id(), 1);
        assert_eq!(b.get_edge_price()?.0, dec!(100));
        Ok(())
    }

    #[tokio::test]
    async fn delayed_whole_replays_only_newer_deltas() -> anyhow::Result<()> {
        let board = book("buffered");
        let mut depth = LiveDepth::new(board.clone(), DepthPolicy::BufferedSnapshot);
        let mut five = delta(5, 5);
        five.insert_bid(&(dec!(104), dec!(1)));
        let mut six = delta(6, 6);
        six.insert_bid(&(dec!(103), dec!(1)));
        let mut eight = delta(8, 8);
        eight.insert_bid(&(dec!(102), dec!(1)));
        depth
            .initialize(
                updates(vec![delta(3, 3), five, six, eight, snapshot(5)]),
                || async { panic!("unexpected REST") },
            )
            .await?;
        let edge = || board.read().unwrap().get_edge_price().unwrap().0;
        assert_eq!(edge(), dec!(103));
        depth.apply(snapshot(6))?;
        assert_eq!(edge(), dec!(102));
        assert_eq!(board.read().unwrap().depth_update_id(), Some(8));
        depth.apply(snapshot(9))?;
        depth.apply(snapshot(5))?;
        assert_eq!(edge(), dec!(100));
        assert_eq!(board.read().unwrap().depth_update_id(), Some(9));
        Ok(())
    }

    #[test]
    fn non_contiguous_sequences_and_invalid_updates() -> anyhow::Result<()> {
        let board = book("monotonic");
        let b = board.read().unwrap();
        let policy = DepthPolicy::BufferedSnapshot;
        b.install_depth(policy, &snapshot(45), &[delta(97, 97), delta(70, 70)])?;
        assert_eq!(b.get_last_update_id(), 97);
        let mut crossed = delta(101, 101);
        crossed.insert_bid(&(dec!(106), dec!(1)));
        assert!(b.apply_depth(policy, &crossed).is_err());
        assert!(!b.depth_ready());
        assert!(b.to_binary().is_err());
        assert!(b.get_edge_price().is_err());
        assert!(b.apply_depth(policy, &delta(102, 102)).is_err());
        assert!(b.install_depth(policy, &delta(1, 1), &[]).is_err());
        assert!(b.install_depth(policy, &snapshot(0), &[]).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn gap_forces_reconnect_and_fresh_snapshot() -> anyhow::Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::time::{sleep, timeout, Duration};
        let board = book("reconnect");
        let counter = Arc::new(AtomicUsize::new(0));
        let stream = ManagedStream::start(
            {
                let board = board.clone();
                let counter = counter.clone();
                move || {
                    let count = counter.fetch_add(1, Ordering::SeqCst);
                    let mut depth = LiveDepth::new(board.clone(), DepthPolicy::InclusiveRange);
                    async move {
                        let id = if count == 0 { 10 } else { 50 };
                        depth
                            .initialize(updates(vec![delta(id, id)]), || async { Ok(snapshot(id)) })
                            .await?;
                        Ok((count, depth))
                    }
                }
            },
            |(count, depth)| async move {
                let (_rx_sender, _rx) = rbot_lib::db::TradeSender::channel();
                let messages = if count == 0 {
                    vec![delta(12, 14)]
                } else {
                    vec![delta(51, 51)]
                };
                rbot_market::publish_market_stream(
                    MarketConfig::default(),
                    _rx_sender,
                    depth,
                    updates(messages),
                )
                .await;
            },
        )
        .await?;
        timeout(Duration::from_secs(4), async {
            while stream.ready() {
                tokio::task::yield_now().await;
            }
            assert!(board.read().unwrap().get_board_vec().is_err());
            while !stream.ready() || board.read().unwrap().get_last_update_id() != 51 {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        assert_eq!(counter.load(Ordering::SeqCst), 2);
        Ok(())
    }
}

#[tokio::test]
async fn invalid_orders_never_reach_transport() -> anyhow::Result<()> {
    let mut probe = Probe::default();
    probe.set_enable_order_feature(true);
    let mut c = read_only::market();
    c.price_unit = dec!(0.25);
    c.size_unit = dec!(0.05);
    c.min_size = dec!(0.1);
    c.min_cost = Some(dec!(100));
    for (p, q, reason) in [
        (dec!(100.1), dec!(1), "price_unit"),
        (dec!(100), dec!(1.01), "size_unit"),
        (dec!(100), dec!(0.05), "min_size"),
        (dec!(99.75), dec!(1), "min_cost"),
        (dec!(0), dec!(1), "positive"),
        (dec!(100), dec!(-1), "positive"),
    ] {
        let error = probe
            .new_order(&c, OrderSide::Buy, p, q, OrderType::Limit, None)
            .await
            .unwrap_err();
        assert!(error.to_string().contains(reason), "{error}");
        assert!(probe.limit_order(&c, "Sell", p, q, None).await.is_err());
    }
    assert_eq!(probe.sends.get(), 0);
    probe
        .limit_order(&c, "Buy", dec!(100), dec!(1), None)
        .await?;
    assert_eq!(probe.sends.get(), 1);
    c.contract_size = Some(dec!(0.1));
    assert!(c.check_limit(OrderSide::Buy, dec!(100), dec!(1)).is_err());
    c.check_limit(OrderSide::Buy, dec!(100), dec!(10))?;
    assert!(c.check_cost(Decimal::MAX, dec!(100)).is_err());
    c.price_unit = Decimal::ZERO;
    assert!(c.round_price(dec!(1)).is_err());
    assert!(c.check_limit(OrderSide::Buy, dec!(100), dec!(10)).is_err());
    Ok(())
}

#[test]
fn market_min_cost_uses_synchronized_executable_side() -> anyhow::Result<()> {
    use rbot_lib::common::{BoardTransfer, DepthPolicy, OrderBook};
    let mut c = read_only::market();
    c.trade_symbol = "market_min_cost".into();
    c.min_cost = Some(dec!(100));
    let buy = || c.check_live_order(OrderSide::Buy, None, dec!(1), false);
    assert!(buy().is_err());
    let book = OrderBook::with_environment(&c, 10, Some(false));
    assert!(buy().is_err());
    let mut snapshot = BoardTransfer::new();
    snapshot.snapshot = true;
    snapshot.last_update_id = 1;
    snapshot.insert_bid(&(dec!(99), dec!(10)));
    snapshot.insert_ask(&(dec!(100), dec!(10)));
    book.install_depth(DepthPolicy::StreamSnapshot, &snapshot, &[])?;
    buy()?;
    assert!(c
        .check_live_order(OrderSide::Buy, None, dec!(1), true)
        .unwrap_err()
        .to_string()
        .contains("environment"));
    assert!(c
        .check_live_order(OrderSide::Sell, None, dec!(1), false)
        .unwrap_err()
        .to_string()
        .contains("min_cost"));
    book.invalidate_depth();
    assert!(buy().is_err());
    Ok(())
}
