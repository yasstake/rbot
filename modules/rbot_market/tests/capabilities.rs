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
