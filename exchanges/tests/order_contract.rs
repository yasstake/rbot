//! Included only from each adapter's cfg(test) module. The transport is always
//! Replay. The real adapter contributes only capabilities and a JSON decoder.
use super::{capabilities, decode, CLIENT_IDS, EXCHANGE, FIXTURE, SYMBOL};
use anyhow::{ensure, Context, Result};
use rbot_lib::{
    common::{
        get_market_config, ExchangeConfig, MarketConfig, Order, OrderSide, OrderStatus, OrderType,
    },
    net::{Capabilities, Capability::*, RestApi, RestDispatch, Support, UnsupportedOperation},
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::Value;
use std::cell::{Cell, RefCell};

fn offline() -> ExchangeConfig {
    // Deserializing the inert config bypasses environment and credential lookup.
    serde_json::from_value(serde_json::json!({
        "exchange_name": EXCHANGE, "production": false,
        "public_api": "", "private_api": "", "public_ws": "", "private_ws": "",
        "history_web_base": "", "api_key": {"secret": ""}, "api_secret": {"secret": ""}
    }))
    .unwrap()
}

fn response(case: &str) -> Result<Value> {
    let fixture: Value = serde_json::from_str(FIXTURE)?;
    let mut raw = fixture["base"].clone();
    let changes = fixture[case].as_object().context("missing response case")?;
    raw.as_object_mut()
        .context("missing base")?
        .extend(changes.clone());
    Ok(raw)
}

#[derive(Default)]
struct Replay {
    calls: RefCell<Vec<&'static str>>,
    lose_reply: Cell<bool>,
}

impl RestApi for Replay {
    fn get_exchange(&self) -> ExchangeConfig {
        offline()
    }

    fn capabilities(&self, config: Option<&MarketConfig>) -> Capabilities {
        capabilities(&offline(), config)
    }

    async fn send_new_order(
        &self,
        _: RestDispatch,
        config: &MarketConfig,
        side: OrderSide,
        price: Decimal,
        size: Decimal,
        kind: OrderType,
        client: Option<&str>,
    ) -> Result<Vec<Order>> {
        self.calls.borrow_mut().push("new");
        ensure!(
            (side, price, size, kind) == (OrderSide::Buy, dec!(100), dec!(1), OrderType::Limit)
        );
        ensure!(client == CLIENT_IDS.then_some("agent-42"));
        if self.lose_reply.get() {
            anyhow::bail!("simulated lost acknowledgement");
        }
        Ok(vec![decode(config, response("new")?)?])
    }

    async fn send_lookup_order(
        &self,
        _: RestDispatch,
        config: &MarketConfig,
        _: &str,
        _: bool,
    ) -> Result<Option<Order>> {
        self.calls.borrow_mut().push("lookup");
        Ok(Some(decode(config, response("partial")?)?))
    }

    async fn send_cancel_order(
        &self,
        _: RestDispatch,
        config: &MarketConfig,
        id: &str,
    ) -> Result<Order> {
        self.calls.borrow_mut().push("cancel");
        ensure!(id == "42");
        Ok(decode(config, response("canceled")?)?)
    }
}

fn check(o: &Order, c: &MarketConfig, expected: OrderStatus, filled: Decimal) {
    assert_eq!(o.symbol, c.unified_symbol);
    assert_eq!(o.category, c.trade_category);
    assert_eq!(o.order_id, "42");
    assert_eq!(o.client_order_id, if CLIENT_IDS { "agent-42" } else { "" });
    assert_eq!(o.status, expected);
    assert_eq!(o.order_side, OrderSide::Buy);
    assert_eq!(o.order_type, OrderType::Limit);
    assert_eq!(o.order_price, dec!(100));
    assert_eq!(o.order_size, Decimal::ONE);
    assert_eq!(o.execute_size, filled);
    assert_eq!(o.remain_size, Decimal::ONE - filled);
    assert_eq!(o.quote_vol, dec!(99) * filled);
    if !filled.is_zero() {
        assert_eq!(o.execute_price, dec!(99));
    }
    assert_eq!(o.create_time, 1_735_689_600_000_000);
    assert!(o.update_time >= o.create_time);
}

#[tokio::test]
async fn capabilities_new_partial_cancel() -> Result<()> {
    let c = get_market_config(EXCHANGE, SYMBOL)?;
    let r = Replay::default();
    let caps = r.capabilities(Some(&c));
    for op in [LimitOrder, MarketOrder, OpenOrders, CancelOrder] {
        caps.require(op)?;
    }
    assert_eq!(
        caps.support(ClientOrderId) == Support::Supported,
        CLIENT_IDS
    );
    let orders = r
        .new_order(
            &c,
            OrderSide::Buy,
            dec!(100),
            dec!(1),
            OrderType::Limit,
            CLIENT_IDS.then_some("agent-42"),
        )
        .await?;
    assert_eq!(orders.len(), 1);
    check(&orders[0], &c, OrderStatus::New, dec!(0));
    let partial = r
        .lookup_order(&c, "42", false)
        .await?
        .context("missing partial")?;
    check(&partial, &c, OrderStatus::PartiallyFilled, dec!(0.4));
    let canceled = r.cancel_order(&c, "42").await?;
    check(&canceled, &c, OrderStatus::Canceled, dec!(0.4));
    assert!(canceled.update_time >= partial.update_time);
    assert_eq!(*r.calls.borrow(), ["new", "lookup", "cancel"]);
    Ok(())
}

#[test]
fn capabilities_terminal_and_invalid_responses() -> Result<()> {
    let c = get_market_config(EXCHANGE, SYMBOL)?;
    for (key, status, filled) in [
        ("filled", OrderStatus::Filled, dec!(1)),
        ("unfilled_cancel", OrderStatus::Canceled, dec!(0)),
        ("rejected", OrderStatus::Rejected, dec!(0)),
        ("unknown", OrderStatus::Unknown, dec!(0)),
    ] {
        let mut order = decode(&c, response(key)?)?;
        assert_eq!(order.symbol, c.trade_symbol);
        c.normalize_order_symbol(&mut order);
        check(&order, &c, status, filled);
    }
    assert!(decode(&c, Value::Null).is_err());
    assert!(decode(&c, response("bad_qty")?).is_err());
    assert_eq!(
        decode(&c, response("bad_side")?)?.order_side,
        OrderSide::Unknown
    );
    Ok(())
}

#[tokio::test]
async fn capabilities_preflight_never_dispatches() -> Result<()> {
    let c = get_market_config(EXCHANGE, SYMBOL)?;
    let r = Replay::default();
    for (side, price, qty) in [
        (OrderSide::Unknown, dec!(100), dec!(1)),
        (OrderSide::Buy, dec!(100), Decimal::ZERO),
        (
            OrderSide::Sell,
            dec!(100) + c.price_unit / Decimal::TWO,
            dec!(1),
        ),
        (
            OrderSide::Buy,
            dec!(100),
            dec!(1) + c.size_unit / Decimal::TWO,
        ),
    ] {
        assert!(r
            .new_order(&c, side, price, qty, OrderType::Limit, None)
            .await
            .is_err());
    }
    let mut wrong = c.clone();
    wrong.trade_symbol.push_str("_INVALID");
    for err in [
        r.cancel_order(&wrong, "42").await.unwrap_err(),
        r.new_order(
            &wrong,
            OrderSide::Buy,
            dec!(100),
            dec!(1),
            OrderType::Limit,
            None,
        )
        .await
        .unwrap_err(),
    ] {
        assert!(err.is::<UnsupportedOperation>());
    }
    assert!(r.lookup_order(&c, "", false).await.is_err());
    if !CLIENT_IDS {
        assert!(r
            .lookup_order(&c, "agent-42", true)
            .await
            .unwrap_err()
            .is::<UnsupportedOperation>());
        assert!(r
            .new_order(
                &c,
                OrderSide::Buy,
                dec!(100),
                dec!(1),
                OrderType::Limit,
                Some("agent-42")
            )
            .await
            .unwrap_err()
            .is::<UnsupportedOperation>());
    }
    assert!(r.calls.borrow().is_empty());
    Ok(())
}

#[tokio::test]
async fn capabilities_lost_reply_and_mismatched_lookup() -> Result<()> {
    let c = get_market_config(EXCHANGE, SYMBOL)?;
    let r = Replay::default();
    r.lose_reply.set(true);
    let err = r
        .new_order(
            &c,
            OrderSide::Buy,
            dec!(100),
            dec!(1),
            OrderType::Limit,
            CLIENT_IDS.then_some("agent-42"),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("lost acknowledgement"));
    assert_eq!(*r.calls.borrow(), ["new"]);
    let err = r.lookup_order(&c, "43", false).await.unwrap_err();
    assert!(err.to_string().contains("mismatched order lookup"));
    if CLIENT_IDS {
        assert!(r.lookup_order(&c, "agent-42", true).await?.is_some());
        assert!(r.lookup_order(&c, "agent-43", true).await.is_err());
    }
    assert_eq!(
        r.calls.borrow().iter().filter(|&&op| op == "new").count(),
        1
    );
    Ok(())
}
