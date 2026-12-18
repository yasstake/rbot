use crate::{ExecuteMode, OrderList, Session};
use pyo3::prelude::*;
use rbot_lib::common::{
    LogStatus, MarketConfig, Order, OrderSide, OrderStatus, OrderType, Trade, SEC,
};
use rust_decimal_macros::dec;

fn limit(id: &str, side: OrderSide, price: i64) -> Order {
    Order::new(
        "spot",
        "BTCJPY",
        0,
        id,
        id,
        side,
        OrderType::Limit,
        OrderStatus::New,
        price.into(),
        dec!(1),
    )
}

#[test]
fn fills_respect_tick_volume() {
    for (side, taker, first, price) in [
        (OrderSide::Buy, OrderSide::Sell, 101, 99),
        (OrderSide::Sell, OrderSide::Buy, 99, 101),
    ] {
        for (volume, expected) in [
            (dec!(0.5), vec![dec!(0.5)]),
            (dec!(1), vec![dec!(1)]),
            (dec!(1.5), vec![dec!(1), dec!(0.5)]),
            (dec!(3), vec![dec!(1), dec!(1)]),
            (dec!(0), vec![]),
        ] {
            let mut orders = OrderList::new(side);
            orders.update_or_insert(&limit("second", side, 100));
            orders.update_or_insert(&limit("first", side, first));
            let tick = Trade::new(1, taker, price.into(), volume, LogStatus::UnFix, "tick");
            let fills = orders.consume_trade(&tick);
            assert_eq!(
                fills.iter().map(|o| o.execute_size).collect::<Vec<_>>(),
                expected
            );
            for (fill, id) in fills.iter().zip(["first", "second"]) {
                assert_eq!(fill.order_id, id);
                assert_eq!(fill.execute_size + fill.remain_size, fill.order_size);
            }
            assert_eq!(orders.remain_size(), dec!(2) - volume.min(dec!(2)));
        }
    }
}

#[test]
fn expiry_requires_cancel_acknowledgement() {
    Python::initialize();
    Python::attach(|py| {
        let exchange = PyModule::from_code(
            py,
            c"
production = False
enable_order_with_my_own_risk = True
calls = []
def cancel_order(config, order_id):
    calls.append(order_id)
    if order_id == 'timeout':
        raise TimeoutError()
    if order_id == 'error':
        raise ValueError('rejected')
    return replies.get(order_id)
",
            c"mock.py",
            c"mock_exchange",
        )
        .unwrap();
        exchange.add("config", MarketConfig::default()).unwrap();
        let replies = pyo3::types::PyDict::new(py);
        exchange.add("replies", &replies).unwrap();
        let mut session = Session::new(
            &exchange,
            &exchange,
            ExecuteMode::BackTest,
            false,
            None,
            true,
        )
        .unwrap();
        session.execute_mode = ExecuteMode::Real;
        session.current_timestamp = SEC(10);
        assert!(!session.expire_order(5));
        session
            .buy_orders
            .update_or_insert(&limit("error", OrderSide::Buy, 100));
        session
            .sell_orders
            .update_or_insert(&limit("timeout", OrderSide::Sell, 101));
        assert!(!session.expire_order(5));
        assert_eq!(
            exchange
                .getattr("calls")
                .unwrap()
                .extract::<Vec<String>>()
                .unwrap(),
            ["error", "timeout"]
        );
        let mut order = limit("ok", OrderSide::Sell, 102);
        session.sell_orders.update_or_insert(&order);
        assert!(!session.expire_order(5));
        replies.set_item("ok", order.clone()).unwrap();
        assert!(!session.expire_order(5));
        order.status = OrderStatus::Canceled;
        order.order_id = "other".into();
        replies.set_item("ok", order.clone()).unwrap();
        assert!(!session.expire_order(5));
        order.order_id = "ok".into();
        replies.set_item("ok", order).unwrap();
        assert!(session.expire_order(5));
        assert_eq!(session.buy_orders.len() + session.sell_orders.len(), 3);
        assert!(session.cancel_order("error").unwrap().is_none(py));

        for mode in [ExecuteMode::BackTest, ExecuteMode::Dry] {
            session.execute_mode = mode;
            assert!(session.expire_order(5));
        }
    });
}

#[test]
fn replay_partial_fill_cancel_and_close() {
    use crate::{calc_ohlcv_start, Runner};
    use rbot_lib::{
        common::MarketMessage,
        db::{ohlcv_df, TradeBuffer},
    };
    Python::initialize();
    Python::attach(|py| {
        for _ in 0..2 {
            let agent = PyModule::from_code(
                py,
                c"
production = False
clocks = []
def on_clock(session, clock):
    clocks.append(clock)
",
                c"replay.py",
                c"replay_agent",
            )
            .unwrap();
            let mut config = MarketConfig::default();
            config.maker_fee = dec!(0.001);
            agent.add("config", config.clone()).unwrap();
            let mut session = Session::new(
                &agent,
                &agent,
                ExecuteMode::BackTest,
                false,
                Some("test"),
                true,
            )
            .unwrap();
            let buy = session
                .dummy_limit_order("Buy".into(), dec!(100), dec!(2))
                .unwrap();
            let session = Py::new(py, session).unwrap();
            let mut runner = Runner::new();
            runner.update_agent_info(&agent).unwrap();
            let mut ticks = TradeBuffer::new();
            let mut tick = |second, side, price: i64| {
                let trade = Trade::new(
                    SEC(second),
                    side,
                    price.into(),
                    dec!(1),
                    LogStatus::UnFix,
                    &second.to_string(),
                );
                ticks.push_trade(&trade);
                runner
                    .execute_message(&session, &agent, &MarketMessage::Trade(trade), 60)
                    .unwrap();
                let s = session.borrow(py);
                s.psudo_account.extract_pair(&config)
            };
            tick(119, OrderSide::Sell, 99);
            let partial = tick(120, OrderSide::Sell, 99);
            assert_eq!(session.borrow(py).total_profit, dec!(-0.1));
            session
                .borrow_mut(py)
                .cancel_order(&buy[0].order_id)
                .unwrap();
            let canceled = tick(121, OrderSide::Sell, 99);
            assert_eq!(session.borrow(py).total_profit, dec!(-0.1));
            assert_eq!(session.borrow(py).psudo_position, dec!(1));
            assert_eq!(partial.home.locked, dec!(100));
            assert_eq!(canceled.home.locked, dec!(0));
            assert_eq!(canceled.home.free, dec!(-100));
            session
                .borrow_mut(py)
                .dummy_limit_order("Sell".into(), dec!(110), dec!(1))
                .unwrap();
            tick(179, OrderSide::Buy, 111);
            let closed = tick(180, OrderSide::Buy, 111);
            let s = session.borrow(py);
            assert_eq!(s.psudo_position, dec!(0));
            assert_eq!(s.total_profit, dec!(9.79));
            assert_eq!(closed.foreign.free, dec!(0));
            assert_eq!(closed.foreign.locked, dec!(0));
            assert_eq!(closed.home.free, dec!(10)); // Gross cash flow, before fees.
            let log = s.log.get_orders().unwrap().0;
            let statuses = log.column("status").unwrap().str().unwrap();
            for (i, expected) in ["New", "PartiallyFilled", "Canceled", "New", "Filled"]
                .iter()
                .enumerate()
            {
                assert_eq!(statuses.get(i), Some(*expected));
            }
            assert_eq!(
                log.column("fee")
                    .unwrap()
                    .f64()
                    .unwrap()
                    .into_no_null_iter()
                    .collect::<Vec<_>>(),
                [0., 0.1, 0., 0., 0.11]
            );
            assert!(
                (log.column("sum_profit")
                    .unwrap()
                    .f64()
                    .unwrap()
                    .get(4)
                    .unwrap()
                    - 9.79)
                    .abs()
                    < 1e-10
            );
            assert_eq!(
                agent
                    .getattr("clocks")
                    .unwrap()
                    .extract::<Vec<i64>>()
                    .unwrap(),
                [SEC(120), SEC(180)]
            );
            let end = SEC(180);
            let df = ticks.to_dataframe();
            for count in [1, 2] {
                let bars =
                    ohlcv_df(&df, calc_ohlcv_start(end, 60, count).unwrap(), end, 60).unwrap();
                assert_eq!(bars.height(), count as usize);
                assert_eq!(
                    bars.column("volume")
                        .unwrap()
                        .f64()
                        .unwrap()
                        .get(bars.height() - 1),
                    Some(3.0)
                );
            }
        }
    });
}

#[test]
fn capabilities_session_matches_only_acknowledged_orders() {
    Python::initialize();
    Python::attach(|py| {
        let exchange = PyModule::from_code(
            py,
            c"
production = False
enable_order_with_my_own_risk = True
def get_open_orders(config): return []
def capabilities(config): return {'client_order_id': {'supported': False}}
def limit_order(config, side, price, size, client_id):
    assert client_id is None
    return [reply]
def market_order(config, side, size, client_id):
    assert client_id is None
    return []
",
            c"orders.py",
            c"orders",
        )
        .unwrap();
        let config = rbot_lib::common::get_market_config("bitbank", "BTC/JPY").unwrap();
        exchange.add("config", config.clone()).unwrap();
        let mut reply = limit("42", OrderSide::Buy, 100);
        reply.symbol = config.trade_symbol;
        reply.client_order_id.clear();
        exchange.add("reply", reply.clone()).unwrap();
        let mut session = Session::new(
            &exchange,
            &exchange,
            ExecuteMode::Real,
            false,
            Some("agent"),
            true,
        )
        .unwrap();
        session.real_market_order("Buy".into(), dec!(1)).unwrap();
        let ack = session
            .real_limit_order("Buy".into(), dec!(100), dec!(1))
            .unwrap();
        assert!(ack[0].client_order_id.starts_with("agent-"));
        assert_eq!(ack[0].symbol, "BTC/JPY");
        let mut other = reply.clone();
        other.symbol = "eth_jpy".into();
        other.status = OrderStatus::Canceled;
        session.on_order_update(&mut other);
        assert_eq!(session.get_buy_orders().len(), 1);
        reply.status = OrderStatus::Canceled;
        session.on_order_update(&mut reply);
        assert_eq!(reply.client_order_id, ack[0].client_order_id);
        assert!(session.get_buy_orders().is_empty());
        assert!(session.local_order_ids.is_empty());
    });
}
