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
market_stream_ready = user_stream_ready = True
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
        let mut config = MarketConfig::default();
        config.trade_category = "spot".into();
        config.trade_symbol = "BTCJPY".into();
        exchange.add("config", config).unwrap();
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
        session.start_recovery().unwrap();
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
        let mut order = limit("wrong", OrderSide::Sell, 102);
        session.sell_orders.update_or_insert(&order);
        order.status = OrderStatus::Canceled;
        order.order_id = "other".into();
        replies.set_item("wrong", order.clone()).unwrap();
        assert!(!session.expire_order(5));
        session
            .sell_orders
            .update_or_insert(&limit("ok", OrderSide::Sell, 103));
        order.order_id = "ok".into();
        replies.set_item("ok", order).unwrap();
        assert!(session.expire_order(5));
        assert!(session.sell_orders.get_item_by_id("ok").is_none());
        assert_eq!(session.buy_orders.len() + session.sell_orders.len(), 3);
        assert_eq!(
            exchange
                .getattr("calls")
                .unwrap()
                .extract::<Vec<String>>()
                .unwrap()
                .iter()
                .filter(|id| id.as_str() == "timeout")
                .count(),
            1
        );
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
            tick(119, OrderSide::Buy, 101); // the order rests, but this is no price for it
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
            assert_eq!(canceled.home.free, dec!(-100.1)); // 1 @ 100 plus the 0.1 maker fee.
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
            assert_eq!(closed.home.free, dec!(9.79)); // Net of the 0.1 + 0.11 maker fees.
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
market_stream_ready = user_stream_ready = True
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
        assert!(session.real_market_order("Buy".into(), dec!(1)).is_err());
        assert_eq!(session.get_pending_order_ids().len(), 1);
        assert!(session
            .real_market_order("Buy".into(), dec!(1))
            .unwrap_err()
            .to_string()
            .contains("duplicate blocked"));
        assert!(session
            .real_limit_order("Buy".into(), dec!(100), dec!(1))
            .is_err());
    });
}

fn real_mock<'py>(
    py: Python<'py>,
    name: &std::ffi::CStr,
) -> (Bound<'py, PyModule>, Session, Order) {
    let ex = PyModule::from_code(
        py,
        c"
production = False
market_stream_ready = user_stream_ready = True
enable_order_with_my_own_risk = True
sends = []
cancels = []
reads = []
snapshot = None
def get_open_orders(config): return []
def get_order_status(config, key, by_client):
    reads.append((key, by_client))
    return snapshot
def limit_order(config, side, price, size, client_id):
    sends.append(client_id)
    if reply is None: raise TimeoutError()
    return [reply]
def cancel_order(config, key):
    cancels.append(key)
    if cancel is None: raise TimeoutError()
    return cancel
",
        c"life.py",
        name,
    )
    .unwrap();
    let cfg = rbot_lib::common::get_market_config("bybit", "BTC/USDT").unwrap();
    ex.add("config", cfg).unwrap();
    let session = Session::new(&ex, &ex, ExecuteMode::Real, false, Some("agent"), true).unwrap();
    let mut o = limit("42", OrderSide::Buy, 100);
    o.symbol = "BTCUSDT".into();
    o.client_order_id = format!("agent-{}0001", session.session_id);
    o.status = OrderStatus::PendingNew;
    ex.add("reply", o.clone()).unwrap();
    ex.add("cancel", py.None()).unwrap();
    (ex, session, o)
}

#[test]
fn pending_ack_partial_cancel_and_fill_race() {
    Python::initialize();
    Python::attach(|py| {
        let (ex, mut s, mut o) = real_mock(py, c"fill_race");
        s.real_limit_order("Buy".into(), dec!(100), dec!(1))
            .unwrap();
        assert!(s.get_buy_orders().is_empty());
        assert_eq!(s.get_pending_order_ids(), [o.client_order_id.clone()]);
        assert!(s
            .real_limit_order("Buy".into(), dec!(100), dec!(1))
            .is_err());
        o.status = OrderStatus::New;
        let mut wrong = o.clone();
        wrong.order_id = "wrong".into();
        assert!(!s.on_order_update(&mut wrong));
        assert!(s.on_order_update(&mut o));
        assert!(s.get_pending_order_ids().is_empty());
        o.status = OrderStatus::PendingCancel;
        ex.setattr("cancel", o.clone()).unwrap();
        s.current_timestamp = SEC(10);
        assert!(!s.expire_order(1));
        assert!(!s.expire_order(1));
        assert_eq!(ex.getattr("cancels").unwrap().len().unwrap(), 1);
        assert_eq!(s.get_pending_cancel_ids(), ["42"]);
        assert_eq!(s.get_buy_orders().len(), 1);
        o.status = OrderStatus::PartiallyFilled;
        o.execute_size = dec!(0.4);
        o.remain_size = dec!(0.6);
        o.execute_price = dec!(100);
        assert!(s.on_order_update(&mut o));
        assert!(!s.on_order_update(&mut o));
        o.status = OrderStatus::Filled;
        o.execute_size = dec!(1);
        o.execute_price = dec!(103);
        o.remain_size = dec!(0);
        let mut duplicate = o.clone();
        assert!(s.on_order_update(&mut o));
        assert_eq!(o.execute_size, dec!(0.6));
        assert_eq!(o.execute_price, dec!(105));
        assert_eq!(s.psudo_position, dec!(1));
        assert!(!s.on_order_update(&mut duplicate));
        duplicate.status = OrderStatus::Canceled;
        assert!(!s.on_order_update(&mut duplicate));
        assert!(s.get_buy_orders().is_empty());
        assert!(s.get_pending_cancel_ids().is_empty());
    });
}

#[test]
fn timeout_reconciles_exact_ids_without_resending() {
    Python::initialize();
    Python::attach(|py| {
        let (ex, mut s, mut o) = real_mock(py, c"timeout_lookup");
        ex.setattr("reply", py.None()).unwrap();
        let submit = |s: &mut Session| s.real_limit_order("Buy".into(), dec!(100), dec!(1));
        assert!(submit(&mut s).is_err());
        assert!(submit(&mut s).is_err());
        assert_eq!(ex.getattr("sends").unwrap().len().unwrap(), 1);
        o.status = OrderStatus::New;
        let mut other = o.clone();
        other.client_order_id.push('x');
        ex.setattr("snapshot", other).unwrap();
        assert!(s.reconcile_orders(py).unwrap().is_empty());
        assert_eq!(s.get_pending_order_ids().len(), 1);
        ex.setattr("snapshot", o.clone()).unwrap();
        assert_eq!(s.reconcile_orders(py).unwrap().len(), 1);
        assert!(s.get_pending_order_ids().is_empty());
        o.status = OrderStatus::Canceled;
        ex.setattr("snapshot", o).unwrap();
        let resolved = s.cancel_order("42").unwrap().extract::<Order>(py).unwrap();
        assert_eq!(resolved.status, OrderStatus::Canceled);
        assert!(s.get_buy_orders().is_empty());
        assert!(s.get_pending_cancel_ids().is_empty());
        assert_eq!(ex.getattr("cancels").unwrap().len().unwrap(), 1);
    });
}

#[test]
fn startup_partial_then_cancel_counts_only_new_fills() {
    Python::initialize();
    Python::attach(|py| {
        let (ex, _, mut o) = real_mock(py, c"partial_start");
        o.status = OrderStatus::PartiallyFilled;
        o.execute_size = dec!(0.4);
        o.remain_size = dec!(0.6);
        o.execute_price = dec!(100);
        ex.setattr("existing", o.clone()).unwrap();
        let lookup = py
            .eval(c"lambda config: [existing]", Some(&ex.dict()), None)
            .unwrap();
        ex.setattr("get_open_orders", lookup).unwrap();
        let mut s = Session::new(&ex, &ex, ExecuteMode::Real, false, Some("agent"), true).unwrap();
        assert_eq!(s.get_buy_orders().len(), 1);
        assert!(!s.on_order_update(&mut o));
        assert_eq!(s.psudo_position, dec!(0));
        o.status = OrderStatus::Canceled;
        o.execute_size = dec!(0.5);
        o.remain_size = dec!(0.5);
        o.execute_price = dec!(101);
        assert!(s.on_order_update(&mut o));
        assert_eq!(o.execute_size, dec!(0.1));
        assert_eq!(o.execute_price, dec!(105));
        assert_eq!(s.psudo_position, dec!(0.1));
        assert_eq!(s.fill_count, 1);
        assert!(s.get_buy_orders().is_empty());
    });
}

#[test]
fn timeout_resolved_immediately_and_rejected_order_cannot_reopen() {
    Python::initialize();
    Python::attach(|py| {
        let (ex, mut s, mut o) = real_mock(py, c"rejection");
        ex.setattr("reply", py.None()).unwrap();
        o.status = OrderStatus::New;
        ex.setattr("snapshot", o.clone()).unwrap();
        let result = s
            .real_limit_order("Buy".into(), dec!(100), dec!(1))
            .unwrap();
        assert_eq!(result[0].order_id, "42");
        assert!(s.get_pending_order_ids().is_empty());
        assert_eq!(s.get_buy_orders().len(), 1);
        let stale = o.clone();
        o.status = OrderStatus::Rejected;
        assert!(s.on_order_update(&mut o));
        assert!(s.get_buy_orders().is_empty());
        assert!(s
            .on_message(&rbot_lib::common::MarketMessage::Order(stale))
            .is_empty());
        assert_eq!(ex.getattr("sends").unwrap().len().unwrap(), 1);
    });
}

#[test]
fn disconnected_stream_blocks_new_order_but_not_cancel() {
    Python::initialize();
    Python::attach(|py| {
        let (ex, mut session, _) = real_mock(py, c"offline_stream_gate");
        for property in ["market_stream_ready", "user_stream_ready"] {
            ex.setattr(property, false).unwrap();
            let err = session
                .real_limit_order("Buy".into(), dec!(100), dec!(1))
                .unwrap_err();
            assert!(err.to_string().contains(property));
            assert!(session.real_market_order("Buy".into(), dec!(1)).is_err());
            assert!(session.get_pending_order_ids().is_empty());
            ex.setattr(property, true).unwrap();
        }
        assert_eq!(ex.getattr("sends").unwrap().len().unwrap(), 0);
        session
            .real_limit_order("Buy".into(), dec!(100), dec!(1))
            .unwrap();
        ex.setattr("user_stream_ready", false).unwrap();
        session.cancel_order("42").unwrap();
        assert_eq!(ex.getattr("cancels").unwrap().len().unwrap(), 1);
    });
}

#[test]
fn bybit_cumulative_fees_are_differenced_per_asset() {
    Python::initialize();
    Python::attach(|py| {
        let (_, mut s, mut o) = real_mock(py, c"bybit_fees");
        o.status = OrderStatus::PartiallyFilled;
        o.execute_size = dec!(0.4);
        o.execute_price = dec!(100);
        o.remain_size = dec!(0.6);
        o.fee_detail = [("BTC".into(), dec!(0.001)), ("MNT".into(), dec!(1))].into();
        assert!(s.on_order_update(&mut o));
        assert_eq!(o.fee, dec!(0.1));
        o.status = OrderStatus::Filled;
        o.execute_size = dec!(1);
        o.remain_size = dec!(0);
        o.fee_detail.insert("BTC".into(), dec!(0.002));
        o.fee_detail.insert("USDT".into(), dec!(-0.02));
        let mut duplicate = o.clone();
        assert!(s.on_order_update(&mut o));
        assert!(!s.on_order_update(&mut duplicate));
        assert_eq!(o.fee_detail["MNT"], dec!(0));
        assert_eq!(o.commission_foreign, dec!(0.001));
        assert_eq!(o.commission_home, dec!(-0.02));
        assert_eq!(s.fees_by_currency["BTC"], dec!(0.002));
        assert_eq!(s.fees_by_currency["MNT"], dec!(1));
        assert_eq!(s.total_profit, dec!(-0.18));
    });
}

#[test]
fn bitbank_cancel_and_late_trade_fees_are_idempotent() {
    use rbot_lib::common::{MarketMessage, TradeFee};
    Python::initialize();
    Python::attach(|py| {
        let (_, mut s, mut o) = real_mock(py, c"bitbank_fees");
        s.market_config = rbot_lib::common::get_market_config("bitbank", "BTC/JPY").unwrap();
        o.symbol = "btc_jpy".into();
        o.is_maker = true;
        o.status = OrderStatus::PartiallyFilled;
        o.execute_price = dec!(100);
        o.execute_size = dec!(0.4);
        o.remain_size = dec!(0.6);
        let fee = |id: &str, trade: &str| {
            MarketMessage::Fee(TradeFee {
                symbol: "btc_jpy".into(),
                order_id: id.into(),
                trade_id: trade.into(),
                price: dec!(100),
                base: dec!(0.001),
                quote: dec!(-0.12),
            })
        };
        assert!(s.on_order_update(&mut o));
        assert_eq!(s.total_profit, dec!(0));
        s.on_message(&fee("42", "1"));
        o.status = OrderStatus::Canceled;
        o.execute_size = dec!(0.5);
        o.remain_size = dec!(0.5);
        assert!(s.on_order_update(&mut o));
        assert_eq!(o.execute_size, dec!(0.1));
        assert_eq!(o.lock_home_change, dec!(-60));
        assert_eq!(o.free_home_change, dec!(50));
        assert_eq!(o.foreign_change, dec!(0.1));
        s.on_message(&fee("42", "2"));
        s.on_message(&fee("42", "2"));
        s.on_message(&fee("999", "3"));
        assert_eq!(s.fees_by_currency["JPY"], dec!(-0.24));
        assert_eq!(s.fees_by_currency["BTC"], dec!(0.002));
        assert_eq!(s.total_profit, dec!(0.04));
        assert_eq!(s.psudo_position, dec!(0.5));
        assert_eq!(s.fill_count, 2);
        // The fees came after the last trade of the market.
        let result = s.describe_result();
        assert_eq!(result["marked_profit"], serde_json::json!(s.total_profit));
        s.value_at(dec!(110), rbot_lib::common::NOW());
        s.on_message(&fee("42", "4"));
        let value = s.total_profit + (dec!(110) - s.average_price) * dec!(0.5);
        assert_eq!(s.describe_result()["marked_profit"], serde_json::json!(value));
        assert!(s.get_buy_orders().is_empty());
    });
}

#[test]
fn rejected_real_orders_create_no_pending_intent_or_lookup() {
    Python::initialize();
    Python::attach(|py| {
        let (ex, mut s, _) = real_mock(py, c"preflight");
        for (price, reason) in [(dec!(4.9), "min_cost"), (dec!(5.01), "price_unit")] {
            let err = s.limit_order("Buy".into(), price, dec!(1)).unwrap_err();
            assert!(err.to_string().contains(reason), "{err}");
        }
        assert!(s
            .market_order("Buy".into(), dec!(1))
            .unwrap_err()
            .to_string()
            .contains("min_cost"));
        assert_eq!(s.order_number, 0);
        assert_eq!(s.get_limit_buy_count(), 0);
        assert_eq!(s.get_market_buy_count(), 0);
        assert!(s.get_pending_order_ids().is_empty());
        assert_eq!(ex.getattr("sends").unwrap().len().unwrap(), 0);
        assert_eq!(ex.getattr("reads").unwrap().len().unwrap(), 0);
        // A second check at dispatch may fail after the session has reserved an ID.
        ex.add(
            "Invalid",
            py.get_type::<rbot_lib::common::OrderValidationError>(),
        )
        .unwrap();
        py.run(
            c"def limit_order(*args): raise Invalid('preflight')",
            Some(&ex.dict()),
            None,
        )
        .unwrap();
        let err = s.limit_order("Buy".into(), dec!(5), dec!(1)).unwrap_err();
        assert!(err.to_string().contains("preflight"));
        assert!(s.get_pending_order_ids().is_empty());
        assert_eq!(ex.getattr("reads").unwrap().len().unwrap(), 0);
    });
}

#[test]
fn simulated_market_cost_uses_dry_book_or_replay_price() {
    use rbot_lib::common::{BoardTransfer, OrderBook};
    Python::initialize();
    Python::attach(|py| {
        let mock = PyModule::new(py, "cost_check").unwrap();
        mock.add("production", false).unwrap();
        let mut config = rbot_lib::common::get_market_config("bybit", "BTC/USDT").unwrap();
        config.trade_symbol = "DRY_COST".into();
        config.market_order_price_slip = dec!(0.1);
        mock.add("config", config.clone()).unwrap();
        let mut book = OrderBook::new(&config, 10);
        let mut snapshot = BoardTransfer::new();
        snapshot.insert_ask(&(dec!(100), dec!(1)));
        snapshot.insert_bid(&(dec!(99), dec!(1)));
        book.update(&snapshot);
        for mode in [ExecuteMode::Dry, ExecuteMode::BackTest] {
            let mut session = Session::new(&mock, &mock, mode, false, Some("cost"), true).unwrap();
            session.ask_edge = dec!(99.9);
            session.bid_edge = dec!(99.1);
            // Both modes price the buy at 100, the sell at 99. Minimum is 5 USDT.
            let err = session.market_order("Sell".into(), dec!(0.05)).unwrap_err();
            assert!(err.to_string().contains("min_cost"), "{err}");
            assert_eq!(session.order_number, 0);
            let fills = session.market_order("Buy".into(), dec!(0.05)).unwrap();
            assert_eq!(fills[0].quote_vol, dec!(5));
            assert_eq!(session.get_market_buy_count(), 1);
            assert_eq!(session.get_market_sell_count(), 0);
        }
    });
}

// Adapter constructors use uppercase venue names. A cumulative stream must
// produce the same position as a REST reconciliation of the identical data.
#[test]
fn adapter_case_cumulative_stream_matches_snapshot() {
    Python::initialize();
    Python::attach(|py| {
        for (name, symbol) in [
            ("BYBIT", "BTC/USDT"),
            ("BITBANK", "BTC/JPY"),
            ("Bybit", "BTC/USDT:USDT"),
            ("Bitbank", "BTC/JPY"),
        ] {
            let (_, mut s, mut o) = real_mock(py, c"adapter_case");
            let (_, mut rest, _) = real_mock(py, c"case_snapshot");
            s.market_config = rbot_lib::common::get_market_config(name, symbol).unwrap();
            rest.market_config = s.market_config.clone();
            o.category = s.market_config.trade_category.clone();
            o.symbol = s.market_config.trade_symbol.clone();
            o.status = OrderStatus::PartiallyFilled;
            o.execute_size = dec!(0.4);
            o.remain_size = dec!(0.6);
            o.execute_price = dec!(100);
            assert!(rest.apply_order_event(&mut o.clone(), true));
            assert!(s.on_order_update(&mut o));
            o.status = OrderStatus::Filled;
            o.execute_size = dec!(1);
            o.remain_size = dec!(0);
            assert!(rest.apply_order_event(&mut o.clone(), true));
            assert!(s.on_order_update(&mut o));
            assert_eq!(rest.psudo_position, dec!(1));
            assert_eq!(s.psudo_position, rest.psudo_position, "{name}");
            assert_eq!(o.execute_size, dec!(0.6), "{name}");
        }
    });
}

#[test]
fn uppercase_venue_fees_and_binance_incremental_fills() {
    use rbot_lib::common::TradeFee;
    Python::initialize();
    Python::attach(|py| {
        for (name, symbol) in [
            ("BYBIT", "BTC/USDT"),
            ("BITBANK", "BTC/JPY"),
            ("BINANCE", "BTC/USDT"),
        ] {
            let (_, mut s, mut o) = real_mock(py, c"fee_case");
            s.market_config = rbot_lib::common::get_market_config(name, symbol).unwrap();
            o.symbol = s.market_config.trade_symbol.clone();
            o.status = OrderStatus::PartiallyFilled;
            o.execute_price = dec!(100);
            o.execute_size = dec!(0.4);
            o.remain_size = dec!(0.6);
            if name == "BYBIT" {
                o.commission = dec!(0.001);
            }
            let mut final_fill = o.clone();
            assert!(s.on_order_update(&mut o));
            final_fill.status = OrderStatus::Filled;
            final_fill.execute_size = if name == "BINANCE" {
                dec!(0.6)
            } else {
                dec!(1)
            };
            final_fill.remain_size = dec!(0);
            if name == "BYBIT" {
                final_fill.commission = dec!(0.003);
            }
            assert!(s.on_order_update(&mut final_fill));
            assert_eq!(s.psudo_position, dec!(1), "{name}");
            if name == "BYBIT" {
                assert_eq!(s.fees_by_currency["BTC"], dec!(0.003));
                assert_eq!(final_fill.commission, dec!(0.002));
            }
            if name == "BITBANK" {
                let fee = TradeFee {
                    symbol: "btc_jpy".into(),
                    order_id: "42".into(),
                    trade_id: "89".into(),
                    price: dec!(100),
                    base: dec!(0),
                    quote: dec!(-0.1),
                };
                s.apply_trade_fee(&fee);
                s.apply_trade_fee(&fee);
                assert_eq!(s.fees_by_currency["JPY"], dec!(-0.1));
            }
        }
    });
}

#[test]
fn shared_snapshot_replay_rejects_stale_duplicate_and_cross_market_orders() {
    Python::initialize();
    Python::attach(|py| {
        for (name, symbol) in [
            ("BINANCE", "BTC/USDT"),
            ("BYBIT", "BTC/USDT"),
            ("BYBIT", "BTC/USDT:USDT"),
            ("BITBANK", "BTC/JPY"),
        ] {
            let (_, mut s, mut order) = real_mock(py, c"snapshot_replay");
            s.market_config = rbot_lib::common::get_market_config(name, symbol).unwrap();
            order.symbol = s.market_config.trade_symbol.clone();
            order.category = s.market_config.trade_category.clone();
            order.status = OrderStatus::New;
            if name == "BITBANK" {
                s.local_order_ids
                    .insert(order.order_id.clone(), order.client_order_id.clone());
                order.client_order_id.clear();
            }
            let apply = |s: &mut Session, o: &Order| s.apply_order_event(&mut o.clone(), true);
            let mut wrong = order.clone();
            wrong.category = if order.category == "spot" {
                "linear"
            } else {
                "spot"
            }
            .into();
            assert!(!apply(&mut s, &wrong));
            assert!(apply(&mut s, &order));
            let mut partial = order.clone();
            partial.status = OrderStatus::PartiallyFilled;
            partial.execute_size = dec!(0.4);
            partial.execute_price = dec!(100);
            partial.remain_size = dec!(0.6);
            assert!(apply(&mut s, &partial));
            assert!(!apply(&mut s, &partial));
            assert!(!apply(&mut s, &order));
            assert_eq!(s.psudo_position, dec!(0.4));
            let mut cancel = partial.clone();
            cancel.status = OrderStatus::Canceled;
            cancel.execute_size = dec!(0.6);
            cancel.remain_size = dec!(0.4);
            assert!(apply(&mut s, &cancel));
            assert_eq!(s.psudo_position, dec!(0.6));
            assert!(s.get_buy_orders().is_empty());
            assert!(!apply(&mut s, &cancel));
            assert!(!apply(&mut s, &partial));
            assert_eq!(s.psudo_position, dec!(0.6));
        }
    });
}

#[test]
fn restart_restores_partial_fill_and_pending_cancel() {
    // The worker exits with SQLite and the lease still open, without running Drop.
    let worker = std::env::var_os("RBOT_TEST_CRASH_DIR");
    let tmp = if worker.is_none() {
        Some(tempfile::tempdir().unwrap())
    } else {
        None
    };
    let root = tmp
        .as_ref()
        .map(|t| t.path().to_owned())
        .unwrap_or_else(|| std::path::PathBuf::from(worker.as_ref().unwrap()));
    if worker.is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "session::order_regression::restart_restores_partial_fill_and_pending_cancel",
            ])
            .env("RBOT_TEST_CRASH_DIR", &root)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(73));
    }
    Python::initialize();
    Python::attach(|py| {
        let (ex, mut initial, mut o) = real_mock(py, c"recover_cancel");
        o.status = OrderStatus::PartiallyFilled;
        o.execute_size = dec!(0.4);
        o.remain_size = dec!(0.6);
        o.execute_price = dec!(100);
        o.fee_detail.insert("USDT".into(), dec!(0.04));
        if worker.is_some() {
            initial.recovery = Default::default();
            initial.open_recovery(&root).unwrap();
            initial
                .real_limit_order("Buy".into(), dec!(100), dec!(1))
                .unwrap();
            assert!(initial.on_order_update(&mut o.clone()));
            initial.cancel_order("42").unwrap();
            assert_eq!(ex.getattr("sends").unwrap().len().unwrap(), 1);
            assert_eq!(ex.getattr("cancels").unwrap().len().unwrap(), 1);
            std::fs::write(root.join("client"), &o.client_order_id).unwrap();
            std::process::exit(73);
        }
        drop(initial);
        o.client_order_id = std::fs::read_to_string(root.join("client")).unwrap();
        let restart = || {
            let mut s =
                Session::new(&ex, &ex, ExecuteMode::BackTest, false, Some("agent"), true).unwrap();
            s.execute_mode = ExecuteMode::Real;
            s.live_market = Some(ex.clone().into_any().unbind());
            s.open_recovery(&root).unwrap();
            s.load_order_list().unwrap();
            s.verify_startup(py).unwrap();
            s
        };
        ex.setattr("snapshot", o.clone()).unwrap();
        let mut s = restart();
        assert_eq!(s.get_pending_cancel_ids(), ["42"]);
        assert_eq!(s.get_buy_orders()[0].remain_size, dec!(0.6));
        assert!(!s.on_order_update(&mut o.clone()));
        assert!(s
            .real_limit_order("Buy".into(), dec!(110), dec!(1))
            .is_err());
        assert_eq!(s.psudo_position, dec!(0.4));
        assert_eq!(s.total_profit, dec!(-0.04));
        o.status = OrderStatus::Canceled;
        o.execute_size = dec!(0.5);
        o.remain_size = dec!(0.5);
        o.fee_detail.insert("USDT".into(), dec!(0.05));
        ex.setattr("snapshot", o.clone()).unwrap();
        assert_eq!(s.reconcile_orders(py).unwrap().len(), 1);
        drop(s);
        let mut s = restart();
        assert!(!s.has_unresolved());
        assert!(!s.on_order_update(&mut o));
        assert_eq!(s.psudo_position, dec!(0.5));
        assert_eq!(s.fees_by_currency["USDT"], dec!(0.05));
        assert_eq!(s.total_profit, dec!(-0.05));
        assert_eq!(ex.getattr("sends").unwrap().len().unwrap(), 0);
        assert_eq!(ex.getattr("cancels").unwrap().len().unwrap(), 0);
    });
}

#[test]
fn failed_journal_blocks_dispatch() {
    Python::initialize();
    Python::attach(|py| {
        let (ex, mut s, _) = real_mock(py, c"no_storage");
        let root = s.recovery.directory.as_ref().unwrap().path();
        let path = root
            .join("bybit/test")
            .join(std::env::var("RBOT_ORDER_ACCOUNT").unwrap_or_else(|_| "default".into()))
            .join("orders.sqlite");
        let db = rusqlite::Connection::open(path).unwrap();
        db.execute_batch(
            "CREATE TRIGGER fail BEFORE INSERT ON history BEGIN SELECT RAISE(ABORT,'full'); END",
        )
        .unwrap();
        assert!(s
            .real_limit_order("Buy".into(), dec!(100), dec!(1))
            .unwrap_err()
            .to_string()
            .contains("journal"));
        assert!(s.cancel_order("42").unwrap().is_none(py));
        assert_eq!(ex.getattr("sends").unwrap().len().unwrap(), 0);
        assert_eq!(ex.getattr("cancels").unwrap().len().unwrap(), 0);
    });
}

#[test]
fn binance_cancel_after_replayed_partial_does_not_repeat_last_fill() {
    Python::initialize();
    Python::attach(|py| {
        let (_, mut s, mut o) = real_mock(py, c"binance_cancel_replay");
        s.market_config = rbot_lib::common::get_market_config("binance", "BTC/USDT").unwrap();
        o.status = OrderStatus::PartiallyFilled;
        o.execute_price = dec!(100);
        o.execute_size = dec!(0.4);
        o.remain_size = dec!(0.6);
        assert!(s.apply_order_event(&mut o.clone(), true));
        o.status = OrderStatus::Canceled;
        assert!(s.on_order_update(&mut o));
        assert_eq!(o.execute_size, dec!(0));
        assert_eq!(s.psudo_position, dec!(0.4));
    });
}

#[test]
fn real_limit_lock_follows_first_new_not_fill_fee_side() {
    Python::initialize();
    Python::attach(|py| {
        // Binance reports New with is_maker=false and the fill with m=true; Bybit/Bitbank
        // report the fee side per fill. The lock must follow the New either way.
        for maker_fill in [true, false] {
            let (_, mut s, mut o) = real_mock(py, c"lock_follows_new");
            s.market_config = rbot_lib::common::get_market_config("BINANCE", "BTC/USDT").unwrap();
            o.symbol = s.market_config.trade_symbol.clone();
            let mut lock = rust_decimal::Decimal::ZERO;
            let mut free = rust_decimal::Decimal::ZERO;
            let mut total = rust_decimal::Decimal::ZERO;
            let mut apply = |o: &Order| {
                lock += o.lock_home_change;
                free += o.free_home_change;
                total += o.home_change;
            };

            o.status = OrderStatus::New;
            o.is_maker = false;
            assert!(s.on_order_update(&mut o));
            assert_eq!(o.lock_home_change, dec!(100));
            apply(&o);

            let mut fill = o.clone();
            fill.status = OrderStatus::PartiallyFilled;
            fill.is_maker = maker_fill;
            fill.execute_price = dec!(100);
            fill.execute_size = dec!(0.4);
            fill.remain_size = dec!(0.6);
            assert!(s.on_order_update(&mut fill));
            assert_eq!(fill.lock_home_change, dec!(-40), "maker_fill={maker_fill}");
            apply(&fill);

            let mut cancel = fill.clone();
            cancel.status = OrderStatus::Canceled;
            cancel.execute_size = dec!(0);
            assert!(s.on_order_update(&mut cancel));
            apply(&cancel);

            assert_eq!(lock, dec!(0), "maker_fill={maker_fill}");
            assert_eq!(total, dec!(-40));
            assert_eq!(free, total);
        }

        // First seen already filled (e.g. a limit order that crossed at once): nothing
        // was locked, so nothing is released.
        let (_, mut s, mut o) = real_mock(py, c"lock_first_fill");
        s.market_config = rbot_lib::common::get_market_config("BINANCE", "BTC/USDT").unwrap();
        o.symbol = s.market_config.trade_symbol.clone();
        o.status = OrderStatus::Filled;
        o.execute_price = dec!(100);
        o.execute_size = dec!(1);
        o.remain_size = dec!(0);
        assert!(s.on_order_update(&mut o));
        assert_eq!(o.lock_home_change, dec!(0));
        assert_eq!(o.free_home_change, dec!(-100));
    });
}

fn journal_path(s: &Session) -> std::path::PathBuf {
    let root = s.recovery.directory.as_ref().unwrap().path();
    let venue = s.market_config.exchange_name.to_lowercase();
    let account = std::env::var("RBOT_ORDER_ACCOUNT").unwrap_or_else(|_| "default".into());
    root.join(venue)
        .join("test")
        .join(account)
        .join("orders.sqlite")
}

fn saved_state(s: &Session) -> serde_json::Value {
    let db = rusqlite::Connection::open(journal_path(s)).unwrap();
    let payload: String = db
        .query_row("SELECT payload FROM states", [], |r| r.get(0))
        .unwrap();
    serde_json::from_str(&payload).unwrap()
}

fn filled(s: &Session, o: &Order, id: &str) -> Order {
    let mut o = o.clone();
    o.order_id = id.into();
    o.client_order_id = format!("agent-{}{id}", s.session_id);
    o.status = OrderStatus::Filled;
    o.execute_size = dec!(1);
    o.execute_price = dec!(100);
    o.remain_size = dec!(0);
    o.fee_detail.insert("USDT".into(), dec!(0.1));
    o
}

/// Reopens the journal in the way a restart does. The directory stays with the session.
fn reopen(s: &mut Session) {
    let dir = s.recovery.directory.take().unwrap();
    s.recovery = Default::default();
    s.lifecycle = Default::default();
    s.local_order_ids.clear();
    s.open_recovery(dir.path()).unwrap();
    s.recovery.directory = Some(dir);
}

#[test]
fn finished_orders_leave_the_rewritten_state() {
    Python::initialize();
    Python::attach(|py| {
        let (_, mut s, o) = real_mock(py, c"finished");
        let mut sizes = vec![];
        for i in 1000..1200 {
            let mut open = filled(&s, &o, &i.to_string());
            open.status = OrderStatus::New;
            open.execute_size = dec!(0);
            open.fee_detail.clear();
            assert!(s.on_order_update(&mut open));
            sizes.push(saved_state(&s).to_string().len());
            let events = saved_state(&s)["lifecycle"]["events"].clone();
            assert_eq!(events[&open.order_id]["status"], "New");
            assert!(s.on_order_update(&mut filled(&s, &o, &open.order_id)));
            let events = saved_state(&s)["lifecycle"]["events"].clone();
            assert_eq!(events, serde_json::json!({}));
        }
        // Only the digits of position and fees may grow.
        assert!(sizes[199] <= sizes[0] + 40, "{} {}", sizes[0], sizes[199]);
        assert_eq!(s.psudo_position, dec!(200));
        let count = s.fill_count;
        for restarted in [false, true] {
            if restarted {
                reopen(&mut s);
            }
            // The first order finished long ago. Its notices must not count again.
            let done = filled(&s, &o, "1000");
            for status in [
                OrderStatus::Filled,
                OrderStatus::Canceled,
                OrderStatus::PartiallyFilled,
                OrderStatus::New,
            ] {
                for snapshot in [false, true] {
                    let mut late = done.clone();
                    late.status = status;
                    assert!(!s.apply_order_event(&mut late, snapshot));
                }
            }
            assert!(s.cancel_order("1000").unwrap().is_none(py));
            assert!(s.get_pending_cancel_ids().is_empty());
            assert_eq!(s.psudo_position, dec!(200));
            assert_eq!(s.fees_by_currency["USDT"], dec!(20));
            assert_eq!(s.fill_count, count);
        }
    });
}

#[test]
fn late_fees_of_finished_orders_count_once() {
    use rbot_lib::common::{MarketMessage, TradeFee};
    Python::initialize();
    Python::attach(|py| {
        let (_, mut s, mut o) = real_mock(py, c"late_fees");
        let dir = s.recovery.directory.take().unwrap();
        s.recovery = Default::default();
        s.market_config = rbot_lib::common::get_market_config("bitbank", "BTC/JPY").unwrap();
        s.open_recovery(dir.path()).unwrap();
        s.recovery.directory = Some(dir);
        o.symbol = "btc_jpy".into();
        let fee = |id: &str, trade: &str| {
            MarketMessage::Fee(TradeFee {
                symbol: "btc_jpy".into(),
                order_id: id.into(),
                trade_id: trade.into(),
                price: dec!(100),
                base: dec!(0),
                quote: dec!(0.1),
            })
        };
        let mut partial = filled(&s, &o, "7");
        partial.fee_detail.clear();
        partial.status = OrderStatus::PartiallyFilled;
        partial.execute_size = dec!(0.4);
        partial.remain_size = dec!(0.6);
        let mut done = filled(&s, &o, "7");
        done.fee_detail.clear();
        assert!(s.on_order_update(&mut partial));
        s.on_message(&fee("7", "a")); // before the order finished
        assert!(s.on_order_update(&mut done));
        s.on_message(&fee("7", "b")); // after
        for restarted in [false, true] {
            if restarted {
                reopen(&mut s);
            }
            for (id, trade) in [("7", "a"), ("7", "b"), ("other", "c")] {
                s.on_message(&fee(id, trade));
            }
            assert_eq!(s.fees_by_currency["JPY"], dec!(0.2));
            let seen = saved_state(&s)["lifecycle"]["seen_fees"].clone();
            assert_eq!(seen, serde_json::json!([]));
        }
        s.on_message(&fee("7", "d")); // still accepted after a restart
        assert_eq!(s.fees_by_currency["JPY"], dec!(0.3));
    });
}

#[test]
fn repeated_notices_do_not_rewrite_finished_orders() {
    use rbot_lib::common::{MarketMessage, TradeFee};
    Python::initialize();
    Python::attach(|py| {
        let (_, mut s, mut o) = real_mock(py, c"repeated");
        let dir = s.recovery.directory.take().unwrap();
        s.recovery = Default::default();
        s.market_config = rbot_lib::common::get_market_config("bitbank", "BTC/JPY").unwrap();
        s.open_recovery(dir.path()).unwrap();
        s.recovery.directory = Some(dir);
        o.symbol = "btc_jpy".into();
        let done = |s: &Session, id: usize| filled(s, &o, &id.to_string());
        let fee = |id: usize, trade: &str| {
            MarketMessage::Fee(TradeFee {
                symbol: "btc_jpy".into(),
                order_id: id.to_string(),
                trade_id: trade.into(),
                price: dec!(100),
                base: dec!(0),
                quote: dec!(0.1),
            })
        };
        for i in 0..200 {
            assert!(s.on_order_update(&mut done(&s, i)));
            s.on_message(&fee(i, "a"));
        }
        let db = rusqlite::Connection::open(journal_path(&s)).unwrap();
        db.execute_batch(
            "CREATE TABLE written(id TEXT); CREATE TRIGGER count AFTER INSERT ON finished
             BEGIN INSERT INTO written VALUES (new.order_id); END;",
        )
        .unwrap();
        let repeat = |s: &mut Session| {
            for i in 0..200 {
                assert!(!s.on_order_update(&mut done(s, i)));
                s.on_message(&fee(i, "a"));
                assert!(s.cancel_order(&i.to_string()).unwrap().is_none(py));
            }
        };
        let written = || -> Vec<String> {
            let mut query = db.prepare("SELECT id FROM written").unwrap();
            let ids = query.query_map([], |r| r.get(0)).unwrap();
            ids.map(|id| id.unwrap()).collect()
        };
        repeat(&mut s);
        assert!(s.on_order_update(&mut done(&s, 200)));
        assert_eq!(written(), ["200"]);
        // Only the order that a late fee changed is saved again.
        repeat(&mut s);
        s.on_message(&fee(7, "b"));
        assert_eq!(written(), ["200", "7"]);
        // Nothing that was left out of the save is forgotten.
        repeat(&mut s);
        s.on_message(&fee(7, "b"));
        assert_eq!(s.psudo_position, dec!(201));
        assert_eq!(s.fees_by_currency["JPY"], dec!(20.1));
        assert_eq!(written().len(), 2);
    });
}

#[test]
fn state_of_an_older_version_with_10000_finished_orders_is_moved() {
    Python::initialize();
    Python::attach(|py| {
        let (_, mut s, o) = real_mock(py, c"older_state");
        assert!(s.on_order_update(&mut filled(&s, &o, "1")));
        // Version 1 has no table of finished orders. They are all in the payload.
        let db = rusqlite::Connection::open(journal_path(&s)).unwrap();
        let row: String = db
            .query_row("SELECT payload FROM finished", [], |r| r.get(0))
            .unwrap();
        let progress = &serde_json::from_str::<serde_json::Value>(&row).unwrap()["progress"];
        let mut old = saved_state(&s);
        for i in 1..=10_000 {
            old["lifecycle"]["events"][i.to_string()] = progress.clone();
        }
        old["lifecycle"]["seen_fees"] = serde_json::json!([["1", "a"], ["2", "b"]]);
        db.execute("UPDATE states SET payload=?", [old.to_string()])
            .unwrap();
        db.execute_batch("DROP TABLE finished; PRAGMA user_version=1;")
            .unwrap();
        assert!(old.to_string().len() > 800_000);

        reopen(&mut s);
        s.verify_startup(py).unwrap();
        assert!(!s.has_unresolved());
        let size = saved_state(&s).to_string().len();
        assert!(size < 1_000, "{size}");
        let count = |sql: &str| -> i64 { db.query_row(sql, [], |r| r.get(0)).unwrap() };
        assert_eq!(count("SELECT COUNT(*) FROM finished"), 10_000);
        assert_eq!(count("PRAGMA user_version"), 2);
        for id in ["1", "2", "9999"] {
            assert!(!s.on_order_update(&mut filled(&s, &o, id)));
        }
        assert_eq!(s.psudo_position, dec!(1));
        assert!(s.on_order_update(&mut filled(&s, &o, "10001")));
        assert_eq!(s.psudo_position, dec!(2));
        let size = saved_state(&s).to_string().len();
        assert!(size < 1_000, "{size}");
    });
}

#[test]
fn unreadable_finished_order_suspends_trading_without_counting() {
    Python::initialize();
    Python::attach(|py| {
        let (ex, mut s, o) = real_mock(py, c"unreadable");
        assert!(s.on_order_update(&mut filled(&s, &o, "1")));
        let db = rusqlite::Connection::open(journal_path(&s)).unwrap();
        db.execute("UPDATE finished SET payload='broken'", [])
            .unwrap();
        assert!(!s.on_order_update(&mut filled(&s, &o, "1")));
        assert_eq!(s.psudo_position, dec!(1));
        assert!(s.has_unresolved());
        assert!(s
            .real_limit_order("Buy".into(), dec!(100), dec!(1))
            .is_err());
        assert_eq!(ex.getattr("sends").unwrap().len().unwrap(), 0);
    });
}
