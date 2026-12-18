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
        );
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
