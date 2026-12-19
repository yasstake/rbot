use super::*;
use pyo3::prelude::*;
use rbot_lib::common::{BoardTransfer, LogStatus, OrderBook, OrderSide};
use rust_decimal_macros::dec;

#[test]
fn simulated_events_respect_mode_and_order_permission() {
    Python::initialize();
    Python::attach(|py| {
        for mode in [ExecuteMode::Dry, ExecuteMode::Real] {
            let mock = PyModule::from_code(
                py,
                c"
production = False
enable_order_with_my_own_risk = False
events = []
market_stream_ready = user_stream_ready = False
def open_market_stream():
    global market_stream_ready
    events.append('market')
    market_stream_ready = True
def open_user_stream():
    global user_stream_ready
    events.append('user')
    user_stream_ready = True
def download(*args, **kwargs): events.append('download')
def get_open_orders(config): return []
def limit_order(*args): events.append('limit'); return []
def market_order(*args): events.append('market_order'); return []
def cancel_order(*args): events.append('cancel')
def on_tick(session, *args):
    for method, args in [(session.limit_order, ('Buy', 98, 1)), (session.market_order, ('Buy', 1))]:
        try:
            method(*args)
        except RuntimeError:
            events.append('disabled')
",
                c"modes.py",
                c"mode_mock",
            )
            .unwrap();
            let mut config = MarketConfig::default();
            config.trade_symbol = "MODE_TEST".into();
            let mut book = OrderBook::new(&config, 10);
            let mut snapshot = BoardTransfer::new();
            snapshot.insert_ask(&(dec!(101), dec!(2)));
            book.update(&snapshot);
            mock.add("config", config.clone()).unwrap();
            let mut runner = Runner::new();
            runner.execute_mode = mode.clone();
            runner.update_agent_info(&mock).unwrap();
            let events = || {
                mock.getattr("events")
                    .unwrap()
                    .extract::<Vec<String>>()
                    .unwrap()
            };
            runner.prepare_data(&mock, &mock, true).unwrap();
            let session = runner
                .create_session(&mock, &mock, false, true, None)
                .unwrap();
            let tick = MarketMessage::Trade(Trade::new(
                SEC(100),
                OrderSide::Sell,
                dec!(100),
                dec!(1),
                LogStatus::UnFix,
                "trade",
            ));
            runner.execute_message(&session, &mock, &tick, 0).unwrap();
            let mut balance = AccountCoins::default();
            balance.diff_update(&config.home_currency, dec!(500), dec!(500), dec!(0));
            runner
                .execute_message(&session, &mock, &MarketMessage::Account(balance), 0)
                .unwrap();
            let mut s = session.borrow_mut(py);
            let expected = if mode == ExecuteMode::Real {
                dec!(500)
            } else {
                dec!(0)
            };
            assert_eq!(s.get_account().extract_pair(&config).home.free, expected);
            if mode == ExecuteMode::Dry {
                assert_eq!(events(), ["market"]);
                s.on_message(&tick);
                let id = s.get_buy_orders()[0].order_id.clone();
                assert!(!s.cancel_order(&id).unwrap().is_none(py));
                let fills = s.on_message(&tick);
                assert_eq!(fills[0].execute_price, dec!(101));
                mock.setattr("enable_order_with_my_own_risk", true).unwrap();
                assert!(s.real_limit_order("Buy".into(), dec!(98), dec!(1)).is_err());
                assert!(s.real_market_order("Buy".into(), dec!(1)).is_err());
                assert!(s.real_cancel_order(&id).unwrap().is_none(py));
                assert_eq!(events(), ["market"]);
            } else {
                assert!(s.cancel_order("id").unwrap().is_none(py));
                assert_eq!(events(), ["market", "user", "disabled", "disabled"]);
                mock.setattr("enable_order_with_my_own_risk", true).unwrap();
                // The mock sends the request but deliberately returns no acknowledgement.
                assert!(s.limit_order("Buy".into(), dec!(98), dec!(1)).is_err());
                assert!(s.market_order("Buy".into(), dec!(1)).is_err());
                assert_eq!(s.get_pending_order_ids().len(), 2);
                s.cancel_order("id").unwrap();
                assert_eq!(&events()[4..], ["limit", "market_order", "cancel"]);
            }
            runner.prepare_data(&mock, &mock, false).unwrap();
            assert_eq!(events().last().unwrap(), "download");
        }
    });
}
