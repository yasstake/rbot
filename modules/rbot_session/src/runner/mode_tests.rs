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
            // Without the requested log the run must not start.
            let error = runner
                .create_session(&mock, &mock, false, true, Some("/no/such/folder/bot".into()))
                .unwrap_err();
            assert!(error.is_instance_of::<pyo3::exceptions::PyOSError>(py), "{error}");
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
                dec!(-199) // the orders of on_tick count without another trade: 98 locked, 101 paid
            };
            assert_eq!(s.get_account().extract_pair(&config).home.free, expected);
            if mode == ExecuteMode::Dry {
                assert_eq!(events(), ["market"]);
                let id = s.get_buy_orders()[0].order_id.clone();
                assert_eq!(s.get_position(), 1.0);
                assert!(!s.cancel_order(&id).unwrap().is_none(py));
                assert_eq!(s.on_message(&tick)[0].status, rbot_lib::common::OrderStatus::Canceled);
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
                assert_eq!(s.get_pending_order_ids().len(), 1);
                s.cancel_order("id").unwrap();
                assert_eq!(&events()[4..], ["limit", "cancel"]);
            }
            runner.prepare_data(&mock, &mock, false).unwrap();
            assert_eq!(events().last().unwrap(), "download");
        }
    });
}

/// A live run must not look finished when its market data ends.
#[test]
fn a_live_run_reports_the_end_of_its_market_data() {
    in_own_process!();
    Python::initialize();
    Python::attach(|py| {
        let mock = PyModule::from_code(
            py,
            c"
production = False
enable_order_with_my_own_risk = False
ticks = 0
market_stream_ready = user_stream_ready = True
def get_open_orders(config): return []
def on_tick(session, *args):
    global ticks
    ticks += 1
",
            c"closed.py",
            c"closed_mock",
        )
        .unwrap();
        let mut config = MarketConfig::default();
        config.trade_symbol = "CLOSED_TEST".into();
        mock.add("config", config).unwrap();
        for (mode, prints) in [
            (ExecuteMode::BackTest, 3),
            (ExecuteMode::Dry, 3),
            (ExecuteMode::Real, 3),
            // Closed during the warm-up.
            (ExecuteMode::Dry, 0),
        ] {
            mock.setattr("ticks", 0).unwrap();
            let (tx, rx) = crossbeam_channel::unbounded();
            for i in 0..prints {
                tx.send(MarketMessage::Trade(Trade::new(SEC(100 + i), OrderSide::Sell, dec!(100), dec!(1),
                    LogStatus::UnFix, &i.to_string()))).unwrap();
            }
            drop(tx);
            let mut runner = Runner::new();
            runner.execute_mode = mode.clone();
            runner.update_agent_info(&mock).unwrap();
            let result = runner.run(&mock, &mock, &rx, &mock, false, true, None, &mut |_, _| {});
            if mode == ExecuteMode::BackTest {
                result.unwrap();
            } else {
                let error = result.unwrap_err().to_string();
                assert!(error.contains("market data stream closed"), "{error}");
            }
            // The first print is the warm-up.
            assert_eq!(mock.getattr("ticks").unwrap().extract::<i64>().unwrap(), (prints - 1).max(0));
        }
    });
}

/// The hub never closes its queues, so the end of the stream itself must be noticed.
#[test]
fn a_live_run_notices_that_its_stream_ended() {
    in_own_process!();
    Python::initialize();
    Python::attach(|py| {
        let mock = PyModule::from_code(
            py,
            c"
production = False
enable_order_with_my_own_risk = False
market_stream_ready = user_stream_ready = True
market_stream_alive = user_stream_alive = True
def get_open_orders(config): return []
def on_tick(session, *args): pass
",
            c"ended.py",
            c"ended_mock",
        )
        .unwrap();
        let mut config = MarketConfig::default();
        config.trade_symbol = "ENDED_TEST".into();
        mock.add("config", config.clone()).unwrap();
        let run = |mode: ExecuteMode, client: bool, ended: &str| {
            for name in ["market_stream_alive", "user_stream_alive"] {
                mock.setattr(name, name != ended).unwrap();
            }
            let mut runner = Runner::new();
            runner.update_market_info(&mock).unwrap();
            runner.update_agent_info(&mock).unwrap();
            runner.execute_mode = mode;
            runner.execute_time = 1;
            let (exchange, category, symbol) = (&runner.exchange_name, &runner.category, &runner.symbol);
            let receiver = MARKET_HUB.subscribe(exchange, category, symbol, &runner.agent_id).unwrap();
            MARKET_HUB.publish(rbot_lib::net::BroadcastMessage {
                exchange: exchange.clone(),
                category: category.clone(),
                symbol: symbol.clone(),
                production: None,
                source: 0,
                msg: MarketMessage::Trade(Trade::new(SEC(100), OrderSide::Sell, dec!(100), dec!(1),
                    LogStatus::UnFix, "1")),
            }).unwrap();
            let mode = runner.execute_mode.clone();
            match runner.run(&mock, &mock, &receiver, &mock, client, true, None, &mut |_, _| {}) {
                Err(error) => error.to_string(),
                Ok(session) => {
                    // Every mode leaves a record.
                    let info = session.borrow(py).get_run_info(py).unwrap().unwrap();
                    let text = |a: &str| info.get_item(a).unwrap().extract::<String>().unwrap();
                    assert_eq!(text("mode"), if mode == ExecuteMode::Real { "real_run" } else { "dry_run" });
                    assert_eq!(info.get_item("fill_model").unwrap().is_none(), mode == ExecuteMode::Real);
                    let status = info.get_item("result").unwrap().get_item("status").unwrap();
                    assert_eq!(status.extract::<String>().unwrap(), "completed");
                    String::new()
                }
            }
        };
        // Alive but quiet: the run ends when execute_time is over, without an error.
        assert_eq!(run(ExecuteMode::Dry, false, ""), "");
        assert_eq!(run(ExecuteMode::Real, false, ""), "");
        assert!(run(ExecuteMode::Dry, false, "market_stream_alive").contains("market_stream_alive"));
        assert!(run(ExecuteMode::Real, false, "market_stream_alive").contains("market_stream_alive"));
        assert!(run(ExecuteMode::Real, false, "user_stream_alive").contains("user_stream_alive"));
        // A dry run has no private stream, and a client gets its trades from another process.
        assert_eq!(run(ExecuteMode::Dry, false, "user_stream_alive"), "");
        assert_eq!(run(ExecuteMode::Dry, true, "market_stream_alive"), "");
    });
}
