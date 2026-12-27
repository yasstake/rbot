use super::*;
use pyo3::types::PyModule;
use rbot_lib::common::{BoardTransfer, LogStatus, OrderBook, OrderSide};
use rbot_lib::net::BroadcastMessage;
use rust_decimal_macros::dec;

const CLIENT: &str = "RBOT_TEST_PROXY_CLIENT";

fn config() -> MarketConfig {
    MarketConfig {
        exchange_name: "PROXY".into(),
        trade_category: "spot".into(),
        trade_symbol: "TEST".into(),
        ..Default::default()
    }
}

/// The other process: an agent that knows the market only from the proxy.
fn client(py: Python) {
    let mock = PyModule::from_code(py, c"
production = False
class Agent:
    ticks, price = 0, None
    def on_tick(self, session, side, price, size):
        self.ticks += 1
        if self.price is None:
            self.price = session.market_order('Buy', 1)[0].execute_price
agent = Agent()
", c"client.py", c"proxy_client").unwrap();
    mock.setattr("config", config()).unwrap();
    let agent = mock.getattr("agent").unwrap();
    Runner::new().dry_run(&mock, &mock, &agent, true, 1, false, None, true, true, false, None).unwrap();
    assert!(3 < agent.getattr("ticks").unwrap().extract::<i64>().unwrap());
    // The best offer of the order book, not the price of the trades.
    assert_eq!(agent.getattr("price").unwrap().extract::<Decimal>().unwrap(), dec!(101));
}

/// One test, because the order books have a fixed port. Fails if another program has it.
#[test]
fn a_proxy_feeds_another_process_until_ctrl_c() {
    in_own_process!();
    Python::initialize();
    Python::attach(|py| {
        if std::env::var_os(CLIENT).is_some() {
            return client(py);
        }
        // Away from a proxy that the user runs.
        let port = std::net::UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        std::env::set_var("RBOT_MULTICAST_PORT", port.to_string());

        let taken = std::net::TcpListener::bind(BOARD_ADDRESS).expect("this test needs the port of the order books");
        let error = Runner::new().start_proxy(py).unwrap_err();
        assert!(error.to_string().contains(BOARD_ADDRESS), "{error}");
        drop(taken);

        let config = config();
        let mut book = OrderBook::new(&config, 10);
        let mut snapshot = BoardTransfer::new();
        snapshot.insert_bid(&(dec!(99), dec!(5)));
        snapshot.insert_ask(&(dec!(101), dec!(5)));
        book.update(&snapshot);
        std::thread::spawn(move || for side in [OrderSide::Buy, OrderSide::Sell].into_iter().cycle() {
            let trade = Trade::new(NOW(), side, dec!(100), dec!(1), LogStatus::UnFix, "1");
            MARKET_HUB.publish(BroadcastMessage {
                exchange: config.exchange_name.clone(),
                category: config.trade_category.clone(),
                symbol: config.trade_symbol.clone(),
                msg: MarketMessage::Trade(trade),
            }).unwrap();
            // Faster than the check for Ctrl-C.
            std::thread::sleep(Duration::from_millis(20));
        });

        py.run(c"import signal; signal.signal(signal.SIGINT, signal.default_int_handler)", None, None).unwrap();
        let name = "runner::proxy_tests::a_proxy_feeds_another_process_until_ctrl_c";
        let other = std::thread::spawn(move || {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", name, "--nocapture"]).env(CLIENT, "1")
                .stdout(std::process::Stdio::piped()).stderr(std::process::Stdio::piped()).spawn().unwrap();
            let end = Instant::now() + Duration::from_secs(20);
            while child.try_wait().unwrap().is_none() && Instant::now() < end {
                std::thread::sleep(Duration::from_millis(50));
            }
            let _ = child.kill(); // without trades it waits forever
            let output = child.wait_with_output().unwrap();
            // Needs the GIL, which the proxy must let go. On Windows os.kill would end the process.
            Python::attach(|py| py.run(c"import signal; signal.raise_signal(signal.SIGINT)", None, None)).unwrap();
            output
        });
        let error = Runner::new().start_proxy(py).unwrap_err();
        let interrupted = error.downcast_ref::<PyErr>().is_some_and(|e| e.is_instance_of::<pyo3::exceptions::PyKeyboardInterrupt>(py));
        let output = py.detach(|| other.join().unwrap());
        assert!(output.status.success(), "{}\n{}", String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
        assert!(interrupted, "{error}");
        std::net::TcpListener::bind(BOARD_ADDRESS).expect("the order book server ended with the proxy");
    });
}
