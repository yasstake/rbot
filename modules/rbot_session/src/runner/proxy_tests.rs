use super::*;
use pyo3::types::PyModule;
use rbot_lib::common::{BoardTransfer, FeedKey, LogStatus, OrderBook, OrderSide};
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

fn feed_key(config: &MarketConfig) -> FeedKey {
    FeedKey {
        exchange: config.exchange_name.clone(),
        category: config.trade_category.clone(),
        symbol: config.trade_symbol.clone(),
        production: false,
    }
}

/// The other process: an agent that knows the market only from the proxy.
fn client(py: Python, production: bool) {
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
    mock.setattr("production", production).unwrap();
    let agent = mock.getattr("agent").unwrap();
    let result = Runner::new().dry_run(&mock, &mock, &agent, true, 1, false, None, true, true, false, None, 10);
    if production {
        // The proxy relays the test net.
        let error = result.unwrap_err().to_string();
        assert!(error.contains("start_proxy relays the test net"), "{error}");
        assert_eq!(agent.getattr("ticks").unwrap().extract::<i64>().unwrap(), 0);
        return;
    }
    result.unwrap();
    assert!(3 < agent.getattr("ticks").unwrap().extract::<i64>().unwrap());
    // The best offer of the order book, not the price of the trades.
    assert_eq!(agent.getattr("price").unwrap().extract::<Decimal>().unwrap(), dec!(101));
}

/// The queue holds trades of the proxy 1 and then of its successor 2, which serves the boards.
/// While the agent handles a trade of 1, the board of 2 is not of the same time.
fn boards_follow_the_trade_that_the_agent_handles(py: Python) {
    let mock = PyModule::from_code(py, c"
production = False
seen = []
def read_board(session, name):
    try:
        session.market_order('Buy', 1)  # reads the board, and needs no Python polars
        seen.append((name, 'ok'))
    except Exception as e:
        seen.append((name, str(e)))
def on_init(session): session.clock_interval_sec = 1
def on_clock(session, time): read_board(session, 'clock')
def on_tick(session, side, price, size): read_board(session, f'proxy {int(price)}')
", c"restart.py", c"proxy_restart").unwrap();
    let config = config();
    mock.setattr("config", config.clone()).unwrap();
    let mut runner = Runner::new();
    runner.update_market_info(&mock).unwrap();
    runner.update_agent_info(&mock).unwrap();
    runner.execute_mode = ExecuteMode::Dry;
    runner.execute_time = 1;

    let _boards = BoardServer::start(BOARD_ADDRESS, 2).unwrap();
    let receiver = runner.open_relay(&mock).unwrap();
    let sender = UdpSender::open();
    // The first two are for the warm-up. The first trade of 2 moves the clock, and on_clock comes
    // before the session has that trade.
    let start = FLOOR_SEC(NOW(), 1);
    let trades = [(1, OrderSide::Buy, 1), (1, OrderSide::Sell, 1), (1, OrderSide::Buy, 1), (1, OrderSide::Sell, 1),
        (2, OrderSide::Buy, 2), (2, OrderSide::Sell, 2)];
    for (source, side, price) in trades {
        sender.send_message(&BroadcastMessage {
            exchange: config.exchange_name.clone(),
            category: config.trade_category.clone(),
            symbol: config.trade_symbol.clone(),
            production: Some(false),
            source,
            msg: MarketMessage::Trade(Trade::new(start + SEC(source as i64 - 1), side, price.into(), dec!(1), LogStatus::UnFix, "1")),
        }).unwrap();
    }
    // All of them have arrived before the agent sees the first.
    let end = Instant::now() + Duration::from_secs(10);
    while receiver.len() < trades.len() && Instant::now() < end {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(receiver.len(), trades.len());
    runner.run(&mock, &mock, &receiver, &mock, true, true, None, &mut |_, _| {}).unwrap();

    let seen: Vec<(String, String)> = mock.getattr("seen").unwrap().extract().unwrap();
    let names: Vec<&str> = seen.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, ["proxy 1", "proxy 1", "clock", "proxy 2", "proxy 2"], "{seen:?}");
    for (name, board) in &seen {
        assert!(if name == "proxy 2" { board == "ok" } else { board.contains("another start_proxy") }, "{seen:?}");
    }
}

/// A quiet market is no failure while its stream is alive. Otherwise the run ends with an error.
fn a_run_ends_when_its_proxy_is_gone(py: Python) {
    let mock = PyModule::from_code(py, c"
import time
production = False
ticks, delay = 0, 0
def on_tick(session, side, price, size):
    global ticks
    ticks += 1
    time.sleep(delay)
", c"gone.py", c"proxy_gone").unwrap();
    let config = config();
    mock.setattr("config", config.clone()).unwrap();
    let mut runner = Runner::new();
    runner.update_market_info(&mock).unwrap();
    runner.update_agent_info(&mock).unwrap();
    runner.execute_mode = ExecuteMode::Dry;
    runner.proxy_timeout = 2;
    let run = |runner: &mut Runner, seconds: i64, trades: usize, beats: u64, feed: FeedState| {
        runner.execute_time = seconds;
        let receiver = runner.open_relay(&mock).unwrap();
        let config = config.clone();
        let proxy = std::thread::spawn(move || {
            // The bot starts before its proxy, and may wait longer than the timeout.
            std::thread::sleep(Duration::from_secs(if seconds == 0 { 0 } else { 4 }));
            let sender = UdpSender::open();
            for side in [OrderSide::Buy, OrderSide::Sell].into_iter().cycle().take(trades) {
                sender.send_message(&BroadcastMessage {
                    exchange: config.exchange_name.clone(),
                    category: config.trade_category.clone(),
                    symbol: config.trade_symbol.clone(),
                    production: Some(false),
                    source: 1,
                    msg: MarketMessage::Trade(Trade::new(NOW(), side, dec!(100), dec!(1), LogStatus::UnFix, "1")),
                }).unwrap();
            }
            for _ in 0..beats {
                sender.send_message(&BroadcastMessage::beat(1, true)).unwrap();
                sender.send_message(&BroadcastMessage::feed_beat(1, feed_key(&config), feed)).unwrap();
                std::thread::sleep(Duration::from_millis(500));
            }
        });
        let start = Instant::now();
        let result = runner.run(&mock, &mock, &receiver, &mock, true, true, None, &mut |_, _| {});
        let elapsed = start.elapsed();
        proxy.join().unwrap();
        (result.map(|_| ()), elapsed)
    };
    // Longer than the timeout, and ended by execute_time although beats go on.
    let (result, elapsed) = run(&mut runner, 4, 2, 14, FeedState::Reconnecting);
    result.unwrap();
    assert!(elapsed < Duration::from_secs(11), "{elapsed:?}");
    let (result, elapsed) = run(&mut runner, 0, 2, 1, FeedState::Connected);
    assert!(result.unwrap_err().to_string().contains("start_proxy is gone"));
    assert!(elapsed < Duration::from_secs(6), "{elapsed:?}");
    // The proxy runs on, but its stream has ended.
    let (result, elapsed) = run(&mut runner, 0, 2, 12, FeedState::Ended);
    let error = result.unwrap_err().to_string();
    assert!(error.contains("no stream of PROXY TEST"), "{error}");
    assert!(elapsed < Duration::from_secs(6), "{elapsed:?}");

    // An agent that is far behind must not go on with the old trades in the queue.
    mock.setattr("delay", 0.5).unwrap();
    let (result, elapsed) = run(&mut runner, 0, 42, 1, FeedState::Connected);
    let ticks: i64 = mock.getattr("ticks").unwrap().extract().unwrap();
    assert!(ticks < 15, "{ticks} ticks in {elapsed:?}");
    assert!(result.unwrap_err().to_string().contains("start_proxy is gone"));
}

/// One test, because the order books have a fixed port. Fails if another program has it.
#[test]
fn a_proxy_feeds_another_process_until_ctrl_c() {
    in_own_process!();
    Python::initialize();
    Python::attach(|py| {
        if let Some(production) = std::env::var_os(CLIENT) {
            return client(py, production == "true");
        }
        // Away from a proxy that the user runs.
        let port = std::net::UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        std::env::set_var("RBOT_MULTICAST_PORT", port.to_string());

        let taken = std::net::TcpListener::bind(BOARD_ADDRESS).expect("this test needs the port of the order books");
        let error = Runner::new().start_proxy(py).unwrap_err();
        assert!(error.to_string().contains(BOARD_ADDRESS), "{error}");
        drop(taken);

        let config = config();
        let mut book = OrderBook::with_environment(&config, 10, Some(false));
        let mut snapshot = BoardTransfer::new();
        snapshot.insert_bid(&(dec!(99), dec!(5)));
        snapshot.insert_ask(&(dec!(101), dec!(5)));
        book.update(&snapshot);
        boards_follow_the_trade_that_the_agent_handles(py);
        a_run_ends_when_its_proxy_is_gone(py);
        let (_channel, status) = UdpReceiver::open_channel(
            &config.exchange_name, &config.trade_category, &config.trade_symbol, "", false).unwrap();
        let offline = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let probe = offline.clone();
        MARKET_HUB.add_feed(feed_key(&config), move || {
            if probe.load(std::sync::atomic::Ordering::SeqCst) { FeedState::Reconnecting } else { FeedState::Connected }
        });
        std::thread::spawn(move || for side in [OrderSide::Buy, OrderSide::Sell].into_iter().cycle() {
            let trade = Trade::new(NOW(), side, dec!(100), dec!(1), LogStatus::UnFix, "1");
            MARKET_HUB.publish(BroadcastMessage {
                exchange: config.exchange_name.clone(),
                category: config.trade_category.clone(),
                symbol: config.trade_symbol.clone(),
                production: Some(false),
                source: 0,
                msg: MarketMessage::Trade(trade),
            }).unwrap();
            // Faster than the check for Ctrl-C.
            std::thread::sleep(Duration::from_millis(20));
        });

        py.run(c"import signal; signal.signal(signal.SIGINT, signal.default_int_handler)", None, None).unwrap();
        let name = "runner::proxy_tests::a_proxy_feeds_another_process_until_ctrl_c";
        let watched = status.clone();
        let other = std::thread::spawn(move || {
            let start = |production: &str| std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", name, "--nocapture"]).env(CLIENT, production)
                .stdout(std::process::Stdio::piped()).stderr(std::process::Stdio::piped()).spawn().unwrap();
            let mut children = [start("false"), start("true")];
            let end = Instant::now() + Duration::from_secs(20);
            while children.iter_mut().any(|child| child.try_wait().unwrap().is_none()) && Instant::now() < end {
                std::thread::sleep(Duration::from_millis(50));
            }
            let outputs = children.map(|mut child| {
                let _ = child.kill(); // without trades it waits forever
                child.wait_with_output().unwrap()
            });
            // No assertion here: without Ctrl-C the proxy would go on forever.
            let connected = watched.market.seen() && watched.market.silent() < 3 && !watched.ended()
                && watched.feed() == FeedState::Connected;
            offline.store(true, std::sync::atomic::Ordering::SeqCst);
            let end = Instant::now() + Duration::from_secs(5);
            while watched.feed() != FeedState::Reconnecting && Instant::now() < end {
                std::thread::sleep(Duration::from_millis(50));
            }
            let states = (connected, watched.feed());
            // Needs the GIL, which the proxy must let go. On Windows os.kill would end the process.
            Python::attach(|py| py.run(c"import signal; signal.raise_signal(signal.SIGINT)", None, None)).unwrap();
            (outputs, states)
        });
        let error = Runner::new().start_proxy(py).unwrap_err();
        let interrupted = error.downcast_ref::<PyErr>().is_some_and(|e| e.is_instance_of::<pyo3::exceptions::PyKeyboardInterrupt>(py));
        let (outputs, states) = py.detach(|| other.join().unwrap());
        assert_eq!(states, (true, FeedState::Reconnecting));
        for output in &outputs {
            assert!(output.status.success(), "{}\n{}", String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
        }
        assert!(interrupted, "{error}");
        std::thread::sleep(Duration::from_millis(200));
        assert!(status.ended(), "{status:?}");
        std::net::TcpListener::bind(BOARD_ADDRESS).expect("the order book server ended with the proxy");
    });
}
