use std::net::{SocketAddr, TcpListener};
use std::thread::JoinHandle;

use actix_web::{dev::ServerHandle, get, web, App, HttpResponse, HttpServer, Responder};
use anyhow::Context;

use rbot_lib::net::environment;
use rbot_lib::common::{get_orderbook, get_orderbook_json, get_orderbook_list, MarketConfig, OrderBook, OrderBookList};
use serde_derive::Deserialize;

#[get("/")]
async fn greet() -> impl Responder {
    let board = get_orderbook_list();

    let mut result = String::new();

    result += "<html><head></head></body><ul>";
    for item in board.into_iter() {
        result += &format!(r#"<li><a href='./board/json/{}'>{}</a></li>"#, item, item);
    }
    result += "</ul>";

    let board = get_orderbook_list();    
    result += "<ul>";
    for item in board.into_iter() {
        result += &format!(r#"<li><a href='./board/vec/{}'>{}</a></li>"#, item, item);
    }
    result += "</ul></body></html>";

    HttpResponse::Ok().content_type(
        "text/html; charset=utf-8")
        .body(
        result)
}

#[derive(Deserialize)]
struct PathInfo {
    exchange: String,
    category: String,
    symbol: String,
}

#[get("/board/json/{exchange}/{category}/{symbol}")]
async fn get_board_json(path: web::Path<PathInfo>) -> impl Responder {
    let path = OrderBookList::make_path_from_str(&path.exchange, &path.category, &path.symbol);
    log::debug!("get_board_json: {:?}", path);

    let json = get_orderbook_json(&path, 0);

    if json.is_err() {
        return HttpResponse::NotFound().body(format!("Not Found {}", path));
    }

    HttpResponse::Ok().body(json.unwrap())
}

#[get("/board/vec/{exchange}/{category}/{symbol}")]
async fn get_board_vec(path: web::Path<PathInfo>, source: web::Data<u64>) -> impl Responder {
    let path = OrderBookList::make_path_from_str(&path.exchange, &path.category, &path.symbol);
    log::debug!("get_board_json: {:?}", path);

    match get_orderbook(&path).and_then(|book| Ok((book.production(), book.to_binary()?))) {
        Ok((production, book)) => HttpResponse::Ok()
            .insert_header((SOURCE, source.to_string()))
            .insert_header((PRODUCTION, production.map_or(String::new(), |p| p.to_string())))
            .body(book),
        Err(e) => HttpResponse::NotFound().body(format!("Not Found {path}: {e}")),
    }
}



/// Headers of a board: the proxy that serves it, and whether it is of the main net.
const SOURCE: &str = "x-rbot-source";
const PRODUCTION: &str = "x-rbot-production";

/// Where `get_rest_orderbook` asks for boards.
pub const BOARD_ADDRESS: &str = "127.0.0.1:8080";

/// Serves the order books of this process over HTTP from its own thread, until it is dropped.
pub struct BoardServer {
    address: SocketAddr,
    handle: ServerHandle,
    thread: Option<JoinHandle<std::io::Result<()>>>,
    /// Holds the port even if the server ends early, so that no second proxy starts while the
    /// owner of this one still relays.
    _port: TcpListener,
}

impl BoardServer {
    /// Returns when the server accepts requests. It is an error if the address is taken.
    /// `source` marks the boards, like the trades of the same proxy.
    pub fn start(address: &str, source: u64) -> anyhow::Result<Self> {
        let listener = TcpListener::bind(address)
            .with_context(|| format!("cannot serve order books on {address}. Is another start_proxy running?"))?;
        let address = listener.local_addr()?;
        let port = listener.try_clone()?;
        let (started, wait) = std::sync::mpsc::channel();
        let thread = std::thread::Builder::new().name("board server".into()).spawn(move || {
            actix_rt::System::new().block_on(async move {
                let server = HttpServer::new(move || {
                    App::new().app_data(web::Data::new(source)).service(greet).service(get_board_json).service(get_board_vec)
                })
                // Its own handlers would take Ctrl-C and SIGTERM away from the process.
                .disable_signals()
                .listen(listener)?
                .run();
                let _ = started.send(server.handle());
                server.await
            })
        })?;
        match wait.recv() {
            Ok(handle) => Ok(Self { address, handle, thread: Some(thread), _port: port }),
            Err(_) => match thread.join() {
                Ok(Err(e)) => Err(e).context("the order book server did not start"),
                _ => anyhow::bail!("the order book server did not start"),
            },
        }
    }

    pub fn address(&self) -> SocketAddr {
        self.address
    }

    pub fn is_running(&self) -> bool {
        self.thread.as_ref().is_some_and(|thread| !thread.is_finished())
    }
}

impl Drop for BoardServer {
    fn drop(&mut self) {
        // The request to stop is sent by the call. The future only waits for the end, as join does.
        drop(self.handle.stop(false));
        if let Some(thread) = self.thread.take() {
            if !matches!(thread.join(), Ok(Ok(()))) {
                log::error!("the order book server ended with an error");
            }
        }
    }
}


/// The board of a market from `start_proxy`. Fails if it is not of the environment `production`,
/// or not from the proxy `source` that sent the trades (0: no trade came yet).
pub fn get_rest_orderbook(config: &MarketConfig, production: Option<bool>, source: u64) -> anyhow::Result<OrderBook> {
    fetch_board(BOARD_ADDRESS, config, production, source)
}

fn fetch_board(address: &str, config: &MarketConfig, production: Option<bool>, source: u64) -> anyhow::Result<OrderBook> {
    let path = OrderBookList::make_path(config);
    let reply = reqwest::blocking::get(format!("http://{address}/board/vec/{path}"))?;
    if !reply.status().is_success() {
        anyhow::bail!("start_proxy has no order book: {}", reply.text()?);
    }
    let header = |name| reply.headers().get(name).and_then(|value| value.to_str().ok()).unwrap_or_default();
    let served = header(PRODUCTION).parse::<bool>().ok();
    anyhow::ensure!(production.is_none() || served == production,
        "start_proxy has the order book {path} of {}, but this run needs {}", environment(served), environment(production));
    anyhow::ensure!(source == 0 || header(SOURCE) == source.to_string(),
        "the order book {path} is from another start_proxy than the trades. Wait for its first trade");
    OrderBook::from_bin(config, reply.bytes()?.to_vec())
}


#[cfg(test)]
mod test_rest_server {
    use super::*;

    #[test]
    fn a_board_must_match_the_environment_and_the_proxy() {
        use rbot_lib::common::BoardTransfer;
        let config = MarketConfig { exchange_name: "BOARD".into(), trade_category: "spot".into(),
            trade_symbol: "A".into(), ..Default::default() };
        let server = BoardServer::start("127.0.0.1:0", 7).unwrap();
        let fetch = |production, source| fetch_board(&server.address().to_string(), &config, production, source);
        let error = |production, source| fetch(production, source).unwrap_err().to_string();
        assert!(error(Some(true), 7).contains("no order book"));

        let mut book = OrderBook::with_environment(&config, 10, Some(true));
        let mut snapshot = BoardTransfer::new();
        snapshot.insert_ask(&(101.into(), 5.into()));
        book.update(&snapshot);
        for (production, source) in [(Some(true), 7), (Some(true), 0), (None, 7)] {
            assert_eq!(fetch(production, source).unwrap().get_board_vec().unwrap().1.len(), 1);
        }
        assert!(error(Some(false), 7).contains("needs the test net"));
        assert!(error(Some(true), 8).contains("another start_proxy"));

        let _unknown = OrderBook::new(&config, 10);
        assert!(error(Some(true), 7).contains("unknown environment"));
    }

    #[test]
    fn a_server_answers_until_it_is_dropped() {
        let server = BoardServer::start("127.0.0.1:0", 1).unwrap();
        let address = server.address().to_string();
        assert!(server.is_running());
        assert!(reqwest::blocking::get(format!("http://{address}/")).unwrap().status().is_success());
        let error = BoardServer::start(&address, 1).err().expect("the address is taken");
        assert!(error.to_string().contains(&address), "{error}");

        // A server that ends early keeps its port until its owner is done.
        drop(server.handle.stop(false));
        let end = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while server.is_running() && std::time::Instant::now() < end {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(!server.is_running());
        assert!(BoardServer::start(&address, 1).is_err());
        drop(server);
        assert!(reqwest::blocking::get(format!("http://{address}/")).is_err());
        BoardServer::start(&address, 1).unwrap();
    }
}
