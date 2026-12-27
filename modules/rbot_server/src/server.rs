use std::net::{SocketAddr, TcpListener};
use std::thread::JoinHandle;

use actix_web::{dev::ServerHandle, get, web, App, HttpResponse, HttpServer, Responder};
use anyhow::Context;

use rbot_lib::common::{get_orderbook_bin, get_orderbook_json, get_orderbook_list, MarketConfig, OrderBook, OrderBookList};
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
async fn get_board_vec(path: web::Path<PathInfo>) -> impl Responder {
    let path = OrderBookList::make_path_from_str(&path.exchange, &path.category, &path.symbol);
    log::debug!("get_board_json: {:?}", path);

    let vec = get_orderbook_bin(&path);

    if vec.is_err() {
        return HttpResponse::NotFound().body(format!("Not Found {}", path));
    }

    HttpResponse::Ok().body(vec.unwrap())
}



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
    pub fn start(address: &str) -> anyhow::Result<Self> {
        let listener = TcpListener::bind(address)
            .with_context(|| format!("cannot serve order books on {address}. Is another start_proxy running?"))?;
        let address = listener.local_addr()?;
        let port = listener.try_clone()?;
        let (started, wait) = std::sync::mpsc::channel();
        let thread = std::thread::Builder::new().name("board server".into()).spawn(move || {
            actix_rt::System::new().block_on(async move {
                let server = HttpServer::new(|| {
                    App::new().service(greet).service(get_board_json).service(get_board_vec)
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


pub fn get_rest_orderbook(config: &MarketConfig) -> anyhow::Result<OrderBook> {
    let path = OrderBookList::make_path(config);

    let r = reqwest::blocking::get(format!("http://{BOARD_ADDRESS}/board/vec/{path}"))?.bytes()?;

    let board = OrderBook::from_bin(config, r.to_vec())?;

    Ok(board)
}


#[cfg(test)]
mod test_rest_server {
    use super::*;

    #[test]
    fn a_server_answers_until_it_is_dropped() {
        let server = BoardServer::start("127.0.0.1:0").unwrap();
        let address = server.address().to_string();
        assert!(server.is_running());
        assert!(reqwest::blocking::get(format!("http://{address}/")).unwrap().status().is_success());
        let error = BoardServer::start(&address).err().expect("the address is taken");
        assert!(error.to_string().contains(&address), "{error}");

        // A server that ends early keeps its port until its owner is done.
        drop(server.handle.stop(false));
        let end = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while server.is_running() && std::time::Instant::now() < end {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(!server.is_running());
        assert!(BoardServer::start(&address).is_err());
        drop(server);
        assert!(reqwest::blocking::get(format!("http://{address}/")).is_err());
        BoardServer::start(&address).unwrap();
    }
}
