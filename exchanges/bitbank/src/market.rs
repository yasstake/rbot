// Copyright(c) 2022-2024. yasstake. All rights reserved.

use std::sync::{Arc, Mutex, RwLock};

use pyo3_polars::PyDataFrame;
use rbot_blockon::BLOCK_ON;
use rbot_lib::common::{AccountCoins, ExchangeConfig, Trade, DAYS, FLOOR_DAY};
use rbot_lib::common::BoardItem;
use rbot_lib::common::MarketConfig;
use rbot_lib::common::MarketStream;
use rbot_lib::common::MicroSec;
use rbot_lib::common::Order;
use rbot_lib::common::OrderBook;
use rbot_lib::common::NOW;
use rbot_lib::db::TradeDataFrame;
use rbot_market::{generate_market_config, MarketImpl};
use rbot_market::OrderInterfaceImpl;
use rust_decimal::Decimal;


use crate::{BitbankPrivateStreamClient, BitbankPublicWsClient, BitbankRestApi, BITBANK_BOARD_DEPTH};

use pyo3::prelude::*;

pub const BITBANK: &str = "BITBANK";

#[pyclass]
pub struct Bitbank {
    production: bool,
    enable_order: bool,
    server_config: ExchangeConfig,
    #[allow(dead_code)]
    user_handler: Option<rbot_market::ManagedStream>,
    user_feed: rbot_lib::common::UserFeed,
    api: BitbankRestApi,
}

rbot_market::python_exchange! { Bitbank,
    #[new]
    #[pyo3(signature = (production=false))]
    pub fn new(production: bool) -> Self {
        let server_config = ExchangeConfig::new(
            BITBANK,
            production,
            "https://public.bitbank.cc",
            "https://api.bitbank.cc",
            "wss://stream.bitbank.cc/socket.io/?EIO=4&transport=websocket",
            "", // Bitbank doesn't have private websocket
            "",
        );

        let api = BitbankRestApi::new(&server_config);

        Self {
            production,
            enable_order: false,
            server_config,
            user_handler: None,
            user_feed: Default::default(),
            api,
        }
    }

    #[getter]
    fn get_production(&self) -> bool {
        self.server_config.is_production()
    }

    pub fn open_market(&self, symbol: &str) -> anyhow::Result<BitbankMarket> {
        let config = generate_market_config(&self.server_config.get_exchange_name(), symbol)?;

        Ok(BitbankMarket::new(&self.server_config, &config))
    }

    /// Record the public order book into `folder`. Not public: for the `rbot-ai` commands.
    #[pyo3(signature = (symbol, folder, seconds, note=None))]
    fn _capture_board(&self, py: Python, symbol: &str, folder: std::path::PathBuf, seconds: u64, note: Option<String>) -> anyhow::Result<String> {
        rbot_market::run_capture::<crate::BitbankBoardFeed>(py, &self.api, symbol, &folder, seconds, note)
    }

    pub fn __str__(&self) -> String {
        format!(
            "{{production: {}, enable_order: {}, server_config: {:?} }}",
            self.production, self.enable_order, self.server_config
        )
    }
}

impl OrderInterfaceImpl<BitbankRestApi> for Bitbank {
    fn get_restapi(&self) -> &BitbankRestApi {
        &self.api
    }

    fn set_enable_order_feature(&mut self, enable_order: bool) {
        self.enable_order = enable_order;
    }

    fn get_enable_order_feature(&self) -> bool {
        self.enable_order
    }

    async fn connect_user_stream(&mut self, _: rbot_market::StreamDispatch) -> anyhow::Result<()> {
        rbot_market::managed_user_stream!(self, BitbankPrivateStreamClient)
    }
}


#[pyclass]
pub struct BitbankMarket {
    server_config: ExchangeConfig,
    config: MarketConfig,
    api: BitbankRestApi,
    pub db: Arc<Mutex<TradeDataFrame>>,
    pub board: Arc<RwLock<OrderBook>>,
    pub public_handler: Option<rbot_market::ManagedStream>,
}

rbot_market::python_market! { BitbankMarket, BitbankPublicWsClient,
    #[new]
    pub fn new(server_config: &ExchangeConfig, config: &MarketConfig) -> Self {
        log::debug!("open market BitbankMarket::new");
        BLOCK_ON(async { Self::async_new(server_config, config).await.unwrap() })
    }
}

rbot_market::market_adapter! { BitbankMarket, BitbankRestApi, BitbankPublicWsClient, BITBANK_BOARD_DEPTH, BufferedSnapshot,
    fn backfill_start(&self, time_from: MicroSec) -> MicroSec {
        if time_from == 0 || time_from < NOW() - DAYS(2) {
            FLOOR_DAY(NOW() - DAYS(1))
        } else {
            time_from
        }
    }
}

/// Downloads from a local server that answers like Bitbank.
#[cfg(test)]
mod download_test {
    use super::*;
    use rbot_lib::common::{MICRO_SECOND, SEC};
    use rbot_market::MarketImpl;
    use std::io::{BufRead, BufReader, Write};

    #[derive(Default)]
    struct Server {
        /// Time of the last of the 60 recent trades.
        last: MicroSec,
        /// Candles of the past days are empty.
        quiet: bool,
        broken: bool,
        days: Vec<String>,
    }

    const STEP: MicroSec = 2_500_000;

    fn answer(server: &mut Server, path: &str) -> (u16, String) {
        let name = path.rsplit('/').next().unwrap();
        let ok = |data: String| (200, format!(r#"{{"success":1,"data":{data}}}"#));
        if name == "transactions" {
            let trades: Vec<_> = (0..60).rev().map(|i| {
                let ms = (server.last - i * STEP) / 1000;
                format!(r#"{{"transaction_id":{ms},"side":"buy","price":"100","amount":"1","executed_at":{ms}}}"#)
            }).collect();
            return ok(format!(r#"{{"transactions":[{}]}}"#, trades.join(",")));
        }
        assert!(path.contains("/candlestick/1min/"), "{path}");
        server.days.push(name.to_string());
        let today = FLOOR_DAY(NOW());
        let day = (0..4).map(|n| today - DAYS(n)).find(|day| rbot_lib::common::date_string(*day) == name);
        let Some(day) = day.filter(|_| !server.broken) else {
            return (404, r#"{"success":0,"data":{"code":10000}}"#.into());
        };
        let minutes = if server.quiet && day < today { 0 } else { (NOW() - day).min(DAYS(1)) / SEC(60) };
        let candles: Vec<_> = (0..minutes).map(|i| {
            format!(r#"["100","101","99","100","4",{}]"#, (day + i * SEC(60)) / 1000)
        }).collect();
        ok(format!(r#"{{"candlestick":[{{"type":"1min","ohlcv":[{}]}}]}}"#, candles.join(",")))
    }

    fn open(symbol: &str) -> (BitbankMarket, Arc<Mutex<Server>>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = Arc::new(Mutex::new(Server::default()));
        let state = server.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let mut lines = BufReader::new(stream.try_clone().unwrap()).lines();
                let request = lines.next().unwrap().unwrap();
                while lines.next().is_some_and(|line| !line.unwrap().is_empty()) {}
                let (status, body) = answer(&mut state.lock().unwrap(), request.split(' ').nth(1).unwrap());
                write!(stream, "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()).unwrap();
            }
        });
        let config = generate_market_config(BITBANK, symbol).unwrap();
        let exchange = ExchangeConfig::new(BITBANK, false, &url, "", "", "", "");
        (BitbankMarket::new(&exchange, &config), server)
    }

    /// Stored trades: (time, is real).
    fn stored(market: &BitbankMarket) -> Vec<(MicroSec, bool)> {
        let mut rows = Vec::new();
        rbot_lib::db::TradeDb::open(&market.config, false).unwrap().select(0, 0, |trade| {
            rows.push((trade.time, trade.status != rbot_lib::common::LogStatus::Virtual));
            Ok(())
        }).unwrap();
        rows
    }

    fn real(rows: &[(MicroSec, bool)]) -> usize {
        rows.iter().filter(|(_, real)| *real).count()
    }

    #[test]
    fn recent_download_has_no_hole_and_keeps_every_real_trade() {
        let root = tempfile::tempdir().unwrap();
        rbot_lib::db::set_data_root(root.path().to_str().unwrap());
        let (mut market, server) = open("BTC/JPY");
        let run = |market: &mut BitbankMarket, force: bool| BLOCK_ON(async {
            MarketImpl::async_download_realtime::<BitbankPublicWsClient>(market, false, force, false).await
        });
        let ms = |time: MicroSec| time / 1000 * 1000;
        let begin = FLOOR_DAY(NOW() - DAYS(1));
        let check = |rows: &[(MicroSec, bool)], last: MicroSec| {
            assert_eq!((rows[0].0, rows[rows.len() - 1].0), (begin, ms(last)));
            for pair in rows.windows(2) {
                let gap = pair[1].0 - pair[0].0;
                assert!(gap <= SEC(75), "{} s after {}", gap / MICRO_SECOND, rbot_lib::common::time_string(pair[0].0));
            }
        };

        // The first download, with nothing stored. Read at once.
        let first = NOW() - SEC(900);
        server.lock().unwrap().last = first;
        run(&mut market, false).unwrap();
        let rows = stored(&market);
        check(&rows, first);
        assert_eq!(real(&rows), 60);

        // Later there are other recent trades, and candles between them.
        let second = NOW();
        server.lock().unwrap().last = second;
        run(&mut market, false).unwrap();
        let rows = stored(&market);
        check(&rows, second);
        assert_eq!(real(&rows), 120);

        // Nothing is deleted when the candles cannot be fetched.
        server.lock().unwrap().broken = true;
        assert!(run(&mut market, true).is_err());
        assert_eq!(stored(&market), rows);

        // A day without candles does not end the download.
        let (mut market, server) = open("ETH/JPY");
        *server.lock().unwrap() = Server { last: NOW(), quiet: true, ..Default::default() };
        run(&mut market, false).unwrap();
        let rows = stored(&market);
        let today = FLOOR_DAY(NOW());
        if SEC(300) < NOW() - today {
            assert_eq!(rows[0].0, today);
            assert_eq!(server.lock().unwrap().days.len(), 2);
        }
    }
}
