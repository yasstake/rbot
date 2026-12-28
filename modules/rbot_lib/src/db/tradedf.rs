use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use once_cell::sync::Lazy;
//use pyo3::sync::GILOnceCell;
use polars::frame::DataFrame;
use pyo3_polars::PyDataFrame;

use crate::{
    common::{time_string, MarketConfig, MicroSec, Trade, DAYS, FLOOR_DAY, NOW, TODAY},
    db::{
        append_df, end_time_df, make_empty_ohlcvv, mark_time_order, merge_df, ohlcv_start, ohlcvv_df,
        start_time_df, TradeBuffer, select_df_lazy
    },
    net::RestApi,
};

use super::{
    convert_timems_to_datetime, ohlcv_df, ohlcv_floor_fix_time, ohlcv_from_ohlcvv_df, ohlcvv_from_ohlcvv_df, vap_df, TradeArchive, TradeDb
};
use anyhow::anyhow;

//static EXCHANGE_DB_CACHE: Lazy<Mutex<HashMap<String, Arc<Mutex<TradeDataFrame>>>>> =
static TRADE_DATAFRAME_CACHE: Lazy<Mutex<HashMap<String, Arc<Mutex<TradeDataFrame>>>>> =
    Lazy::new(|| Mutex::new(HashMap::new()));

fn insert_trade_dataframe_cache(
    config: &MarketConfig,
    production: bool,
    trade_dataframe: TradeDataFrame,
) -> anyhow::Result<Arc<Mutex<TradeDataFrame>>> {
    let key = format!("{}/{}", super::get_data_root(), config.key_string(production));

    let mut lock = TRADE_DATAFRAME_CACHE.lock().unwrap();
    let dataframe = Arc::new(Mutex::new(trade_dataframe));
    lock.insert(key, dataframe.clone());

    Ok(dataframe)
}

fn get_trade_dataframe_cache(
    config: &MarketConfig,
    production: bool,
) -> anyhow::Result<Arc<Mutex<TradeDataFrame>>> {
    let key = format!("{}/{}", super::get_data_root(), config.key_string(production));

    let lock = TRADE_DATAFRAME_CACHE.lock().unwrap();
    if let Some(trade_dataframe) = lock.get(&key) {
        return Ok(trade_dataframe.clone());
    }

    Err(anyhow!("no TradeDataFrame [key={}] found", key))
}

pub const OHLCV_WINDOW_SEC: i64 = 60; // min

pub struct TradeDataFrame {
    db: TradeDb,
    archive: TradeArchive,

    cache_df: DataFrame,
    cache_ohlcvv: DataFrame,
    /// Period of the archive that is in the cache. Its files do not change while this holds, so
    /// they are read once. Trades of the DB still arrive and are read at every call.
    cached_archive: Option<(MicroSec, MicroSec)>,
    /// First day of the archive when `cached_archive` was set. `rbot-ai sync` in another process
    /// can add earlier days.
    cached_archive_start: MicroSec,
}

impl TradeDataFrame {
    pub fn archive_end_default() -> MicroSec {
        NOW() - DAYS(2)
    }

    pub fn get(config: &MarketConfig, production: bool) -> anyhow::Result<Arc<Mutex<Self>>> {
        if let Ok(trade_dataframe) = get_trade_dataframe_cache(config, production) {
            return Ok(trade_dataframe);
        }

        let trade_dataframe = TradeDataFrame::open(config, production)?;
        let trade_data_frame = insert_trade_dataframe_cache(config, production, trade_dataframe)?;

        Ok(trade_data_frame)
    }

    pub fn vacuum(&self) -> anyhow::Result<()> {
        self.db.vacuum()
    }

    pub fn get_archive_start_time(&self) -> MicroSec {
        self.archive.start_time()
    }

    pub fn get_archive_end_time(&mut self) -> MicroSec {
        self.archive.end_time()
    }
    
    pub fn get_db_start_time(&self, since_time: MicroSec) -> MicroSec {
        self.db.start_time(since_time)
    }

    pub fn get_db_end_time(&self, from_time: MicroSec) -> MicroSec {
        self.db.end_time(from_time)
    }

    pub fn get_archive(&self) -> TradeArchive {
        self.archive.clone()
    }

    #[doc(hidden)]
    pub fn expire_archive_check(&mut self) {
        self.archive.expire_check();
    }

    /// Replace the archive with one that was updated outside the DB lock
    /// (e.g. after `TradeArchive::download`).
    pub fn set_archive(&mut self, archive: TradeArchive) {
        self.archive = archive;
        self.cached_archive = None;
    }

    pub fn start_time(&self) -> MicroSec {
        let archive_start = self.get_archive_start_time();

        if archive_start != 0 {
            return archive_start;
        }

        

        self.db.start_time(Self::archive_end_default())
    }

    pub fn end_time(&mut self) -> MicroSec {
        let archive_end = self.archive.end_time();

        let db_end = self.get_db_end_time(Self::archive_end_default());

        if db_end != 0 && archive_end < db_end {
            return db_end;
        }

        archive_end
    }

    /*
    pub fn set_cache_ohlcvv(&mut self, df: DataFrame) -> anyhow::Result<()> {
        let start_time: MicroSec = df
            .column(KEY::timestamp)
            .unwrap()
            .min()
            .unwrap()
            .unwrap_or(0);
        let end_time: MicroSec = df
            .column(KEY::timestamp)
            .unwrap()
            .max()
            .unwrap()
            .unwrap_or(0);


        let head = select_df(&self.cache_ohlcvv, 0, start_time);
        let tail = select_df(&self.cache_ohlcvv, end_time, 0);

        log::debug!(
            "set_cache_ohlcvv head {} /tail {}/ df {}",
            head.shape().0,
            tail.shape().0,
            df.shape().0
        );

        log::debug!("df {:?}", df.head(Some(2)));
        log::debug!("head {:?}", head.head(Some(2)));
        log::debug!("tail {:?}", tail.head(Some(2)));

        let df = append_df(&head, &df)?;
        let df = append_df(&df, &tail)?;

        self.cache_ohlcvv = df;

        Ok(())
    }
    */

    pub fn open_channel(&mut self) -> anyhow::Result<super::TradeSender> {
        self.db.open_channel()
    }

    /// Turn the trades recorded in the DB into archive days, for exchanges
    /// without a public archive. `start`/`end` of 0 mean the first recorded
    /// day / today. Today is never archived. See `TradeArchive::write_local_day`.
    pub fn archive_recorded(
        &mut self,
        start: MicroSec,
        end: MicroSec,
        force: bool,
        allow_partial: bool,
    ) -> anyhow::Result<Vec<super::DayReport>> {
        self.cached_archive = None;
        let first = if start > 0 { start } else { self.db.start_time(0) };
        let end = if end > 0 { end.min(TODAY()) } else { TODAY() };
        let mut reports = Vec::new();
        if first == 0 {
            return Ok(reports);
        }
        let mut day = FLOOR_DAY(first);
        while day + DAYS(1) <= end {
            let mut trades = Vec::new();
            self.db.select(day, day + DAYS(1), |t| {
                trades.push(t.clone());
                Ok(())
            })?;
            reports.push(self.archive.write_local_day(day, &trades, force, allow_partial)?);
            day += DAYS(1);
        }
        self.archive.analyze()?;
        Ok(reports)
    }

    /// Gaps of the stream that overlap `[start, end)`. The archive replaces what was filled.
    pub fn stream_gaps(&mut self, start: MicroSec, end: MicroSec) -> anyhow::Result<Vec<super::StreamGap>> {
        let start = start.max(self.get_archive_end_time());
        self.db.stream_gaps(start, end)
    }

    pub fn verify_data(&self, start: i64, end: i64) -> anyhow::Result<Vec<super::DayReport>> {
        self.archive.verify_data(start, end)
    }

    pub async fn repair_data<T: RestApi>(&mut self, api: &T, start: i64, end: i64, include_unverified: bool) -> anyhow::Result<Vec<super::DayReport>> {
        let result = self.archive.repair_data(api, start, end, include_unverified).await;
        self.clear_cache();
        result
    }

    /// Read everything again, after the stored trades changed.
    pub fn clear_cache(&mut self) {
        self.cache_df = TradeBuffer::new().to_dataframe();
        self.cache_ohlcvv = make_empty_ohlcvv();
        self.cached_archive = None;
    }

    pub async fn download_archive<T>(
        &mut self,
        api: &T,
        ndays: i64,
        force: bool,
        verbose: bool,
    ) -> anyhow::Result<Vec<super::DayReport>>
    where
        T: RestApi,
    {
        self.cached_archive = None;
        self.archive.download(api, ndays, force, verbose).await
    }

    pub fn select_cache_df(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
    ) -> anyhow::Result<DataFrame> {
        let df = select_df_lazy(&self.cache_df, start_time, end_time).collect()?;

        Ok(df)
    }

    pub fn select_cache_ohlcv_df(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
    ) -> anyhow::Result<DataFrame> {
        let df = select_df_lazy(&self.cache_ohlcvv, start_time, end_time).collect()?;

        Ok(df)
    }

    pub fn fetch_cache_df(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
    ) -> anyhow::Result<DataFrame> {
        let archive_end = self.get_archive_end_time();

        if start_time <= archive_end {
            let df1 = self.fetch_archive_df(start_time, end_time)?;

            if archive_end <= end_time || end_time == 0 {
                let df2 = self.fetch_db_df(archive_end, end_time)?;
                append_df(&df1, &df2)
            }
            else {
                Ok(df1)
            }
        } else {
            self.fetch_db_df(start_time, end_time)
        }
    }

    pub fn fetch_archive_df(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
    ) -> anyhow::Result<DataFrame> {
        self.archive.fetch_cachedf(start_time, end_time)
    }

    pub fn fetch_db_df(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
    ) -> anyhow::Result<DataFrame> {
        self.db.fetch_cachedf(start_time, end_time)
    }


    pub fn update_cache_all(&mut self) -> anyhow::Result<()> {
        self.update_cache_df(0, 0, true)
    }

    pub fn expire_cache_df(&mut self, forget_before: MicroSec) -> anyhow::Result<()>{
        let forget_before = FLOOR_DAY(forget_before); // expire by date.
        log::debug!("Expire cache {}", time_string(forget_before));

        self.cache_df = select_df_lazy(&self.cache_df, forget_before, 0).collect()?;
        self.cache_ohlcvv = select_df_lazy(&self.cache_ohlcvv, forget_before, 0).collect()?;
        self.cached_archive = self.cached_archive
            .map(|(start, end)| (start.max(forget_before), end))
            .filter(|(start, end)| start < end);

        Ok(())
    }

    /// Read a period into the cache, and remember which part of it came from the archive.
    fn load_cache(&mut self, start_time: MicroSec, end_time: MicroSec) -> anyhow::Result<()> {
        let df = self.fetch_cache_df(start_time, end_time)?;
        self._update_cache_df(&df)?;

        let archive_end = self.get_archive_end_time();
        let end = if end_time == 0 { archive_end } else { end_time.min(archive_end) };
        if start_time < end {
            self.cached_archive_start = self.archive.start_time();
            self.cached_archive = Some(match self.cached_archive {
                Some((s, e)) if start_time <= e && s <= end => (s.min(start_time), e.max(end)),
                _ => (start_time, end),
            });
        }

        Ok(())
    }

    fn _update_cache_df(
        &mut self,
        df: &DataFrame
    ) -> anyhow::Result<()>
    {
        self.cache_df = merge_df(&self.cache_df, df)?;

        let ohlcvv = ohlcvv_df(df, 0, 0, OHLCV_WINDOW_SEC)?;
        self.cache_ohlcvv = merge_df(&self.cache_ohlcvv, &ohlcvv)?;
        mark_time_order(&mut self.cache_df)?;
        mark_time_order(&mut self.cache_ohlcvv)?;

        Ok(())
    }

    pub fn update_cache_df(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
        force: bool
    ) -> anyhow::Result<()> {
        let start_time = if start_time != 0 {
            FLOOR_DAY(start_time - DAYS(1))
        }
        else {
            0
        };

        let end_time = if end_time != 0 {
            FLOOR_DAY(end_time + DAYS(3))
        }
        else {
            0
        };

        let df_start = start_time_df(&self.cache_df).unwrap_or(0);
        let df_end = end_time_df(&self.cache_df).unwrap_or(0);

        if force || df_start == 0 {
            self.load_cache(start_time, end_time)?;
        }
        else {
            // Looks at the directory from time to time. Without this, calls that the cache can
            // answer would never notice days that another process added.
            self.archive.end_time();
            if self.archive.start_time() != self.cached_archive_start {
                self.cached_archive = None;
            }
            // The archive up to here is in the cache.
            let cached = self.cached_archive.filter(|(start, _)| *start <= start_time).map_or(0, |(_, end)| end);

            let start_time = if start_time <= df_start {
                start_time.max(cached)
            }
            else {
                if df_start < start_time - DAYS(4) {
                    self.expire_cache_df(FLOOR_DAY(start_time - DAYS(2)))?;
                }

                ohlcv_start(df_end).max(cached)
            };

            let end_time = if df_end <= end_time || end_time == 0 {
                end_time
            }
            else {
                df_start
            };
            
            if start_time < end_time || end_time == 0 {
                self.load_cache(start_time, end_time)?;
            }
        };

        Ok(())
    }

    /*
    pub fn update_cache_df(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
    ) -> anyhow::Result<()> {
        log::debug!("update_cache_df {} -> {}", start_time, end_time);

        let df_start_time: i64;

        let end_time = if end_time == 0 {
            NOW()
        }
        else {
            end_time
        };

        let start_time = if start_time == 0 {
            self.get_archive_start_time()
        }
        else {
            start_time
        };

        let cache_time = end_time - start_time;
        if self.cache_duration < cache_time {
            log::debug!("update cache duration {}", self.cache_duration);
            self.cache_duration = cache_time;
        }

        match start_time_df(&self.cache_df) {
            Some(t) => {
                df_start_time = t;
            }
            _ => {
                log::debug!(
                    "cache update all {} -> {}",
                    time_string(start_time),
                    time_string(end_time)
                );
                // no cache / update all
                self.load_cachedf(start_time, end_time)?;

                let df_start_time = if let Some(t) = start_time_df(&self.cache_df) {
                    t
                } else {
                    return Ok(());
                };

                let df_end_time = if let Some(t) = end_time_df(&self.cache_df) {
                    t
                } else {
                    return Ok(());
                };

                // update ohlcv
                self.cache_ohlcvv = ohlcvv_df(
                    &self.cache_df,
                    ohlcv_start(df_start_time),
                    df_end_time,
                    OHLCV_WINDOW_SEC,
                )?;
                return Ok(()); // update cache all.
            }
        }

        let df_end_time = end_time_df(&self.cache_df).unwrap();

        // load data and merge cache
        if start_time < df_start_time {
            let df1 = &self.select_raw_df(start_time, df_start_time)?;

            let len = df1.shape().0;
            // データがあった場合のみ更新
            if 0 < len {
                let new_df_start_time = start_time_df(&df1).unwrap();
                let new_df_end_time = end_time_df(&df1).unwrap();

                self.cache_df = merge_df(&df1, &self.cache_df)?;

                // update ohlcv
                let ohlcv1_start = ohlcv_start(new_df_start_time);
                let ohlcv1_end = ohlcv_start(new_df_end_time); // only use fixed data

                log::debug!(
                    "ohlcVV cache update diff before {} -> {}",
                    time_string(ohlcv1_start),
                    time_string(ohlcv1_end)
                );
                let ohlcv1 = ohlcvv_df(&self.cache_df, ohlcv1_start, ohlcv1_end, OHLCV_WINDOW_SEC)?;

                if ohlcv1.shape().0 != 0 {
                    let ohlcv2 = select_df_lazy(&self.cache_ohlcvv, ohlcv1_end, 0).collect()?;
                    self.cache_ohlcvv = merge_df(&ohlcv1, &ohlcv2)?;
                }
            }
        } else {
            // expire cache ducarion * 2
            if df_start_time < start_time - self.cache_duration * 2 {
                self.expire_cache_df(start_time - self.cache_duration)?;
            }
        }

        if df_end_time < end_time {
            // 3日先までキャッシュを先読み
            let df2 = &self.select_raw_df(df_end_time, FLOOR_DAY(end_time + DAYS(4)))?;

            log::debug!(
                "load data after cache(2days) df1={:?} df2={:?}",
                self.cache_df.shape(),
                df2.shape()
            );

            if df2.shape().0 != 0 {
                let new_df_start_time = start_time_df(&df2).unwrap();
                let new_df_end_time = end_time_df(&df2).unwrap();
                // update ohlcv
                let ohlcv2_start = ohlcv_start(new_df_start_time);
                let ohlcv2_end = ohlcv_start(new_df_end_time); // use only fix data

                log::debug!(
                    "load data AFTER cache df1={:?} df2={:?}",
                    self.cache_df.shape(),
                    df2.shape()
                );
                self.cache_df = merge_df(&self.cache_df, &df2)?;

                log::debug!(
                    "ohlcVV cache update diff after {} ",
                    time_string(ohlcv2_start),
                );
                let ohlcv1 = select_df_lazy(&self.cache_ohlcvv, 0, ohlcv2_start).collect()?;
                let ohlcv2 = ohlcvv_df(&self.cache_df, ohlcv2_start, ohlcv2_end, OHLCV_WINDOW_SEC)?;

                self.cache_ohlcvv = merge_df(&ohlcv1, &ohlcv2)?;
            }
        }

        Ok(())
    }
    */

    fn _ohlcvv_df(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
        time_window_sec: i64,
    ) -> anyhow::Result<DataFrame> {
        let start_time = ohlcv_floor_fix_time(start_time, time_window_sec); // 開始tickは確定足、終了は未確定足もOK.

        self.update_cache_df(start_time, end_time, false)?;

        if time_window_sec % OHLCV_WINDOW_SEC == 0 {
            let bars = self.bars_until(start_time, end_time)?;
            ohlcvv_from_ohlcvv_df(&bars, start_time, end_time, time_window_sec)
        } else {
            ohlcvv_df(&self.cache_df, start_time, end_time, time_window_sec)
        }
    }

    pub fn py_ohlcvv_polars(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
        window_sec: i64,
    ) -> anyhow::Result<PyDataFrame> {
        let mut df = self._ohlcvv_df(start_time, end_time, window_sec)?;

        convert_timems_to_datetime(&mut df)?;

        Ok(PyDataFrame(df))
    }

    fn _ohlcv_df(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
        time_window_sec: i64,
    ) -> anyhow::Result<DataFrame> {
        let start_time = ohlcv_floor_fix_time(start_time, time_window_sec); // 開始tickは確定足、終了は未確定足もOK.

        self.update_cache_df(start_time, end_time, false)?;

        if time_window_sec % OHLCV_WINDOW_SEC == 0 {
            let bars = self.bars_until(start_time, end_time)?;
            ohlcv_from_ohlcvv_df(&bars, start_time, end_time, time_window_sec)
        } else {
            ohlcv_df(&self.cache_df, start_time, end_time, time_window_sec)
        }
    }

    pub fn py_ohlcv_polars(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
        window_sec: i64,
    ) -> anyhow::Result<PyDataFrame> {
        let mut df = self._ohlcv_df(start_time, end_time, window_sec)?;
        convert_timems_to_datetime(&mut df)?;
        let df = PyDataFrame(df);

        Ok(df)
    }

    /// Cached one-minute bars, with the bar that contains `end_time` rebuilt from the
    /// trades before it. The cached bar also holds the rest of its minute.
    fn bars_until(&self, start_time: MicroSec, end_time: MicroSec) -> anyhow::Result<DataFrame> {
        let cut = ohlcv_start(end_time);
        // 0 means up to the latest trade.
        if end_time == 0 || cut == end_time {
            return Ok(self.cache_ohlcvv.clone());
        }
        let head = select_df_lazy(&self.cache_ohlcvv, start_time, cut).collect()?;
        let tail = ohlcvv_df(&self.cache_df, cut, end_time, OHLCV_WINDOW_SEC)?;
        merge_df(&head, &tail)
    }

    pub fn py_vap(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
        price_unit: i64,
    ) -> anyhow::Result<PyDataFrame> {
       
        let df = self.vap(start_time, end_time, price_unit)?;

        let py_df = PyDataFrame(df);

        Ok(py_df)
    }

    pub fn vap(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
        price_unit: i64,
    ) -> anyhow::Result<DataFrame> {
        self.update_cache_df(start_time, end_time, false)?;
        let df = vap_df(&self.cache_df, start_time, end_time, price_unit);

        Ok(df)
    }

    pub fn info(&mut self) -> String {
        let min = self.start_time();
        let max = self.end_time();

        format!(
            "{{\"start\": {}, \"end\": {}}}",
            time_string(min),
            time_string(max)
        )
    }

    pub fn _repr_html_(&mut self) -> String {
        let min = self.start_time();
        let max = self.end_time();

        let archive_min = self.get_archive_start_time();
        let archive_max = self.get_archive_end_time();

        let db_min = self.get_db_start_time(0);
        let db_max = self.get_db_end_time(0);

        format!(
            r#"
            <table>
            <caption>Trade Database info table</caption>
            <tr><th>start</th><th>end</th></tr>
            <tr><td>{:?}</td><td>{:?}</td></tr>
            <tr><td>{:?}</td><td>{:?}</td></tr>
            <tr><td><b>days=</b></td><td>{}</td></tr>                
            </table>                
            <table>
            <caption>Archive Data</caption>
            <tr><th>start</th><th>end</th></tr>
            <tr><td>{:?}</td><td>{:?}</td></tr>
            <tr><td>{:?}</td><td>{:?}</td></tr>
            <tr><td><b>days=</b></td><td>{}</td></tr>                
            </table>                
            <table>
            <caption>DataBase Data</caption>
            <tr><th>start</th><th>end</th></tr>
            <tr><td>{:?}</td><td>{:?}</td></tr>
            <tr><td>{:?}</td><td>{:?}</td></tr>
            <tr><td><b>days=</b></td><td>{}</td></tr>                
            </table>                


            "#,
            min,
            max,
            time_string(min),
            time_string(max),
            (max - min) / DAYS(1),
            archive_min,
            archive_max,
            time_string(archive_min),
            time_string(archive_max),
            (archive_max - archive_min) / DAYS(1),
            db_min,
            db_max,
            time_string(db_min),
            time_string(db_max),
            (db_max - db_min) / DAYS(1),
        )
    }

    pub fn insert_records(&mut self, trades: &Vec<Trade>) -> anyhow::Result<i64> {
        self.db.insert_records(trades)
    }

    pub fn db_start_up_rec(&mut self) -> Option<Trade> {
        self.db.get_last_start_up_rec()
    }

    pub fn latest_db_rec(&mut self, search_before: MicroSec) -> Option<Trade> {
        self.db.get_latest_rec(search_before)
    }

}

impl TradeDataFrame {
    fn open(config: &MarketConfig, production: bool) -> anyhow::Result<Self> {
        let conn = TradeDb::open(config, production)?;
        log::debug!("db open success");
        let archive = TradeArchive::new(config, production);

        // setup cache
        let df = TradeBuffer::new().to_dataframe();
        let ohlcv = make_empty_ohlcvv();

        Ok(TradeDataFrame {
            db: conn,
            archive,

            cache_df: df,
            cache_ohlcvv: ohlcv,
            cached_archive: None,
            cached_archive_start: 0,
        })
    }
}
