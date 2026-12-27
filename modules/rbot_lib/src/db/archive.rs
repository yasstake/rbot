mod local;
mod repair;
pub use local::DayCoverage;
pub use repair::DayReport;

use crate::{
    common::{
        date_string, parse_date, time_string, MarketConfig, MicroSec, OrderSide, PyFileBar, Trade,
        DAYS, FLOOR_DAY, MIN, NOW, TODAY,
    },
    db::{append_df, parquet_to_df, KEY},
    net::{http_status, is_rate_limited, RestApi},
};
use anyhow::{anyhow, Context};
use arrow::temporal_conversions::MICROSECONDS;
use parquet::{file::reader::SerializedFileReader, record::RowAccessor};
use rust_decimal::{prelude::FromPrimitive, Decimal};
// Import the `anyhow` crate and the `Result` type.
use super::{db_path_root, select_df_lazy};
use polars::prelude::{DataFrame, NamedFrom};
use polars::series::Series;

use std::{
    fs::{self, File},
    path::{Path, PathBuf},
    vec,
};

const EXTENSION: &str = "parquet";

/// Stop asking after so many days in a row failed for another reason than a missing file.
const MAX_FAILED_DAYS: i32 = 3;

const ARCHIVE_CHECK_INTERVAL: MicroSec = 10 * 60 * MICROSECONDS;

///
///Archive CSV format
///
///│ timestamp ┆ order_side  | price ┆ size │ id      |
///
///Archive DataFrame
///┌───────────┬───────┬──────┬────────────┐
///│ timestamp ┆ price ┆ size ┆ order_side │ id      |
///│ ---       ┆ ---   ┆ ---  ┆ ---        │         |
///│ i64       ┆ f64   ┆ f64  ┆ bool       │string   |
///└───────────┴───────┴──────┴────────────┘
///
///
/// log_df    ->   raw archvie file it may be different from exchanges.
/// archive_df -> archvie file that is stored in the local directory
/// chache_df -> df to use TradeTable's cache.
pub struct TradeArchive {
    config: MarketConfig,
    directory: PathBuf,
    last_archive_check_time: MicroSec,
    latest_archive_date: MicroSec,
    start_time: MicroSec,
    end_time: MicroSec,

    end_time_update_t: MicroSec,
}

impl Clone for TradeArchive {
    fn clone(&self) -> Self {
        let mut archive = Self {
            config: self.config.clone(),
            directory: self.directory.clone(),
            last_archive_check_time: self.last_archive_check_time,
            latest_archive_date: self.latest_archive_date,
            start_time: self.start_time,
            end_time: self.end_time,
            end_time_update_t: 0,
        };

        let r = archive.analyze();
        if r.is_err() {
            log::warn!("trade archive analyze error");
        }

        archive
    }
}

impl TradeArchive {
    pub fn new(config: &MarketConfig, production: bool) -> Self {
        let directory = db_path_root(&config.exchange_name, &config.trade_category,
            &config.trade_symbol, production).join("ARCHIVE");
        Self::in_directory(config, directory)
    }

    fn in_directory(config: &MarketConfig, directory: PathBuf) -> Self {
        let mut my = Self {
            config: config.clone(),
            directory,
            last_archive_check_time: 0,
            latest_archive_date: 0,
            start_time: 0,
            end_time: 0,
            end_time_update_t: 0,
        };

        let r = my.analyze();
        if r.is_err() {
            log::debug!("Archive analyze error {:?}", r);
        }

        log::debug!(
            "S: {:?} ({:?})",
            my.start_time(),
            time_string(my.start_time())
        );
        log::debug!("E: {:?} ({:?})", my.end_time(), time_string(my.end_time()));

        my
    }

    pub fn start_time(&self) -> MicroSec {
        self.start_time
    }

    pub fn end_time(&mut self) -> MicroSec {
        let _ = self.update_end_time();
        self.end_time
    }

    // check if the log data is already stored in local.
    pub fn has_local_archive(&self, date: MicroSec) -> bool {
        let archive_path = self.file_path(date);

        log::debug!("check file exists {:?}", archive_path);

        archive_path.exists()
    }

    /// Download the public daily files of the last `ndays` days that are not stored yet.
    ///
    /// One bad day does not stop the others. Returns the days it tried, newest first, with a
    /// `status`: `downloaded`, `missing` (the exchange has no such file), `failed`, or
    /// `skipped` (given up, because the exchange or the network does not answer).
    /// It is an error if days failed and none could be downloaded.
    pub async fn download<T>(
        &mut self,
        api: &T,
        ndays: i64,
        force: bool,
        verbose: bool,
    ) -> anyhow::Result<Vec<DayReport>>
    where
        T: RestApi,
    {
        let mut date = FLOOR_DAY(NOW());
        let mut bar = PyFileBar::new();

        if verbose {
            bar.print(&format!(
                "downloading web archvie from [{}]days before. force=[{}]",
                ndays, force
            ));
        }

        let mut days: Vec<DayReport> = Vec::new();
        let mut first_error = None;
        let mut failed_in_a_row = 0;
        let mut give_up = false;
        let mut total_files = -1;
        // Asked once, and only if a day is not stored.
        let mut latest = None;

        for i in 0..ndays {
            let wanted = force || !self.has_local_archive(date);
            if wanted && latest.is_none() {
                latest = Some(self.latest_archive_date(api).await?);
            }
            if wanted && latest.is_some_and(|latest| date <= latest) {
                if total_files == -1 {
                    total_files = ndays - i;

                    if verbose {
                        bar.init(total_files, true, true);
                        bar.set_total_files(total_files);
                    }
                }

                let mut report = DayReport::from([("date".into(), date_string(date))]);
                if give_up {
                    report.insert("status".into(), "skipped".into());
                    days.push(report);
                    date -= DAYS(1);
                    continue;
                }

                let url = api.history_web_url(&self.config, date);
                bar.next_file(&url, 10_000);
                bar.print(&url);

                let mut file_size = 0;

                let result = self
                    .replace_day(api, date, |count, content_len| {
                        if verbose {
                            if file_size == 0 {
                                bar.set_file_size(content_len);
                            }
                            file_size = content_len;

                            bar.set_file_progress(count);
                        }
                    })
                    .await;
                let status = match result {
                    Ok(count) => {
                        failed_in_a_row = 0;
                        report.insert("records".into(), count.to_string());
                        "downloaded"
                    }
                    Err(error) => {
                        report.insert("error".into(), format!("{error:#}"));
                        if http_status(&error).is_some_and(|s| s.as_u16() == 404) {
                            failed_in_a_row = 0;
                            "missing"
                        } else {
                            log::error!("archive of {} failed: {error:#}", date_string(date));
                            failed_in_a_row += 1;
                            give_up = is_rate_limited(&error) || MAX_FAILED_DAYS <= failed_in_a_row;
                            first_error.get_or_insert(error);
                            "failed"
                        }
                    }
                };
                report.insert("status".into(), status.into());
                days.push(report);
            }
            date -= DAYS(1);
        }

        self.analyze()?;

        if let Some(error) = first_error {
            if !days.iter().any(|day| day["status"] == "downloaded") {
                return Err(error.context("no daily file could be downloaded"));
            }
        }

        if verbose {
            bar.print(&format!(
                "Archived data: from:[{}] to:[{}]",
                time_string(self.start_time()),
                time_string(self.end_time())
            ));
        }

        Ok(days)
    }

    /// check the lates date in archive web site
    /// check the latest check time, within 60 min call this function, reuse cache value.
    ///
    /// A finished day that cannot be checked counts as published, so that the download tries
    /// it and reports what happens. That answer is not cached.
    pub async fn latest_archive_date<T>(&mut self, api: &T) -> anyhow::Result<MicroSec>
    where
        T: RestApi,
    {
        let now = NOW();
        if now - self.last_archive_check_time < MIN(60) {
            return Ok(self.latest_archive_date);
        }

        let today = TODAY();
        let mut latest = today;
        let mut i = 0;
        let mut confirmed = true;

        loop {
            log::debug!("check log exist = {}({})", time_string(latest), latest);

            match api.has_web_archive(&self.config, latest).await {
                Ok(true) => {
                    if confirmed {
                        self.last_archive_check_time = now;
                        self.latest_archive_date = latest;
                    }
                    return Ok(latest);
                }
                Ok(false) => {}
                Err(error) if is_rate_limited(&error) => return Err(error),
                Err(error) => {
                    log::warn!("cannot check the archive of {}: {error:#}", date_string(latest));
                    if latest < today {
                        return Ok(latest);
                    }
                    // Today has no complete file yet. Look at the finished days.
                    confirmed = false;
                }
            }
            latest -= DAYS(1);
            i += 1;
            if 5 < i {
                return Err(anyhow!(
                    "Find archive retry over {}/{}/{}",
                    i,
                    latest,
                    time_string(latest)
                ));
            }
        }
    }

    /// generate 0 row empty cache(stored in memory) df
    pub fn make_empty_cachedf() -> DataFrame {
        let time = Series::new(KEY::timestamp.into(), Vec::<MicroSec>::new());
        let price = Series::new(KEY::price.into(), Vec::<f64>::new());
        let size = Series::new(KEY::size.into(), Vec::<f64>::new());
        let order_side = Series::new(KEY::order_side.into(), Vec::<String>::new());
        let id = Series::new(KEY::id.into(), Vec::<String>::new());

        

        DataFrame::new_infer_height(vec![time.into(), order_side.into(), price.into(), size.into(), id.into()]).unwrap()
    }

    /// generate 0 row empty archive(stored in disk) df
    pub fn load_archive_df(&self, date: MicroSec) -> anyhow::Result<DataFrame> {
        let parquet_file = self.file_path(date);
        log::debug!(
            "read archive file into DataFrame {} ({})",
            date_string(date),
            date
        );
        let df = parquet_to_df(&parquet_file)?;

        Ok(df)
    }

    /// load from archived paquet file retrive specifed time frame.
    pub fn fetch_cachedf(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
    ) -> anyhow::Result<DataFrame> {
        // The end is excluded, so an end at midnight needs nothing of that day.
        let last = if 0 < end_time { end_time - 1 } else { 0 };
        let dates = self.select_dates(start_time, last)?;

        let mut df = Self::make_empty_cachedf();

        for date in dates {
            log::debug!("{:?}", date_string(date));

            let new_df = self.load_cache_df(date)?;

            df = append_df(&df, &new_df)?;
        }

        df = select_df_lazy(&df, start_time, end_time).collect()?;

        Ok(df)
    }

    /// load from parquet file and retrive as cachedf.
    pub fn load_cache_df(&mut self, date: MicroSec) -> anyhow::Result<DataFrame> {
        let date = FLOOR_DAY(date);

        if date < self.start_time() {
            log::warn!(
                "Not found in archive[too early] query={:?} < start_time{:?}",
                date_string(date),
                date_string(self.start_time())
            );
            return Ok(Self::make_empty_cachedf());
        }

        if self.end_time() <= date {
            log::warn!(
                "Not found in archive[too new] query={:?} >= end_time{:?}",
                date_string(date),
                date_string(self.end_time())
            );
            return Ok(Self::make_empty_cachedf());
        }

        let df = self.load_archive_df(date)?;

        log::debug!("{:?}", df);


        log::debug!("read into DataFrame complete");

        Ok(df)
    }

    /// execute f for each rec in archive within specifed time frame.
    pub fn foreach<F>(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
        f: &mut F,
    ) -> anyhow::Result<i64>
    where
        F: FnMut(&Trade) -> anyhow::Result<()>,
    {
        let dates = self.select_dates(start_time, end_time)?;

        let mut count: i64 = 0;
        for d in dates {
            count += self.foreach_paquet(d, f)?;
        }

        Ok(count)
    }

    /// execite f for each rec(trade) specifed a date.
    pub fn foreach_paquet<F>(&self, date: MicroSec, f: &mut F) -> anyhow::Result<i64>
    where
        F: FnMut(&Trade) -> anyhow::Result<()>,
    {
        let mut count = 0;

        let path = self.file_path(date);
        let unreadable = || {
            let name = path.file_name().unwrap_or_default().to_string_lossy();
            format!("cannot read trade file {name}")
        };
        let file = File::open(&path).with_context(unreadable)?;
        let reader = SerializedFileReader::new(file).with_context(unreadable)?;

        for row in reader {
            let row = row.with_context(unreadable)?;

            let timestamp = row.get_long(0)?;
            let order_side = row.get_string(1)?;
            let price = row.get_double(2)?;
            let size = row.get_double(3)?;
            let id = row.get_string(4)?;

            let trade = Trade::new(
                timestamp,
                OrderSide::from(order_side.as_str()),
                Decimal::from_f64(price).unwrap(),
                Decimal::from_f64(size).unwrap(),
                crate::common::LogStatus::FixArchiveBlock,
                id,
            );

            f(&trade)?;
            // log::debug!("{:?}" , trade);

            count += 1;
        }

        Ok(count)
    }

    pub fn select_dates(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
    ) -> anyhow::Result<Vec<MicroSec>> {
        let start_time = if start_time == 0 || start_time < self.start_time() {
            self.start_time()
        } else {
            FLOOR_DAY(start_time)
        };

        let end_time = if end_time == 0 || self.end_time() <= end_time {
            FLOOR_DAY(self.end_time() - 1)
        } else {
            FLOOR_DAY(end_time)
        };

        let all_dates = self.list_dates()?;

        if all_dates.is_empty() {
            return Err(anyhow!(
                "no data in archive from {} -> to {}",
                date_string(start_time),
                date_string(end_time)
            ));
        }

        let mut dates: Vec<MicroSec> = all_dates
            .into_iter()
            .filter(|date| start_time <= *date && *date <= end_time)
            .collect();

        dates.sort();

        Ok(dates)
    }

    /// get the date of the file. 0 if the file does not exist
    /// File name
    pub fn file_date(&self, path: &PathBuf) -> anyhow::Result<MicroSec> {
        let file_stem = path.file_stem().and_then(|v| v.to_str()).context("invalid archive name")?;

        let date: Vec<&str> = file_stem.split("-").collect();

        let date = date[date.len() - 1];

        anyhow::ensure!(date.is_ascii(), "non-ASCII archive date");
        let timestamp = parse_date(date)?;

        Ok(timestamp)
    }

    pub fn update_end_time(&mut self) -> anyhow::Result<()> {
        if NOW() - self.end_time_update_t >= ARCHIVE_CHECK_INTERVAL {
            self.analyze()?;
        }
        Ok(())
    }

    /// Look at the directory again at the next use, as after `ARCHIVE_CHECK_INTERVAL`. For tests.
    #[doc(hidden)]
    pub fn expire_check(&mut self) {
        self.end_time_update_t = 0;
    }

    /// analyze archive directory, find start_time, end_time
    /// Only advertise the contiguous suffix. Never remove older fragments.
    pub fn analyze(&mut self) -> anyhow::Result<()> {
        let dates = self.list_dates()?;
        self.end_time_update_t = NOW();
        self.start_time = 0;
        self.end_time = 0;
        for d in dates.into_iter().rev() {
            if self.end_time == 0 {
                self.end_time = d + DAYS(1);
            } else if d + DAYS(1) != self.start_time {
                break;
            }
            self.start_time = d;
        }
        Ok(())
    }

    /// Identify the stored files a back test between the two times reads, without reading them
    /// whole: name, size and the last 64 KB, where Parquet keeps the statistics of its columns.
    /// A copy of the same files has the same value. It does not prove that nothing was changed.
    pub fn fingerprint(&mut self, start_time: MicroSec, end_time: MicroSec) -> anyhow::Result<String> {
        use sha2::{Digest, Sha256};
        use std::io::{Read, Seek, SeekFrom};
        const TAIL: u64 = 64 * 1024;
        let mut hash = Sha256::new();
        for date in self.select_dates(start_time, end_time)? {
            let mut file = File::open(self.file_path(date))?;
            let size = file.metadata()?.len();
            file.seek(SeekFrom::Start(size.saturating_sub(TAIL)))?;
            let mut tail = Vec::new();
            file.take(TAIL).read_to_end(&mut tail)?;
            hash.update(format!("{} {size} {}\n", date_string(date), tail.len()));
            hash.update(&tail);
        }
        Ok(hash.finalize().iter().map(|b| format!("{b:02x}")).collect())
    }

    pub fn list_dates(&self) -> anyhow::Result<Vec<MicroSec>> {
        let mut dates: Vec<MicroSec> = vec![];

        let directory = self.archive_directory();

        for entry in std::fs::read_dir(directory)? {
            let path = entry?.path();
            if path.extension().and_then(|s| s.to_str()) != Some(EXTENSION) { continue; }
            if let Ok(date) = self.file_date(&path) {
                if path == self.file_path(date) { dates.push(date); }
            }
        }
        dates.sort();

        Ok(dates)
    }

    /// get archive directory for each exchagen and trading pair.
    fn archive_directory(&self) -> PathBuf {
        let _ = fs::create_dir_all(&self.directory);
        self.directory.clone()
    }

    /// get file path for the date
    pub fn file_path(&self, date: MicroSec) -> PathBuf {
        let archive_directory = self.archive_directory();

        let date = FLOOR_DAY(date);
        let date = date_string(date);

        let archive_name = format!("{}-{}.{}", self.config.trade_symbol, date, EXTENSION);

        

        archive_directory.join(archive_name)
    }

    pub async fn web_archive_to_parquet<T, F>(
        &mut self,
        api: &T,
        date: MicroSec,
        force: bool,
        verbose: bool,
        f: F,
    ) -> anyhow::Result<i64>
    where
        T: RestApi,
        F: FnMut(i64, i64),
    {
        let has_archive_file = self.has_local_archive(date);

        if has_archive_file && !force {
            return Ok(0);
        }

        let latest = { self.latest_archive_date(api).await? };

        if latest < date {
            log::warn!(
                "no data {} (archive latest={})",
                date_string(date),
                date_string(latest)
            );
            return Ok(0);
        }

        if verbose && force {
            log::debug!("force download");
        }

        self.replace_day(api, date, f).await
    }
}

pub async fn log_download_tmp<F>(url: &str, tmp_dir: &Path, progress: F) -> anyhow::Result<PathBuf>
where
    F: FnMut(i64, i64),
{
    crate::net::download_file(url, tmp_dir, progress).await
}

#[cfg(test)]
mod download_test {
    use super::*;
    use crate::{
        common::{get_market_config, ExchangeConfig},
        db::{df_to_parquet, TradeBuffer},
        net::{mock, Capabilities, Capability},
    };

    /// Answers the status for each day, counted back from today.
    struct Days(Vec<u16>, std::cell::RefCell<Vec<usize>>);

    async fn ask(status: u16) -> anyhow::Result<String> {
        let server = mock::serve(vec![mock::reply(status, "Retry-After: 99\r\n", "")]);
        crate::net::rest_post(&server.url, "/file", vec![], "").await
    }

    impl RestApi for Days {
        fn capabilities(&self, config: Option<&MarketConfig>) -> Capabilities {
            Capabilities::new("bybit", config).enable(&[Capability::Archive])
        }
        fn get_exchange(&self) -> ExchangeConfig {
            panic!("not used")
        }
        async fn has_web_archive(&self, _: &MarketConfig, date: MicroSec) -> anyhow::Result<bool> {
            // 0: not published. A server error or a rate limit hits the check too.
            match self.0.get(((TODAY() - date) / DAYS(1)) as usize).copied().unwrap_or(200) {
                0 => Ok(false),
                status @ (429 | 503) => ask(status).await.map(|_| true),
                _ => Ok(true),
            }
        }
        async fn web_archive_to_parquet<F: FnMut(i64, i64)>(
            &self, _: &MarketConfig, path: &PathBuf, date: MicroSec, _: F,
        ) -> anyhow::Result<i64> {
            let day = ((TODAY() - date) / DAYS(1)) as usize;
            self.1.borrow_mut().push(day);
            if self.0[day] != 200 {
                ask(self.0[day]).await?;
            }
            let mut buffer = TradeBuffer::new();
            buffer.push(date + 1, "1".into(), &OrderSide::Buy, 10.0, 1.0);
            df_to_parquet(&mut buffer.to_dataframe(), path)
        }
    }

    async fn run(answers: &[u16]) -> (anyhow::Result<Vec<String>>, Vec<usize>) {
        run_from(0, answers).await
    }

    async fn run_from(today: u16, answers: &[u16]) -> (anyhow::Result<Vec<String>>, Vec<usize>) {
        let dir = tempfile::tempdir().unwrap();
        let config = get_market_config("bybit", "BTC/USDT").unwrap();
        let mut archive = TradeArchive::in_directory(&config, dir.path().to_owned());
        let api = Days([&[today], answers].concat(), Default::default());
        let result = archive.download(&api, answers.len() as i64 + 1, false, false).await;
        let stored = archive.list_dates().unwrap().len();
        assert_eq!(stored, api.1.borrow().iter().filter(|day| api.0[**day] == 200).count());
        let result = result.map(|days| days.into_iter().map(|day| day["status"].clone()).collect());
        (result, api.1.into_inner())
    }

    #[tokio::test]
    async fn one_bad_day_does_not_stop_the_others() {
        let (days, asked) = run(&[200, 404, 500, 200]).await;
        assert_eq!(days.unwrap(), ["downloaded", "missing", "failed", "downloaded"]);
        assert_eq!(asked, [1, 2, 3, 4]);
        // Before a listing there are no files at all.
        assert_eq!(run(&[404; 5]).await.0.unwrap(), ["missing"; 5]);
        assert!(run(&[]).await.0.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_failed_check_of_the_newest_file_does_not_stop_the_others() {
        // Nothing is expected of today, so that it cannot be checked is no failure.
        let (days, asked) = run_from(503, &[200, 200]).await;
        assert_eq!(days.unwrap(), ["downloaded", "downloaded"]);
        assert_eq!(asked, [1, 2]);
        let (days, asked) = run_from(503, &[503, 200]).await;
        assert_eq!(days.unwrap(), ["failed", "downloaded"]);
        assert_eq!(asked, [1, 2]);
        // A rate limit still ends it at once.
        let (days, asked) = run_from(429, &[200]).await;
        assert!(is_rate_limited(&days.unwrap_err()));
        assert!(asked.is_empty());
    }

    #[test]
    fn the_fingerprint_tells_the_data_apart() {
        let config = get_market_config("bybit", "BTC/USDT").unwrap();
        let day = parse_date("20250101").unwrap();
        let print = |days: i64, price: f64| {
            let dir = tempfile::tempdir().unwrap();
            let mut archive = TradeArchive::in_directory(&config, dir.path().to_owned());
            for i in 0..days {
                let mut buffer = TradeBuffer::new();
                buffer.push(day + DAYS(i) + 1, "1".into(), &OrderSide::Buy, price, 1.0);
                df_to_parquet(&mut buffer.to_dataframe(), &archive.file_path(day + DAYS(i))).unwrap();
            }
            archive.analyze().unwrap();
            archive.fingerprint(day, day + DAYS(1)).unwrap()
        };
        let base = print(2, 10.0);
        assert_eq!(base.len(), 64);
        assert_eq!(base, print(2, 10.0)); // the same files elsewhere
        assert_eq!(base, print(3, 10.0)); // a day that is not replayed
        assert_ne!(base, print(1, 10.0));
        assert_ne!(base, print(2, 11.0));
    }

    #[tokio::test]
    async fn the_download_gives_up_when_nobody_answers() {
        let (days, asked) = run(&[200, 500, 500, 500, 200]).await;
        assert_eq!(days.unwrap(), ["downloaded", "failed", "failed", "failed", "skipped"]);
        assert_eq!(asked.len(), 4);
        // Asking on after a rate limit can lead to a ban.
        let (days, asked) = run(&[200, 429, 200]).await;
        assert_eq!(days.unwrap(), ["downloaded", "failed", "skipped"]);
        assert_eq!(asked.len(), 2);
        let error = format!("{:#}", run(&[500, 404]).await.0.unwrap_err());
        assert!(error.contains("no daily file") && error.contains("status: 500"), "{error}");
    }
}

#[cfg(test)]
mod archive_test {
    use std::{path::PathBuf, str::FromStr};

    use crate::{common::{init_debug_log, NOW}};

    use super::log_download_tmp;

    #[ignore = "requires network access to a live exchange"]
    #[tokio::test]
    async fn test_download() -> anyhow::Result<()> {
        let path_buf = PathBuf::from_str("/tmp")?;
        let path = path_buf.as_path();

        init_debug_log();

        log::debug!("start download");
        let now = NOW();
        let file = log_download_tmp(
            "https://public.bybit.com/trading/BTCUSDT/BTCUSDT2024-07-16.csv.gz",
            path,
            |count, _content_len| {
                println!("{}", count);
            },
        )
        .await?;

        log::debug!("done");
        log::debug!("file={:?} :  {}[msec]", file, (NOW() - now) / 1_000);

        Ok(())
    }
}
