//! Inspect complete UTC days without network access. Never edit individual trades.
use super::*;
use anyhow::{ensure, Result};
use sha2::{Digest, Sha256};
use std::collections::HashMap;

pub type DayReport = HashMap<String, String>;

fn digest(path: &Path) -> Result<String> {
    let mut hash = Sha256::new();
    use std::io::Read;
    let mut file = File::open(path)?;
    let mut buf = [0; 65536];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hash.update(&buf[..n]);
    }
    Ok(hash.finalize().iter().map(|b| format!("{b:02x}")).collect())
}

fn marker(path: &Path) -> PathBuf {
    path.with_extension("parquet.binance-spot-v2.sha256")
}

fn validate(path: &Path, day: i64) -> Result<i64> {
    let df = parquet_to_df(&path.to_path_buf())?;
    ensure!(df.height() > 0, "empty archive");
    let times = df.column(KEY::timestamp)?.i64()?;
    let ids = df.column(KEY::id)?.str()?;
    let sides = df.column(KEY::order_side)?.str()?;
    let prices = df.column(KEY::price)?.f64()?;
    let sizes = df.column(KEY::size)?.f64()?;
    let mut previous = None;
    for i in 0..df.height() {
        let t = times.get(i).context("missing timestamp")?;
        ensure!(
            (day..day + DAYS(1)).contains(&t),
            "timestamp outside UTC day at row {i}"
        );
        let id = ids.get(i).context("missing trade ID")?.parse::<u64>()?;
        if let Some((last, time)) = previous {
            ensure!(t >= time, "timestamp moved backwards at ID {id}");
            ensure!(id > last, "duplicate or unordered trade ID {id}");
            ensure!(id - last == 1, "trade ID gap between {last} and {id}");
        }
        previous = Some((id, t));
        ensure!(
            matches!(sides.get(i), Some("Buy" | "Sell")),
            "invalid side at ID {id}"
        );
        for value in [prices.get(i), sizes.get(i)] {
            ensure!(
                value.is_some_and(|x| x.is_finite() && x > 0.0),
                "invalid price or size at ID {id}"
            );
        }
    }
    Ok(df.height() as i64)
}

fn inspect(path: &Path, day: i64) -> Result<(&'static str, String)> {
    if !path.try_exists()? {
        return Ok(("missing", "no local archive".into()));
    }
    let count = validate(path, day)?;
    let tag = marker(path);
    if !tag.try_exists()? {
        return Ok((
            "unverified",
            "legacy conversion: trade direction and first row cannot be verified locally".into(),
        ));
    }
    ensure!(
        fs::read_to_string(tag)?.trim() == digest(path)?,
        "archive checksum mismatch"
    );
    Ok(("ok", format!("{count} trades")))
}

impl TradeArchive {
    fn binance_spot(&self) -> bool {
        self.config.exchange_name.eq_ignore_ascii_case("binance")
            && self.config.trade_category == "spot"
    }

    pub fn verify_data(&self, start: i64, end: i64) -> Result<Vec<DayReport>> {
        ensure!(
            self.binance_spot(),
            "archive verification supports Binance spot only"
        );
        ensure!(
            0 < start && start < end && end <= TODAY(),
            "expected a nonempty [start,end) within completed UTC days"
        );
        let mut day = FLOOR_DAY(start);
        let mut reports = Vec::new();
        while day < end {
            let (status, reason) = inspect(&self.file_path(day), day)
                .unwrap_or_else(|e| ("invalid", format!("{e:#}")));
            reports.push(HashMap::from([
                ("date".into(), date_string(day)),
                ("status".into(), status.into()),
                ("reason".into(), reason),
            ]));
            day += DAYS(1);
        }
        Ok(reports)
    }

    pub async fn repair_data<T: RestApi>(
        &mut self,
        api: &T,
        start: i64,
        end: i64,
        include_unverified: bool,
    ) -> Result<Vec<DayReport>> {
        let mut reports = self.verify_data(start, end)?;
        api.capabilities(Some(&self.config))
            .require(crate::net::Capability::Archive)?;
        for (i, row) in reports.iter_mut().enumerate() {
            match row["status"].as_str() {
                "ok" => continue,
                "unverified" if !include_unverified => continue,
                _ => {}
            }
            let day = FLOOR_DAY(start) + DAYS(i as i64);
            let status = match self.replace_day(api, day, |_, _| {}).await {
                Ok(count) => {
                    row.insert("records".into(), count.to_string());
                    "repaired"
                }
                Err(error) => {
                    row.insert("error".into(), format!("{error:#}"));
                    "failed"
                }
            };
            row.insert("status".into(), status.into());
        }
        self.analyze()?;
        Ok(reports)
    }

    pub(super) async fn replace_day<T: RestApi, F: FnMut(i64, i64)>(
        &self,
        api: &T,
        day: i64,
        progress: F,
    ) -> Result<i64> {
        let dest = self.file_path(day);
        let dir = tempfile::tempdir_in(self.archive_directory())?;
        let staged = dir.path().join("trades.parquet");
        let count = api
            .web_archive_to_parquet(&self.config, &staged, day, progress)
            .await?;
        ensure!(count > 0, "empty download");
        if !self.binance_spot() {
            fs::rename(&staged, &dest)?;
            return Ok(count);
        }
        ensure!(
            validate(&staged, day)? == count,
            "archive row count mismatch"
        );
        fs::write(marker(&staged), digest(&staged)?)?;
        let backup = dest.with_extension(format!("parquet.{}.bak", NOW()));
        let had_original = dest.try_exists()?;
        if had_original {
            fs::hard_link(&dest, &backup).context("could not preserve original archive")?;
        }
        fs::rename(&staged, &dest)?;
        if let Err(err) = fs::rename(marker(&staged), marker(&dest)) {
            // The marker is committed last. Restore the old day if it cannot be installed.
            if had_original {
                fs::rename(&backup, &dest).context("could not restore archive backup")?;
            } else {
                fs::rename(&dest, &staged)?;
            }
            return Err(err).context("could not install archive checksum");
        }
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        common::{get_market_config, ExchangeConfig},
        db::{csv_to_df, df_to_parquet, TradeBuffer},
        net::{Capabilities, Capability},
    };
    use std::{cell::RefCell, io::Write};

    fn write(path: &PathBuf, day: i64, ids: &[u64]) -> Result<i64> {
        let mut buffer = TradeBuffer::new();
        for id in ids {
            buffer.push(day + 1, id.to_string(), &OrderSide::Sell, 10.0, 0.25);
        }
        df_to_parquet(&mut buffer.to_dataframe(), path)
    }

    #[derive(Default)]
    struct Fixture {
        calls: RefCell<Vec<i64>>,
        bad: bool,
    }

    impl RestApi for Fixture {
        fn capabilities(&self, config: Option<&MarketConfig>) -> Capabilities {
            Capabilities::new("binance", config).enable(&[Capability::Archive])
        }
        fn get_exchange(&self) -> ExchangeConfig {
            panic!("no network")
        }
        async fn web_archive_to_parquet<F: FnMut(i64, i64)>(
            &self,
            _: &MarketConfig,
            path: &PathBuf,
            date: i64,
            _: F,
        ) -> Result<i64> {
            self.calls.borrow_mut().push(date);
            write(path, date, if self.bad { &[7, 9] } else { &[7, 8] })
        }
    }

    #[tokio::test]
    async fn capabilities_selective_archive_repair() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let config = get_market_config("binance", "BTC/USDT")?;
        let mut archive = TradeArchive::in_directory(&config, dir.path().to_owned());
        let day = parse_date("20250101")?;
        let second = day + DAYS(1);
        let third = day + DAYS(2);
        let end = day + DAYS(3);
        let first_path = archive.file_path(day);
        write(&first_path, day, &[1, 2])?;
        let last_path = archive.file_path(third);
        fs::write(&last_path, b"broken")?;
        archive.analyze()?;
        assert!(first_path.exists());
        assert_eq!(archive.start_time(), third);
        let results = archive.verify_data(day + 1, end)?;
        assert_eq!(
            results
                .iter()
                .map(|r| r["status"].as_str())
                .collect::<Vec<_>>(),
            ["unverified", "missing", "invalid"]
        );
        let bad = Fixture {
            bad: true,
            ..Default::default()
        };
        assert_eq!(
            archive.repair_data(&bad, third, end, false).await?[0]["status"],
            "failed"
        );
        assert_eq!(fs::read(&last_path)?, b"broken");
        let good = Fixture::default();
        let result = archive.repair_data(&good, day, end, false).await?;
        assert_eq!(*good.calls.borrow(), [second, third]);
        assert_eq!(result[1]["status"], "repaired");
        assert_eq!(archive.start_time(), day);
        archive.repair_data(&good, day, end, true).await?;
        assert_eq!(*good.calls.borrow(), [second, third, day]);
        assert!(archive
            .repair_data(&good, day, end, true)
            .await?
            .iter()
            .all(|r| r["status"] == "ok"));
        assert_eq!(good.calls.borrow().len(), 3);
        fs::write(marker(&last_path), "bad digest")?;
        assert_eq!(archive.verify_data(third, end)?[0]["status"], "invalid");
        assert!(fs::read_dir(dir.path())?.flatten().any(|e| e
            .path()
            .extension()
            .is_some_and(|x| x == "bak")
            && fs::read(e.path()).unwrap() == b"broken"));
        Ok(())
    }

    #[tokio::test]
    async fn capabilities_restore_file_when_marker_installation_fails() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let config = get_market_config("binance", "BTC/USDT")?;
        let mut archive = TradeArchive::in_directory(&config, dir.path().to_owned());
        let day = parse_date("20250101")?;
        let path = archive.file_path(day);
        fs::write(&path, b"prior file")?;
        fs::create_dir(marker(&path))?;
        let report = archive
            .repair_data(&Fixture::default(), day, day + DAYS(1), false)
            .await?;
        assert_eq!(report[0]["status"], "failed");
        assert!(report[0]["error"].contains("checksum"));
        assert_eq!(fs::read(&path)?, b"prior file");
        Ok(())
    }

    #[test]
    fn capabilities_detect_archive_anomalies() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("test.parquet");
        let day = parse_date("20250101")?;
        for ids in [[5, 5], [7, 6], [5, 7]] {
            write(&path, day, &ids)?;
            assert!(validate(&path, day).is_err());
        }
        write(&path, day * 1000, &[5, 6])?;
        assert!(validate(&path, day).is_err());
        Ok(())
    }

    #[test]
    fn capabilities_preserve_first_zip_trade() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("day.zip");
        for header in ["", "id,price,qty,quoteQty,time,isBuyerMaker,isBestMatch\n"] {
            let mut zip = ::zip::ZipWriter::new(File::create(&path)?);
            zip.start_file("day.csv", ::zip::write::SimpleFileOptions::default())?;
            writeln!(zip, "{header}3,10.0,0.5,5,1735689600000000,true,true")?;
            zip.finish()?;
            let df = csv_to_df(&path)?;
            assert_eq!(df.height(), 1);
            assert_eq!(df.select_at_idx(0).unwrap().i64()?.get(0), Some(3));
        }
        Ok(())
    }
}
