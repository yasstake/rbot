//! Build archive days from trades the user holds locally, for exchanges with no
//! public trade archive (Hyperliquid). The source is either the trades this
//! process recorded into the DB or files the user downloaded themselves.
use super::*;
use crate::{common::LogStatus, db::{df_to_parquet, TradeBuffer}};
use anyhow::{ensure, Result};
use std::collections::{BTreeMap, HashMap};

/// What one day of local trades looks like before it is written.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct DayCoverage {
    pub records: usize,
    /// Trades synthesized from klines (`LogStatus::Virtual`).
    pub virtual_records: usize,
    /// UTC hours of the day with at least one trade (0..=24).
    pub hours: usize,
    /// Longest stretch without a trade, counting from midnight to the first
    /// trade and from the last trade to the next midnight.
    pub max_gap_sec: i64,
}

impl DayCoverage {
    pub fn of(day: MicroSec, trades: &[Trade]) -> Self {
        let mut hours = [false; 24];
        let mut previous = day;
        let mut max_gap = 0;
        let mut virtual_records = 0;
        for t in trades {
            hours[((t.time - day) / (MICROSECONDS * 3600)).clamp(0, 23) as usize] = true;
            max_gap = max_gap.max(t.time - previous);
            previous = t.time;
            if t.status == LogStatus::Virtual {
                virtual_records += 1;
            }
        }
        max_gap = max_gap.max(day + DAYS(1) - previous);
        Self {
            records: trades.len(),
            virtual_records,
            hours: hours.iter().filter(|h| **h).count(),
            max_gap_sec: max_gap / MICROSECONDS,
        }
    }

    pub fn complete(&self) -> bool {
        self.hours == 24
    }
}

impl TradeArchive {
    /// Write one UTC day of trades as that day's archive file.
    ///
    /// `trades` must be sorted by time and lie inside the day. An existing file
    /// is kept unless `force`. A day with an hour without trades is reported as
    /// `partial` and not written unless `allow_partial`. The report has `date`,
    /// `status` (archived / exists / empty / partial) and the coverage numbers.
    pub fn write_local_day(
        &self,
        day: MicroSec,
        trades: &[Trade],
        force: bool,
        allow_partial: bool,
    ) -> Result<DayReport> {
        ensure!(day == FLOOR_DAY(day), "day must be a UTC midnight");
        ensure!(
            trades.iter().all(|t| (day..day + DAYS(1)).contains(&t.time)),
            "trade outside {}",
            date_string(day)
        );
        ensure!(
            trades.windows(2).all(|w| w[0].time <= w[1].time),
            "trades are not sorted by time"
        );
        let coverage = DayCoverage::of(day, trades);
        let mut report = HashMap::from([
            ("date".to_string(), date_string(day)),
            ("records".to_string(), coverage.records.to_string()),
            ("virtual".to_string(), coverage.virtual_records.to_string()),
            ("hours".to_string(), coverage.hours.to_string()),
            ("max_gap_sec".to_string(), coverage.max_gap_sec.to_string()),
        ]);
        let path = self.file_path(day);
        let status = if trades.is_empty() {
            "empty"
        } else if path.try_exists()? && !force {
            "exists"
        } else if !coverage.complete() && !allow_partial {
            "partial"
        } else {
            let mut buffer = TradeBuffer::new();
            for t in trades {
                buffer.push_trade(t);
            }
            df_to_parquet(&mut buffer.to_dataframe(), &path)?;
            "archived"
        };
        report.insert("status".to_string(), status.to_string());
        Ok(report)
    }

    /// Group trades by UTC day and write each completed day with
    /// [`write_local_day`](Self::write_local_day). Today is never written.
    pub fn write_local_trades(
        &mut self,
        mut trades: Vec<Trade>,
        force: bool,
        allow_partial: bool,
    ) -> Result<Vec<DayReport>> {
        trades.sort_by(|a, b| a.time.cmp(&b.time).then_with(|| a.id.cmp(&b.id)));
        let today = TODAY();
        let mut days: BTreeMap<MicroSec, Vec<Trade>> = BTreeMap::new();
        for t in trades {
            let day = FLOOR_DAY(t.time);
            if day < today {
                days.entry(day).or_default().push(t);
            }
        }
        let mut reports = Vec::new();
        for (day, trades) in days {
            reports.push(self.write_local_day(day, &trades, force, allow_partial)?);
        }
        self.analyze()?;
        Ok(reports)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::{get_market_config, SEC};
    use rust_decimal_macros::dec;

    fn trade(time: MicroSec, id: u64, status: LogStatus) -> Trade {
        Trade::new(time, OrderSide::Buy, dec![100], dec![1], status, &id.to_string())
    }

    fn archive(dir: &Path) -> TradeArchive {
        let config = get_market_config("hyperliquid", "BTC/USDC:USDC").unwrap();
        TradeArchive::in_directory(&config, dir.to_path_buf())
    }

    #[test]
    fn coverage_counts_hours_gaps_and_virtual_trades() {
        let day = FLOOR_DAY(NOW()) - DAYS(3);
        let hour = SEC(3600);
        let trades: Vec<Trade> = (0..24)
            .map(|h| trade(day + h * hour + SEC(10), h as u64, if h == 5 { LogStatus::Virtual } else { LogStatus::UnFix }))
            .collect();
        let c = DayCoverage::of(day, &trades);
        assert_eq!((c.records, c.virtual_records, c.hours, c.max_gap_sec), (24, 1, 24, 3600));
        assert!(c.complete());

        let c = DayCoverage::of(day, &trades[..12]);
        assert_eq!(c.hours, 12);
        assert_eq!(c.max_gap_sec, 13 * 3600 - 10);
        assert!(!c.complete());
        assert_eq!(DayCoverage::of(day, &[]).max_gap_sec, 86400);
    }

    #[test]
    fn local_days_are_written_once_and_read_back() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut archive = archive(dir.path());
        let day = TODAY() - DAYS(2);
        let hour = SEC(3600);
        let mut trades: Vec<Trade> = (0..48)
            .map(|i| trade(day + i * hour / 2 + 1, i as u64, LogStatus::UnFix))
            .collect();
        // half of the previous day, and one trade today that must be ignored
        trades.extend((0..12).map(|h| trade(day - DAYS(1) + h * hour, 100 + h as u64, LogStatus::UnFix)));
        trades.push(trade(NOW(), 999, LogStatus::UnFix));
        trades.reverse();

        let reports = archive.write_local_trades(trades.clone(), false, false)?;
        let status: Vec<(&str, &str)> = reports
            .iter()
            .map(|r| (r["date"].as_str(), r["status"].as_str()))
            .collect();
        let (d0, d1) = (date_string(day - DAYS(1)), date_string(day));
        assert_eq!(status, vec![(d0.as_str(), "partial"), (d1.as_str(), "archived")]);
        assert_eq!((archive.start_time(), archive.end_time()), (day, day + DAYS(1)));

        let mut read = Vec::new();
        archive.foreach(day, day + DAYS(1), &mut |t| {
            read.push((t.time, t.id.clone()));
            Ok(())
        })?;
        assert_eq!(read.len(), 48);
        assert_eq!(read[0], (day + 1, "0".to_string()));

        let again = archive.write_local_trades(trades.clone(), false, true)?;
        assert_eq!(again[0]["status"], "archived");
        assert_eq!(again[1]["status"], "exists");
        assert_eq!(archive.start_time(), day - DAYS(1));
        let forced = archive.write_local_trades(trades, true, false)?;
        assert_eq!(forced[1]["status"], "archived");
        Ok(())
    }

    #[test]
    fn local_day_rejects_bad_input() {
        let dir = tempfile::tempdir().unwrap();
        let archive = archive(dir.path());
        let day = TODAY() - DAYS(2);
        assert!(archive.write_local_day(day + 1, &[], false, false).is_err());
        assert!(archive
            .write_local_day(day, &[trade(day + DAYS(1), 1, LogStatus::UnFix)], false, false)
            .is_err());
        let unsorted = [trade(day + 2, 1, LogStatus::UnFix), trade(day + 1, 2, LogStatus::UnFix)];
        assert!(archive.write_local_day(day, &unsorted, false, false).is_err());
        assert_eq!(archive.write_local_day(day, &[], false, false).unwrap()["status"], "empty");
    }
}
