// Copyright(c) 2026. yasstake. All rights reserved.
// ABSOLUTELY NO WARRANTY.

//! Tells the user which stored days a back test lacks, and how to download them.

use super::*;
use rbot_lib::common::{date_string, DAYS, FLOOR_DAY, NOW};

const MAX_LISTED_DAYS: usize = 10; // days named in one message
/// `rbot-ai sync` can download these.
const SYNC_MARKETS: [(&str, &str); 4] =
    [("binance", "spot"), ("bitbank", "spot"), ("bybit", "spot"), ("bybit", "linear")];

/// Days of [start, end) that back tests cannot read.
pub(super) fn missing_days(market: &Bound<PyAny>, start: MicroSec, end: MicroSec) -> anyhow::Result<Vec<MicroSec>> {
    let held: Vec<MicroSec> = match market.call_method1("archive_dates", (start, end - 1)) {
        Ok(days) => days.extract()?,
        // Nothing at all is stored for this market.
        Err(e) if e.to_string().contains("no data in archive") => vec![],
        Err(e) => return Err(e.into()),
    };
    let mut missing = Vec::new();
    let mut day = FLOOR_DAY(start);
    while day < end {
        if !held.contains(&day) {
            missing.push(day);
        }
        day += DAYS(1);
    }
    Ok(missing)
}

pub(super) fn list_days(days: &[MicroSec]) -> String {
    let more = if MAX_LISTED_DAYS < days.len() { ", ..." } else { "" };
    let names: Vec<_> = days.iter().take(MAX_LISTED_DAYS).map(|day| date_string(*day)).collect();
    format!("{} day(s): {}{more}", days.len(), names.join(", "))
}

/// What the user can do about `days`. No days means that the period is not known.
pub(super) fn how_to_download(market: &Bound<PyAny>, days: &[MicroSec]) -> anyhow::Result<String> {
    let config = market.getattr("config")?.extract::<MarketConfig>().map_err(PyErr::from)?;
    let exchange = config.exchange_name.to_lowercase();
    let production = !market.hasattr("production")? || market.getattr("production")?.extract()?;
    if !production || !SYNC_MARKETS.contains(&(exchange.as_str(), config.trade_category.to_lowercase().as_str())) {
        return Ok("Store the days first, for example with market.download(days)".to_string());
    }
    // Only finished UTC days can be downloaded.
    let past: Vec<_> = days.iter().filter(|day| **day < FLOOR_DAY(NOW())).collect();
    let iso = |day: MicroSec| {
        let day = date_string(day);
        format!("{}-{}-{}", &day[..4], &day[4..6], &day[6..])
    };
    let (start, end) = match (past.first(), past.last()) {
        (Some(first), Some(last)) => (iso(**first), iso(**last)),
        _ if days.is_empty() => ("YYYY-MM-DD".to_string(), "YYYY-MM-DD".to_string()),
        _ => return Ok("A UTC day can be downloaded after it has ended".to_string()),
    };
    // Days that are stored already are not downloaded again.
    Ok(format!("To download, run in a terminal with the same RBOT_DB_ROOT (data folder: {}):\n  rbot-ai sync \
        '{{\"exchange\": \"{exchange}\", \"symbol\": \"{}\", \"start\": \"{start}\", \"end\": \"{end}\"}}'",
        rbot_lib::db::get_data_root(), config.unified_symbol))
}

/// `back_test` replays what is stored. Warn when that is less than the user asked for, and
/// return the days that are missing.
pub(super) fn check_period(market: &Bound<PyAny>, start: MicroSec, end: MicroSec, execute_time: i64)
    -> anyhow::Result<Vec<MicroSec>>
{
    if !market.hasattr("archive_dates")? {
        return Ok(vec![]);
    }
    let held: Vec<MicroSec> = match market.call_method1("archive_dates", (0, 0)) {
        Ok(days) => days.extract()?,
        Err(e) if e.to_string().contains("no data in archive") => vec![],
        Err(e) => return Err(e.into()),
    };
    // 0 means from the first or to the last stored day.
    let first = if start == 0 { held.first().copied().unwrap_or(0) } else { start };
    let mut last = if end == 0 { held.last().map_or(0, |day| day + DAYS(1)) } else { end };
    if 0 < execute_time {
        last = last.min(first + SEC(execute_time));
    }
    let missing = if first == 0 || last <= first { vec![] } else { missing_days(market, first, last)? };
    if held.is_empty() {
        anyhow::bail!("no trades of this market are stored. {}", how_to_download(market, &missing)?);
    }
    // The replay covers whole days, so the day of `end` counts too.
    if !held.iter().any(|day| FLOOR_DAY(start) <= *day && (end == 0 || *day <= end)) {
        anyhow::ensure!(end == 0 || start <= end, "end_time is before start_time");
        // An open end reaches until now.
        let until = if end == 0 { NOW() } else { end.max(start + 1) };
        let missing = if start == 0 { vec![] } else { missing_days(market, start, until)? };
        anyhow::bail!("no trades are stored for this period. The stored days are {} to {} (UTC). {}",
            date_string(held[0]), date_string(held[held.len() - 1]), how_to_download(market, &missing)?);
    }
    if !missing.is_empty() {
        let text = format!("back_test skips days that are not stored, {}. The result covers only the \
            other days. {}", list_days(&missing), how_to_download(market, &missing)?);
        PyErr::warn(market.py(), &market.py().get_type::<pyo3::exceptions::PyUserWarning>(),
            &std::ffi::CString::new(text)?, 1)?;
    }
    Ok(missing)
}
