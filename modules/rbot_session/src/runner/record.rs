// Copyright(c) 2026. yasstake. All rights reserved.
// ABSOLUTELY NO WARRANTY.

//! Puts what is needed to judge or repeat a run into the log of every session: the strategy and
//! its parameters, the data, the fill model and the result. Works the same in every run mode.

use super::*;
use rbot_lib::common::{date_string, DAYS, FLOOR_DAY};
use pyo3::exceptions::{PyKeyboardInterrupt, PySystemExit};
use pyo3::sync::PyOnceLock;
use pyo3::types::PyTypeMethods;
use pyo3::types::PyModule;
use serde_json::{json, Value};

pub(super) const SCHEMA_VERSION: i64 = 1;

/// The sessions of one run with the names of their markets.
pub(super) type Sessions = Vec<(String, Py<Session>)>;

fn utc(time: MicroSec) -> Option<String> {
    chrono::DateTime::from_timestamp_micros(time)
        .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
}

/// 0 means that the user gave no limit.
fn given(time: MicroSec) -> Option<MicroSec> {
    (time != 0).then_some(time)
}

fn helper(py: Python<'_>) -> PyResult<&Bound<'_, PyModule>> {
    static HELPER: PyOnceLock<Py<PyModule>> = PyOnceLock::new();
    Ok(HELPER.get_or_try_init(py, || {
        let code = std::ffi::CString::new(include_str!("run_info.py"))?;
        let module = PyModule::from_code(py, &code, c"rbot_run_info.py", c"rbot_run_info")?;
        module.setattr("env_file_values", pyo3::wrap_pyfunction!(env_file_values, py)?)?;
        Ok::<_, PyErr>(module.unbind())
    })?.bind(py))
}

#[pyo3::pyfunction]
fn env_file_values() -> Vec<(String, String)> {
    rbot_lib::common::env_file_values()
}

fn describe(agent: &Bound<PyAny>) -> anyhow::Result<Value> {
    let text: String = helper(agent.py())?.call_method1("describe", (agent,))?.extract()?;
    Ok(serde_json::from_str(&text)?)
}

/// Text without the API keys of the environment and of `~/.rusty-bot/.env`, for notes and quotes that are saved.
#[pyo3::pyfunction]
pub fn mask_secrets(py: Python, text: &str) -> PyResult<String> {
    helper(py)?.call_method1("mask", (text,))?.extract()
}

/// What the log of a run says about its agent: name, hash of its code, and parameters.
#[pyo3::pyfunction]
pub fn describe_agent(agent: &Bound<PyAny>) -> anyhow::Result<Py<PyAny>> {
    let about = describe(agent)?["agent"].to_string();
    Ok(agent.py().import("json")?.call_method1("loads", (about,))?.unbind())
}

/// What a run keeps about itself besides its sessions.
#[derive(Debug, Clone, Default)]
pub(super) struct Record {
    /// Keep the run in the run history. Its log describes it in any case.
    keep: bool,
    note: Option<String>,
    /// Requested times. 0 where the user gave no limit.
    start: MicroSec,
    end: MicroSec,
    evaluate_from: MicroSec,
    /// Slippage of market orders that the user chose, by market. A single market has the name of the agent.
    price_slips: std::collections::BTreeMap<String, Decimal>,
    /// Time the back test covers, end excluded.
    period: Option<(MicroSec, MicroSec)>,
    /// One for every market.
    data: Vec<Value>,
    run_id: Option<String>,
    /// Start of the data after the period that a study holds back.
    pub(super) closed_from: Option<MicroSec>,
}

impl Record {
    pub(super) fn new(keep: bool, note: Option<String>) -> Self {
        Self { keep, note, ..Default::default() }
    }

    pub(super) fn set_period(&mut self, start: MicroSec, end: MicroSec, evaluate_from: MicroSec) -> anyhow::Result<()> {
        anyhow::ensure!(evaluate_from == 0 || start < evaluate_from && (end == 0 || evaluate_from < end),
            "evaluate_from must be between start_time and end_time");
        (self.start, self.end, self.evaluate_from) = (start, end, evaluate_from);
        self.period = (start != 0 && end != 0).then_some((start, end));
        Ok(())
    }

    /// Describe the stored days of a market that are replayed between two times.
    pub(super) fn add_stored(&mut self, market: &Bound<PyAny>, start: MicroSec, end: MicroSec, missing: Vec<MicroSec>) {
        let read = |method: &str| market.call_method1(method, (start, end));
        let names = |days: &[MicroSec]| days.iter().map(|day| date_string(*day)).collect::<Vec<_>>();
        let days = read("archive_dates").and_then(|days| days.extract::<Vec<MicroSec>>());
        self.data.push(match days {
            Ok(days) => {
                // First, because the check of the holdout needs it even if a file cannot be read.
                if let (None, Some(first), Some(last)) = (self.period, days.first(), days.last()) {
                    self.period = Some((*first, last + DAYS(1)));
                }
                let print = read("archive_fingerprint").and_then(|print| print.extract::<String>())
                    .map_err(|e| log::warn!("the data of this run has no fingerprint: {e}")).ok();
                json!({
                    "first_day": days.first().map(|day| date_string(*day)),
                    "last_day": days.last().map(|day| date_string(*day)),
                    "days": days.len(),
                    "missing_days": names(&missing),
                    "fingerprint": print,
                })
            }
            Err(e) => {
                log::warn!("the data of this run could not be described: {e}");
                Value::Null
            }
        });
    }

    pub(super) fn set_price_slips(&mut self, slips: impl IntoIterator<Item = (String, Decimal)>) -> anyhow::Result<()> {
        for (name, slip) in slips {
            anyhow::ensure!(Decimal::ZERO <= slip, "market_order_price_slip must be 0 or positive, got {slip}");
            self.price_slips.insert(name, slip);
        }
        Ok(())
    }

    /// Before anything is read, so that a misspelled name does not run with the slippage of the catalog.
    pub(super) fn check_price_slips(&self, markets: &[&str]) -> anyhow::Result<()> {
        for name in self.price_slips.keys() {
            anyhow::ensure!(markets.contains(&name.as_str()),
                "market_order_price_slip has '{name}', which is not in markets ({})", markets.join(", "));
        }
        Ok(())
    }

    pub(super) fn apply_price_slip(&self, market: &str, session: &mut Session) {
        if let Some(slip) = self.price_slips.get(market) {
            session.set_market_order_price_slip(*slip);
        }
    }

    /// `back_test` replays every day it touches, up to `execute_time`.
    pub(super) fn whole_days(&mut self, execute_time: i64) -> anyhow::Result<()> {
        if let Some((start, end)) = self.period.as_mut() {
            *start = FLOOR_DAY(*start);
            *end = FLOOR_DAY(*end - 1) + DAYS(1);
            // An end at midnight adds that day.
            if self.end != 0 {
                *end = FLOOR_DAY(self.end) + DAYS(1);
            }
            if 0 < execute_time {
                *end = (*end).min(*start + SEC(execute_time));
            }
            anyhow::ensure!(self.evaluate_from == 0 || (*start < self.evaluate_from && self.evaluate_from < *end),
                "evaluate_from is outside the stored data");
        }
        Ok(())
    }
}

/// The run history. None where rbot runs without its Python package, as in Rust tests.
fn history(py: Python) -> Option<Bound<PyModule>> {
    py.import("rbot.runs").map_err(|e| log::debug!("no run history: {e}")).ok()
}

impl Runner {
    /// Refuse a back test of data that a study holds back, also when the run is not kept. Before a log file
    /// is opened, because that moves an earlier log away.
    pub(super) fn check_holdout<'a, 'py: 'a>(
        &mut self,
        py: Python<'py>,
        markets: impl Iterator<Item = (&'a Bound<'py, PyAny>, &'a Bound<'py, PyAny>)>,
    ) -> anyhow::Result<()> {
        let Some(history) = history(py) else { return Ok(()) };
        let markets = markets.map(|(exchange, market)| {
            let config = market.getattr("config")?.extract::<MarketConfig>().map_err(PyErr::from)?;
            Ok(json!({
                "exchange": config.exchange_name,
                "production": exchange.getattr("production")?.extract::<bool>()?,
                "category": config.trade_category,
                "symbol": config.unified_symbol,
            }))
        }).collect::<PyResult<Vec<_>>>()?;
        let run = json!({ "mode": "back_test", "period": self.record.period, "markets": markets });
        self.record.closed_from = history.call_method1("check_holdout", (run.to_string(),))?.extract()?;
        Ok(())
    }

    /// Call `on_backtest_trade`. If it fails, the agent has still seen the trade.
    pub(super) fn observe<'py>(
        &mut self,
        agent: &Bound<'py, PyAny>,
        args: impl pyo3::call::PyCallArgs<'py>,
        time: MicroSec,
    ) -> PyResult<()> {
        agent.call_method1("on_backtest_trade", args).inspect_err(|_| self.last_timestamp = time)?;
        Ok(())
    }

    /// Write the description of the run to the log of every session, before the agent is called.
    /// It is an error if a log file cannot take it. A failure of the run history is a warning.
    pub(super) fn begin_record(&mut self, agent: &Bound<PyAny>, sessions: &Sessions) -> anyhow::Result<()> {
        let py = agent.py();
        let mut run = describe(agent).unwrap_or_else(|e| {
            log::error!("the agent could not be described: {e:#}");
            json!({ "agent": { "name": self.agent_id, "not_compared": ["agent"] } })
        });
        let record = &self.record;
        let markets: Vec<Value> = sessions.iter().enumerate().map(|(i, (name, session))| {
            let mut session = session.borrow_mut(py);
            session.set_evaluate_from(record.evaluate_from);
            let mut market = session.describe_market();
            market["name"] = json!(name);
            market["data"] = record.data.get(i).cloned().unwrap_or_default();
            market
        }).collect();
        run["schema_version"] = json!(SCHEMA_VERSION);
        run["started_at"] = json!(utc(NOW()));
        run["mode"] = json!(match self.execute_mode {
            ExecuteMode::BackTest => "back_test",
            ExecuteMode::Dry => "dry_run",
            ExecuteMode::Real => "real_run",
        });
        run["environment"]["catalog"] = json!(rbot_lib::common::catalog_version());
        run["note"] = json!(record.note.as_deref().map(|note| mask_secrets(py, note)).transpose()?);
        run["settings"] = json!({
            "start_time": given(record.start),
            "end_time": given(record.end),
            "execute_time": given(self.execute_time.max(0)),
            "evaluate_from": given(record.evaluate_from),
        });
        run["period"] = json!(record.period);
        run["fill_model"] = sessions.first().map_or(Value::Null, |(_, s)| s.borrow(py).describe_fills());
        run["markets"] = json!(markets);

        for (name, session) in sessions {
            // Every market has its own log, which also tells what it ran together with.
            let mut own = run.clone();
            own["market"] = json!(name);
            session.borrow_mut(py).log.begin_run(own)?;
        }
        if let Some(history) = history(py).filter(|_| self.record.keep) {
            match history.call_method1("start", (run.to_string(),)) {
                Ok(_) => self.record.run_id = run["run_id"].as_str().map(str::to_owned),
                Err(e) => println!("WARNING: this run is not in the run history: {e}"),
            }
        }
        Ok(())
    }

    /// Write how the run ended. Never hides the error of the run itself.
    pub(super) fn end_record<T>(&mut self, py: Python, sessions: &Sessions, result: &anyhow::Result<T>) {
        for (_, session) in sessions {
            if let Ok(mut session) = session.try_borrow_mut(py) {
                session.settle_last_orders(self.has_account_update);
            }
        }
        let (status, error) = match result {
            Ok(_) => ("completed", None),
            Err(e) => match e.downcast_ref::<PyErr>() {
                Some(e) if e.is_instance_of::<PyKeyboardInterrupt>(py) || e.is_instance_of::<PySystemExit>(py) =>
                    ("interrupted", None),
                // The type only. The text can hold anything, such as a request with a key.
                Some(e) => ("failed", Some(e.get_type(py).name().map_or("?".into(), |name| name.to_string()))),
                None => ("failed", Some("RuntimeError".to_string())),
            },
        };
        let mut end = json!({
            "status": status,
            "error": error,
            "ended_at": utc(NOW()),
            "first_time": given(self.start_timestamp),
            "last_time": given(self.last_timestamp),
            "trades": self.loop_count,
            "trials": null,
        });
        let results: Vec<Option<Value>> = sessions.iter()
            .map(|(_, session)| session.try_borrow(py).ok().map(|s| s.describe_result())).collect();
        if let Some(id) = self.record.run_id.take() {
            let mut all = end.clone();
            all["markets"] = sessions.iter().zip(&results)
                .map(|((name, _), result)| (name.clone(), json!(result))).collect::<serde_json::Map<_, _>>().into();
            let counted = py.import("rbot.runs")
                .and_then(|history| history.call_method1("finish", (id, all.to_string()))?.extract::<String>());
            match counted.map(|text| serde_json::from_str::<Value>(&text)) {
                Ok(Ok(trials)) => end["trials"] = trials,
                Ok(Err(e)) => log::error!("the run history gave no trial count: {e}"),
                Err(e) => println!("WARNING: the result of this run is not in the run history: {e}"),
            }
        }
        for ((name, session), result) in sessions.iter().zip(results) {
            let (Some(Value::Object(result)), Ok(mut session)) = (result, session.try_borrow_mut(py)) else {
                log::error!("the result of '{name}' was not logged: its session is in use");
                continue;
            };
            let mut own = end.clone();
            for (key, value) in result {
                own[key] = value;
            }
            if let Err(e) = session.log.end_run(own) {
                println!("WARNING: the result of '{name}' was not logged: {e}");
            }
        }
    }
}

#[cfg(test)]
mod tests;
