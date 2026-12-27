use super::*;

fn agent<'py>(py: Python<'py>, name: &str, body: &str) -> Bound<'py, PyAny> {
    let code = std::ffi::CString::new(body).unwrap();
    let name = std::ffi::CString::new(name).unwrap();
    PyModule::from_code(py, &code, c"no_such_file.py", &name).unwrap().getattr("agent").unwrap()
}

#[test]
fn secrets_are_masked_and_odd_values_are_named() {
    Python::initialize();
    Python::attach(|py| {
        let about = |name, body| describe(&agent(py, name, body)).unwrap()["agent"].clone();
        let info = about("secrets", "
import os
os.environ['FAKE_API_SECRET'] = 'S3cr3tValue'
fake = 'AKfake'
class A:
    size = 0.5
    def __init__(self):
        self.api_key = fake
        self.label = 'x S3cr3tValue y'
        self.nested = {'token': fake, 'n': 1}
        self.accounts = {'S3cr3tValue': 1}
        setattr(self, 'S3cr3tValue', 2)
        self.nan = float('nan')
        self.model = object()
        self._hidden = 1
    def on_tick(self, *args): pass
agent = A()");
        assert_eq!(info["params"], json!({"size": 0.5, "api_key": "***", "label": "***",
            "nested": {"token": "***", "n": 1}, "nan": "nan", "accounts": {"***": 1}, "***": "***"}));
        assert_eq!(mask_secrets(py, "my key is S3cr3tValue.").unwrap(), "my key is ***.");
        assert_eq!(info["params_unrecorded"], json!(["model"]));
        assert_eq!(info["not_compared"], json!(["***", "accounts", "api_key", "label", "model", "nested"]));
        assert_eq!((&info["file_sha256"], &info["git"]), (&Value::Null, &Value::Null));
        assert!(!info.to_string().contains("AKfake") && !info.to_string().contains("S3cr3t"));
        let info = about("declared", "
class A:
    def __init__(self): self.params, self.other = {'n': 3}, 4
    def on_tick(self, *args): pass
agent = A()");
        assert_eq!((&info["params"], &info["params_from"]), (&json!({"n": 3}), &json!("params")));
    });
}

#[test]
fn the_code_hash_follows_what_runs() {
    Python::initialize();
    Python::attach(|py| {
        let hash = |name: &str, size: &str, helper: &str, comment: &str| {
            let body = format!("
SIZE = {size}
def helper(x): return x + {helper}
class A:
    def on_tick(self, *args):
        {comment}
        return [helper(SIZE) for _ in args]
agent = A()");
            describe(&agent(py, name, &body)).unwrap()["agent"]["code_sha256"].as_str().unwrap().to_owned()
        };
        let base = hash("h", "1", "1", "pass");
        assert_eq!(base, hash("h", "1", "1", "pass # changed"));
        assert_ne!(base, hash("h", "2", "1", "pass"));
        assert_ne!(base, hash("h", "1", "2", "pass"));
        assert_ne!(base, hash("h", "1", "1", "print()"));
    });
}

#[test]
fn the_code_hash_covers_data_of_the_classes_it_uses() {
    Python::initialize();
    Python::attach(|py| {
        let hash = |size: &str, side: &str| {
            let body = format!("
import enum, collections
class Base: SIZE = {size}
class Limits(Base): pass
class Side(enum.Enum): BUY = {side}
class A:
    def on_tick(self, *args): return Limits.SIZE, Side.BUY, collections.OrderedDict()
agent = A()");
            let about = describe(&agent(py, "classes", &body)).unwrap()["agent"].clone();
            assert_eq!(about["not_compared"], json!([]));
            about["code_sha256"].clone()
        };
        assert_eq!(hash("1", "1"), hash("1", "1"));
        assert_ne!(hash("1", "1"), hash("2", "1"));
        assert_ne!(hash("1", "1"), hash("1", "2"));
    });
}

#[test]
fn a_hash_covers_long_constants_or_names_them() {
    Python::initialize();
    Python::attach(|py| {
        let about = |constant: &str| {
            let body = format!("
import logging
from array import array
log = logging.getLogger('x')
DATA = {constant}
class Base:
    def on_tick(self, *args): pass
class A(Base):
    names = {{'a', 'b'}}
    def on_tick(self, *args):
        super().on_tick(*args)
        log.info(DATA)
agent = A()");
            describe(&agent(py, "long", &body)).unwrap()["agent"].clone()
        };
        let (a, b) = (about("[0] * 500"), about("[0] * 499 + [1]"));
        assert_ne!(a["code_sha256"], b["code_sha256"]);
        assert_eq!(a["not_compared"], json!([]));
        assert_ne!(about("'x' * 500")["code_sha256"], about("'x' * 499 + 'y'")["code_sha256"]);
        assert_eq!(about("array('d', [1])")["not_compared"], json!(["DATA"]));
    });
}

#[test]
fn settings_in_any_object_count_or_are_named() {
    Python::initialize();
    Python::attach(|py| {
        let about = |config: &str, factor: &str| {
            let body = format!("
import datetime, logging, threading, types
log, lock, missing = logging.getLogger('x'), threading.Lock(), object()
class Own:
    def __init__(self, size): self.size = size
CONFIG = {config}
def scaled(factor):
    def wrap(f):
        def call(*args): return f(*args), factor
        return call
    return wrap
class A:
    @scaled({factor})
    def on_tick(self, *args):
        with lock: log.info(missing)
        return CONFIG
    @scaled(1)
    def on_clock(self, *args): return {factor}
agent = A()");
            let about = describe(&agent(py, "objects", &body)).unwrap()["agent"].clone();
            (about["code_sha256"].clone(), about["not_compared"].clone())
        };
        let space = |size| format!("types.SimpleNamespace(size={size})");
        assert_eq!(about(&space("1"), "1"), about(&space("1"), "1"));
        assert_eq!(about(&space("1"), "1").1, json!([]));
        assert_ne!(about(&space("1"), "1").0, about(&space("2"), "1").0);
        // What a decorator wraps, and what it was given.
        assert_ne!(about("1", "1").0, about("1", "2").0);
        let (hour, two) = (about("datetime.timedelta(hours=1)", "1"), about("datetime.timedelta(hours=2)", "1"));
        assert_ne!(hour.0, two.0);
        assert_eq!(hour.1, json!([]));
        assert_eq!(about("Own(1)", "1").1, json!(["CONFIG"]));
    });
}

#[test]
fn the_period_is_known_even_if_a_stored_file_cannot_be_read() {
    Python::initialize();
    Python::attach(|py| {
        let market = agent(py, "unreadable_file", &format!("
class Market:
    def archive_dates(self, start, end): return [{0}, {0} * 3]
    def archive_fingerprint(self, start, end): raise OSError('no access')
agent = Market()", DAYS(1)));
        let mut record = Record::new(false, None);
        record.set_period(DAYS(1), 0, 0).unwrap();
        record.add_stored(&market, DAYS(1), 0, vec![]);
        assert_eq!(record.period, Some((DAYS(1), DAYS(4))));
        assert_eq!((&record.data[0]["days"], &record.data[0]["fingerprint"]), (&json!(2), &Value::Null));
    });
}

#[test]
fn each_market_gets_its_own_log_file() {
    use super::super::multi::log_files;
    assert_eq!(log_files("d/run.log", &["a", "BTC/JPY"]).unwrap(), ["d/run-a.log", "d/run-BTC_JPY.log"]);
    assert_eq!(log_files("run", &["a"]).unwrap(), ["run-a.log"]);
    assert!(log_files("run", &["a", "A.log"]).is_err());
    assert!(log_files("run.log", &["A/b", "a_B"]).is_err());
}
