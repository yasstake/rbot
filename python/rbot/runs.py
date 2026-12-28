"""History of the strategies that were run, kept in runs.sqlite in the data folder.

Trying many settings on the same data and keeping the best one finds luck as easily as skill. The
history counts the settings that were tried, so that a result can be read with that number in mind.
It knows only the runs of this data folder that were not started with record=False.
"""
import hashlib
import json
import sqlite3
import sys
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from .rbot import get_data_root

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs(run_id TEXT PRIMARY KEY, started_at TEXT, status TEXT, mode TEXT, agent TEXT,
    markets TEXT, start INTEGER, end INTEGER, evaluate_from INTEGER, config TEXT, study TEXT, info TEXT, result TEXT);
CREATE INDEX IF NOT EXISTS runs_period ON runs(mode, start, end);
CREATE TABLE IF NOT EXISTS studies(name TEXT PRIMARY KEY, created_at TEXT, plan TEXT, holdout TEXT, final_run TEXT);
CREATE TABLE IF NOT EXISTS proposals(id INTEGER PRIMARY KEY, study TEXT, created_at TEXT, state TEXT, used INTEGER,
    user_words TEXT, body TEXT);
CREATE TABLE IF NOT EXISTS running(id INTEGER PRIMARY KEY, study TEXT, started_at TEXT, kind TEXT, setting TEXT,
    proposal INTEGER);
CREATE TABLE IF NOT EXISTS last_place(one INTEGER PRIMARY KEY CHECK(one=1), id INTEGER);
INSERT OR IGNORE INTO last_place VALUES(1, 0);
"""
#: Seconds to wait while another process writes.
TIMEOUT = 10
#: Set by Study while it runs an agent: (study name, whether the held back data may be used, IDs of the runs that
#: `start` saved meanwhile, its own first, None for one that could not be saved, what to change in the database
#: together with the result of the completed run).
_study: "ContextVar[Any]" = ContextVar("study", default=None)


def path() -> Path:
    return Path(get_data_root()) / "runs.sqlite"


@contextmanager
def _open(write=False):
    if write:
        path().parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(str(path()), timeout=TIMEOUT, isolation_level=None)
    else:
        db = sqlite3.connect(path().absolute().as_uri() + "?mode=ro", uri=True, timeout=TIMEOUT,
                             isolation_level=None)
    db.row_factory = sqlite3.Row
    try:
        if write:
            # Several processes may run back tests at the same time.
            db.execute("BEGIN IMMEDIATE")
            for statement in SCHEMA.split(";"):
                db.execute(statement)
        else:
            db.execute("BEGIN")  # all reads see the same state
        yield db
        if write:
            db.execute("COMMIT")
    finally:
        db.close()  # also rolls back


def _has(db, table):
    """Whether the file has a table. A file of runs only, or of an older version, may lack some."""
    return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone() is not None


def market_id(market: Dict[str, Any]) -> str:
    # The catalog writes exchanges in lower case, open markets in upper case.
    return "%s%s:%s:%s" % (market["exchange"].upper(), "" if market["production"] else "-testnet",
                           market["category"], market["symbol"])


def _market_ids(info):
    return sorted(market_id(market) for market in info["markets"])


def _setting(agent):
    return [agent.get("code_sha256") or agent.get("file_sha256") or agent["name"], agent.get("params")]


def config_hash(info: Dict[str, Any]) -> str:
    """The same for runs that differ at most in their period. A run whose settings could not be read
    completely may differ from any other, so it is a setting of its own."""
    agent = info["agent"]
    # Names and order count: a strategy can buy on one and sell on the other, or take the first one.
    costs = [[m["name"], market_id(m), m["maker_fee"], m["taker_fee"], m["market_order_price_slip"]]
             for m in info["markets"]]
    parts = [*_setting(agent), info["fill_model"], costs]
    if agent.get("not_compared"):
        parts.append(info["run_id"])
    return hashlib.sha256(json.dumps(parts, sort_keys=True).encode()).hexdigest()


def _seen(db, markets, start, end, agent=None, also=None):
    """Settings that showed their result on any of these markets between two times.
    With an agent: only that name, on exactly these markets."""
    rows = db.execute("SELECT run_id, agent, markets, config FROM runs WHERE mode='back_test' AND start<? AND end>? "
                      "AND (status IN ('completed','interrupted') OR run_id=?)", (end, start, also))
    found = set()
    for row in rows:
        own = json.loads(row["markets"])
        if (own == markets and row["agent"] == agent) if agent else set(own) & set(markets):
            found.add(row["config"])
    return found


def _trials(db, row):
    if row["mode"] != "back_test" or row["start"] is None:
        return None
    markets, own = json.loads(row["markets"]), row["run_id"]
    result = dict(strategy=len(_seen(db, markets, row["start"], row["end"], row["agent"], own)),
                  market=len(_seen(db, markets, row["start"], row["end"], also=own)), evaluate=None)
    if row["evaluate_from"] and row["evaluate_from"] < row["end"]:
        result["evaluate"] = len(_seen(db, markets, row["evaluate_from"], row["end"], also=own))
    return result


# Called by Runner ---------------------------------------------------------------------------

def check_holdout(text: str) -> Optional[int]:
    """Refuse a back test of data that a study holds back. Returns the start of the next such data
    after the period, where the replay must stop at the latest. An error if this cannot be known."""
    info = json.loads(text)
    if info["mode"] != "back_test":
        return None
    return held_back(_market_ids(info), *info["period"] or (None, None))


def held_back(markets: List[str], start: Optional[int], end: Optional[int]) -> Optional[int]:
    """`check_holdout` for data that is not replayed by a recorded run. None if the times are not known."""
    limits = []
    for name, plan in _locked(markets):
        if (_study.get() or ())[:2] == (name, True):
            continue
        if start is None or end is None:
            raise ValueError("study '%s' holds back data of this market, and the days that this back test would replay "
                             "could not be read. Pass start_time and end_time" % name)
        if end <= plan["holdout_from"]:
            limits.append(plan["holdout_from"])
        elif start < plan["end"]:
            raise ValueError(
                "study '%s' holds back %s to %s of this market to check its final candidate. Set end_time before "
                "that, use Study.final for the check, or give the data up with rbot.study.release('%s')"
                % (name, day(plan["holdout_from"]), day(plan["end"] - 1), name))
    return min(limits, default=None)


def _locked(markets):
    """Name and plan of the studies that hold back data of any of these markets."""
    if not path().exists():
        return []
    try:
        with _open() as db:
            studies = db.execute("SELECT name, plan FROM studies WHERE holdout='locked'").fetchall() \
                if _has(db, "studies") else []
        plans = [(row["name"], json.loads(row["plan"])) for row in studies]
        for name, plan in plans:
            if not (isinstance(plan, dict) and isinstance(plan.get("markets"), list)
                    and isinstance(plan.get("holdout_from"), int) and isinstance(plan.get("end"), int)):
                raise ValueError("the plan of study '%s' is damaged" % name)
    except (sqlite3.Error, ValueError, TypeError) as error:
        raise RuntimeError(
            "cannot tell whether a study holds back this data, because %s cannot be read (%s). Try again if another "
            "process is using it. If it is damaged, restore it, or move it away to start a new history without the "
            "studies in it" % (path(), error)) from error
    return [(name, plan) for name, plan in plans if set(plan["markets"]) & set(markets)]


def holdout_notes(markets: List[str], start: int, end: int) -> List[Dict[str, str]]:
    """For tools that only read data: what a study holds back between two times. Never an error."""
    try:
        found = [(name, plan) for name, plan in _locked(markets) if start < plan["end"] and end > plan["holdout_from"]]
    except RuntimeError:
        return [dict(message="Cannot tell whether a study holds back these days, because the run history (runs.sqlite) "
                             "cannot be read. Tell the user.")]
    notes = []
    for name, plan in found:
        first, last = day(plan["holdout_from"]), day(plan["end"] - 1)
        notes.append(dict(study=name, start=first, end=last, message=(
            "The requested period includes days from %s to %s, which study '%s' holds back for its final check. Tell the "
            "user. Do not use these days to choose or change a strategy: ask for days before %s instead."
            % (first, last, name, first))))
    return notes


def start(text: str) -> None:
    info = json.loads(text)
    begin, end = info["period"] or (None, None)
    study, _, started, _ = _study.get() or (None, False, [], None)
    started.append(None)
    with _open(write=True) as db:
        db.execute("INSERT INTO runs VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)", (
            info["run_id"], info["started_at"], "running", info["mode"], info["agent"]["name"],
            json.dumps(_market_ids(info)), begin, end, info["settings"]["evaluate_from"], config_hash(info),
            study, json.dumps(info), None))
    started[-1] = info["run_id"]


def finish(run_id: str, text: str) -> str:
    """Save the result and return how many settings were tried on this data, this one included."""
    result = json.loads(text)
    _, _, started, completed = _study.get() or (None, False, [], None)
    with _open(write=True) as db:
        db.execute("UPDATE runs SET status=?, result=? WHERE run_id=?", (result["status"], text, run_id))
        if result["status"] == "completed" and started[:1] == [run_id]:
            completed(db, run_id)  # saved with the result or not at all
        row = db.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
        trials = _trials(db, row)
        if trials:
            db.execute("UPDATE runs SET result=? WHERE run_id=?", (json.dumps(dict(result, trials=trials)), run_id))
    if trials and result["status"] != "failed":
        # Always shown: the number matters most to those who do not ask for it.
        seen = "" if trials["evaluate"] is None else " %d have seen the evaluation period." % trials["evaluate"]
        print("rbot: run %s, %s: setting %d of this strategy on this data, %d on this market and period.%s" % (
            run_id[:8], row["agent"], trials["strategy"], trials["market"], seen), file=sys.stderr)
    return json.dumps(trials)


# For users ----------------------------------------------------------------------------------

def day(time: Optional[int]) -> Optional[str]:
    return None if time is None else datetime.fromtimestamp(time // 1_000_000, timezone.utc).strftime("%Y-%m-%d")


def _summary(row):
    info, result = json.loads(row["info"]), json.loads(row["result"] or "{}")
    keep = ("total_profit", "marked_profit", "max_drawdown", "position", "orders", "fills", "periods")
    return dict(
        run_id=row["run_id"], started_at=row["started_at"], status=row["status"], error=result.get("error"),
        mode=row["mode"], agent=row["agent"], params=info["agent"].get("params"), note=info["note"],
        study=row["study"], start=day(row["start"]), end=day(row["end"] and row["end"] - 1),
        evaluate_from=day(row["evaluate_from"]), trials=result.get("trials"),
        markets={m["name"]: dict(market=market_id(m), quote_currency=m["quote_currency"], **{
            k: v for k, v in ((result.get("markets") or {}).get(m["name"]) or {}).items() if k in keep})
            for m in info["markets"]})


def list_runs(offset: int = 0, limit: int = 50, agent: Optional[str] = None,
              study: Optional[str] = None) -> List[Dict[str, Any]]:
    """Newest first. `status` is running, completed, interrupted or failed. A run that was killed
    stays running. `trials` is the number of settings tried on the same data when the run ended."""
    if not path().exists():
        return []
    where = [(k, v) for k, v in (("agent", agent), ("study", study)) if v is not None]
    with _open() as db:
        return [_summary(row) for row in db.execute(
            "SELECT * FROM runs %s ORDER BY rowid DESC LIMIT ? OFFSET ?" % (
                "WHERE " + " AND ".join(k + "=?" for k, _ in where) if where else ""),
            (*(v for _, v in where), limit, offset))]


def _row(db, run_id):
    rows = db.execute("SELECT * FROM runs WHERE substr(run_id, 1, ?)=?", (len(run_id), run_id)).fetchall()
    if len(rows) != 1 or len(run_id) < 8:
        raise ValueError("NOT_FOUND")
    return rows[0]


def get_run(run_id: str) -> Dict[str, Any]:
    """Everything recorded about a run, like `session.run_info`, with `result` for all markets.
    The first 8 characters of the ID are enough. `trials_now` also counts later runs."""
    if not path().exists():
        raise ValueError("NOT_FOUND")
    with _open() as db:
        row = _row(db, run_id)
        return dict(json.loads(row["info"]), study=row["study"], status=row["status"],
                    result=json.loads(row["result"] or "null"), trials_now=_trials(db, row))


def compare_runs(base_run_id: str, candidate_run_id: str) -> Dict[str, Any]:
    """Tell what differs between two runs, and by how much the results differ. The results can be
    compared only if `not_comparable` is empty: same markets, period, data, costs and fills. `params` holds
    the `base` and `candidate` value of each parameter that differs, without the side that lacks it."""
    from decimal import Decimal
    a, b = get_run(base_run_id), get_run(candidate_run_id)

    def conditions(run):
        markets = {market_id(m): m for m in run["markets"]}
        return dict(mode=run["mode"], markets=sorted(markets), period=run["period"], fill_model=run["fill_model"],
                    data={k: (m["data"] or {}).get("fingerprint") for k, m in markets.items()},
                    costs={k: [m["maker_fee"], m["taker_fee"], m["market_order_price_slip"]]
                           for k, m in markets.items()},
                    evaluate_from=run["settings"]["evaluate_from"],
                    execute_time=run["settings"].get("execute_time"),
                    # A run can end before its period, for example where a study holds back the data.
                    replayed=[run["result"][k] for k in ("first_time", "last_time")] if completed else None)

    completed = a["status"] == b["status"] == "completed"
    left, right = conditions(a), conditions(b)
    # Live data has no period and no fingerprint, so nothing tells that it is the same.
    unknown = [k for k in ("period", "data") if left[k] is None or None in (left[k].values() if k == "data" else ())]
    different = [k for k in left if left[k] != right[k] or k in unknown]
    if any(len(run["markets"]) != len({market_id(m) for m in run["markets"]}) for run in (a, b)):
        different.append("duplicate_markets")  # which belongs to which is not known
    unfinished = [r["run_id"] for r in (a, b) if r["status"] != "completed"]
    pa, pb = (r["agent"].get("params") or {} for r in (a, b))
    fa, fb = (r["agent"].get("files") for r in (a, b))
    keys = ("total_profit", "marked_profit", "max_drawdown", "orders", "fills")

    def delta(x, y):
        return {k: str(Decimal(str(y[k])) - Decimal(str(x[k]))) for k in keys} if x and y else None

    result = {}
    if not different and not unfinished:
        other = {market_id(m): m["name"] for m in b["markets"]}
        for market in a["markets"]:
            x = a["result"]["markets"][market["name"]]
            y = b["result"]["markets"][other[market_id(market)]]
            parts = [(r or {}).get("periods") or {} for r in (x, y)]
            result[market["name"]] = dict(delta(x, y) or {}, **{
                k: delta(parts[0].get(k), parts[1].get(k)) for k in ("explore", "evaluate") if parts[0].get(k)})
    return dict(
        not_comparable=different, unfinished=unfinished,
        same_code=a["agent"].get("code_sha256") == b["agent"].get("code_sha256"),
        # A comment counts here, but not in same_code. None: an older run did not record its files.
        changed_files=None if fa is None or fb is None else sorted(k for k in {*fa, *fb} if fa.get(k) != fb.get(k)),
        params={k: {side: p[k] for side, p in (("base", pa), ("candidate", pb)) if k in p}
                for k in sorted({*pa, *pb}) if (k in pa, pa.get(k)) != (k in pb, pb.get(k))},
        candidate_minus_base=result, trials_now=dict(base=a["trials_now"], candidate=b["trials_now"]))
