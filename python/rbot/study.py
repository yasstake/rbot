"""Improve a strategy over many back tests without fooling yourself.

A study splits stored data into three parts:

- explore: change the strategy and its settings here as often as you like
- evaluate: checks that a change was not made for the explore part only. Every look wears it out
- holdout: locked. `final` runs one candidate on it, once

Proposing changes is free, trying them is not: `propose` describes a change, why it should help, what
may vary and how many tries it takes. Show that to the user. After their yes, `approve` opens exactly
that scope, and `run` refuses anything outside it. `final` needs a yes of its own.

It counts every setting that was tried and says which result that many tries give by luck alone.
A person or an AI can follow `report()["next_step"]` until a candidate passes or the tries are used
up. Passing is no proof of a profitable strategy. A dry run comes next, on data nobody has seen.

The lock covers back tests through this data folder. It cannot see who looks at the stored trades
in another way, and it stops mistakes, not intent. The same goes for approvals: they record what the user said.
"""
import json
import math
from datetime import datetime, timezone
from decimal import Decimal
from statistics import NormalDist, mean, stdev
from typing import Any, Dict, Optional

from . import runs
from .rbot import Runner, describe_agent, mask_secrets

DAY = 86_400_000_000
MIN_FILLS = 30
MIN_DAYS = 5


def _day(value) -> int:
    """UTC microseconds of a day given as YYYY-MM-DD or as microseconds."""
    if isinstance(value, str):
        value = int(datetime.strptime(value, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp()) * 1_000_000
    if value % DAY:
        raise ValueError("a study is split at UTC midnight")
    return value


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _masked(value):
    """Without the known keys. Before the value becomes JSON, which can write a key in another way."""
    if isinstance(value, dict):
        return {_masked(k): _masked(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_masked(v) for v in value]
    return mask_secrets(value) if isinstance(value, str) else value


def _allowed(value, allowed):
    """Whether a recorded parameter is in the approved list or range. Decimals are recorded as text."""
    def number(x):
        try:
            return None if isinstance(x, bool) or x is None else Decimal(str(x))
        except ArithmeticError:
            return None
    own = number(value)
    if isinstance(allowed, dict):
        low, high = number(allowed["min"]), number(allowed["max"])
        return None not in (own, low, high) and low <= own <= high
    return any(value == x or own is not None and own == number(x) for x in allowed)


def luck(tries: int, days: int) -> float:
    """Daily Sharpe ratio that the best of `tries` strategies without any skill reaches in `days`
    days on average, if they are independent. Similar settings reach less."""
    if tries < 2 or days < 2:
        return 0.0
    z, gamma = NormalDist().inv_cdf, 0.5772156649
    return ((1 - gamma) * z(1 - 1 / tries) + gamma * z(1 - 1 / (tries * math.e))) / math.sqrt(days)


def clear_unfinished(name: str) -> None:
    """Give back the tries and the holdout that killed runs of a study still reserve. Only when no run of
    the study is active: a run that is still going would then not be counted. If a final run was stopped
    halfway, this also lets another candidate use a holdout whose result may already be known."""
    with runs._open(write=True) as db:
        db.execute("DELETE FROM running WHERE study=?", (name,))


def release(name: str) -> None:
    """Give up the holdout of a study, so that other back tests may use its data."""
    with runs._open(write=True) as db:
        if not db.execute("UPDATE studies SET holdout='released' WHERE name=? AND holdout='locked'",
                          (name,)).rowcount:
            raise ValueError("no study '%s' with a locked holdout" % name)


def _amount(value):
    return format(Decimal(str(value)).normalize(), "f")


class Study:
    """`Study(name, exchange=, market=, start=, evaluate_from=, holdout_from=, end=)`

    Dates are UTC days as "YYYY-MM-DD", `end` included. Every day must be stored. Pass
    `markets={name: (exchange, market)}` instead of one market for an agent of `back_test_multi`,
    with its `order_latency_ms`, `cap_to_trade_volume` and `max_price_age_sec` if needed, and
    `rates={name: "150"}` to convert profits when the quote currencies differ.
    `market_order_price_slip` is that of `back_test` or `back_test_multi`. The study is saved.
    The same name continues it, and its split, markets and fill model then cannot change.
    A back test that is already going on when the study is created can still read the holdout.
    `require_approval=False` is for people who run their own search without an AI.
    """

    def __init__(self, name: str, *, start, evaluate_from, holdout_from, end, exchange=None, market=None,
                 markets: Optional[Dict[str, Any]] = None, rates: Optional[Dict[str, str]] = None,
                 max_trials: int = 50, require_approval: bool = True, **fill_model):
        if (markets is None) == (market is None) or (market is None) != (exchange is None):
            raise ValueError("pass either exchange and market, or markets")
        unknown = fill_model.keys() - {"market_order_price_slip"} - (
            {"order_latency_ms", "cap_to_trade_volume", "max_price_age_sec"} if market is None else set())
        if unknown:
            raise ValueError("unknown arguments: %s" % ", ".join(sorted(unknown)))
        slip = fill_model.pop("market_order_price_slip", None)
        if slip is not None:  # as text, so that the same amount is found again in the saved study
            fill_model["market_order_price_slip"] = (
                {k: _amount(v) for k, v in slip.items()} if isinstance(slip, dict) else _amount(slip))
        self.name, self._exchange, self._market, self._markets = name, exchange, market, markets
        first, evaluate, hold, stop = _day(start), _day(evaluate_from), _day(holdout_from), _day(end) + DAY
        if not first < evaluate < hold < stop:
            raise ValueError("start < evaluate_from < holdout_from <= end is required")
        pairs = markets or {"": (exchange, market)}
        self._quotes = {}
        ids = []
        for key, (venue, item) in pairs.items():
            config = json.loads(repr(item.config))
            ids.append(runs.market_id(dict(exchange=config["exchange_name"], production=venue.production,
                                           category=config["trade_category"], symbol=config["unified_symbol"])))
            self._quotes[key or config["unified_symbol"]] = config["quote_currency"]
            stored = item.archive_dates(first, stop - 1)
            missing = [runs.day(t) for t in range(first, stop, DAY) if t not in stored]
            if missing:
                raise ValueError("%s lacks %d day(s) of the study: %s" % (ids[-1], len(missing), ", ".join(missing[:10])))
        if len(set(self._quotes.values())) > 1 and set(rates or {}) != set(self._quotes):
            raise ValueError("profits are in %s. Pass rates with one rate for each market" % self._quotes)
        plan = dict(markets=sorted(ids), names=dict(zip(pairs, ids)), start=first, evaluate_from=evaluate, holdout_from=hold, end=stop,
                    max_trials=max_trials, require_approval=require_approval, rates={k: str(Decimal(v)) for k, v in (rates or {}).items()},
                    fill_model=fill_model)
        with runs._open(write=True) as db:
            row = db.execute("SELECT plan FROM studies WHERE name=?", (name,)).fetchone()
            if row is None:
                db.execute("INSERT INTO studies VALUES(?,?,?,'locked',NULL)", (
                    name, _now(), json.dumps(plan)))
            elif json.loads(row["plan"]) != plan or list(json.loads(row["plan"])["names"]) != list(plan["names"]):
                raise ValueError("study '%s' exists with another split, market or fill model. Changing them "
                                 "would hide the earlier tries. Use the same arguments or another name" % name)
        self._plan = plan

    def _back_test(self, started, completed, agent, first, stop, evaluate_from, note, holdout):
        # back_test replays the whole day of end_time, so stop just before midnight.
        common = dict(agent=agent, start_time=first, evaluate_from=evaluate_from, note=note)
        token = runs._study.set((self.name, holdout, started, completed))
        try:
            if self._markets is None:
                session = Runner().back_test(exchange=self._exchange, market=self._market, end_time=stop - 1,
                                             **self._plan["fill_model"], **common)
            else:
                sessions = Runner().back_test_multi(markets=self._markets, end_time=stop,
                                                    **self._plan["fill_model"], **common)
                session = next(iter(sessions.values()))
        finally:
            runs._study.reset(token)
        return session.run_info["run_id"]

    def propose(self, change: str, reason: str, tries: int, params: Optional[Dict[str, Any]] = None,
                code: bool = False) -> Dict[str, Any]:
        """Save an idea for the user to decide on. Nothing runs. `params` names every parameter that may
        vary, with a list of values or {"min": x, "max": y}. `code=True` also allows changed code, as the
        first version of a strategy needs. Other parameters keep a value that was tried before.
        Returns the proposal. Show the user its `text` and ask."""
        if not change.strip() or not reason.strip() or type(tries) is not int or tries < 1:
            raise ValueError("a proposal needs a change, a reason and at least one try")
        for key, allowed in (params or {}).items():
            if not (isinstance(allowed, list) and allowed or isinstance(allowed, dict) and set(allowed) == {"min", "max"}):
                raise ValueError("params['%s'] must be a list of values or {'min': x, 'max': y}" % key)
        change, reason = mask_secrets(change), mask_secrets(reason)
        params = _masked(json.loads(json.dumps(params or {})))
        left = self.report()["trials_left"]
        if left < tries:
            raise ValueError("only %d tries of this study are left" % left)
        body = dict(change=change, reason=reason, tries=tries, params=params, code=code)
        with runs._open(write=True) as db:
            number = db.execute("INSERT INTO proposals(study, created_at, state, used, body) VALUES(?,?,'proposed',0,?)",
                                (self.name, _now(), json.dumps(body))).lastrowid
        scope = ["%s: %s" % (k, "%s to %s" % (v["min"], v["max"]) if isinstance(v, dict) else
                             ", ".join(map(str, v))) for k, v in body["params"].items()]
        return dict(body, id=number, state="proposed", text="\n".join((
            "Proposal %d for study %s" % (number, self.name), "Change: " + change, "Reason: " + reason,
            "May vary: " + ("; ".join(scope) or "no parameter") + (", and the code" if code else ""),
            "Tries: up to %d (%d left in the study)" % (tries, left),
            "Explore %s to %s, evaluate from %s to %s. The holdout stays closed." % tuple(
                runs.day(self._plan[k] - off) for k, off in (
                    ("start", 0), ("evaluate_from", 1), ("evaluate_from", 0), ("holdout_from", 1))))))

    def approve(self, proposal: int, user_words: str) -> None:
        """Open the scope of a proposal. Only after the user agreed to it in this conversation.
        `user_words` quotes their answer, which stays in the report. Never approve for the user."""
        self._decide(proposal, "approved", user_words)

    def reject(self, proposal: int, user_words: str = "") -> None:
        """Close a proposal, also an approved one."""
        self._decide(proposal, "rejected", user_words)

    def _decide(self, proposal, state, words):
        if state == "approved" and not words.strip():
            raise ValueError("user_words must quote the user's answer")
        with runs._open(write=True) as db:
            if not db.execute("UPDATE proposals SET state=?, user_words=? WHERE id=? AND study=? AND state IN (?, ?)",
                              (state, mask_secrets(words), proposal, self.name, "proposed",
                               "approved" if state == "rejected" else "proposed")).rowcount:
                raise ValueError("study '%s' has no open proposal %s" % (self.name, proposal))

    def _permit(self, agent, report):
        """The approved proposal that allows this agent. None if it needs none."""
        if not self._plan["require_approval"] or self._candidate(agent, report):
            return None  # repeating a tried setting shows nothing new
        about, tried = describe_agent(agent), report["candidates"]
        params, reasons = about.get("params") or {}, []
        for proposal in report["proposals"]:
            if proposal["state"] != "approved":
                continue
            outside = []
            if proposal["used"] >= proposal["tries"]:
                outside.append("its %d tries are used" % proposal["tries"])
            known = about.get("code_sha256") and any(about["code_sha256"] == r["code_sha256"] for r in tried)
            if not proposal["code"] and not known:
                outside.append("the code is new")
            if not proposal["code"] and about.get("not_compared"):
                outside.append("these values cannot be checked: " + ", ".join(about["not_compared"]))
            names = {*params, *(name for r in tried for name in r["params"] or {})}
            for name in sorted(names):
                value = params.get(name)
                if name in proposal["params"]:
                    fits = _allowed(value, proposal["params"][name])
                else:
                    fits = any((name in (r["params"] or {}), (r["params"] or {}).get(name)) == (name in params, value)
                               for r in tried)
                if not fits:
                    outside.append("%s=%r" % (name, value))
            if not outside:
                return proposal["id"]
            reasons.append("proposal %d: %s" % (proposal["id"], "; ".join(outside)))
        raise PermissionError(
            "the user has not approved this try (%s). Describe it with propose(), show the user the text, and call "
            "approve() after their yes" % ("outside the scope of " + " / ".join(reasons) if reasons else
                                           "no approved proposal"))

    def run(self, agent, note: Optional[str] = None) -> Dict[str, Any]:
        """Back test a new agent object on the explore and evaluate parts. `note` says what was
        changed and why. An approved proposal must cover it. Returns its row of the report, with `trials` and the next step."""
        plan = self._plan
        # The check and the reservation are one step, so that parallel runs cannot share the last try.
        with runs._open(write=True) as db:
            before = self.report()
            # The same setting shows nothing new, so it needs no try, also while its first run goes on.
            twin = db.execute("SELECT proposal FROM running WHERE study=? AND kind='run' AND setting=?",
                              (self.name, _setting(describe_agent(agent)))).fetchone()
            if not before["trials_left"] and not twin and not self._candidate(agent, before):
                raise ValueError("all %d tries of study '%s' are used%s. More tries make a lucky result more likely: "
                                 "take a passing candidate to final(), or stop"
                                 % (plan["max_trials"], self.name, _unfinished(before)))
            proposal = twin["proposal"] if twin else self._permit(agent, before)
            place = self._reserve(db, "run", agent, proposal)

        def completed(db, _):
            own = db.execute("SELECT proposal, setting FROM running WHERE id=?", (place,)).fetchone()
            # Without a reservation somebody cleared it too early.
            db.execute("UPDATE proposals SET used=used+1 WHERE id=?", (own["proposal"] if own else proposal,))
            # The same setting may run twice at once. It is paid for now.
            db.execute("UPDATE running SET proposal=NULL WHERE study=? AND kind='run' AND setting=?",
                       (self.name, own and own["setting"]))
            db.execute("DELETE FROM running WHERE id=?", (place,))
        run_id = self._reserved(place, False, completed, agent, plan["start"], plan["holdout_from"],
                                plan["evaluate_from"], note, False)
        after = self.report()
        row = next((r for r in after["candidates"] if run_id in r["run_ids"]), None)
        if row is None:
            raise RuntimeError("the result is not in the run history, so the study cannot use it. The try stays taken, "
                               "and the same agent can run again")
        return dict(row, trials=after["trials"], next_step=after["next_step"])

    def final(self, agent, user_words: str = "", note: Optional[str] = None, force: bool = False) -> Dict[str, Any]:
        """Open the holdout for one candidate, after the user agreed to exactly that. `user_words`
        quotes their answer. The candidate must have passed `run` with the same code and
        parameters (`force` accepts one that failed the checks). Only the same one can repeat it."""
        # Reserved in the same step as the check, so that no other process can open it for another candidate.
        with runs._open(write=True) as db:
            place = self._open_holdout(db, agent, user_words, force)
        if user_words:
            note = "%sapproved by the user: %s" % (note + "; " if note else "", user_words)
        plan = self._plan

        def completed(db, run_id):
            db.execute("UPDATE studies SET final_run=?, holdout=CASE holdout WHEN 'released' THEN holdout "
                       "ELSE 'used' END WHERE name=?", (run_id, self.name))
            # Also those of earlier runs of this candidate that were stopped. The holdout is bound to it now.
            db.execute("DELETE FROM running WHERE study=? AND kind='final'", (self.name,))
        run_id = self._reserved(place, True, completed, agent, plan["holdout_from"], plan["end"], 0, note, True)
        with runs._open() as db:
            saved = db.execute("SELECT 1 FROM runs WHERE run_id=? AND status='completed'", (run_id,)).fetchone()
        if not saved:
            raise RuntimeError("the result is not in the run history, so the study cannot use it. The holdout stays "
                               "bound to this candidate, which can call final() again")
        return self.report()["final"]

    def _open_holdout(self, db, agent, user_words, force):
        """Reserve the holdout for this agent, or say why not."""
        row = db.execute("SELECT holdout, final_run FROM studies WHERE name=?", (self.name,)).fetchone()
        if row["holdout"] == "released":
            raise ValueError("the holdout of this study was given up")
        if self._plan["require_approval"] and not user_words.strip():
            raise PermissionError("ask the user before opening the holdout, and quote their yes in user_words")
        about = describe_agent(agent)
        if about.get("not_compared"):
            raise ValueError("cannot tell whether this is the agent that was tried, because these values are not "
                             "recorded completely: %s. Pass them as short plain values in params, run() it, and "
                             "then call final()" % ", ".join(about["not_compared"]))
        candidate = self._candidate(agent, self.report())
        if candidate is None:
            raise ValueError("run this agent in the study first, with the same code and parameters")
        if row["final_run"]:
            used = runs._row(db, row["final_run"])["config"]
            if used != candidate["config"]:
                raise ValueError("the holdout was used for another candidate. Choosing between candidates with it "
                                 "would make it a part of the search. Start a new study on later data")
        elif not candidate["passes"] and not force:
            raise ValueError("this candidate fails: %s. The holdout can be used once"
                             % ", ".join(k for k, ok in candidate["checks"].items() if not ok))
        if db.execute("SELECT 1 FROM running WHERE study=? AND kind='final' AND setting!=?",
                      (self.name, _setting(about))).fetchone():
            raise ValueError("the holdout is taken by another candidate, whose run has not ended or was stopped after "
                             "it had seen data. That candidate can call final() again. Only if the user decides to "
                             "free the holdout anyway: rbot.study.clear_unfinished('%s')" % self.name)
        return self._reserve(db, "final", agent, None)

    def _reserve(self, db, kind, agent, proposal):
        # Never an ID that was used before: a run whose reservation is gone must not remove that of another.
        # So the last one is kept apart. Reservations of earlier versions can have higher IDs.
        db.execute("UPDATE last_place SET id=1+max(id, (SELECT coalesce(max(id), 0) FROM running))")
        place = db.execute("SELECT id FROM last_place").fetchone()[0]
        return db.execute("INSERT INTO running(id, study, started_at, kind, setting, proposal) VALUES(?,?,?,?,?,?)", (
            place, self.name, _now(), kind, _setting(describe_agent(agent)), proposal)).lastrowid

    def _reserved(self, place, holdout, completed, *run):
        """Back test, and give the reservation back if that fails. It stays if the process is killed,
        or if the agent saw a part of the holdout."""
        started = []
        try:
            return self._back_test(started, completed, *run)
        except BaseException:
            with runs._open(write=True) as db:
                # Only the row of this very run tells. Without one the history could not be written, and the
                # agent may have seen anything.
                result = started and started[0] and runs._row(db, started[0])["result"]
                if not holdout or result and json.loads(result)["last_time"] is None:
                    db.execute("DELETE FROM running WHERE id=?", (place,))
            raise

    @staticmethod
    def _candidate(agent, report):
        """The row of the report with the same code and parameters as this agent."""
        about = describe_agent(agent)
        if about.get("not_compared"):
            return None  # the values that differ may be those that were not recorded
        for row in report["candidates"]:
            if row["config"] == runs.config_hash(dict(runs.get_run(row["run_ids"][-1]), agent=about)):
                return row
        return None

    def report(self) -> Dict[str, Any]:
        return report(self.name)


def _setting(about):
    """Code and parameters as text. None if they could not be read completely."""
    return None if about.get("not_compared") else json.dumps(runs._setting(about), sort_keys=True)


def _unfinished(report):
    count = len(report["unfinished"])
    return "" if not count else (
        ", %d of them by runs that have not ended. If their process was killed, see rbot.study.clear_unfinished('%s')"
        % (count, report["name"]))


def _daily(result, plan):
    """Profit of each day over all markets, in one currency, by day."""
    total = {}
    for name, market in result["markets"].items():
        rate = Decimal(plan["rates"].get(name, 1))
        for date, equity, _ in market["daily"]:
            total.setdefault(date, {})[name] = Decimal(equity) * rate
    level, last, days = {}, Decimal(0), []
    for date in sorted(total):
        level.update(total[date])  # a market without trades keeps its value
        now = sum(level.values())
        days.append((date, float(now - last)))
        last = now
    return days


def _part(result, plan, key, days):
    rows = [(m["periods"] or {}).get(key) if key else m for m in result["markets"].values()]
    if not rows or None in rows:
        return None
    rates = [Decimal(plan["rates"].get(name, 1)) for name in result["markets"]]
    profits = [p for _, p in days]
    sharpe = mean(profits) / stdev(profits) if len(profits) > 1 and stdev(profits) else None
    return dict(profit=str(sum(Decimal(r["marked_profit"]) * rate for r, rate in zip(rows, rates))),
                # Falls of several markets need not come at the same time, so this is an upper limit.
                max_drawdown=str(sum(Decimal(r["max_drawdown"]) * rate for r, rate in zip(rows, rates))),
                fills=sum(r["fills"] for r in rows), days=len(profits), daily_sharpe=sharpe)


def report(name: str) -> Dict[str, Any]:
    """State of a study: tries, candidates (best explore result first), final result, next step.
    `profit` includes the open position at the last trade and is after fees."""
    if not runs.path().exists():
        raise ValueError("NOT_FOUND")
    with runs._open() as db:
        study = db.execute("SELECT * FROM studies WHERE name=?", (name,)).fetchone() if runs._has(db, "studies") else None
        if study is None:
            raise ValueError("NOT_FOUND")
        plan = json.loads(study["plan"])
        rows = db.execute("SELECT * FROM runs WHERE study=? ORDER BY rowid", (name,)).fetchall()
        proposals = [dict(json.loads(r["body"]), id=r["id"], state=r["state"], used=r["used"], user_words=r["user_words"])
                     for r in db.execute("SELECT * FROM proposals WHERE study=? ORDER BY id", (name,))]
        running = [dict(r) for r in db.execute("SELECT * FROM running WHERE study=? ORDER BY id", (name,))] \
            if runs._has(db, "running") else []
        for proposal in proposals:
            proposal["used"] += len({r["setting"] or r["id"] for r in running if r["proposal"] == proposal["id"]})
        # Runs outside the study taught something about the same data too.
        trials = len(runs._seen(db, plan["markets"], plan["start"], plan["holdout_from"]))
        seen = len(runs._seen(db, plan["markets"], plan["evaluate_from"], plan["holdout_from"]))
        held = len(runs._seen(db, plan["markets"], plan["holdout_from"], plan["end"]))
    split = runs.day(plan["evaluate_from"])
    explore_days = (plan["evaluate_from"] - plan["start"]) // DAY
    chance = luck(trials, explore_days)
    found, final, settings = {}, None, set()
    for row in rows:
        if row["status"] != "completed":
            continue
        info, result = json.loads(row["info"]), json.loads(row["result"])
        days = _daily(result, plan)
        if row["start"] >= plan["holdout_from"]:
            if row["run_id"] == study["final_run"]:
                part = _part(result, plan, None, days)
                final = dict(run_id=row["run_id"], params=info["agent"].get("params"), **part,
                             held_up=Decimal(part["profit"]) > 0 and part["fills"] > 0)
            continue
        settings.add(_setting(info["agent"]))
        if row["config"] in found:
            found[row["config"]]["run_ids"].append(row["run_id"])
            continue
        explore = _part(result, plan, "explore", [d for d in days if d[0] < split.replace("-", "")])
        evaluate = _part(result, plan, "evaluate", [d for d in days if d[0] >= split.replace("-", "")])
        checks = dict(
            enough_fills=explore["fills"] >= MIN_FILLS,
            enough_days=explore["days"] >= MIN_DAYS and evaluate is not None and evaluate["days"] >= MIN_DAYS,
            explore_profit=Decimal(explore["profit"]) > 0,
            explore_beats_luck=explore["daily_sharpe"] is not None and explore["daily_sharpe"] > chance,
            evaluate_profit=evaluate is not None and Decimal(evaluate["profit"]) > 0 and evaluate["fills"] > 0)
        found[row["config"]] = dict(
            config=row["config"], code_sha256=info["agent"].get("code_sha256"), run_ids=[row["run_id"]], agent=row["agent"], params=info["agent"].get("params"),
            not_compared=info["agent"].get("not_compared"), note=info["note"], explore=explore,
            evaluate=evaluate, checks=checks, passes=all(checks.values()))
    candidates = sorted(found.values(), key=lambda r: r["explore"]["daily_sharpe"] or -math.inf, reverse=True)
    # Runs that have not ended take a try, except repeats of a setting that is counted already.
    pending = [r["setting"] for r in running if r["kind"] == "run" and (r["setting"] is None or r["setting"] not in settings)]
    left = max(0, plan["max_trials"] - trials - pending.count(None) - len({*pending} - {None}))
    passing = [r["run_ids"][0][:8] for r in candidates if r["passes"]]
    if final:
        step = ("The candidate also earned on the holdout. This is no proof. Try it on live data with Runner.dry_run "
                "or dry_run_multi before any real order." if final["held_up"] else
                "The candidate did not earn on the holdout, so treat the earlier results as luck. Do not tune it "
                "further on this data. Start a new study with later data or another idea.")
    elif study["holdout"] == "released":
        step = "The holdout was given up, so this study cannot confirm a candidate. Start a new one on later data."
    elif passing:
        step = ("Run %s passes the checks. Tell the user the number of tries, and open the holdout with final() if "
                "they agree. It works once." % passing[0])
    elif left and plan["require_approval"] and not any(
            p["state"] == "approved" and p["used"] < p["tries"] for p in proposals):
        step = ("No candidate passes and no approved proposal has tries left. Look at the explore results, offer the "
                "user one to three concrete improvements with propose() (change, reason, tries), and wait for their "
                "yes. %d of %d tries are left." % (left, plan["max_trials"]))
    elif left:
        step = ("No candidate passes. Change one thing for a reason you can state in note=, judged by the explore part. "
                "Stay in the approved proposal, and do not tune to the evaluate part. %d of %d tries are left." % (left, plan["max_trials"]))
    else:
        step = "All tries are used and no candidate passes. Report that this idea did not work on this data."
    return dict(
        name=name, markets=plan["markets"], explore=[runs.day(plan["start"]), runs.day(plan["evaluate_from"] - 1)],
        evaluate=[split, runs.day(plan["holdout_from"] - 1)],
        holdout=dict(period=[runs.day(plan["holdout_from"]), runs.day(plan["end"] - 1)], state=study["holdout"],
                     settings_that_saw_it=held),
        trials=trials, trials_left=left, settings_that_saw_evaluate=seen,
        unfinished=[dict(kind=r["kind"], started_at=r["started_at"], proposal=r["proposal"]) for r in running],
        failed_runs=sum(row["status"] == "failed" for row in rows),
        best_daily_sharpe_by_luck=chance, proposals=proposals, candidates=candidates, final=final, next_step=step)


def list_studies():
    if not runs.path().exists():
        return []
    with runs._open() as db:
        return [dict(row) for row in db.execute("SELECT name, created_at, holdout FROM studies ORDER BY rowid DESC")] \
            if runs._has(db, "studies") else []
