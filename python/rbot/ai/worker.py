"""Child process for fixed, local BackTest only."""
import hashlib
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

import rbot
from . import VENUES, arbitrage
from .history import archive, get_data_coverage, periods
from .replay import Replay


def stage(plan, legs):
    """Copy the verified days of every leg into a private data root. Returns trade counts."""
    sources = []
    for leg in legs:
        venue = leg.get("exchange", "binance")
        info = get_data_coverage(leg["symbol"],plan["start"],plan["end"],venue)
        if info["dataset_id"] != leg["dataset_id"]:
            raise ValueError("STALE_DATASET")
        sources.append((leg["symbol"], venue, info, *archive(leg["symbol"], venue)))
    # The caller deletes its working directory once this process has exited. Do
    # not delete here: the market still has its DB open, which Windows refuses.
    tmp = tempfile.mkdtemp(dir=".")
    rbot.set_data_root(str(Path(tmp).resolve()))
    budget = min(10_000_000_000, shutil.disk_usage(tmp).free // 2)
    counts = []
    for symbol, venue, info, src, name in sources:
        folder,_ = archive(symbol, venue)
        folder.mkdir(parents=True)
        for row in info["days"]:
            filename = name+"-"+row["date"]+".parquet"
            budget -= (src/filename).stat().st_size
            if budget < 0:
                raise ValueError("STAGING_LIMIT")
            data = (src/filename).read_bytes()
            if hashlib.sha256(data).hexdigest()!=row["sha256"]:
                raise ValueError("STALE_DATASET")
            (folder/filename).write_bytes(data)
        counts.append(sum(row["count"] for row in info["days"]))
    return counts


def run(plan):
    if plan["strategy"] == arbitrage.ENGINE:
        counts = stage(plan, plan["legs"])
        markets = {}
        for name, leg in zip(arbitrage.NAMES, plan["legs"]):
            exchange = VENUES[leg["exchange"]](production=True)
            markets[name] = (exchange, exchange.open_market(leg["symbol"]))
        return arbitrage.replay(plan, markets, dict(zip(arbitrage.NAMES, counts)))
    venue = plan.get("exchange", "binance")
    expected, = stage(plan, [plan])
    first,split,stop = periods(plan)
    exchange = VENUES[venue](production=True)
    market = exchange.open_market(plan["symbol"])
    replay = Replay(plan,first,split,stop)
    rbot.Runner().back_test(exchange=exchange,market=market,agent=replay,
                            start_time=first,end_time=stop-1,log_memory=False,record=False)
    if expected != replay.count:
        raise ValueError("INCOMPLETE_REPLAY")
    return replay.result()


if __name__ == "__main__":
    seconds = 600 if os.getenv("RBOT_AI_LONG_REPLAY") == "1" else 150
    if sys.platform != "win32":
        import resource
        resource.setrlimit(resource.RLIMIT_CPU,(seconds,seconds))
    if sys.platform.startswith("linux"):
        resource.setrlimit(resource.RLIMIT_AS,(4*1024**3,4*1024**3))
    print(json.dumps(run(json.load(sys.stdin))))
