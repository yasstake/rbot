"""Refresh the build-time exchange.json. Never called by rbot or cargo build."""
import argparse
import json
import os
import tempfile
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import ccxt

CATALOG = Path(__file__).resolve().parents[2] / "modules/rbot_lib/src/common/exchange.json"
PRODUCTS = {"bybit": ("spot", "linear"), "binance": ("spot",), "bitbank": ("spot",)}


def number(value, *, positive=False):
    d = Decimal(str(value))
    if not d.is_finite() or (positive and d <= 0) or d.adjusted() > 24 or d.as_tuple().exponent < -28:
        raise ValueError(f"invalid decimal {value}")
    return format(d, "f")


def step(value, mode):
    if mode == ccxt.DECIMAL_PLACES and isinstance(value, int):
        value = Decimal(1).scaleb(-value)
    elif mode != ccxt.TICK_SIZE:
        raise ValueError("precision is not a fixed tick size")
    return number(value, positive=True)


def normalize(name, m, mode):
    if m["type"] == "spot":
        category = "spot"
    elif m["type"] == "swap" and m["linear"]:
        category = "linear"
    else:
        return None
    if category not in PRODUCTS[name]:
        return None
    info = m["info"]
    active = m.get("active") is True
    if name == "binance":
        active &= info.get("isSpotTradingAllowed") is True
    if name == "bitbank":
        active &= not any(info.get(k) for k in ("stop_order", "stop_order_and_cancel"))
    minimum = m["limits"]["amount"].get("min")
    cost = m["limits"]["cost"].get("min")
    if name == "bybit" and category == "spot":
        minimum = 0  # V5 validates minOrderAmt instead.
        cost = info["lotSizeFilter"]["minOrderAmt"]
    return {
        "symbol": m["symbol"], "exchange_name": name, "trade_category": category,
        "trade_symbol": m["id"], "home_currency": m["quote"], "foreign_currency": m["base"],
        "quote_currency": m["quote"],
        "size_unit": step(m["precision"]["amount"], mode),
        "min_size": number(minimum), "price_unit": step(m["precision"]["price"], mode),
        "maker_fee": number(m["maker"]), "taker_fee": number(m["taker"]),
        "settle_currency": m.get("settle") or "", "active": active,
        "min_cost": number(cost) if cost is not None else None,
        "contract_size": number(m["contractSize"], positive=True) if category == "linear" else None,
    }


def fetch(name, responses=None):
    exchange = getattr(ccxt, name)({
        "enableRateLimit": True, "timeout": 20000,
        "options": {"fetchMarkets": {"types": list(PRODUCTS[name])}, "fetchCurrencies": False},
    })
    if name == "bitbank":
        exchange.urls["api"]["markets"] = "https://api.bitbank.cc/v1"
    if responses is not None:
        # Replay complete, previously collected public responses through CCXT's parsers.
        def replay(url, *args, **kwargs):
            query = parse_qs(urlparse(url).query)
            key = name
            if name == "bybit":
                if query.get("status") == ["PreLaunch"]:
                    return {"result": {"list": [], "nextPageCursor": ""}}
                key += "_" + query["category"][0]
            data = json.loads((responses / f"api-{key}.json").read_bytes())
            if name == "bybit" and data["result"].get("nextPageCursor"):
                raise ValueError("incomplete Bybit response")
            return data
        exchange.fetch = replay
    return [row for m in exchange.load_markets(reload=True).values()
            if (row := normalize(name, m, exchange.precisionMode))]


def validate(rows):
    seen = set()
    for row in rows:
        for key in [("symbol", row["symbol"].casefold()),
                    *(("symbol", alias.casefold()) for alias in row.get("aliases", [])),
                    (row["trade_category"], row["trade_symbol"].casefold())]:
            if not key[1] or key in seen:
                raise ValueError(f"empty or duplicate identity {key}")
            seen.add(key)
        for field in ("price_unit", "size_unit"):
            number(row[field], positive=True)
        for field in ("min_size", "min_cost"):
            if row.get(field) is not None and Decimal(number(row[field])) < 0:
                raise ValueError(f"negative {field}")


def merge(entry, rows, as_of):
    name = entry["exchange"]
    old = entry["markets"]
    validate(rows)
    for kind in PRODUCTS[name]:
        count = sum(m["active"] for m in rows if m["trade_category"] == kind)
        prior = sum(m.get("active") is True for m in old if m["trade_category"] == kind)
        if not count or count < prior * 0.8:
            raise ValueError(f"{name}/{kind}: missing active markets or drop over 20%")
        print(name, kind, "active", count)
    incoming = {(m["trade_category"], m["trade_symbol"]): m for m in rows}
    merged = []
    for previous in old:
        key = previous["trade_category"], previous["trade_symbol"]
        current = incoming.pop(key, None)
        if current is None:
            # Keep expired/delisted markets for offline replay. Never enable them for orders.
            current = dict(previous, active=False)
        elif current["symbol"] != previous["symbol"]:
            print(name, "CCXT rename", previous["symbol"], "->", current["symbol"])
        aliases = set(previous.get("aliases", [])) | {previous["symbol"]}
        aliases.discard(current["symbol"])
        if aliases:
            current["aliases"] = sorted(aliases)
        merged.append(current)
    merged.extend(sorted(incoming.values(), key=lambda m: m["symbol"]))
    validate(merged)
    entry["markets"] = merged
    entry["catalog"] = {"as_of": as_of, "ccxt": ccxt.__version__}


def generate(output, names, loader, as_of, source=CATALOG):
    catalog = json.loads(source.read_bytes())
    for name in names:
        entry = next(item for item in catalog if item["exchange"] == name)
        merge(entry, loader(name), as_of)
    output.parent.mkdir(parents=True, exist_ok=True)
    data = json.dumps(catalog, ensure_ascii=False, allow_nan=False, indent=4) + "\n"
    if output.exists() and data == output.read_text(encoding="utf-8"):
        return
    with tempfile.NamedTemporaryFile(dir=output.parent, delete=False) as temp:
        path = Path(temp.name)
        temp.write(data.encode())
    try:
        path.chmod(0o644)
        os.replace(path, output)
    finally:
        path.unlink(missing_ok=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", type=Path, default=CATALOG)
    p.add_argument("--exchange", choices=PRODUCTS)
    p.add_argument("--if-older-than-hours", type=int, help="skip recently refreshed exchanges in live mode")
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--live", action="store_true", help="query public exchange APIs via CCXT")
    mode.add_argument("--responses", type=Path, help="offline directory of complete public API responses")
    p.add_argument("--as-of", type=datetime.fromisoformat, help="capture timestamp with timezone")
    args = p.parse_args()
    if args.responses and not args.as_of:
        p.error("--responses requires --as-of")
    timestamp = args.as_of or datetime.now(timezone.utc)
    if timestamp.tzinfo is None:
        p.error("--as-of needs a timezone")
    names = [args.exchange] if args.exchange else list(PRODUCTS)
    if args.if_older_than_hours is not None:
        if not args.live or args.if_older_than_hours <= 0 or args.as_of:
            p.error("age check requires --live, positive hours and no --as-of")
        for entry in json.loads(CATALOG.read_bytes()):
            captured = entry.get("catalog", {}).get("as_of")
            if captured and entry["exchange"] in names:
                age = timestamp - datetime.fromisoformat(captured)
                if 0 <= age.total_seconds() < args.if_older_than_hours * 3600:
                    names.remove(entry["exchange"])
        if not names:
            print("Embedded source is current")
            raise SystemExit(0)
    generate(args.output, names,
             lambda name: fetch(name, args.responses), timestamp.astimezone(timezone.utc).isoformat())
