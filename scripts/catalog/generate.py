"""Refresh the build-time exchange.json. Never called by rbot or cargo build."""
import argparse
import json
import os
import sys
import tempfile
from contextlib import redirect_stdout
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


HYPERLIQUID_MAX_DECIMALS = {"linear": 6, "spot": 8}


def hyperliquid_price_rule(row):
    """Hyperliquid prices allow 5 significant figures and MAX_DECIMALS - szDecimals decimals.

    A fixed CCXT tick is only right at the price level it was captured at, so the
    catalog keeps the decimal limit as price_unit and the figure limit separately.
    """
    sz_decimals = max(0, -Decimal(str(row["size_unit"])).normalize().as_tuple().exponent)
    decimals = HYPERLIQUID_MAX_DECIMALS[row["trade_category"]] - sz_decimals
    if decimals < 0:
        raise ValueError(f"size precision too fine for {row['symbol']}")
    return dict(row, price_unit=number(Decimal(1).scaleb(-decimals)), price_sig_figs=5)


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


def due_exchanges(catalog, names, now, hours):
    captures = {e["exchange"]: e.get("catalog", {}).get("as_of") for e in catalog}
    due = []
    for name in names:
        captured = captures.get(name)
        if captured:
            age = now - datetime.fromisoformat(captured)
            if 0 <= age.total_seconds() < hours * 3600:
                continue
        due.append(name)
    return due


def changes(previous, rows):
    # A CCXT rename keeps the same native product identity.
    old = {(m["trade_category"], m["trade_symbol"]): m for m in previous}
    numeric = ("price_unit", "size_unit", "min_size", "min_cost", "contract_size",
               "maker_fee", "taker_fee")
    currencies = ("home_currency", "foreign_currency", "quote_currency", "settle_currency")
    for market in sorted(rows, key=lambda m: (m["trade_category"], m["trade_symbol"])):
        key = market["trade_category"], market["trade_symbol"]
        prior = old.pop(key, None)
        item = {k: market[k] for k in ("trade_category", "trade_symbol", "symbol", "active")}
        if prior is None:
            yield dict(item, event="listed" if market["active"] else "new_inactive")
            continue
        if prior.get("active") != market["active"]:
            yield dict(item, event="reactivated" if market["active"] else "inactive")
        if prior["symbol"] != market["symbol"]:
            yield dict(item, event="renamed", previous_symbol=prior["symbol"])
        fields = {}
        for field in numeric + currencies:
            before, after = prior.get(field), market.get(field)
            if before == after:
                continue
            if field in numeric and None not in (before, after):
                if Decimal(str(before)) == Decimal(str(after)):
                    continue
            fields[field] = {"before": before, "after": after}
        if fields:
            yield dict(item, event="conditions", fields=fields)
    for (kind, native), prior in sorted(old.items()):
        if prior.get("active"):
            yield dict(event="missing", trade_category=kind, trade_symbol=native,
                       symbol=prior["symbol"], active=False)


def generate(output, names, loader, as_of, source=CATALOG, *, preview=False):
    catalog = json.loads(source.read_bytes())
    report = {}
    for name in names:
        entry = next(item for item in catalog if item["exchange"] == name)
        previous = entry["markets"]
        metadata = entry.get("catalog")
        rows = loader(name)
        merge(entry, rows, as_of)
        if preview:
            report[name] = {"previous": metadata, "candidate": entry["catalog"],
                            "changes": list(changes(previous, rows))}
    if preview:
        return report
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
    dest = p.add_mutually_exclusive_group()
    dest.add_argument("--output", type=Path, default=CATALOG)
    dest.add_argument("--preview", action="store_true", help="print JSON changes without writing the catalog")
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
        names = due_exchanges(json.loads(CATALOG.read_bytes()), names, timestamp, args.if_older_than_hours)
        if not names:
            print("{}" if args.preview else "Embedded source is current")
            raise SystemExit(0)
    with redirect_stdout(sys.stderr if args.preview else sys.stdout):
        result = generate(args.output, names, lambda name: fetch(name, args.responses),
                          timestamp.astimezone(timezone.utc).isoformat(), preview=args.preview)
    if args.preview:
        print(json.dumps(result, ensure_ascii=False, allow_nan=False, indent=2))
