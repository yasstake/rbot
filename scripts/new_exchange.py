"""Generate one standalone Rust example. Never register a production adapter."""
import argparse
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "modules" / "rbot_market" / "examples"


def generate(name, symbol, native, directory=EXAMPLES):
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,47}", name):
        raise ValueError("use a lowercase identifier for the exchange")
    if (ROOT / "exchanges" / name).exists() or name in ("support", "venue_template", "read_only"):
        raise ValueError("existing or reserved exchange name")
    if not re.fullmatch(r"[A-Z0-9][A-Z0-9._-]*/[A-Z0-9][A-Z0-9._-]*", symbol):
        raise ValueError("expected a CCXT spot symbol such as BTC/USDT")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", native):
        raise ValueError("invalid native spot ID")
    template = (EXAMPLES / "venue_template.rs").read_text(encoding="utf-8")
    values = {"VENUE": name, "SYMBOL": symbol, "NATIVE": native}
    for key, value in values.items():
        pattern = rf'^const {key}: &str = "[^"]*";$'
        template, count = re.subn(pattern, f'const {key}: &str = "{value}";',
                                  template, flags=re.MULTILINE)
        if count != 1:
            raise ValueError(f"expected one {key} declaration in venue_template.rs")
    path = directory / f"{name}.rs"
    with path.open("x", encoding="utf-8") as out:
        out.write(template)
    return path


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("name")
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--native", required=True)
    args = parser.parse_args()
    try:
        print(generate(args.name, args.symbol, args.native))
    except (ValueError, OSError) as error:
        parser.error(str(error))
    print(f"cargo test --frozen -p rbot_market --example {args.name}")
    print(f"cargo run --frozen -p rbot_market --example {args.name}")
