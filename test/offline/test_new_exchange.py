"""Only temporary files. No imports of exchange clients or production settings."""
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from new_exchange import generate


class NewExchangeTest(unittest.TestCase):
    def test_only_one_example_and_no_overwrite(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = generate("demo_venue", "ETH/USDT", "eth_USDT", root)
            self.assertEqual(list(root.iterdir()), [root / "demo_venue.rs"])
            source = path.read_text()
            for literal in ['"demo_venue"', '"ETH/USDT"', '"eth_USDT"']:
                self.assertIn(literal, source)
            self.assertNotIn("venue_template", source)
            with self.assertRaises(FileExistsError):
                generate("demo_venue", "BTC/JPY", "BTCJPY", root)
            self.assertEqual(path.read_text(), source)

    def test_venue_name_matching_template_native_id(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = generate("btc_jpy", "ETH/USDT", "ETHUSDT", Path(tmp))
            self.assertIn('const VENUE: &str = "btc_jpy";', path.read_text())

    def test_rejects_paths_reserved_names_and_invalid_symbols(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for args in [
                ("../outside", "ETH/USDT", "ETHUSDT"),
                ("binance", "ETH/USDT", "ETHUSDT"),
                ("venue_template", "BTC/JPY", "btc_jpy"),
                ("demo", "ETHUSDT", "ETHUSDT"),
                ("demo", "BTC/USDT:USDT", "BTCUSDT"),
                ("demo", "BTC/USDT", 'BTC"USDT'),
            ]:
                with self.subTest(args=args), self.assertRaises(ValueError):
                    generate(*args, root)
            self.assertEqual(list(root.iterdir()), [])


if __name__ == "__main__":
    unittest.main()
