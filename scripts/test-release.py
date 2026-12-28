"""Install exactly one built wheel in clean environments, with and without the old ai extra."""
import argparse
import os
from pathlib import Path
import subprocess
import tempfile
import venv


def check(wheel, extra):
    with tempfile.TemporaryDirectory() as tmp:
        venv.create(tmp, with_pip=True)
        bindir = Path(tmp) / ("Scripts" if os.name == "nt" else "bin")
        python = str(bindir / "python")
        cli = str(bindir / ("rbot-ai.exe" if os.name == "nt" else "rbot-ai"))
        env = dict(os.environ, RBOT_PUBLIC_ONLY="1", RBOT_DB_ROOT=tmp)
        env.pop("RBOT_AI_EVALUATE", None)
        def run(*args):
            subprocess.run([python, "-I", *args], env=env, check=True)

        run("-m", "pip", "install", f"rbot{extra} @ {wheel.resolve().as_uri()}")
        run("-m", "pip", "check")
        run("-c", """
import importlib.metadata as metadata
import importlib.util
import rbot
import sys
assert rbot.__version__ == rbot.rbot.__version__ == metadata.version('rbot') == sys.argv[1]
assert (importlib.util.find_spec('mcp') is not None) == (sys.version_info >= (3, 10))
""", wheel.name.split("-")[1])
        subprocess.run([cli, "--help"], env=env, check=True)
        if not extra:
            for name in ("wheel", "recovery", "multi", "ai"):
                # These two place orders at a fake exchange, which RBOT_PUBLIC_ONLY refuses.
                if name in ("wheel", "recovery"):
                    env.pop("RBOT_PUBLIC_ONLY", None)
                else:
                    env["RBOT_PUBLIC_ONLY"] = "1"
                run(f"test/offline/test_{name}.py")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    wheel, = args.directory.glob("*.whl")
    check(wheel, "")
    check(wheel, "[ai]")
