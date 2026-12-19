"""Install exactly one built wheel in clean core and MCP environments."""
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
assert (importlib.util.find_spec('mcp') is not None) == (sys.argv[2] == '[ai]')
""", wheel.name.split("-")[1], extra)
        subprocess.run([cli, "--help"], env=env, check=True)
        if extra:
            run("test/offline/test_ai.py")
        else:
            result = subprocess.run([cli, "serve"], env=env, stdin=subprocess.DEVNULL,
                                    capture_output=True, text=True, timeout=30)
            if result.returncode != 2 or "rbot[ai]" not in result.stderr:
                raise SystemExit("Expected an installation hint for the missing MCP extra")
            run("test/offline/test_wheel.py")
            run("test/offline/test_recovery.py")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    wheel, = args.directory.glob("*.whl")
    check(wheel, "")
    check(wheel, "[ai]")
