"""Check release metadata, archive contents and platform coverage before upload."""
import argparse
from email.parser import BytesParser
from pathlib import Path, PurePosixPath
import re
import tarfile
import tomllib
import zipfile

from packaging.utils import parse_wheel_filename
from packaging.version import Version


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def release_version(tag):
    cargo = tomllib.loads(Path("Cargo.toml").read_text())["package"]["version"]
    require(re.fullmatch(r"\d+\.\d+\.\d+(?:-(alpha|beta|rc)\.\d+)?", cargo),
            "Expected X.Y.Z or X.Y.Z-{alpha,beta,rc}.N in Cargo.toml")
    version = str(Version(cargo))
    require(not tag or tag == f"v{version}", f"Expected release tag v{version}")
    return version


def members(path):
    if path.suffix == ".whl":
        with zipfile.ZipFile(path) as wheel:
            for item in wheel.infolist():
                if not item.is_dir():
                    yield item.filename, wheel.read(item)
    else:
        with tarfile.open(path, "r:gz") as source:
            for item in source:
                if not item.isdir():
                    require(item.isfile(), "Unexpected link in source distribution")
                    yield item.name, source.extractfile(item).read()


def check_archive(path, version, scan_dir):
    require(path.stat().st_size < 100 * 1024**2, f"Check upload size of {path.name}")
    wheel = path.suffix == ".whl"
    prefix = "" if wheel else f"rbot-{version}/"
    metadata = "rbot-"+version+".dist-info/METADATA" if wheel else "PKG-INFO"
    found = set()
    native = 0
    for name, content in members(path):
        require(name.startswith(prefix), "Wrong source archive root")
        name = name[len(prefix):]
        parts = PurePosixPath(name).parts
        require(parts and not name.startswith("/") and ".." not in parts and "\\" not in name
                and ":" not in name and name not in found, "Invalid archive path")
        found.add(name)
        if wheel:
            allowed = re.fullmatch(
                r"rbot/(?:__init__|runs|study|ai/\w+)\.py|rbot/rbot(?:\.[\w-]+)*\.(?:so|pyd)"
                r"|rbot\.libs/[^/]+|rbot-" + re.escape(version) +
                r"\.dist-info/(?:METADATA|RECORD|WHEEL|entry_points.txt|licenses/LICENSE.txt|sboms/[^/]+\.json)",
                name)
            native += int(name.startswith("rbot/rbot.") and name.endswith((".so", ".pyd")))
        else:
            allowed = name in {"Cargo.toml", "Cargo.lock", "pyproject.toml", "README.md",
                               "doc/pypi.md", "LICENSE.txt", "PKG-INFO"} or re.fullmatch(
                r"src/.+\.rs|python/rbot/(?:__init__|runs|study|ai/\w+)\.py"
                r"|(?:modules/rbot_\w+|exchanges/\w+)/(?:Cargo.toml|.+\.(?:rs|py)|tests/orders.json|src/common/exchange.json)",
                name)
        require(allowed, f"Unexpected file in {path.name}: {name}")
        home = re.search(rb"(?i)(?:/(?:users|home)/|[a-z]:[\\/]+users[\\/]+)[\w.-]+([\\/][\w.\\/-]*)", content)
        # Show what follows the user name, never the name itself.
        require(not home, f"Local home path in {path.name}: {name}: "
                          f"<home>{home[1][:160].decode() if home else ''}")
        if name == metadata:
            fields = BytesParser().parsebytes(content)
            require(fields["Name"] == "rbot" and fields["Version"] == version, "Metadata mismatch")
            require("ai" in fields.get_all("Provides-Extra", []), "Missing ai extra")
        if scan_dir and not name.endswith((".so", ".pyd")) and not name.startswith("rbot.libs/"):
            target = scan_dir / path.name / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)
    package = "rbot" if wheel else "python/rbot"
    expected = {metadata, package + "/__init__.py", package + "/ai/__init__.py",
                package + "/ai/worker.py", package + "/ai/venues.py"}
    if wheel:
        require(native == 1, "Missing or duplicate native module")
        expected.add(f"rbot-{version}.dist-info/entry_points.txt")
    else:
        expected.update({"Cargo.lock", "src/lib.rs", "pyproject.toml", "doc/pypi.md",
                         "modules/rbot_lib/src/common/exchange.json"})
    require(expected <= found, f"Missing package files: {expected - found}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--tag")
    parser.add_argument("--dist", type=Path)
    parser.add_argument("--scan-dir", type=Path)
    parser.add_argument("--all-platforms", action="store_true")
    args = parser.parse_args()
    version = release_version(args.tag)
    if not args.dist:
        print(version)
        return
    platforms = set()
    files = list(args.dist.iterdir())
    require(args.dist.joinpath(f"rbot-{version}.tar.gz").is_file(), "Missing sdist")
    for file in files:
        if file.suffix == ".whl":
            name, ver, _, tags = parse_wheel_filename(file.name)
            require(name == "rbot" and str(ver) == version, "Wheel name mismatch")
            for tag in tags:
                require(tag.interpreter == "cp39" and tag.abi == "abi3", "Unexpected wheel ABI")
                platforms.add(tag.platform)
        else:
            require(file.name == f"rbot-{version}.tar.gz", "Unexpected release file")
        check_archive(file, version, args.scan_dir)
    require(platforms, "Missing wheel")
    if args.all_platforms:
        require(len(files) == 4, "Expected three wheels and one sdist")
        for pattern in ("manylinux.*_x86_64", "macosx_.*_arm64", "win_amd64"):
            require(any(re.fullmatch(pattern, p) for p in platforms), f"Missing {pattern}")
    print(f"Verified rbot {version}: {len(files)} distributions")


if __name__ == "__main__":
    main()
