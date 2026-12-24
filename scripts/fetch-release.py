"""Download the files of a release from TestPyPI, only if they equal its GitHub release."""
import argparse
import hashlib
import json
import os
from pathlib import Path
from urllib.request import Request, urlopen

REPOSITORY = "yasstake/rbot"


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def read(url, headers=None):
    with urlopen(Request(url, headers=headers or {}), timeout=60) as response:
        return response.read()


def testpypi_files(version):
    files = json.loads(read(f"https://test.pypi.org/pypi/rbot/{version}/json"))["urls"]
    require(not any(f["yanked"] for f in files), "The TestPyPI release is yanked")
    return {f["filename"]: (f["digests"]["sha256"], f["url"]) for f in files}


def github_files(version):
    token = os.environ.get("GITHUB_TOKEN")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    release = json.loads(read(f"https://api.github.com/repos/{REPOSITORY}/releases/tags/v{version}", headers))
    return {a["name"]: (a["digest"] or "").removeprefix("sha256:") for a in release["assets"]}


def check(tested, released):
    require(tested, "TestPyPI has no files for this version")
    require(set(tested) == set(released), "TestPyPI and the GitHub release have different files: "
            f"{sorted(set(tested) ^ set(released))}")
    different = sorted(name for name, (digest, _) in tested.items() if digest != released[name])
    require(not different, f"Files differ between TestPyPI and the GitHub release: {different}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("version")
    parser.add_argument("dist", type=Path)
    args = parser.parse_args()
    tested = testpypi_files(args.version)
    check(tested, github_files(args.version))
    args.dist.mkdir(parents=True)
    for name, (digest, url) in tested.items():
        require(Path(name).name == name, "Invalid file name")
        content = read(url)
        require(hashlib.sha256(content).hexdigest() == digest, f"Wrong hash of the downloaded {name}")
        (args.dist / name).write_bytes(content)
    print(f"Fetched {len(tested)} files of rbot {args.version}, equal on TestPyPI and GitHub")


if __name__ == "__main__":
    main()
