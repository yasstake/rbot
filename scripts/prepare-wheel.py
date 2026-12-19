"""Remove build paths and optional author contacts from maturin's CycloneDX file."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile


def prepare(wheel):
    with tempfile.TemporaryDirectory(dir=wheel.parent) as tmp:
        subprocess.run([sys.executable, "-m", "wheel", "unpack", "-d", tmp, wheel], check=True)
        root, = Path(tmp).iterdir()
        sbom, = root.glob("*.dist-info/sboms/*.cyclonedx.json")
        data = json.loads(sbom.read_text(encoding="utf-8"))
        project = data["metadata"]["component"]
        prefix = project["bom-ref"].split("#")[0]
        if not prefix.startswith("path+file://") or project["name"] != "rbot":
            raise ValueError("Unexpected SBOM project reference")

        def redact(obj):
            if isinstance(obj, list):
                return [redact(value) for value in obj]
            if isinstance(obj, dict):
                return {key: redact(value) for key, value in obj.items()
                        if not (key == "author" and isinstance(value, str) and "@" in value)}
            if isinstance(obj, str) and obj.startswith(prefix):
                return "path+file:///rbot" + obj[len(prefix):]
            return obj

        sbom.write_text(json.dumps(redact(data), indent=2), encoding="utf-8")
        # wheel pack regenerates RECORD hashes before testing or publishing.
        subprocess.run([sys.executable, "-m", "wheel", "pack", "-d", tmp, root], check=True)
        (Path(tmp) / wheel.name).replace(wheel)


if __name__ == "__main__":
    artifact, = Path(sys.argv[1]).glob("*.whl")
    prepare(artifact)
