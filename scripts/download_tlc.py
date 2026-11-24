from __future__ import annotations

import hashlib
import json
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data" / "raw" / "tlc"
REF_DIR = ROOT / "data" / "reference"
MANIFEST_DIR = ROOT / "data" / "manifests"

FILES = {
    "yellow_tripdata_2024-01.parquet":
        "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet",
    "taxi_zone_lookup.csv":
        "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv",
}


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def download(url: str, destination: Path) -> None:
    if destination.exists() and destination.stat().st_size > 0:
        print(f"Already exists; keeping {destination}")
        return
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_suffix(destination.suffix + ".part")
    request = urllib.request.Request(url, headers={"User-Agent": "AETHER-data-engineering-project/1.0"})
    print(f"Downloading {url}")
    with urllib.request.urlopen(request, timeout=90) as response, temporary.open("wb") as output:
        while True:
            chunk = response.read(1024 * 1024)
            if not chunk:
                break
            output.write(chunk)
    temporary.replace(destination)
    print(f"Saved {destination} ({destination.stat().st_size:,} bytes)")


def main() -> None:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    REF_DIR.mkdir(parents=True, exist_ok=True)
    MANIFEST_DIR.mkdir(parents=True, exist_ok=True)

    trip_path = RAW_DIR / "yellow_tripdata_2024-01.parquet"
    zones_path = REF_DIR / "taxi_zone_lookup.csv"

    download(FILES[trip_path.name], trip_path)
    download(FILES[zones_path.name], zones_path)

    manifest = {
        "project": "AETHER",
        "dataset": "NYC TLC Yellow Taxi Trip Records",
        "source_month": "2024-01",
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "files": [
            {
                "name": path.name,
                "relative_path": str(path.relative_to(ROOT)),
                "size_bytes": path.stat().st_size,
                "sha256": sha256(path),
                "source_url": FILES[path.name],
            }
            for path in (trip_path, zones_path)
        ],
    }
    output = MANIFEST_DIR / "tlc_2024_01_download_manifest.json"
    output.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"Manifest written: {output}")


if __name__ == "__main__":
    main()
