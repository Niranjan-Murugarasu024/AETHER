from __future__ import annotations

import csv
import json
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
PARQUET = ROOT / "data" / "raw" / "tlc" / "yellow_tripdata_2024-01.parquet"
ZONES = ROOT / "data" / "reference" / "taxi_zone_lookup.csv"
MANIFEST = ROOT / "data" / "manifests" / "tlc_2024_01_validation.json"

REQUIRED_COLUMNS = {
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "fare_amount",
}


def main() -> None:
    if not PARQUET.exists():
        raise FileNotFoundError(f"Missing input: {PARQUET}. Run scripts/download_tlc.py first.")

    parquet_file = pq.ParquetFile(PARQUET)
    metadata = parquet_file.metadata
    columns = parquet_file.schema_arrow.names
    missing = sorted(REQUIRED_COLUMNS - set(columns))
    if missing:
        raise AssertionError(f"Required columns missing: {missing}")

    row_count = metadata.num_rows
    if row_count < 1_000_000:
        raise AssertionError(f"Expected at least 1,000,000 rows; found {row_count:,}")

    zone_count = 0
    if ZONES.exists():
        with ZONES.open("r", encoding="utf-8-sig", newline="") as handle:
            zone_count = max(sum(1 for _ in csv.DictReader(handle)), 0)

    result = {
        "project": "AETHER",
        "dataset": "NYC TLC Yellow Taxi Trip Records",
        "validated_at_utc": datetime.now(timezone.utc).isoformat(),
        "parquet_file": PARQUET.name,
        "row_count": row_count,
        "row_groups": metadata.num_row_groups,
        "columns": columns,
        "required_columns_present": True,
        "zone_lookup_rows": zone_count,
        "file_size_bytes": PARQUET.stat().st_size,
        "validation_status": "PASS",
    }
    MANIFEST.parent.mkdir(parents=True, exist_ok=True)
    MANIFEST.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))
    print("\nPASS: source Parquet contains at least 1 million rows and required columns.")


if __name__ == "__main__":
    main()
