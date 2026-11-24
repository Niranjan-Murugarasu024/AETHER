
import json
import hashlib
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq
import pyarrow.compute as pc


ROOT = Path(__file__).resolve().parents[1]

PARQUET_FILE = (
    ROOT / "data" / "raw" / "tlc"
    / "yellow_tripdata_2024-01.parquet"
)

ZONE_FILE = ROOT / "data" / "reference" / "taxi_zone_lookup.csv"

OUTPUT_FILE = (
    ROOT / "data" / "manifests"
    / "tlc_2024_01_profile.json"
)

IMPORTANT_COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "fare_amount",
    "total_amount",
    "payment_type",
]


def main():
    if not PARQUET_FILE.exists():
        raise FileNotFoundError(PARQUET_FILE)

    parquet = pq.ParquetFile(PARQUET_FILE)

    table = parquet.read()

    total_rows = table.num_rows
    null_percentages = {
    column: round((table[column].null_count / total_rows) * 100, 4)
    for column in table.column_names
    }

    null_counts = {}

    for column in table.column_names:
        null_counts[column] = table[column].null_count

    pickup = table["tpep_pickup_datetime"]
    dropoff = table["tpep_dropoff_datetime"]
    distance = table["trip_distance"]
    fare = table["fare_amount"]
    total = table["total_amount"]
    pickup_zone = table["PULocationID"]
    dropoff_zone = table["DOLocationID"]

    negative_duration = pc.sum(
        pc.cast(
            pc.greater_equal(pickup, dropoff),
            "int64"
        )
    ).as_py()

    zero_distance = pc.sum(
        pc.cast(pc.equal(distance, 0), "int64")
    ).as_py()

    negative_distance = pc.sum(
        pc.cast(pc.less(distance, 0), "int64")
    ).as_py()

    negative_fare = pc.sum(
        pc.cast(pc.less(fare, 0), "int64")
    ).as_py()

    negative_total = pc.sum(
        pc.cast(pc.less(total, 0), "int64")
    ).as_py()

    valid_zone_ids = set()

    import csv

    with open(ZONE_FILE, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            valid_zone_ids.add(int(row["LocationID"]))

        # Convert reference zone IDs to a PyArrow array.
    valid_zone_array = __import__("pyarrow").array(
        sorted(valid_zone_ids),
        type=pickup_zone.type
    )

    invalid_pickup_zones = pc.sum(
        pc.cast(
            pc.invert(
                pc.is_in(pickup_zone, value_set=valid_zone_array)
            ),
            "int64"
        )
    ).as_py()

    invalid_dropoff_zones = pc.sum(
        pc.cast(
            pc.invert(
                pc.is_in(dropoff_zone, value_set=valid_zone_array)
            ),
            "int64"
        )
    ).as_py()

    result = {
        "project": "AETHER",
        "dataset": "NYC TLC Yellow Taxi Trip Records",
        "source_month": "2024-01",
        "profiled_at_utc": datetime.now(timezone.utc).isoformat(),
        "source_file": PARQUET_FILE.name,
        "total_rows": total_rows,
        "total_columns": len(pq.ParquetFile(PARQUET_FILE).schema.names),
        "row_groups": parquet.num_row_groups,
        "null_counts": null_counts,
        "quality_metrics": {
            "pickup_timestamp_not_before_dropoff": negative_duration,
            "zero_distance": zero_distance,
            "negative_distance": negative_distance,
            "negative_fare": negative_fare,
            "negative_total_amount": negative_total,
            "invalid_pickup_zone_ids": invalid_pickup_zones,
            "invalid_dropoff_zone_ids": invalid_dropoff_zones,
        },
        "zone_reference_count": len(valid_zone_ids),
        "profiling_status": "COMPLETED",
        "null_percentages": null_percentages,
    }

    OUTPUT_FILE.write_text(
        json.dumps(result, indent=2),
        encoding="utf-8"
    )

    print(json.dumps(result, indent=2))
    print(f"\nProfile saved: {OUTPUT_FILE}")


if __name__ == "__main__":
    main()
