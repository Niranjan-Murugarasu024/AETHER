import hashlib
import json
import os
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.config import Config
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


ROOT = Path(__file__).resolve().parents[2]
MANIFEST_PATH = ROOT / "data" / "manifests" / "bronze_ingestion_manifest.json"
OUTPUT_DIR = ROOT / "data" / "manifests"

BUCKET = "aether-bronze"

TLC_KEY = (
    "nyc_tlc/yellow_tripdata/"
    "year=2024/month=01/yellow_tripdata_2024-01.parquet"
)
ZONE_KEY = "reference/taxi_zone_lookup.csv"

EXPECTED_TLC_SHA256 = (
    "c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510"
)
EXPECTED_ZONE_SHA256 = (
    "1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed"
)

REQUIRED_COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "fare_amount",
]


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()

    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def create_s3_client():
    load_dotenv(ROOT / ".env")

    access_key = os.getenv("MINIO_ROOT_USER")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD")
    endpoint = os.getenv("S3_ENDPOINT_URL", "http://localhost:9000")

    if not access_key or not secret_key:
        raise RuntimeError(
            "MINIO_ROOT_USER or MINIO_ROOT_PASSWORD is missing "
            "from E:\\AETHER\\.env"
        )

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )


def download_and_verify(s3, key, destination, expected_sha256):
    print(f"[INFO] Downloading s3://{BUCKET}/{key}")

    s3.download_file(BUCKET, key, str(destination))

    actual_sha256 = sha256_file(destination)

    if actual_sha256 != expected_sha256:
        raise RuntimeError(
            f"SHA-256 mismatch for {key}: "
            f"expected={expected_sha256}, actual={actual_sha256}"
        )

    print(
        f"[PASS] Downloaded and SHA-256 verified: "
        f"{destination.name} ({destination.stat().st_size:,} bytes)"
    )

    return {
        "bucket": BUCKET,
        "object_key": key,
        "local_size_bytes": destination.stat().st_size,
        "expected_sha256": expected_sha256,
        "actual_sha256": actual_sha256,
        "verified": True,
    }


def count_condition(df, condition):
    value = (
        df.select(
            F.sum(F.when(condition, F.lit(1)).otherwise(F.lit(0))).alias("n")
        )
        .first()["n"]
    )
    return int(value or 0)


def main():
    if not MANIFEST_PATH.exists():
        raise FileNotFoundError(MANIFEST_PATH)

    bronze_manifest = json.loads(
        MANIFEST_PATH.read_text(encoding="utf-8")
    )

    if bronze_manifest.get("ingestion_status") != "PASS":
        raise RuntimeError("Bronze ingestion manifest is not PASS.")

    print("\n========== AETHER DAY 3: SPARK SOURCE ANALYSIS ==========")

    s3 = create_s3_client()
    s3.head_bucket(Bucket=BUCKET)
    print(f"[PASS] Silo bucket is accessible: {BUCKET}")

    temp_root = Path(tempfile.mkdtemp(prefix="aether_day3_"))

    try:
        parquet_path = temp_root / "yellow_tripdata_2024-01.parquet"
        zone_path = temp_root / "taxi_zone_lookup.csv"

        tlc_verification = download_and_verify(
            s3,
            TLC_KEY,
            parquet_path,
            EXPECTED_TLC_SHA256,
        )

        zone_verification = download_and_verify(
            s3,
            ZONE_KEY,
            zone_path,
            EXPECTED_ZONE_SHA256,
        )

        spark = (
            SparkSession.builder
            .appName("AETHER-Day3-TLC-ReadOnly-Analysis")
            .master("local[2]")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )

        spark.sparkContext.setLogLevel("WARN")

        try:
            print("\n[INFO] Reading verified Bronze Parquet with Spark.")

            trips = spark.read.parquet(str(parquet_path))
            zones = (
                spark.read
                .option("header", True)
                .option("inferSchema", True)
                .csv(str(zone_path))
                .select(
                    F.col("LocationID").cast("int").alias("LocationID"),
                    F.col("Borough").alias("Borough"),
                    F.col("Zone").alias("Zone"),
                    F.col("service_zone").alias("service_zone"),
                )
            )

            source_columns = trips.columns
            missing_columns = sorted(
                set(REQUIRED_COLUMNS) - set(source_columns)
            )

            if missing_columns:
                raise RuntimeError(
                    f"Required TLC columns are missing: {missing_columns}"
                )

            total_rows = trips.count()
            total_columns = len(source_columns)
            zone_count = zones.count()
            distinct_zone_ids = zones.select("LocationID").distinct().count()

            if total_rows == 0:
                raise RuntimeError("Spark read returned zero TLC rows.")

            if zone_count != distinct_zone_ids:
                raise RuntimeError(
                    "Taxi zone reference contains duplicate LocationID values."
                )

            print(f"[PASS] Spark read {total_rows:,} TLC rows.")
            print(f"[INFO] Source columns: {total_columns}")
            print(f"[INFO] Taxi zone reference rows: {zone_count}")

            null_counts = {
                column: count_condition(
                    trips,
                    F.col(column).isNull(),
                )
                for column in source_columns
            }

            missing_required = F.lit(False)

            for column in REQUIRED_COLUMNS:
                missing_required = (
                    missing_required | F.col(column).isNull()
                )

            invalid_timestamp_order = (
                F.col("tpep_pickup_datetime")
                >= F.col("tpep_dropoff_datetime")
            )

            negative_distance = F.col("trip_distance") < 0
            zero_distance = F.col("trip_distance") == 0
            negative_fare = F.col("fare_amount") < 0
            negative_total = F.col("total_amount") < 0

            valid_zone_ids = zones.select("LocationID").distinct()

            invalid_pickup_zone = (
                F.col("PULocationID").isNull()
                | ~F.col("PULocationID").isin(
                    *[
                        row["LocationID"]
                        for row in valid_zone_ids.collect()
                    ]
                )
            )

            invalid_dropoff_zone = (
                F.col("DOLocationID").isNull()
                | ~F.col("DOLocationID").isin(
                    *[
                        row["LocationID"]
                        for row in valid_zone_ids.collect()
                    ]
                )
            )

            print("\n========== DATA QUALITY COUNTS ==========")

            quality_metrics = {
                "missing_required_fields": count_condition(
                    trips, missing_required
                ),
                "pickup_timestamp_not_before_dropoff": count_condition(
                    trips, invalid_timestamp_order
                ),
                "invalid_pickup_zone_ids": count_condition(
                    trips, invalid_pickup_zone
                ),
                "invalid_dropoff_zone_ids": count_condition(
                    trips, invalid_dropoff_zone
                ),
                "zero_distance": count_condition(
                    trips, zero_distance
                ),
                "negative_distance": count_condition(
                    trips, negative_distance
                ),
                "negative_fare": count_condition(
                    trips, negative_fare
                ),
                "negative_total_amount": count_condition(
                    trips, negative_total
                ),
            }

            for name, value in quality_metrics.items():
                print(f"{name:45s} {value:>12,}")

            print("\n========== NULL COUNTS ==========")

            for name, value in null_counts.items():
                print(f"{name:35s} {value:>12,}")

            print("\n========== DUPLICATE ANALYSIS ==========")

            # Exact duplicates: identical values across every source column.
            distinct_full_rows = trips.dropDuplicates().count()
            exact_duplicate_rows = total_rows - distinct_full_rows

            print(f"Total rows:                 {total_rows:,}")
            print(f"Distinct full rows:         {distinct_full_rows:,}")
            print(f"Exact duplicate row copies: {exact_duplicate_rows:,}")

            # Candidate business-key collision analysis.
            # This is diagnostic only; no records are removed.
            candidate_key = [
                "VendorID",
                "tpep_pickup_datetime",
                "tpep_dropoff_datetime",
                "PULocationID",
                "DOLocationID",
            ]

            candidate_groups = (
                trips.groupBy(*candidate_key)
                .count()
                .filter(F.col("count") > 1)
            )

            candidate_collision_groups = candidate_groups.count()

            candidate_extra_rows = (
                candidate_groups
                .select(F.sum(F.col("count") - 1).alias("n"))
                .first()["n"]
            )

            candidate_extra_rows = int(candidate_extra_rows or 0)

            print(
                "Candidate key collision groups: "
                f"{candidate_collision_groups:,}"
            )
            print(
                "Rows beyond one per candidate key: "
                f"{candidate_extra_rows:,}"
            )

            # Warning counts are intentionally allowed to overlap.
            # They are diagnostic flags, not mutually exclusive buckets.
            warning_metrics = {
                "zero_distance": quality_metrics["zero_distance"],
                "negative_fare": quality_metrics["negative_fare"],
                "negative_total_amount": quality_metrics["negative_total_amount"],
            }

            report = {
                "project": "AETHER",
                "stage": "DAY_3_SOURCE_ANALYSIS",
                "analysis_status": "PASS",
                "read_only": True,
                "source_month": "2024-01",
                "created_at_utc": datetime.now(timezone.utc).isoformat(),
                "source": {
                    "bucket": BUCKET,
                    "parquet_key": TLC_KEY,
                    "reference_key": ZONE_KEY,
                    "parquet_verification": tlc_verification,
                    "reference_verification": zone_verification,
                },
                "spark": {
                    "version": spark.version,
                    "master": "local[2]",
                    "shuffle_partitions": 8,
                },
                "dataset": {
                    "total_rows": total_rows,
                    "total_columns": total_columns,
                    "column_names": source_columns,
                    "null_counts": null_counts,
                },
                "reference_data": {
                    "zone_rows": zone_count,
                    "distinct_location_ids": distinct_zone_ids,
                },
                "quality_metrics": quality_metrics,
                "warning_metrics": warning_metrics,
                "duplicate_analysis": {
                    "distinct_full_rows": distinct_full_rows,
                    "exact_duplicate_rows": exact_duplicate_rows,
                    "candidate_business_key": candidate_key,
                    "candidate_collision_groups": candidate_collision_groups,
                    "candidate_extra_rows": candidate_extra_rows,
                    "deduplication_applied": False,
                },
                "outputs_written": False,
            }

            OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

            report_name = (
                "day3_tlc_spark_analysis_"
                + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
                + ".json"
            )

            report_path = OUTPUT_DIR / report_name

            report_path.write_text(
                json.dumps(report, indent=2),
                encoding="utf-8",
            )

            print("\n========== ANALYSIS SUMMARY ==========")
            print(f"Input rows:             {total_rows:,}")
            print(f"Exact duplicate copies: {exact_duplicate_rows:,}")
            print(f"Candidate key collisions: {candidate_collision_groups:,}")
            print("Silver output written:  NO")
            print("Quarantine written:     NO")
            print("Bronze modified:        NO")
            print("Analysis status:        PASS")
            print(f"Report: {report_path}")

        finally:
            spark.stop()

    finally:
        # Temporary downloaded source copies are removed.
        import shutil
        shutil.rmtree(temp_root, ignore_errors=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"\n[FAIL] Day 3 Spark analysis failed: {exc}")
        raise
