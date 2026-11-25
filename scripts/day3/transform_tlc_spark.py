import hashlib
import json
import os
import re
import shutil
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

import boto3
from botocore.config import Config
from dotenv import load_dotenv
from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import IntegerType
from pyspark.sql.pandas.types import to_arrow_schema


ROOT = Path(__file__).resolve().parents[2]
BRONZE_MANIFEST_PATH = ROOT / "data" / "manifests" / "bronze_ingestion_manifest.json"
MANIFEST_OUTPUT_DIR = ROOT / "data" / "manifests"
LOCAL_OUTPUT_ROOT = ROOT / "data" / "processed"

BUCKET = "aether-bronze"
TLC_KEY = (
    "nyc_tlc/yellow_tripdata/"
    "year=2024/month=01/yellow_tripdata_2024-01.parquet"
)
ZONE_KEY = "reference/taxi_zone_lookup.csv"
SOURCE_MONTH = "2024-01"

REQUIRED_COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "fare_amount",
]

OPTIONAL_NULL_WARNING_COLUMNS = [
    "passenger_count",
    "RatecodeID",
    "store_and_fwd_flag",
    "congestion_surcharge",
    "Airport_fee",
]

EXPECTED_ZONE_COLUMNS = [
    "LocationID",
    "Borough",
    "Zone",
    "service_zone",
]


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def walk_dicts(value):
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from walk_dicts(child)
    elif isinstance(value, list):
        for child in value:
            yield from walk_dicts(child)


def object_record(manifest: dict, object_key: str) -> dict:
    key_fields = {"key", "object_key", "s3_key", "path"}
    for item in walk_dicts(manifest):
        for field, value in item.items():
            if field.lower() in key_fields and value == object_key:
                return item
    raise RuntimeError(
        f"Object key {object_key!r} was not found in the Bronze manifest."
    )


def extract_sha256(record: dict, object_key: str) -> str:
    for item in walk_dicts(record):
        for field, value in item.items():
            normalized = field.lower().replace("-", "_")
            if (
                isinstance(value, str)
                and re.fullmatch(r"[a-fA-F0-9]{64}", value)
                and ("sha256" in normalized or "sha_256" in normalized)
            ):
                return value.lower()

    raise RuntimeError(
        f"No SHA-256 checksum was found for {object_key!r} "
        "in the Bronze manifest."
    )


def extract_expected_size(record: dict):
    size_fields = {
        "size",
        "size_bytes",
        "file_size",
        "file_size_bytes",
        "content_length",
        "bytes",
    }

    for item in walk_dicts(record):
        for field, value in item.items():
            if field.lower() in size_fields and isinstance(value, int):
                return value
    return None


def load_bronze_metadata():
    if not BRONZE_MANIFEST_PATH.exists():
        raise FileNotFoundError(BRONZE_MANIFEST_PATH)

    manifest = json.loads(
        BRONZE_MANIFEST_PATH.read_text(encoding="utf-8")
    )

    if manifest.get("ingestion_status") != "PASS":
        raise RuntimeError("Bronze ingestion manifest is not PASS.")

    tlc_record = object_record(manifest, TLC_KEY)
    zone_record = object_record(manifest, ZONE_KEY)

    return {
        "tlc_sha256": extract_sha256(tlc_record, TLC_KEY),
        "zone_sha256": extract_sha256(zone_record, ZONE_KEY),
        "tlc_size": extract_expected_size(tlc_record),
        "zone_size": extract_expected_size(zone_record),
    }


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


def download_and_verify(s3, key, destination, expected_sha256, expected_size):
    print(f"[INFO] Downloading s3://{BUCKET}/{key}")
    s3.download_file(BUCKET, key, str(destination))

    actual_size = destination.stat().st_size
    actual_sha256 = sha256_file(destination)

    if expected_size is not None and actual_size != expected_size:
        raise RuntimeError(
            f"Size mismatch for {key}: expected={expected_size}, "
            f"actual={actual_size}"
        )

    if actual_sha256 != expected_sha256:
        raise RuntimeError(
            f"SHA-256 mismatch for {key}: expected={expected_sha256}, "
            f"actual={actual_sha256}"
        )

    print(
        f"[PASS] Verified {destination.name}: "
        f"{actual_size:,} bytes, SHA-256 matched"
    )

    return {
        "bucket": BUCKET,
        "object_key": key,
        "size_bytes": actual_size,
        "sha256": actual_sha256,
        "verified": True,
    }


def require_columns(df, required, dataset_name):
    missing = sorted(set(required) - set(df.columns))
    if missing:
        raise RuntimeError(
            f"{dataset_name} is missing required columns: {missing}"
        )


def write_partitioned_parquet_with_arrow(
    df,
    output_path: Path,
    partition_column: str = "source_month",
    batch_size: int = 5000,
):
    """Write partitioned Parquet through distributed PyArrow workers."""

    if partition_column not in df.columns:
        raise RuntimeError(
            f"Partition column {partition_column!r} is missing."
        )

    partition_values = [
        row[0]
        for row in (
            df.select(partition_column)
            .distinct()
            .limit(2)
            .collect()
        )
    ]

    if len(partition_values) != 1 or partition_values[0] is None:
        raise RuntimeError(
            f"Expected exactly one non-null {partition_column} value; "
            f"found {partition_values!r}."
        )

    partition_value = str(partition_values[0])

    if not re.fullmatch(r"[A-Za-z0-9._-]+", partition_value):
        raise RuntimeError(
            f"Unsafe partition value: {partition_value!r}"
        )

    file_columns = [
        column for column in df.columns
        if column != partition_column
    ]

    if not file_columns:
        raise RuntimeError("No data columns remain after partitioning.")

    arrow_schema = to_arrow_schema(df.select(*file_columns).schema)

    output_path.mkdir(parents=True, exist_ok=False)

    partition_dir = output_path / (
        f"{partition_column}={partition_value}"
    )
    partition_dir.mkdir(parents=True, exist_ok=False)

    count_dir = output_path / "_task_counts"
    count_dir.mkdir()

    partition_count = 64

    print(
        f"[INFO] Distributed Arrow writer: {output_path} "
        f"(partitions={partition_count}, batch_size={batch_size:,})"
    )

    def write_partition(rows):
        from pyspark import TaskContext

        context = TaskContext.get()
        partition_id = context.partitionId()

        parquet_file = (
            partition_dir / f"part-{partition_id:05d}.parquet"
        )
        temporary_file = (
            partition_dir / f"part-{partition_id:05d}.parquet.tmp"
        )

        count_file = count_dir / f"part-{partition_id:05d}.json"
        temporary_count_file = (
            count_dir / f"part-{partition_id:05d}.json.tmp"
        )

        for stale_file in (temporary_file, temporary_count_file):
            if stale_file.exists():
                stale_file.unlink()

        batch = []
        rows_written = 0
        writer = None

        def flush_batch(current_writer):
            if not batch:
                return current_writer

            table = pa.Table.from_pylist(
                batch,
                schema=arrow_schema,
            )

            if current_writer is None:
                current_writer = pq.ParquetWriter(
                    str(temporary_file),
                    arrow_schema,
                    compression="snappy",
                )

            current_writer.write_table(
                table,
                row_group_size=batch_size,
            )

            batch_count = len(batch)
            batch.clear()

            return current_writer, batch_count

        try:
            for row in rows:
                batch.append(row.asDict(recursive=True))

                if len(batch) >= batch_size:
                    writer, batch_count = flush_batch(writer)
                    rows_written += batch_count

            if batch:
                writer, batch_count = flush_batch(writer)
                rows_written += batch_count

            if writer is not None:
                writer.close()
                writer = None

                os.replace(
                    str(temporary_file),
                    str(parquet_file),
                )

            receipt = {
                "partition_id": partition_id,
                "rows_written": rows_written,
                "file": (
                    parquet_file.name if rows_written else None
                ),
            }

            temporary_count_file.write_text(
                json.dumps(receipt),
                encoding="utf-8",
            )

            os.replace(
                str(temporary_count_file),
                str(count_file),
            )

        except Exception:
            if writer is not None:
                try:
                    writer.close()
                except Exception:
                    pass
            raise

    export_df = (
        df.repartition(partition_count)
        .select(*file_columns)
    )

    export_df.rdd.foreachPartition(write_partition)

    receipts = sorted(count_dir.glob("part-*.json"))

    if len(receipts) != partition_count:
        raise RuntimeError(
            f"Expected {partition_count} task receipts; "
            f"found {len(receipts)}."
        )

    rows_written = sum(
        int(json.loads(receipt.read_text(encoding="utf-8"))[
            "rows_written"
        ])
        for receipt in receipts
    )

    shutil.rmtree(count_dir)

    print(
        f"[PASS] Distributed Arrow Parquet write complete: "
        f"{rows_written:,} rows across {partition_count} partitions."
    )

    return rows_written

def verify_partitioned_parquet_with_arrow(
    output_path: Path,
    expected_count: int,
    expected_schema: pa.Schema,
    label: str,
):
    """Verify a partitioned Parquet dataset using PyArrow only."""

    files = sorted(output_path.rglob("*.parquet"))

    if expected_count > 0 and not files:
        raise RuntimeError(
            f"{label}: expected {expected_count:,} rows, "
            "but no Parquet files were found."
        )

    total_rows = 0
    total_bytes = 0

    for file_path in files:
        if file_path.stat().st_size == 0:
            raise RuntimeError(
                f"{label}: empty Parquet file: {file_path}"
            )

        parquet_file = pq.ParquetFile(file_path)
        actual_schema = parquet_file.schema_arrow

        if not actual_schema.equals(
            expected_schema,
            check_metadata=False,
        ):
            raise RuntimeError(
                f"{label}: physical schema mismatch in {file_path.name}. "
                f"Expected {expected_schema.names}; "
                f"found {actual_schema.names}."
            )

        total_rows += parquet_file.metadata.num_rows
        total_bytes += file_path.stat().st_size

    if total_rows != expected_count:
        raise RuntimeError(
            f"{label} Parquet readback mismatch: "
            f"expected={expected_count:,}, actual={total_rows:,}"
        )

    print(
        f"[PASS] {label} PyArrow readback: "
        f"{total_rows:,} rows, {len(files)} files, "
        f"{total_bytes:,} bytes."
    )

    return {
        "rows": total_rows,
        "files": len(files),
        "bytes": total_bytes,
    }


def build_reason_array(expressions):
    return F.filter(
        F.array(*expressions),
        lambda item: item.isNotNull(),
    )


def main():
    metadata = load_bronze_metadata()

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%f")
    created_at = datetime.now(timezone.utc).isoformat()

    run_root = LOCAL_OUTPUT_ROOT / "day3_runs" / f"run_id={run_id}"
    silver_path = run_root / "silver" / "tlc_yellow_trips"
    quarantine_path = run_root / "quarantine" / "tlc_yellow_trips"

    print("\n========== AETHER DAY 3: TLC TRANSFORMATION ==========")
    print(f"[INFO] Run ID: {run_id}")
    print("[INFO] Bronze source is verified against the ingestion manifest.")

    s3 = create_s3_client()
    s3.head_bucket(Bucket=BUCKET)
    print(f"[PASS] Bronze bucket accessible: {BUCKET}")

    temp_parent = Path(
        os.getenv("AETHER_DAY3_TEMP_DIR", tempfile.gettempdir())
    )
    temp_parent.mkdir(parents=True, exist_ok=True)
    temp_root = Path(
        tempfile.mkdtemp(prefix="aether_day3_transform_", dir=str(temp_parent))
    )

    spark = None
    classified = None

    try:
        parquet_path = temp_root / "yellow_tripdata_2024-01.parquet"
        zone_path = temp_root / "taxi_zone_lookup.csv"

        tlc_verification = download_and_verify(
            s3,
            TLC_KEY,
            parquet_path,
            metadata["tlc_sha256"],
            metadata["tlc_size"],
        )
        zone_verification = download_and_verify(
            s3,
            ZONE_KEY,
            zone_path,
            metadata["zone_sha256"],
            metadata["zone_size"],
        )

        spark = (
            SparkSession.builder
            .appName("AETHER-Day3-TLC-Silver-Transformation")
            .master("local[2]")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")

        print("\n[INFO] Reading verified Bronze Parquet and zone reference.")

        trips = spark.read.parquet(str(parquet_path))
        zones_raw = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(str(zone_path))
        )

        require_columns(trips, REQUIRED_COLUMNS, "TLC source")
        require_columns(zones_raw, EXPECTED_ZONE_COLUMNS, "Taxi-zone reference")

        source_count = trips.count()
        if source_count == 0:
            raise RuntimeError("TLC source contains zero rows.")

        zones = (
            zones_raw
            .select(
                F.col("LocationID").cast(IntegerType()).alias("LocationID"),
                F.trim(F.col("Borough")).alias("Borough"),
                F.trim(F.col("Zone")).alias("Zone"),
                F.trim(F.col("service_zone")).alias("service_zone"),
            )
        )

        zone_count = zones.count()
        distinct_zone_count = zones.select("LocationID").distinct().count()
        null_zone_ids = zones.filter(F.col("LocationID").isNull()).count()

        if zone_count != distinct_zone_count or null_zone_ids:
            raise RuntimeError(
                "Taxi-zone reference has duplicate or null LocationID values."
            )

        print(f"[PASS] Input TLC rows: {source_count:,}")
        print(f"[PASS] Unique taxi-zone reference rows: {zone_count:,}")

        # Enrich with two left joins. Left joins preserve every source row.
        trips_with_zones = (
            trips.alias("t")
            .join(
                F.broadcast(zones.alias("pu")),
                F.col("t.PULocationID") == F.col("pu.LocationID"),
                "left",
            )
            .join(
                F.broadcast(zones.alias("do")),
                F.col("t.DOLocationID") == F.col("do.LocationID"),
                "left",
            )
            .select(
                "t.*",
                F.col("pu.Borough").alias("pickup_borough"),
                F.col("pu.Zone").alias("pickup_zone"),
                F.col("pu.service_zone").alias("pickup_service_zone"),
                F.col("do.Borough").alias("dropoff_borough"),
                F.col("do.Zone").alias("dropoff_zone"),
                F.col("do.service_zone").alias("dropoff_service_zone"),
            )
        )

        # Deterministic rejection rules.
        rejection_conditions = [
            (
                "missing_vendor_id",
                F.col("VendorID").isNull(),
            ),
            (
                "missing_pickup_timestamp",
                F.col("tpep_pickup_datetime").isNull(),
            ),
            (
                "missing_dropoff_timestamp",
                F.col("tpep_dropoff_datetime").isNull(),
            ),
            (
                "missing_trip_distance",
                F.col("trip_distance").isNull(),
            ),
            (
                "missing_pickup_location_id",
                F.col("PULocationID").isNull(),
            ),
            (
                "missing_dropoff_location_id",
                F.col("DOLocationID").isNull(),
            ),
            (
                "missing_fare_amount",
                F.col("fare_amount").isNull(),
            ),
            (
                "pickup_after_dropoff",
                F.col("tpep_pickup_datetime")
                > F.col("tpep_dropoff_datetime"),
            ),
            (
                "pickup_outside_source_month",
                F.date_format(
                    F.col("tpep_pickup_datetime"),
                    "yyyy-MM",
                ) != SOURCE_MONTH,
            ),
            (
                "negative_trip_distance",
                F.col("trip_distance") < 0,
            ),
            (
                "invalid_pickup_zone_id",
                F.col("PULocationID").isNotNull()
                & F.col("pickup_zone").isNull(),
            ),
            (
                "invalid_dropoff_zone_id",
                F.col("DOLocationID").isNotNull()
                & F.col("dropoff_zone").isNull(),
            ),
        ]

        warning_conditions = [
            (
                "null_passenger_count",
                F.col("passenger_count").isNull(),
            ),
            (
                "zero_passenger_count",
                F.col("passenger_count") == 0,
            ),
            (
                "unknown_ratecode_id_99",
                F.col("RatecodeID") == 99,
            ),
            (
                "null_ratecode_id",
                F.col("RatecodeID").isNull(),
            ),
            (
                "null_store_and_fwd_flag",
                F.col("store_and_fwd_flag").isNull(),
            ),
            (
                "null_congestion_surcharge",
                F.col("congestion_surcharge").isNull(),
            ),
            (
                "null_airport_fee",
                F.col("Airport_fee").isNull(),
            ),
            (
                "zero_distance",
                F.col("trip_distance") == 0,
            ),
            (
                "negative_fare",
                F.col("fare_amount") < 0,
            ),
            (
                "negative_total_amount",
                F.col("total_amount") < 0,
            ),
            (
                "zero_duration",
                F.col("tpep_pickup_datetime").isNotNull()
                & F.col("tpep_dropoff_datetime").isNotNull()
                & (
                    F.col("tpep_pickup_datetime")
                    == F.col("tpep_dropoff_datetime")
                ),
            ),
            (
                "duration_over_12_hours",
                F.unix_timestamp("tpep_dropoff_datetime")
                - F.unix_timestamp("tpep_pickup_datetime") > 43200,
            ),
            (
                "duration_over_24_hours",
                F.unix_timestamp("tpep_dropoff_datetime")
                - F.unix_timestamp("tpep_pickup_datetime") > 86400,
            ),
            (
                "distance_over_100_miles",
                F.col("trip_distance") > 100,
            ),
            (
                "distance_over_1000_miles",
                F.col("trip_distance") > 1000,
            ),
        ]

        rejection_array = build_reason_array([
            F.when(condition, F.lit(reason))
            for reason, condition in rejection_conditions
        ])

        warning_array = build_reason_array([
            F.when(condition, F.lit(reason))
            for reason, condition in warning_conditions
        ])

        classified = (
            trips_with_zones
            .withColumn("_rejection_reasons", rejection_array)
            .withColumn("_warning_reasons", warning_array)
            .withColumn("source_month", F.lit(SOURCE_MONTH))
            .withColumn("source_object_key", F.lit(TLC_KEY))
            .persist(StorageLevel.MEMORY_AND_DISK)
        )

        classified_count = classified.count()
        if classified_count != source_count:
            raise RuntimeError(
                "Zone enrichment changed the source row count: "
                f"source={source_count}, enriched={classified_count}"
            )

        accepted = (
            classified
            .filter(F.size(F.col("_rejection_reasons")) == 0)
            .withColumn(
                "quality_warning_reasons",
                F.concat_ws("|", F.col("_warning_reasons")),
            )
            .withColumn(
                "quality_warning_count",
                F.size(F.col("_warning_reasons")),
            )
            .drop("_rejection_reasons", "_warning_reasons")
        )

        rejected = (
            classified
            .filter(F.size(F.col("_rejection_reasons")) > 0)
            .withColumn(
                "rejection_reasons",
                F.concat_ws("|", F.col("_rejection_reasons")),
            )
            .withColumn(
                "quality_warning_reasons",
                F.concat_ws("|", F.col("_warning_reasons")),
            )
            .withColumn(
                "quality_warning_count",
                F.size(F.col("_warning_reasons")),
            )
            .withColumn(
                "rejection_reason_count",
                F.size(F.col("_rejection_reasons")),
            )
            .drop("_rejection_reasons", "_warning_reasons")
        )

        silver_count = accepted.count()
        quarantine_count = rejected.count()

        if source_count != silver_count + quarantine_count:
            raise RuntimeError(
                "Row reconciliation failed: "
                f"input={source_count}, silver={silver_count}, "
                f"quarantine={quarantine_count}"
            )

        # Diagnostic metrics are evaluated on the source classification.
        metric_expressions = []
        for reason, condition in rejection_conditions + warning_conditions:
            metric_expressions.append(
                F.sum(
                    F.when(condition, F.lit(1)).otherwise(F.lit(0))
                ).cast("long").alias(reason)
            )

        metrics_row = trips_with_zones.agg(*metric_expressions).first()
        quality_metrics = {
            name: int(metrics_row[name] or 0)
            for name, _ in rejection_conditions
        }
        warning_metrics = {
            name: int(metrics_row[name] or 0)
            for name, _ in warning_conditions
        }

        print("\n========== CLASSIFICATION RESULTS ==========")
        print(f"Input rows:       {source_count:,}")
        print(f"Silver rows:      {silver_count:,}")
        print(f"Quarantine rows:  {quarantine_count:,}")
        print(f"Reconciled rows:  {silver_count + quarantine_count:,}")

        print("\n========== REJECTION METRICS ==========")
        for name, value in quality_metrics.items():
            print(f"{name:38s} {value:>12,}")

        print("\n========== WARNING METRICS ==========")
        for name, value in warning_metrics.items():
            print(f"{name:38s} {value:>12,}")

        # Run-specific paths prevent accidental overwrites of prior runs.
        silver_path.parent.mkdir(parents=True, exist_ok=True)
        quarantine_path.parent.mkdir(parents=True, exist_ok=True)

        print("\n[INFO] Writing Silver Parquet with PyArrow.")
        silver_written = write_partitioned_parquet_with_arrow(
            accepted,
            silver_path,
        )

        if silver_written != silver_count:
            raise RuntimeError(
                f"Silver Arrow write mismatch: expected={silver_count}, "
                f"written={silver_written}"
            )

        print("\n[INFO] Writing quarantine Parquet with PyArrow.")
        quarantine_written = write_partitioned_parquet_with_arrow(
            rejected,
            quarantine_path,
        )

        if quarantine_written != quarantine_count:
            raise RuntimeError(
                f"Quarantine Arrow write mismatch: expected={quarantine_count}, "
                f"written={quarantine_written}"
            )

        # Verify the physical Parquet outputs with PyArrow.
        # This avoids Hadoop NativeIO Windows filesystem dependencies.
        silver_file_columns = [
            column for column in accepted.columns
            if column != "source_month"
        ]
        quarantine_file_columns = [
            column for column in rejected.columns
            if column != "source_month"
        ]

        silver_expected_schema = to_arrow_schema(
            accepted.select(*silver_file_columns).schema
        )
        quarantine_expected_schema = to_arrow_schema(
            rejected.select(*quarantine_file_columns).schema
        )

        silver_verification = verify_partitioned_parquet_with_arrow(
            silver_path,
            silver_count,
            silver_expected_schema,
            "Silver",
        )

        quarantine_verification = verify_partitioned_parquet_with_arrow(
            quarantine_path,
            quarantine_count,
            quarantine_expected_schema,
            "Quarantine",
        )

        silver_readback_count = silver_verification["rows"]
        quarantine_readback_count = quarantine_verification["rows"]

        # Silver and quarantine intentionally have different diagnostic
        # columns. Validate types for their shared physical columns.
        silver_types = {
            field.name: field.type
            for field in silver_expected_schema
        }
        quarantine_types = {
            field.name: field.type
            for field in quarantine_expected_schema
        }

        shared_columns = set(silver_types) & set(quarantine_types)

        for column in sorted(shared_columns):
            if silver_types[column] != quarantine_types[column]:
                raise RuntimeError(
                    f"Shared physical column type mismatch for {column}: "
                    f"Silver={silver_types[column]}, "
                    f"Quarantine={quarantine_types[column]}"
                )

        if not shared_columns:
            raise RuntimeError("No shared physical columns found.")

        if silver_readback_count + quarantine_readback_count != source_count:
            raise RuntimeError(
                "PyArrow readback row reconciliation failed: "
                f"silver={silver_readback_count:,}, "
                f"quarantine={quarantine_readback_count:,}, "
                f"source={source_count:,}"
            )

        print(
            f"[PASS] Shared physical schema types verified: "
            f"{len(shared_columns)} columns."
        )
        print("[PASS] Source-to-output PyArrow row reconciliation.")

        report = {
            "project": "AETHER",
            "stage": "DAY_3_LOCAL_SILVER_TRANSFORMATION",
            "status": "PASS",
            "run_id": run_id,
            "created_at_utc": created_at,
            "source_month": SOURCE_MONTH,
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
                "session_timezone": "UTC",
            },
            "quality_policy": {
                "quarantine_conditions": [
                    name for name, _ in rejection_conditions
                ],
                "warning_conditions": [
                    name for name, _ in warning_conditions
                ],
                "exact_deduplication_applied": False,
                "candidate_business_key_deduplication_applied": False,
                "optional_nulls_are_rejections": False,
            },
            "reference_data": {
                "zone_rows": zone_count,
                "distinct_location_ids": distinct_zone_count,
            },
            "row_counts": {
                "input": source_count,
                "silver": silver_count,
                "quarantine": quarantine_count,
                "reconciled": source_count == (
                    silver_count + quarantine_count
                ),
                "readback_silver": silver_readback_count,
                "readback_quarantine": quarantine_readback_count,
                "readback_reconciled": (
                    silver_readback_count + quarantine_readback_count
                    == source_count
                ),
                "silver_parquet_files": silver_verification["files"],
                "quarantine_parquet_files": quarantine_verification["files"],
            },
            "quality_metrics": quality_metrics,
            "warning_metrics": warning_metrics,
            "outputs": {
                "silver_local_path": str(silver_path.relative_to(ROOT)),
                "quarantine_local_path": str(quarantine_path.relative_to(ROOT)),
                "format": "parquet",
                "readback_verified": True,
                "published_to_silo": False,
            },
            "bronze_modified": False,
        }

        MANIFEST_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
        report_path = (
            MANIFEST_OUTPUT_DIR
            / f"day3_tlc_transform_{run_id}.json"
        )
        report_path.write_text(
            json.dumps(report, indent=2),
            encoding="utf-8",
        )

        print("\n========== DAY 3 TRANSFORMATION SUMMARY ==========")
        print(f"Silver rows:              {silver_readback_count:,}")
        print(f"Quarantine rows:          {quarantine_readback_count:,}")
        print(f"Input reconciliation:     PASS")
        print(f"Silver readback:          PASS")
        print(f"Quarantine readback:      PASS")
        print(f"Bronze modified:          NO")
        print(f"Published to Silo:        NO")
        print(f"Status:                   PASS")
        print(f"Silver output:            {silver_path}")
        print(f"Quarantine output:        {quarantine_path}")
        print(f"Execution manifest:       {report_path}")

    finally:
        if classified is not None:
            try:
                classified.unpersist(blocking=False)
            except Exception as cleanup_error:
                print(
                    "[WARN] Could not unpersist classified DataFrame: "
                    f"{cleanup_error}"
                )

        if spark is not None:
            try:
                spark.stop()
            except Exception as cleanup_error:
                print(
                    f"[WARN] Spark shutdown reported an error: "
                    f"{cleanup_error}"
                )

        shutil.rmtree(temp_root, ignore_errors=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"\n[FAIL] Day 3 transformation failed: {exc}")
        raise
