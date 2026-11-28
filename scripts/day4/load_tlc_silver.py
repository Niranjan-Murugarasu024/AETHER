from __future__ import annotations

import argparse
import json
import os
import re
import sys
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import psycopg
import pyarrow.dataset as ds
from dotenv import load_dotenv
from psycopg import sql


ROOT = Path(__file__).resolve().parents[2]
DEFAULT_MANIFEST = (
    ROOT
    / "data"
    / "manifests"
    / "day3_tlc_transform_20261125T061525_084571.json"
)

COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "RatecodeID",
    "store_and_fwd_flag",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "Airport_fee",
    "pickup_borough",
    "pickup_zone",
    "pickup_service_zone",
    "dropoff_borough",
    "dropoff_zone",
    "dropoff_service_zone",
    "source_object_key",
    "quality_warning_reasons",
    "quality_warning_count",
    "source_month",
]

REQUIRED_COLUMNS = {
    "source_object_key",
    "quality_warning_reasons",
    "quality_warning_count",
    "source_month",
}

NUMERIC_COLUMNS = {
    "trip_distance",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "Airport_fee",
}

INTEGER_COLUMNS = {
    "VendorID",
    "passenger_count",
    "RatecodeID",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "quality_warning_count",
}

EXPECTED_RUN_ID = "20261125T061525_084571"
EXPECTED_ROWS = 2_964_550


class LoaderError(RuntimeError):
    pass


def load_and_validate_manifest(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise LoaderError(f"Manifest does not exist: {path}")

    with path.open("r", encoding="utf-8") as handle:
        manifest = json.load(handle)

    if manifest.get("project") != "AETHER":
        raise LoaderError("Unexpected project name in manifest.")

    if manifest.get("stage") != "DAY_3_LOCAL_SILVER_TRANSFORMATION":
        raise LoaderError("Manifest is not a Day 3 Silver transformation.")

    if manifest.get("status") != "PASS":
        raise LoaderError("Day 3 manifest status is not PASS.")

    if manifest.get("run_id") != EXPECTED_RUN_ID:
        raise LoaderError("Manifest run_id does not match the approved run.")

    if manifest.get("source_month") != "2024-01":
        raise LoaderError("Unexpected source month.")

    source = manifest.get("source", {})
    verification = source.get("parquet_verification", {})
    row_counts = manifest.get("row_counts", {})
    outputs = manifest.get("outputs", {})

    if verification.get("verified") is not True:
        raise LoaderError("Bronze source checksum was not verified.")

    if verification.get("object_key") != source.get("parquet_key"):
        raise LoaderError("Source object key and verification key differ.")

    if not re.fullmatch(r"[0-9a-f]{64}", str(verification.get("sha256", ""))):
        raise LoaderError("Source SHA-256 is missing or invalid.")

    if row_counts.get("silver") != EXPECTED_ROWS:
        raise LoaderError("Unexpected Silver row count in manifest.")

    if row_counts.get("readback_silver") != EXPECTED_ROWS:
        raise LoaderError("Silver readback count does not match.")

    if row_counts.get("reconciled") is not True:
        raise LoaderError("Day 3 input/Silver/quarantine reconciliation failed.")

    if row_counts.get("readback_reconciled") is not True:
        raise LoaderError("Day 3 readback reconciliation failed.")

    if outputs.get("format") != "parquet":
        raise LoaderError("Expected Parquet Silver output.")

    if outputs.get("readback_verified") is not True:
        raise LoaderError("Silver Parquet readback was not verified.")

    if outputs.get("published_to_silo") is not False:
        raise LoaderError("Unexpected Silo publication state.")

    if manifest.get("bronze_modified") is not False:
        raise LoaderError("Bronze modification flag is not false.")

    relative_path = outputs.get("silver_local_path")
    if not relative_path:
        raise LoaderError("Silver local path is missing.")

    normalized_relative_path = str(relative_path).replace("\\", "/")
    silver_path = (ROOT / normalized_relative_path).resolve()

    if not silver_path.is_relative_to(ROOT):
        raise LoaderError("Silver path resolves outside the AETHER repository.")

    if not silver_path.is_dir():
        raise LoaderError(f"Silver dataset directory does not exist: {silver_path}")

    manifest["_resolved_silver_path"] = str(silver_path)
    return manifest


def to_decimal(value: Any, column: str) -> Decimal | None:
    if value is None:
        return None

    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise LoaderError(
            f"Cannot convert {column} value {value!r} to Decimal."
        ) from exc

    if not result.is_finite():
        raise LoaderError(f"Non-finite numeric value found in {column}.")

    # NUMERIC(12,2) permits at most 10 integer digits.
    # Check the range before quantize() to avoid Decimal context overflow.
    if abs(result) >= Decimal("10000000000"):
        raise LoaderError(
            f"Value in {column} exceeds PostgreSQL NUMERIC(12,2): {value!r}"
        )

    try:
        quantized = result.quantize(Decimal("0.01"))
    except InvalidOperation as exc:
        raise LoaderError(
            f"Value in {column} cannot be represented as NUMERIC(12,2): {value!r}"
        ) from exc

    if result != quantized:
        raise LoaderError(
            f"Value in {column} has more than two decimal places: {value!r}"
        )

    return quantized


def convert_row(
    row: dict[str, Any],
    source_key: str,
    source_month: str,
) -> tuple[Any, ...]:
    missing = REQUIRED_COLUMNS.intersection(
        name for name in REQUIRED_COLUMNS if row.get(name) is None
    )
    if missing:
        raise LoaderError(f"Required Silver fields are null: {sorted(missing)}")

    if row["source_object_key"] != source_key:
        raise LoaderError("A row contains an unexpected source_object_key.")

    if row["source_month"] != source_month:
        raise LoaderError("A row contains an unexpected source_month.")

    converted = []

    for column in COLUMNS:
        value = row.get(column)

        if column in NUMERIC_COLUMNS:
            value = to_decimal(value, column)

        elif column in INTEGER_COLUMNS and value is not None:
            if isinstance(value, bool) or int(value) != value:
                raise LoaderError(
                    f"Non-integral value found in integer field {column}: {value!r}"
                )
            value = int(value)

        converted.append(value)

    return tuple(converted)


def get_connection():
    load_dotenv(ROOT / ".env")

    required_env = [
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
        "POSTGRES_APP_DB",
        "POSTGRES_HOST_PORT",
    ]

    missing = [name for name in required_env if not os.getenv(name)]
    if missing:
        raise LoaderError(
            "Missing required environment variables: " + ", ".join(missing)
        )

    postgres_host = os.getenv("AETHER_POSTGRES_HOST", "localhost")
    postgres_port = os.getenv("AETHER_POSTGRES_PORT") or os.environ[
        "POSTGRES_HOST_PORT"
    ]

    return psycopg.connect(
        host=postgres_host,
        port=int(postgres_port),
        dbname=os.environ["POSTGRES_APP_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        application_name="aether_day4_silver_loader",
        connect_timeout=15,
    )


def record_failed_attempt(manifest: dict[str, Any], error: str) -> None:
    source = manifest["source"]
    verification = source["parquet_verification"]

    try:
        with get_connection() as conn:
            conn.execute(
                """
                INSERT INTO ops.pipeline_loads (
                    run_id,
                    source_object_key,
                    source_sha256,
                    source_month,
                    expected_rows,
                    loaded_rows,
                    status,
                    completed_at,
                    error_message
                )
                VALUES (%s, %s, %s, %s, %s, 0, 'FAILED',
                        clock_timestamp(), %s)
                ON CONFLICT (run_id) DO NOTHING
                """,
                (
                    manifest["run_id"],
                    source["parquet_key"],
                    verification["sha256"],
                    manifest["source_month"],
                    manifest["row_counts"]["silver"],
                    error[:4000],
                ),
            )
    except Exception as logging_error:
        print(
            f"WARNING: Could not record failed attempt: {logging_error}",
            file=sys.stderr,
        )


def run_load(manifest: dict[str, Any], batch_size: int, dry_run: bool) -> None:
    silver_path = Path(manifest["_resolved_silver_path"])
    source_key = manifest["source"]["parquet_key"]
    source_sha256 = manifest["source"]["parquet_verification"]["sha256"]
    source_month = manifest["source_month"]
    expected_rows = manifest["row_counts"]["silver"]
    run_id = manifest["run_id"]

    dataset = ds.dataset(
        str(silver_path),
        format="parquet",
        partitioning="hive",
    )

    if set(dataset.schema.names) != set(COLUMNS):
        raise LoaderError(
            "Parquet schema fields do not match the PostgreSQL target columns.\n"
            f"Expected: {COLUMNS}\n"
            f"Actual:   {dataset.schema.names}"
        )

    print(f"Silver dataset: {silver_path}")
    print(f"Parquet schema fields: {len(dataset.schema.names)}")
    print(f"Expected rows: {expected_rows:,}")
    print(f"Batch size: {batch_size:,}")
    print(f"Mode: {'DRY RUN' if dry_run else 'PUBLISH'}")

    copy_statement = sql.SQL(
        "COPY aether_day4_stage ({}) FROM STDIN"
    ).format(sql.SQL(", ").join(map(sql.Identifier, COLUMNS)))

    select_columns = sql.SQL(", ").join(map(sql.Identifier, COLUMNS))

    copied_rows = 0
    batch_count = 0

    try:
        with get_connection() as conn:
            with conn.cursor() as cur:
                # Serialize publication attempts for this Bronze source object.
                cur.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                    (source_key,),
                )

                cur.execute(
                    """
                    SELECT status
                    FROM ops.pipeline_loads
                    WHERE run_id = %s
                    """,
                    (run_id,),
                )
                existing = cur.fetchone()

                if existing:
                    if existing[0] == "SUCCEEDED":
                        print(
                            "IDEMPOTENT SKIP: this run_id has already succeeded."
                        )
                        return
                    raise LoaderError(
                        f"Run ID already exists with status {existing[0]!r}; "
                        "use a new Day 3 transformation run."
                    )

                cur.execute(
                    """
                    SELECT active_run_id
                    FROM ops.source_load_state
                    WHERE source_object_key = %s
                    """,
                    (source_key,),
                )
                active = cur.fetchone()

                if active and active[0] > run_id:
                    raise LoaderError(
                        "This run is older than the currently published run. "
                        f"Active run: {active[0]}; candidate run: {run_id}."
                    )

                cur.execute(
                    """
                    CREATE TEMP TABLE aether_day4_stage
                    (LIKE silver.tlc_yellow_trips)
                    ON COMMIT DROP
                    """
                )

                with cur.copy(copy_statement) as copy:
                    for batch in dataset.to_batches(batch_size=batch_size):
                        for row in batch.to_pylist():
                            copy.write_row(
                                convert_row(row, source_key, source_month)
                            )
                            copied_rows += 1

                        batch_count += 1
                        if batch_count % 20 == 0:
                            print(
                                f"Staged {copied_rows:,} rows "
                                f"across {batch_count:,} batches..."
                            )

                cur.execute("SELECT COUNT(*) FROM aether_day4_stage")
                staged_rows = cur.fetchone()[0]

                if copied_rows != expected_rows or staged_rows != expected_rows:
                    raise LoaderError(
                        "Staging row-count mismatch: "
                        f"copied={copied_rows:,}, "
                        f"staged={staged_rows:,}, "
                        f"expected={expected_rows:,}"
                    )

                cur.execute(
                    """
                    SELECT
                        COUNT(*) FILTER (
                            WHERE source_object_key <> %s
                        ),
                        COUNT(*) FILTER (
                            WHERE source_month <> %s
                        ),
                        COUNT(*) FILTER (
                            WHERE source_object_key IS NULL
                               OR quality_warning_reasons IS NULL
                               OR quality_warning_count IS NULL
                               OR source_month IS NULL
                        )
                    FROM aether_day4_stage
                    """,
                    (source_key, source_month),
                )
                bad_source, bad_month, bad_required = cur.fetchone()

                if bad_source or bad_month or bad_required:
                    raise LoaderError(
                        "Staging lineage/null validation failed: "
                        f"bad_source={bad_source}, "
                        f"bad_month={bad_month}, "
                        f"bad_required={bad_required}"
                    )

                print("\n========== STAGING VALIDATION ==========")
                print(f"Arrow batches read: {batch_count:,}")
                print(f"Rows copied: {copied_rows:,}")
                print(f"Rows in PostgreSQL staging: {staged_rows:,}")
                print(f"Source key mismatches: {bad_source}")
                print(f"Source month mismatches: {bad_month}")
                print(f"Required-field null violations: {bad_required}")
                print("PASS: Staging validation succeeded.")

                if dry_run:
                    conn.rollback()
                    print(
                        "\nDRY RUN COMPLETE: transaction rolled back; "
                        "no persistent Silver or ledger rows were written."
                    )
                    return

                cur.execute(
                    """
                    INSERT INTO ops.pipeline_loads (
                        run_id,
                        source_object_key,
                        source_sha256,
                        source_month,
                        expected_rows,
                        loaded_rows,
                        status
                    )
                    VALUES (%s, %s, %s, %s, %s, 0, 'STAGED')
                    """,
                    (
                        run_id,
                        source_key,
                        source_sha256,
                        source_month,
                        expected_rows,
                    ),
                )

                cur.execute(
                    """
                    DELETE FROM silver.tlc_yellow_trips
                    WHERE source_object_key = %s
                    """,
                    (source_key,),
                )
                deleted_rows = cur.rowcount

                cur.execute(
                    sql.SQL(
                        """
                        INSERT INTO silver.tlc_yellow_trips ({})
                        SELECT {}
                        FROM aether_day4_stage
                        """
                    ).format(select_columns, select_columns)
                )
                inserted_rows = cur.rowcount

                if inserted_rows != expected_rows:
                    raise LoaderError(
                        f"Published row count {inserted_rows:,} "
                        f"does not match expected {expected_rows:,}."
                    )

                cur.execute(
                    """
                    UPDATE ops.pipeline_loads
                    SET loaded_rows = %s,
                        status = 'SUCCEEDED',
                        completed_at = clock_timestamp(),
                        error_message = NULL
                    WHERE run_id = %s
                    """,
                    (inserted_rows, run_id),
                )

                cur.execute(
                    """
                    INSERT INTO ops.source_load_state (
                        source_object_key,
                        active_run_id,
                        source_sha256,
                        source_month,
                        row_count,
                        published_at
                    )
                    VALUES (%s, %s, %s, %s, %s, clock_timestamp())
                    ON CONFLICT (source_object_key)
                    DO UPDATE SET
                        active_run_id = EXCLUDED.active_run_id,
                        source_sha256 = EXCLUDED.source_sha256,
                        source_month = EXCLUDED.source_month,
                        row_count = EXCLUDED.row_count,
                        published_at = EXCLUDED.published_at
                    """,
                    (
                        source_key,
                        run_id,
                        source_sha256,
                        source_month,
                        inserted_rows,
                    ),
                )

                print("\n========== PUBLICATION ==========")
                print(f"Previous Silver rows deleted: {deleted_rows:,}")
                print(f"New Silver rows inserted: {inserted_rows:,}")
                print("Ledger status: SUCCEEDED")
                print("Source state: updated")
                print("Publication is ready to commit.")

        print("PASS: PostgreSQL publication transaction committed.")

    except Exception as exc:
        if not dry_run:
            record_failed_attempt(manifest, str(exc))
        raise


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Load AETHER Day 3 Silver Parquet into PostgreSQL."
    )
    parser.add_argument(
        "--manifest",
        type=Path,
        default=DEFAULT_MANIFEST,
        help="Day 3 transformation manifest path.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=5000,
        help="Number of Arrow rows processed per batch (default: 5000).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate and stage data, then roll back without publishing.",
    )
    args = parser.parse_args()

    if args.batch_size < 1 or args.batch_size > 50000:
        parser.error("--batch-size must be between 1 and 50000.")

    try:
        manifest = load_and_validate_manifest(args.manifest.resolve())
        print("PASS: Day 3 manifest validation.")
        run_load(manifest, args.batch_size, args.dry_run)
        return 0
    except Exception as exc:
        print(f"\nFAIL: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
