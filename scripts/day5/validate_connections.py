
import os
import sys
from pathlib import Path

import boto3
import psycopg
import pyspark
from pyspark.sql import SparkSession


PROJECT_ROOT = Path("/workspace")


def validate_environment():
    print("\n========== ENVIRONMENT VALIDATION ==========")

    required = [
        "MINIO_ROOT_USER",
        "MINIO_ROOT_PASSWORD",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
        "POSTGRES_APP_DB",
    ]

    missing = [
        key for key in required
        if not os.getenv(key)
    ]

    if missing:
        raise RuntimeError(
            "Missing required environment variables: "
            + ", ".join(missing)
        )

    if not PROJECT_ROOT.is_dir():
        raise RuntimeError(
            f"Project directory does not exist: {PROJECT_ROOT}"
        )

    required_paths = [
        PROJECT_ROOT / "scripts" / "day3" / "transform_tlc_spark.py",
        PROJECT_ROOT / "scripts" / "day4" / "load_tlc_silver.py",
        PROJECT_ROOT / "data" / "manifests" / "bronze_ingestion_manifest.json",
    ]

    for path in required_paths:
        if not path.is_file():
            raise RuntimeError(
                f"Required project file missing: {path}"
            )

    print(f"Python: {sys.version.split()[0]}")
    print(f"PySpark: {pyspark.__version__}")
    print(f"Project root: {PROJECT_ROOT}")
    print("Project mount and required files: PASS")
    print("Environment variables: PASS")


def validate_minio():
    print("\n========== MINIO CONNECTIVITY ==========")

    endpoint = os.getenv(
        "S3_ENDPOINT_URL",
        "http://minio:9000",
    )

    client = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=os.environ["MINIO_ROOT_USER"],
        aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
        region_name="us-east-1",
    )

    bucket = "aether-bronze"

    client.head_bucket(Bucket=bucket)

    print(f"Endpoint: {endpoint}")
    print(f"Bucket: {bucket}")
    print("MinIO connectivity: PASS")


def validate_postgres():
    print("\n========== POSTGRESQL CONNECTIVITY ==========")

    host = os.getenv(
        "AETHER_POSTGRES_HOST",
        "postgres",
    )

    port = int(
        os.getenv(
            "AETHER_POSTGRES_PORT",
            "5432",
        )
    )

    database = os.environ["POSTGRES_APP_DB"]

    with psycopg.connect(
        host=host,
        port=port,
        dbname=database,
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=15,
        application_name="aether_day5_worker_validation",
    ) as connection:

        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT
                    current_database(),
                    current_user,
                    current_setting('server_version')
                """
            )

            database_name, database_user, version = cursor.fetchone()

    print(f"Host: {host}")
    print(f"Port: {port}")
    print(f"Database: {database_name}")
    print(f"User: {database_user}")
    print(f"Server version: {version}")
    print("PostgreSQL connectivity: PASS")


def validate_spark():
    print("\n========== SPARK RUNTIME VALIDATION ==========")

    spark = None

    try:
        spark = (
            SparkSession.builder
            .appName("AETHER-Day5-Worker-Validation")
            .master("local[2]")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )

        result = spark.range(1, 6).count()

        if result != 5:
            raise RuntimeError(
                f"Expected 5 Spark rows, received {result}"
            )

        print(f"Spark version: {spark.version}")
        print(f"Spark test result: {result}")
        print("Spark runtime: PASS")

    finally:
        if spark is not None:
            spark.stop()


def main():
    validate_environment()
    validate_minio()
    validate_postgres()
    validate_spark()

    print("\n========== DAY 5 VALIDATION ==========")
    print("STATUS: ALL CHECKS PASSED")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"\n[FAIL] {type(exc).__name__}: {exc}")
        raise
