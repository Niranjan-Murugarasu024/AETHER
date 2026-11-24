import hashlib
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from dotenv import load_dotenv


ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")

ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "http://localhost:9000")
ACCESS_KEY = os.getenv("MINIO_ROOT_USER")
SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD")
BUCKET_NAME = "aether-bronze"

SOURCE_FILES = [
    {
        "local_path": ROOT / "data/raw/tlc/yellow_tripdata_2024-01.parquet",
        "object_key": (
            "nyc_tlc/yellow_tripdata/"
            "year=2024/month=01/yellow_tripdata_2024-01.parquet"
        ),
        "data_type": "historical_tlc_trip_data",
    },
    {
        "local_path": ROOT / "data/reference/taxi_zone_lookup.csv",
        "object_key": "reference/taxi_zone_lookup.csv",
        "data_type": "taxi_zone_reference_data",
    },
]

MANIFEST_PATH = ROOT / "data/manifests/bronze_ingestion_manifest.json"


def sha256_file(path: Path) -> str:
    """Calculate SHA-256 for a local file without loading it entirely into RAM."""
    digest = hashlib.sha256()

    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def sha256_object(s3_client, bucket: str, key: str) -> str:
    """Download an S3 object as a stream and calculate its actual SHA-256."""
    response = s3_client.get_object(Bucket=bucket, Key=key)
    digest = hashlib.sha256()

    try:
        body = response["Body"]
        for chunk in iter(lambda: body.read(1024 * 1024), b""):
            digest.update(chunk)
    finally:
        response["Body"].close()

    return digest.hexdigest()


def create_s3_client():
    if not ACCESS_KEY or not SECRET_KEY:
        raise RuntimeError(
            "Missing MINIO_ROOT_USER or MINIO_ROOT_PASSWORD in E:\\AETHER\\.env"
        )

    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT_URL,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )


def ensure_bucket(s3_client):
    try:
        s3_client.head_bucket(Bucket=BUCKET_NAME)
        print(f"[PASS] Bucket already exists: {BUCKET_NAME}")
    except ClientError as error:
        status_code = error.response.get("ResponseMetadata", {}).get(
            "HTTPStatusCode"
        )
        error_code = error.response.get("Error", {}).get("Code", "")

        if status_code == 404 or error_code in (
            "404",
            "NoSuchBucket",
            "NotFound",
        ):
            s3_client.create_bucket(Bucket=BUCKET_NAME)
            print(f"[PASS] Created bucket: {BUCKET_NAME}")
        else:
            raise


def upload_and_verify(s3_client, source):
    local_path = source["local_path"]
    object_key = source["object_key"]

    if not local_path.is_file():
        raise FileNotFoundError(f"Source file not found: {local_path}")

    local_size = local_path.stat().st_size
    local_hash = sha256_file(local_path)

    print(f"\nUploading: {local_path.name}")
    print(f"Local size: {local_size:,} bytes")
    print(f"Object key: {object_key}")

    s3_client.upload_file(
        str(local_path),
        BUCKET_NAME,
        object_key,
        ExtraArgs={
            "Metadata": {
                "sha256": local_hash,
                "source_filename": local_path.name,
                "data_type": source["data_type"],
            }
        },
    )

    head = s3_client.head_object(
        Bucket=BUCKET_NAME,
        Key=object_key,
    )

    remote_size = head["ContentLength"]
    remote_metadata_hash = head.get("Metadata", {}).get("sha256", "")
    remote_content_hash = sha256_object(
        s3_client,
        BUCKET_NAME,
        object_key,
    )

    size_match = local_size == remote_size
    metadata_match = local_hash == remote_metadata_hash
    content_match = local_hash == remote_content_hash

    print(f"Remote size: {remote_size:,} bytes")
    print(f"Local SHA-256:  {local_hash}")
    print(f"Remote SHA-256: {remote_content_hash}")
    print(f"Size check: {'PASS' if size_match else 'FAIL'}")
    print(f"Metadata check: {'PASS' if metadata_match else 'FAIL'}")
    print(f"Content check: {'PASS' if content_match else 'FAIL'}")

    if not (size_match and metadata_match and content_match):
        raise RuntimeError(
            f"Bronze verification failed for {object_key}"
        )

    return {
        "local_file": str(local_path.relative_to(ROOT)).replace("\\", "/"),
        "object_key": object_key,
        "bucket": BUCKET_NAME,
        "data_type": source["data_type"],
        "size_bytes": local_size,
        "sha256": local_hash,
        "remote_content_sha256": remote_content_hash,
        "size_verified": size_match,
        "metadata_verified": metadata_match,
        "content_verified": content_match,
        "status": "PASS",
    }


def main():
    print("=" * 65)
    print("AETHER | BRONZE DATA INGESTION")
    print("=" * 65)

    MANIFEST_PATH.parent.mkdir(parents=True, exist_ok=True)

    s3_client = create_s3_client()
    ensure_bucket(s3_client)

    results = []

    for source in SOURCE_FILES:
        results.append(upload_and_verify(s3_client, source))

    manifest = {
        "project": "AETHER",
        "pipeline_stage": "BRONZE",
        "ingestion_status": (
            "PASS"
            if all(item["status"] == "PASS" for item in results)
            else "FAIL"
        ),
        "bucket": BUCKET_NAME,
        "endpoint": ENDPOINT_URL,
        "ingestion_timestamp_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "files_uploaded": len(results),
        "total_bytes_uploaded": sum(
            item["size_bytes"] for item in results
        ),
        "verification_method": (
            "Local SHA-256 compared with SHA-256 independently "
            "calculated from downloaded remote object content"
        ),
        "objects": results,
    }

    MANIFEST_PATH.write_text(
        json.dumps(manifest, indent=4),
        encoding="utf-8",
    )

    print("\n" + "=" * 65)
    print(f"INGESTION STATUS: {manifest['ingestion_status']}")
    print(f"Files uploaded: {manifest['files_uploaded']}")
    print(
        f"Total bytes: {manifest['total_bytes_uploaded']:,}"
    )
    print(f"Manifest: {MANIFEST_PATH}")
    print("=" * 65)

    if manifest["ingestion_status"] != "PASS":
        sys.exit(1)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"\n[FAIL] Bronze ingestion failed: {error}")
        sys.exit(1)
