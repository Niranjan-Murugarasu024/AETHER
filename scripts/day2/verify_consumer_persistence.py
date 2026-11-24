import argparse
import hashlib
import json
import os
import sys
from collections import defaultdict
from pathlib import Path

import boto3
from botocore.config import Config
from dotenv import load_dotenv


ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")

MANIFEST_DIR = ROOT / "data" / "manifests"
BUCKET = "aether-bronze"

ENDPOINT = os.getenv("S3_ENDPOINT_URL", "http://localhost:9000")
ACCESS_KEY = os.getenv("MINIO_ROOT_USER")
SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD")


def create_client():
    if not ACCESS_KEY or not SECRET_KEY:
        raise RuntimeError("Missing Silo credentials in .env")

    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )


def parse_args():
    parser = argparse.ArgumentParser(
        description="Independently verify AETHER Kafka-to-Silo Bronze objects."
    )
    parser.add_argument(
        "--storage-prefix",
        default="events/kafka/",
    )
    parser.add_argument(
        "--report-name",
        default="day2_kafka_consumer_report.json",
    )
    return parser.parse_args()


def main():
    args = parse_args()

    prefix = args.storage_prefix.rstrip("/") + "/"

    if (
        not args.storage_prefix.strip()
        or args.storage_prefix.startswith("/")
        or ".." in args.storage_prefix.split("/")
    ):
        raise ValueError("Storage prefix must be a safe relative prefix.")

    if (
        Path(args.report_name).name != args.report_name
        or not args.report_name.endswith(".json")
    ):
        raise ValueError("Report name must be a simple .json filename.")

    report_path = MANIFEST_DIR / args.report_name

    print("\n========== INDEPENDENT BRONZE VERIFICATION ==========")
    print(f"Bucket: {BUCKET}")
    print(f"Storage prefix: {prefix}")
    print(f"Report: {report_path.name}")

    with report_path.open("r", encoding="utf-8") as file:
        report = json.load(file)

    report_prefix = report.get("storage_prefix")
    if report_prefix is not None:
        if report_prefix.rstrip("/") + "/" != prefix:
            raise ValueError(
                "Report storage prefix does not match requested prefix."
            )

    client = create_client()
    failures = []
    total_records = 0
    total_bytes = 0
    offsets_by_partition = defaultdict(list)

    objects = report["objects"]

    for index, item in enumerate(objects, start=1):
        key = item["object_key"]

        try:
            if not key.startswith(prefix):
                raise ValueError(
                    f"Object key is outside requested prefix: {prefix}"
                )

            head = client.head_object(
                Bucket=BUCKET,
                Key=key,
            )

            response = client.get_object(
                Bucket=BUCKET,
                Key=key,
            )

            try:
                body = response["Body"].read()
            finally:
                response["Body"].close()

            actual_hash = hashlib.sha256(body).hexdigest()
            actual_size = len(body)
            actual_metadata_hash = head.get("Metadata", {}).get(
                "sha256", ""
            )

            lines = body.splitlines()
            records = [json.loads(line) for line in lines]

            expected_count = item["record_count"]
            expected_hash = item["sha256"]
            expected_size = item["size_bytes"]

            checks = (
                actual_hash == expected_hash
                and actual_metadata_hash == expected_hash
                and actual_size == expected_size
                and head["ContentLength"] == expected_size
                and len(records) == expected_count
            )

            for record in records:
                kafka = record["kafka"]

                if (
                    kafka["topic"] != item["topic"]
                    or kafka["partition"] != item["partition"]
                ):
                    raise ValueError(
                        "Record topic/partition does not match object metadata."
                    )

                if not (
                    item["first_offset"]
                    <= kafka["offset"]
                    <= item["last_offset"]
                ):
                    raise ValueError(
                        "Record offset falls outside the object's offset range."
                    )

                offsets_by_partition[
                    (item["topic"], item["partition"])
                ].append(kafka["offset"])

            if not checks:
                raise ValueError(
                    "Size, checksum, metadata, or record-count mismatch."
                )

            total_records += len(records)
            total_bytes += actual_size

            print(
                f"[PASS] Object {index}/{len(objects)}: "
                f"{key} ({len(records)} records)"
            )

        except Exception as exc:
            failures.append(f"{key}: {exc}")
            print(f"[FAIL] {key}: {exc}")

    print("\n========== PARTITION OFFSET CONTINUITY ==========")

    partition_checks = 0

    for partition_key, offsets in sorted(offsets_by_partition.items()):
        ordered = sorted(offsets)
        unique = len(ordered) == len(set(ordered))
        contiguous = (
            bool(ordered)
            and ordered == list(range(ordered[0], ordered[-1] + 1))
        )
        starts_at_zero = bool(ordered) and ordered[0] == 0

        passed = unique and contiguous and starts_at_zero
        status = "PASS" if passed else "FAIL"

        print(
            f"[{status}] {partition_key[0]} partition "
            f"{partition_key[1]}: "
            f"{len(ordered)} records, "
            f"offset range {ordered[0]}-{ordered[-1]}"
        )

        if not passed:
            failures.append(
                f"Offset gap, duplicate, or non-zero starting offset "
                f"in {partition_key}"
            )

        partition_checks += 1

    expected_total = report["persisted_records"]
    expected_objects = len(objects)

    print("\n========== FINAL VERIFICATION ==========")
    print(f"Objects checked:       {expected_objects}")
    print(f"Partition checks:      {partition_checks}")
    print(f"Records read back:     {total_records}")
    print(f"Bytes read back:       {total_bytes:,}")
    print(f"Expected records:      {expected_total}")
    print(f"Verification failures: {len(failures)}")

    if (
        not failures
        and total_records == expected_total
        and partition_checks == 9
        and expected_total == report["target_messages"]
    ):
        print("[PASS] Independent Bronze verification completed.")
        return 0

    for failure in failures:
        print(f"[ERROR] {failure}")

    print("[FAIL] Bronze verification requires investigation.")
    return 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"[FATAL] {exc}")
        sys.exit(2)
