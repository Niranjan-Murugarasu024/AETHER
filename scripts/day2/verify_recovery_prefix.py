import argparse
import hashlib
import json
import os
import sys
from collections import Counter, defaultdict
from pathlib import Path

import boto3
from botocore.config import Config
from dotenv import load_dotenv


ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")

BUCKET_NAME = "aether-bronze"
S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "http://localhost:9000")
S3_ACCESS_KEY = os.getenv("MINIO_ROOT_USER")
S3_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD")

EXPECTED_TOPICS = {
    "vehicle.telemetry.v1": 3334,
    "trip.lifecycle.v1": 3333,
    "fare.payment.v1": 3333,
}

# Kafka log-end offsets: each partition should contain offsets 0..end-1.
EXPECTED_PARTITION_ENDS = {
    ("vehicle.telemetry.v1", 0): 1127,
    ("vehicle.telemetry.v1", 1): 1098,
    ("vehicle.telemetry.v1", 2): 1109,
    ("trip.lifecycle.v1", 0): 1099,
    ("trip.lifecycle.v1", 1): 1127,
    ("trip.lifecycle.v1", 2): 1107,
    ("fare.payment.v1", 0): 1099,
    ("fare.payment.v1", 1): 1127,
    ("fare.payment.v1", 2): 1107,
}


def parse_args():
    parser = argparse.ArgumentParser(
        description=(
            "Independently verify AETHER's interrupted-and-resumed "
            "Kafka Bronze recovery prefix in Silo."
        )
    )
    parser.add_argument(
        "--storage-prefix",
        default="events/kafka-recovery-v3/",
    )
    parser.add_argument(
        "--expected-records",
        type=int,
        default=10000,
    )
    parser.add_argument(
        "--first-report",
        default="day2_recovery_v3_interrupted_report.json",
    )
    parser.add_argument(
        "--resumed-report",
        default="day2_recovery_v3_resumed_report.json",
    )
    parser.add_argument(
        "--report-name",
        default="day2_recovery_v3_verification.json",
    )
    return parser.parse_args()


def create_s3_client():
    if not S3_ACCESS_KEY or not S3_SECRET_KEY:
        raise RuntimeError(
            "Missing MINIO_ROOT_USER or MINIO_ROOT_PASSWORD in E:\\AETHER\\.env"
        )

    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT_URL,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )


def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def load_report(filename):
    path = ROOT / "data" / "manifests" / filename
    if not path.is_file():
        raise FileNotFoundError(f"Report not found: {path}")

    with path.open("r", encoding="utf-8") as file:
        return json.load(file)


def main():
    args = parse_args()
    prefix = args.storage_prefix

    if not prefix or prefix.startswith("/") or ".." in Path(prefix).parts:
        raise ValueError("Storage prefix must be a safe relative S3 prefix.")

    if not args.report_name.endswith(".json"):
        raise ValueError("Report name must end with .json.")

    s3 = create_s3_client()
    s3.head_bucket(Bucket=BUCKET_NAME)

    failures = []
    checks = {}
    all_coordinates = set()
    event_ids = set()
    topic_counts = Counter()
    partition_offsets = defaultdict(list)
    object_keys = set()
    object_results = []
    total_bytes = 0
    total_records = 0
    total_invalid = 0
    total_valid = 0
    malformed_records = 0
    duplicate_coordinates = 0
    duplicate_event_ids = 0

    print("\n========== AETHER RECOVERY PREFIX VERIFICATION ==========")
    print(f"Bucket: {BUCKET_NAME}")
    print(f"Prefix: {prefix}")

    paginator = s3.get_paginator("list_objects_v2")
    listed_objects = []

    for page in paginator.paginate(Bucket=BUCKET_NAME, Prefix=prefix):
        listed_objects.extend(page.get("Contents", []))

    print(f"Objects discovered in Silo: {len(listed_objects)}")

    if not listed_objects:
        failures.append("No objects found under the requested recovery prefix.")

    for listed in listed_objects:
        key = listed["Key"]

        if key in object_keys:
            failures.append(f"Duplicate S3 object key discovered: {key}")
            continue

        object_keys.add(key)

        try:
            head = s3.head_object(Bucket=BUCKET_NAME, Key=key)
            response = s3.get_object(Bucket=BUCKET_NAME, Key=key)
            body = response["Body"].read()

            actual_hash = sha256_bytes(body)
            metadata = head.get("Metadata", {})
            expected_hash = metadata.get("sha256")
            actual_size = len(body)
            head_size = head["ContentLength"]

            if actual_hash != expected_hash:
                failures.append(f"SHA-256 metadata mismatch: {key}")

            if actual_size != head_size:
                failures.append(f"Content length mismatch: {key}")

            if actual_size != listed["Size"]:
                failures.append(f"Listed S3 size mismatch: {key}")

            if not body.endswith(b"\n"):
                failures.append(f"JSONL object does not end with newline: {key}")

            try:
                text = body.decode("utf-8")
            except UnicodeDecodeError:
                failures.append(f"Object is not valid UTF-8: {key}")
                continue

            records = []
            for line_number, line in enumerate(text.splitlines(), start=1):
                if not line.strip():
                    failures.append(
                        f"Blank JSONL line in {key}, line {line_number}"
                    )
                    malformed_records += 1
                    continue

                try:
                    record = json.loads(line)
                except json.JSONDecodeError as exc:
                    failures.append(
                        f"Invalid JSON in {key}, line {line_number}: {exc}"
                    )
                    malformed_records += 1
                    continue

                records.append(record)

            if not records:
                failures.append(f"Object contains no valid JSON records: {key}")
                continue

            object_topics = set()
            object_partitions = set()
            object_offsets = []

            for record in records:
                kafka = record.get("kafka", {})
                topic = kafka.get("topic")
                partition = kafka.get("partition")
                offset = kafka.get("offset")
                validation = record.get("validation", {})
                raw_payload = record.get("raw_payload")

                if topic not in EXPECTED_TOPICS:
                    failures.append(
                        f"Unexpected topic in {key}: {topic!r}"
                    )
                    continue

                if not isinstance(partition, int) or not isinstance(offset, int):
                    failures.append(
                        f"Invalid partition/offset in {key}: "
                        f"{partition!r}/{offset!r}"
                    )
                    continue

                coordinate = (topic, partition, offset)

                if coordinate in all_coordinates:
                    duplicate_coordinates += 1
                    failures.append(
                        f"Duplicate Kafka coordinate: {coordinate}"
                    )
                else:
                    all_coordinates.add(coordinate)

                if (topic, partition) not in EXPECTED_PARTITION_ENDS:
                    failures.append(
                        f"Unexpected Kafka partition: {topic} partition {partition}"
                    )
                else:
                    partition_offsets[(topic, partition)].append(offset)

                topic_counts[topic] += 1
                object_topics.add(topic)
                object_partitions.add(partition)
                object_offsets.append(offset)

                if validation.get("status") == "PASS":
                    total_valid += 1
                else:
                    total_invalid += 1
                    failures.append(
                        f"Invalid event stored at {coordinate}: "
                        f"{validation.get('errors')}"
                    )

                if not isinstance(raw_payload, str):
                    failures.append(
                        f"Missing or non-string raw_payload at {coordinate}"
                    )
                    continue

                try:
                    payload = json.loads(raw_payload)
                except json.JSONDecodeError:
                    failures.append(
                        f"Raw event payload is not valid JSON at {coordinate}"
                    )
                    continue

                event_id = payload.get("event_id")
                if not event_id:
                    failures.append(
                        f"Missing event_id in raw payload at {coordinate}"
                    )
                elif event_id in event_ids:
                    duplicate_event_ids += 1
                    failures.append(
                        f"Duplicate event_id {event_id} at {coordinate}"
                    )
                else:
                    event_ids.add(event_id)

                if payload.get("event_type") != {
                    "vehicle.telemetry.v1": "vehicle.telemetry",
                    "trip.lifecycle.v1": "trip.lifecycle",
                    "fare.payment.v1": "fare.payment",
                }.get(topic):
                    failures.append(
                        f"Event type does not match topic at {coordinate}"
                    )

            actual_first = min(object_offsets) if object_offsets else None
            actual_last = max(object_offsets) if object_offsets else None
            metadata_topic = metadata.get("topic")
            metadata_partition = metadata.get("partition")
            metadata_first = metadata.get("first_offset")
            metadata_last = metadata.get("last_offset")
            metadata_count = metadata.get("record_count")

            if len(object_topics) != 1:
                failures.append(f"Object contains multiple topics: {key}")

            if len(object_partitions) != 1:
                failures.append(f"Object contains multiple partitions: {key}")

            if len(set(object_offsets)) != len(object_offsets):
                failures.append(f"Duplicate offsets within object: {key}")

            if len(object_topics) == 1:
                actual_topic = next(iter(object_topics))
                if metadata_topic != actual_topic:
                    failures.append(f"Topic metadata mismatch: {key}")

            if len(object_partitions) == 1:
                actual_partition = next(iter(object_partitions))
                if metadata_partition != str(actual_partition):
                    failures.append(f"Partition metadata mismatch: {key}")

            if metadata_first != str(actual_first):
                failures.append(f"First-offset metadata mismatch: {key}")

            if metadata_last != str(actual_last):
                failures.append(f"Last-offset metadata mismatch: {key}")

            if metadata_count != str(len(records)):
                failures.append(f"Record-count metadata mismatch: {key}")

            if len(records) != len(object_offsets):
                failures.append(f"Record/offset count mismatch: {key}")

            total_records += len(records)
            total_bytes += actual_size

            object_results.append({
                "object_key": key,
                "record_count": len(records),
                "size_bytes": actual_size,
                "sha256": actual_hash,
                "first_offset": actual_first,
                "last_offset": actual_last,
            })

        except Exception as exc:
            failures.append(f"Could not verify object {key}: {exc}")

    # Validate the complete offset sequence for all nine Kafka partitions.
    print("\n========== PARTITION OFFSET CONTINUITY ==========")

    partition_results = []

    for (topic, partition), expected_end in sorted(
        EXPECTED_PARTITION_ENDS.items()
    ):
        offsets = sorted(partition_offsets.get((topic, partition), []))
        expected_offsets = list(range(expected_end))

        missing = sorted(set(expected_offsets) - set(offsets))
        unexpected = sorted(set(offsets) - set(expected_offsets))
        contiguous = offsets == expected_offsets

        result = {
            "topic": topic,
            "partition": partition,
            "expected_records": expected_end,
            "actual_records": len(offsets),
            "first_offset": offsets[0] if offsets else None,
            "last_offset": offsets[-1] if offsets else None,
            "missing_offsets": missing[:20],
            "unexpected_offsets": unexpected[:20],
            "contiguous": contiguous,
        }
        partition_results.append(result)

        status = "PASS" if contiguous else "FAIL"
        print(
            f"[{status}] {topic} partition={partition} "
            f"records={len(offsets)}/{expected_end} "
            f"range={offsets[0] if offsets else 'none'}-"
            f"{offsets[-1] if offsets else 'none'}"
        )

        if not contiguous:
            failures.append(
                f"Offset sequence is incomplete or unexpected for "
                f"{topic} partition {partition}; "
                f"missing={missing[:20]}, unexpected={unexpected[:20]}"
            )

    print("\n========== TOPIC COUNTS ==========")

    for topic, expected_count in EXPECTED_TOPICS.items():
        actual_count = topic_counts[topic]
        status = "PASS" if actual_count == expected_count else "FAIL"
        print(
            f"[{status}] {topic}: "
            f"actual={actual_count}, expected={expected_count}"
        )

        if actual_count != expected_count:
            failures.append(
                f"Topic count mismatch for {topic}: "
                f"{actual_count} != {expected_count}"
            )

    print("\n========== CONSUMER REPORT CROSS-CHECK ==========")

    first_report = load_report(args.first_report)
    resumed_report = load_report(args.resumed_report)

    reports = [first_report, resumed_report]
    report_objects = []
    report_record_total = 0
    report_invalid_total = 0

    for report in reports:
        report_record_total += report.get("persisted_records", 0)
        report_invalid_total += report.get("invalid_records", 0)
        report_objects.extend(report.get("objects", []))

        if report.get("storage_prefix") != prefix:
            failures.append(
                "Consumer report storage prefix does not match verifier prefix."
            )

    if first_report.get("consumer_group") != resumed_report.get("consumer_group"):
        failures.append("Interrupted and resumed reports use different groups.")

    if first_report.get("consumer_group") != "aether-day2-recovery-test-v3":
        failures.append("Unexpected recovery consumer group in reports.")

    if first_report.get("persisted_records") != 100:
        failures.append("Interrupted-stage report does not show 100 persisted records.")

    if resumed_report.get("persisted_records") != 9900:
        failures.append("Recovery-stage report does not show 9900 persisted records.")

    report_keys = [item.get("object_key") for item in report_objects]
    if len(report_keys) != len(set(report_keys)):
        failures.append("Consumer reports contain duplicate object keys.")

    if set(report_keys) != object_keys:
        failures.append(
            "Silo object keys do not exactly match the combined consumer reports."
        )

    if report_record_total != total_records:
        failures.append(
            f"Consumer reports total {report_record_total} records, "
            f"but Silo contains {total_records}."
        )

    if report_invalid_total != total_invalid:
        failures.append(
            f"Consumer reports {report_invalid_total} invalid records, "
            f"but Silo contains {total_invalid}."
        )

    if len(report_objects) != len(listed_objects):
        failures.append(
            f"Report object count {len(report_objects)} does not match "
            f"Silo object count {len(listed_objects)}."
        )

    if total_records != args.expected_records:
        failures.append(
            f"Total records {total_records} != expected {args.expected_records}."
        )

    if total_invalid != 0:
        failures.append(f"Expected zero invalid records; found {total_invalid}.")

    if malformed_records != 0:
        failures.append(f"Malformed JSONL records found: {malformed_records}.")

    if duplicate_coordinates != 0:
        failures.append(
            f"Duplicate Kafka coordinates found: {duplicate_coordinates}."
        )

    if duplicate_event_ids != 0:
        failures.append(f"Duplicate event IDs found: {duplicate_event_ids}.")

    checks = {
        "objects_found": len(listed_objects),
        "records_read": total_records,
        "bytes_read": total_bytes,
        "valid_records": total_valid,
        "invalid_records": total_invalid,
        "unique_kafka_coordinates": len(all_coordinates),
        "unique_event_ids": len(event_ids),
        "duplicate_coordinates": duplicate_coordinates,
        "duplicate_event_ids": duplicate_event_ids,
        "malformed_records": malformed_records,
        "partition_count": len(partition_results),
        "all_partition_offsets_contiguous": all(
            item["contiguous"] for item in partition_results
        ),
        "consumer_report_records": report_record_total,
        "consumer_report_objects": len(report_objects),
        "consumer_group": first_report.get("consumer_group"),
        "storage_prefix": prefix,
        "failures": failures,
        "objects": object_results,
        "partitions": partition_results,
    }

    report_path = ROOT / "data" / "manifests" / args.report_name
    report_path.write_text(
        json.dumps(checks, indent=4),
        encoding="utf-8",
    )

    print("\n========== INDEPENDENT VERIFICATION SUMMARY ==========")
    print(f"Silo objects: {len(listed_objects)}")
    print(f"Records read: {total_records}")
    print(f"Bytes read: {total_bytes:,}")
    print(f"Valid records: {total_valid}")
    print(f"Invalid records: {total_invalid}")
    print(f"Unique Kafka coordinates: {len(all_coordinates)}")
    print(f"Unique event IDs: {len(event_ids)}")
    print(f"Duplicate coordinates: {duplicate_coordinates}")
    print(f"Duplicate event IDs: {duplicate_event_ids}")
    print(f"Malformed records: {malformed_records}")
    print(f"Partitions checked: {len(partition_results)}")
    print(f"Consumer report records: {report_record_total}")
    print(f"Consumer report objects: {len(report_objects)}")
    print(f"Verification report: {report_path}")

    if failures:
        print(f"\n[FAIL] {len(failures)} verification failure(s):")
        for failure in failures:
            print(f" - {failure}")
        return 1

    print("\n[PASS] Recovery prefix passed all independent Silo checks.")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"[FATAL] {exc}", file=sys.stderr)
        sys.exit(2)
