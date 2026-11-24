import argparse
import json
import os
import sys
from collections import Counter
from pathlib import Path

import boto3
from botocore.config import Config
from dotenv import load_dotenv


ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")

BUCKET_NAME = os.getenv("S3_BUCKET_NAME", "aether-bronze")
S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "http://localhost:9000")


def create_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT_URL,
        aws_access_key_id=os.getenv("MINIO_ROOT_USER"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD"),
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )


def validate_prefix(prefix):
    if (
        not prefix
        or prefix.startswith("/")
        or "\\" in prefix
        or ".." in prefix.split("/")
    ):
        raise ValueError(f"Unsafe S3 storage prefix: {prefix!r}")

    return prefix if prefix.endswith("/") else prefix + "/"


def load_prefix(s3_client, prefix):
    records = {}
    event_id_to_coordinate = {}
    duplicate_coordinates = []
    duplicate_event_ids = []
    object_count = 0
    line_count = 0
    malformed_records = []

    paginator = s3_client.get_paginator("list_objects_v2")

    for page in paginator.paginate(
        Bucket=BUCKET_NAME,
        Prefix=prefix,
    ):
        for item in page.get("Contents", []):
            object_key = item["Key"]

            if object_key.endswith("/"):
                continue

            object_count += 1
            response = s3_client.get_object(
                Bucket=BUCKET_NAME,
                Key=object_key,
            )

            body = response["Body"]

            try:
                for line_number, raw_line in enumerate(
                    body.iter_lines(),
                    start=1,
                ):
                    if not raw_line:
                        continue

                    line_count += 1

                    try:
                        envelope = json.loads(raw_line)
                        kafka = envelope["kafka"]

                        topic = kafka["topic"]
                        partition = int(kafka["partition"])
                        offset = int(kafka["offset"])

                        raw_payload = envelope["raw_payload"]
                        payload_encoding = envelope.get(
                            "payload_encoding"
                        )

                        if payload_encoding != "utf-8":
                            raise ValueError(
                                "Expected UTF-8 payload encoding, got "
                                f"{payload_encoding!r}"
                            )

                        if not isinstance(raw_payload, str):
                            raise ValueError(
                                "raw_payload is not a string"
                            )

                        event = json.loads(raw_payload)
                        event_id = event["event_id"]

                        if not isinstance(event_id, str) or not event_id:
                            raise ValueError("Missing or invalid event_id")

                        coordinate = (topic, partition, offset)

                        if coordinate in records:
                            duplicate_coordinates.append(coordinate)
                            continue

                        if event_id in event_id_to_coordinate:
                            duplicate_event_ids.append({
                                "event_id": event_id,
                                "first_coordinate": (
                                    event_id_to_coordinate[event_id]
                                ),
                                "duplicate_coordinate": coordinate,
                            })
                        else:
                            event_id_to_coordinate[event_id] = coordinate

                        records[coordinate] = {
                            "event_id": event_id,
                            "raw_payload": raw_payload,
                        }

                    except Exception as exc:
                        malformed_records.append({
                            "object_key": object_key,
                            "line_number": line_number,
                            "error": str(exc),
                        })

            finally:
                body.close()

    return {
        "prefix": prefix,
        "object_count": object_count,
        "line_count": line_count,
        "records": records,
        "event_id_to_coordinate": event_id_to_coordinate,
        "duplicate_coordinates": duplicate_coordinates,
        "duplicate_event_ids": duplicate_event_ids,
        "malformed_records": malformed_records,
    }


def coordinate_label(coordinate):
    topic, partition, offset = coordinate
    return f"{topic}|partition={partition}|offset={offset}"


def main():
    parser = argparse.ArgumentParser(
        description=(
            "Compare AETHER baseline and replay Bronze records "
            "using Kafka coordinates and original event payloads."
        )
    )

    parser.add_argument(
        "--baseline-prefix",
        default="events/kafka/",
    )
    parser.add_argument(
        "--replay-prefix",
        default="events/kafka-replay/",
    )
    parser.add_argument(
        "--expected-records",
        type=int,
        default=10000,
    )
    parser.add_argument(
        "--report-name",
        default="day2_bronze_replay_comparison.json",
    )

    args = parser.parse_args()

    baseline_prefix = validate_prefix(args.baseline_prefix)
    replay_prefix = validate_prefix(args.replay_prefix)

    if baseline_prefix == replay_prefix:
        raise ValueError("Baseline and replay prefixes must be different.")

    if (
        Path(args.report_name).name != args.report_name
        or not args.report_name.endswith(".json")
    ):
        raise ValueError("Report name must be a simple .json filename.")

    if args.expected_records < 1:
        raise ValueError("--expected-records must be at least 1.")

    print("\n========== AETHER BRONZE REPLAY COMPARISON ==========")
    print(f"S3 endpoint: {S3_ENDPOINT_URL}")
    print(f"Bucket: {BUCKET_NAME}")
    print(f"Baseline prefix: {baseline_prefix}")
    print(f"Replay prefix: {replay_prefix}")
    print(f"Expected records per copy: {args.expected_records}")

    s3_client = create_s3_client()

    s3_client.head_bucket(Bucket=BUCKET_NAME)
    print(f"[PASS] S3 bucket available: {BUCKET_NAME}")

    print("\n========== READING BASELINE BRONZE ==========")
    baseline = load_prefix(s3_client, baseline_prefix)

    print(f"Objects: {baseline['object_count']}")
    print(f"Records: {baseline['line_count']}")
    print(
        "Unique Kafka coordinates: "
        f"{len(baseline['records'])}"
    )

    print("\n========== READING REPLAY BRONZE ==========")
    replay = load_prefix(s3_client, replay_prefix)

    print(f"Objects: {replay['object_count']}")
    print(f"Records: {replay['line_count']}")
    print(
        "Unique Kafka coordinates: "
        f"{len(replay['records'])}"
    )

    baseline_coordinates = set(baseline["records"])
    replay_coordinates = set(replay["records"])

    baseline_only = baseline_coordinates - replay_coordinates
    replay_only = replay_coordinates - baseline_coordinates

    common_coordinates = baseline_coordinates & replay_coordinates

    event_id_mismatches = []
    payload_mismatches = []

    for coordinate in common_coordinates:
        baseline_record = baseline["records"][coordinate]
        replay_record = replay["records"][coordinate]

        if baseline_record["event_id"] != replay_record["event_id"]:
            event_id_mismatches.append({
                "coordinate": coordinate_label(coordinate),
                "baseline_event_id": baseline_record["event_id"],
                "replay_event_id": replay_record["event_id"],
            })

        if baseline_record["raw_payload"] != replay_record["raw_payload"]:
            payload_mismatches.append(
                coordinate_label(coordinate)
            )

    baseline_topic_counts = Counter(
        coordinate[0] for coordinate in baseline_coordinates
    )
    replay_topic_counts = Counter(
        coordinate[0] for coordinate in replay_coordinates
    )

    checks = {
        "baseline_expected_count": (
            baseline["line_count"] == args.expected_records
        ),
        "replay_expected_count": (
            replay["line_count"] == args.expected_records
        ),
        "baseline_no_duplicate_coordinates": (
            len(baseline["duplicate_coordinates"]) == 0
        ),
        "replay_no_duplicate_coordinates": (
            len(replay["duplicate_coordinates"]) == 0
        ),
        "baseline_no_duplicate_event_ids": (
            len(baseline["duplicate_event_ids"]) == 0
        ),
        "replay_no_duplicate_event_ids": (
            len(replay["duplicate_event_ids"]) == 0
        ),
        "baseline_no_malformed_records": (
            len(baseline["malformed_records"]) == 0
        ),
        "replay_no_malformed_records": (
            len(replay["malformed_records"]) == 0
        ),
        "same_kafka_coordinates": (
            len(baseline_only) == 0 and len(replay_only) == 0
        ),
        "same_event_ids": len(event_id_mismatches) == 0,
        "same_raw_payloads": len(payload_mismatches) == 0,
        "same_topic_counts": (
            baseline_topic_counts == replay_topic_counts
        ),
    }

    print("\n========== IDENTITY AND PAYLOAD COMPARISON ==========")
    print(f"Common Kafka coordinates: {len(common_coordinates)}")
    print(f"Baseline-only coordinates: {len(baseline_only)}")
    print(f"Replay-only coordinates: {len(replay_only)}")
    print(f"Event ID mismatches: {len(event_id_mismatches)}")
    print(f"Raw payload mismatches: {len(payload_mismatches)}")
    print(
        "Baseline duplicate coordinates: "
        f"{len(baseline['duplicate_coordinates'])}"
    )
    print(
        "Replay duplicate coordinates: "
        f"{len(replay['duplicate_coordinates'])}"
    )
    print(
        "Baseline duplicate event IDs: "
        f"{len(baseline['duplicate_event_ids'])}"
    )
    print(
        "Replay duplicate event IDs: "
        f"{len(replay['duplicate_event_ids'])}"
    )
    print(
        "Baseline malformed records: "
        f"{len(baseline['malformed_records'])}"
    )
    print(
        "Replay malformed records: "
        f"{len(replay['malformed_records'])}"
    )

    print("\n========== TOPIC COUNT COMPARISON ==========")
    for topic in sorted(set(baseline_topic_counts) | set(replay_topic_counts)):
        baseline_count = baseline_topic_counts.get(topic, 0)
        replay_count = replay_topic_counts.get(topic, 0)

        status = "PASS" if baseline_count == replay_count else "FAIL"

        print(
            f"[{status}] {topic}: "
            f"baseline={baseline_count}, replay={replay_count}"
        )

    print("\n========== ACCEPTANCE CHECKS ==========")
    for check_name, passed in checks.items():
        print(
            f"[{'PASS' if passed else 'FAIL'}] "
            f"{check_name}"
        )

    report = {
        "project": "AETHER",
        "stage": "day2_bronze_replay_comparison",
        "bucket": BUCKET_NAME,
        "baseline_prefix": baseline_prefix,
        "replay_prefix": replay_prefix,
        "expected_records_per_copy": args.expected_records,
        "baseline": {
            "object_count": baseline["object_count"],
            "line_count": baseline["line_count"],
            "unique_coordinates": len(baseline_coordinates),
            "topic_counts": dict(baseline_topic_counts),
            "duplicate_coordinate_count": len(
                baseline["duplicate_coordinates"]
            ),
            "duplicate_event_id_count": len(
                baseline["duplicate_event_ids"]
            ),
            "malformed_record_count": len(
                baseline["malformed_records"]
            ),
        },
        "replay": {
            "object_count": replay["object_count"],
            "line_count": replay["line_count"],
            "unique_coordinates": len(replay_coordinates),
            "topic_counts": dict(replay_topic_counts),
            "duplicate_coordinate_count": len(
                replay["duplicate_coordinates"]
            ),
            "duplicate_event_id_count": len(
                replay["duplicate_event_ids"]
            ),
            "malformed_record_count": len(
                replay["malformed_records"]
            ),
        },
        "comparison": {
            "common_coordinates": len(common_coordinates),
            "baseline_only_coordinates": len(baseline_only),
            "replay_only_coordinates": len(replay_only),
            "event_id_mismatches": len(event_id_mismatches),
            "raw_payload_mismatches": len(payload_mismatches),
        },
        "checks": checks,
        "passed": all(checks.values()),
        "diagnostics": {
            "baseline_only_sample": [
                coordinate_label(item)
                for item in sorted(baseline_only)[:20]
            ],
            "replay_only_sample": [
                coordinate_label(item)
                for item in sorted(replay_only)[:20]
            ],
            "event_id_mismatch_sample": event_id_mismatches[:20],
            "payload_mismatch_sample": payload_mismatches[:20],
            "baseline_duplicate_event_id_sample": (
                baseline["duplicate_event_ids"][:20]
            ),
            "replay_duplicate_event_id_sample": (
                replay["duplicate_event_ids"][:20]
            ),
            "baseline_malformed_sample": (
                baseline["malformed_records"][:20]
            ),
            "replay_malformed_sample": (
                replay["malformed_records"][:20]
            ),
        },
    }

    report_path = ROOT / "data" / "manifests" / args.report_name
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(
        json.dumps(report, indent=2, sort_keys=True),
        encoding="utf-8",
    )

    print(f"\nComparison report: {report_path}")

    if report["passed"]:
        print(
            "\n[PASS] Baseline and replay contain identical "
            "Kafka records and raw event payloads."
        )
        return 0

    print("\n[FAIL] Bronze replay comparison failed.")
    return 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"\n[FATAL] {exc}", file=sys.stderr)
        sys.exit(2)
