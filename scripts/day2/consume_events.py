
import argparse
import base64
import hashlib
import json
import os
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.config import Config
from confluent_kafka import Consumer, KafkaException, TopicPartition
from dotenv import load_dotenv
from jsonschema import Draft202012Validator, FormatChecker


# ============================================================
# PROJECT CONFIGURATION
# ============================================================

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")

BOOTSTRAP_SERVERS = (
    f"localhost:{os.getenv('KAFKA_HOST_PORT', '9092')}"
)

S3_ENDPOINT_URL = os.getenv(
    "S3_ENDPOINT_URL",
    "http://localhost:9000",
)

S3_ACCESS_KEY = os.getenv("MINIO_ROOT_USER")
S3_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD")

BUCKET_NAME = "aether-bronze"

SCHEMA_DIR = ROOT / "config" / "schemas"
MANIFEST_DIR = ROOT / "data" / "manifests"

TOPICS = {
    "vehicle.telemetry.v1": "vehicle_telemetry_v1.json",
    "trip.lifecycle.v1": "trip_lifecycle_v1.json",
    "fare.payment.v1": "fare_payment_v1.json",
}


# ============================================================
# UTILITY FUNCTIONS
# ============================================================

def utc_now():
    return datetime.now(timezone.utc).isoformat()


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()



def validate_storage_prefix(prefix, label):
    """
    Validate and normalize a relative S3 object prefix.

    Allows a trailing slash but rejects:
    - Empty prefixes
    - Absolute paths
    - Windows-style separators
    - Empty internal path components
    - Current-directory and parent-directory components
    - Leading or trailing whitespace
    """

    if not isinstance(prefix, str) or not prefix.strip():
        raise ValueError(
            f"{label} must be a non-empty relative prefix."
        )

    if prefix != prefix.strip():
        raise ValueError(
            f"{label} must not contain leading or trailing whitespace."
        )

    if prefix.startswith("/") or "\\" in prefix:
        raise ValueError(
            f"{label} must use safe relative S3 path syntax."
        )

    normalized = prefix.rstrip("/")

    if not normalized:
        raise ValueError(
            f"{label} must contain at least one path component."
        )

    components = normalized.split("/")

    if any(
        component in ("", ".", "..")
        for component in components
    ):
        raise ValueError(
            f"{label} contains an unsafe path component."
        )

    return normalized + "/"


def validate_prefix_separation(bronze_prefix, quarantine_prefix):
    """
    Ensure Bronze and quarantine destinations cannot overlap.
    """
    bronze = bronze_prefix.rstrip("/")
    quarantine = quarantine_prefix.rstrip("/")

    if (
        bronze == quarantine
        or bronze.startswith(quarantine + "/")
        or quarantine.startswith(bronze + "/")
    ):
        raise ValueError(
            "Bronze and quarantine prefixes must be separate paths."
        )


# ============================================================
# JSON SCHEMA VALIDATION
# ============================================================

def load_validators():
    validators = {}

    for topic, filename in TOPICS.items():
        schema_path = SCHEMA_DIR / filename

        with schema_path.open("r", encoding="utf-8") as file:
            schema = json.load(file)

        Draft202012Validator.check_schema(schema)

        validators[topic] = Draft202012Validator(
            schema,
            format_checker=FormatChecker(),
        )

    return validators


def validate_payload(topic, raw_bytes, validators):
    """
    Validate Kafka payload bytes against the topic JSON Schema.

    Invalid UTF-8 and malformed JSON are retained rather than
    discarded. Original payload bytes are represented as Base64
    when UTF-8 decoding is impossible.
    """

    try:
        raw_text = raw_bytes.decode("utf-8")

    except UnicodeDecodeError as exc:
        return {
            "raw_payload": base64.b64encode(raw_bytes).decode("ascii"),
            "payload_encoding": "base64",
            "status": "INVALID",
            "errors": [
                f"Payload is not valid UTF-8: {exc}"
            ],
        }

    try:
        event = json.loads(raw_text)

    except json.JSONDecodeError as exc:
        return {
            "raw_payload": raw_text,
            "payload_encoding": "utf-8",
            "status": "INVALID",
            "errors": [
                f"Invalid JSON: {exc}"
            ],
        }

    validation_errors = sorted(
        validators[topic].iter_errors(event),
        key=lambda error: (
            tuple(str(part) for part in error.path),
            error.message,
        ),
    )

    errors = [
        {
            "path": list(error.path),
            "message": error.message,
        }
        for error in validation_errors
    ]

    return {
        "raw_payload": raw_text,
        "payload_encoding": "utf-8",
        "status": "PASS" if not errors else "INVALID",
        "errors": errors,
    }


# ============================================================
# SILO / S3 CONFIGURATION
# ============================================================

def create_s3_client():
    if not S3_ACCESS_KEY or not S3_SECRET_KEY:
        raise RuntimeError(
            "Missing MINIO_ROOT_USER or MINIO_ROOT_PASSWORD "
            "in E:\\AETHER\\.env"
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
            retries={
                "max_attempts": 3,
                "mode": "standard",
            },
        ),
    )


def ensure_bucket(s3_client):
    s3_client.head_bucket(Bucket=BUCKET_NAME)

    print(
        f"[PASS] S3 bucket available: {BUCKET_NAME}"
    )


# ============================================================
# KAFKA CONSUMER
# ============================================================

def build_consumer(group_id):
    return Consumer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": group_id,
        "client.id": "aether-day2-bronze-consumer",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
        "max.poll.interval.ms": 300000,
        "session.timeout.ms": 45000,
    })


# ============================================================
# GENERIC OBJECT PERSISTENCE AND VERIFICATION
# ============================================================

def upload_and_verify(
    s3_client,
    topic,
    partition,
    records,
    storage_prefix,
):
    """
    Write JSONL records to Silo and independently verify:

    1. Object upload.
    2. Remote ContentLength.
    3. SHA-256 metadata.
    4. SHA-256 of downloaded remote content.

    This function is shared by Bronze and quarantine storage.
    """

    if not records:
        raise ValueError(
            "Cannot upload an empty record batch."
        )

    first_offset = records[0]["kafka"]["offset"]
    last_offset = records[-1]["kafka"]["offset"]

    object_key = (
        f"{storage_prefix.rstrip(chr(47))}/"
        f"topic={topic}/"
        f"partition={partition}/"
        f"batch-{first_offset:020d}-{last_offset:020d}.jsonl"
    )

    body = (
        "\n".join(
            json.dumps(
                record,
                separators=(",", ":"),
                sort_keys=True,
            )
            for record in records
        ) + "\n"
    ).encode("utf-8")

    digest = sha256_bytes(body)

    # --------------------------------------------------------
    # 1. Upload
    # --------------------------------------------------------

    s3_client.put_object(
        Bucket=BUCKET_NAME,
        Key=object_key,
        Body=body,
        ContentType="application/x-ndjson",
        Metadata={
            "sha256": digest,
            "topic": topic,
            "partition": str(partition),
            "first_offset": str(first_offset),
            "last_offset": str(last_offset),
            "record_count": str(len(records)),
        },
    )

    # --------------------------------------------------------
    # 2. Verify remote object metadata and size
    # --------------------------------------------------------

    head = s3_client.head_object(
        Bucket=BUCKET_NAME,
        Key=object_key,
    )

    remote_size = head["ContentLength"]

    remote_metadata_hash = (
        head.get("Metadata", {}).get("sha256", "")
    )

    # --------------------------------------------------------
    # 3. Independently download and hash remote content
    # --------------------------------------------------------

    response = s3_client.get_object(
        Bucket=BUCKET_NAME,
        Key=object_key,
    )

    try:
        remote_digest = sha256_bytes(
            response["Body"].read()
        )

    finally:
        response["Body"].close()

    # --------------------------------------------------------
    # 4. Verification checks
    # --------------------------------------------------------

    if remote_size != len(body):
        raise RuntimeError(
            f"Object size verification failed: {object_key}"
        )

    if (
        remote_metadata_hash != digest
        or remote_digest != digest
    ):
        raise RuntimeError(
            f"SHA-256 verification failed: {object_key}"
        )

    valid_count = sum(
        record["validation"]["status"] == "PASS"
        for record in records
    )

    invalid_count = sum(
        record["validation"]["status"] == "INVALID"
        for record in records
    )

    return {
        "object_key": object_key,
        "topic": topic,
        "partition": partition,
        "first_offset": first_offset,
        "last_offset": last_offset,
        "record_count": len(records),
        "valid_count": valid_count,
        "invalid_count": invalid_count,
        "size_bytes": len(body),
        "sha256": digest,
        "size_verified": True,
        "content_verified": True,
    }


# ============================================================
# QUARANTINE PERSISTENCE
# ============================================================

def upload_quarantine_and_verify(
    s3_client,
    topic,
    partition,
    invalid_records,
    quarantine_prefix,
):
    """
    Persist invalid records to a dedicated Silo quarantine prefix.

    The original record wrapper is retained, including:

    - Kafka topic.
    - Kafka partition.
    - Kafka offset.
    - Kafka message key.
    - Kafka timestamp.
    - Ingestion timestamp.
    - Original raw payload.
    - Payload encoding.
    - Validation errors.

    The same remote size and SHA-256 verification used by
    Bronze is applied to quarantine objects.
    """

    if not invalid_records:
        return None

    result = upload_and_verify(
        s3_client,
        topic,
        partition,
        invalid_records,
        quarantine_prefix,
    )

    result["storage_type"] = "quarantine"

    return result


# ============================================================
# KAFKA OFFSET COMMIT
# ============================================================

def commit_partition_offset(
    consumer,
    topic,
    partition,
    last_offset,
):
    """
    Commit the next Kafka offset synchronously.

    This function must only be called after all required
    Silo writes have passed verification.
    """

    result = consumer.commit(
        offsets=[
            TopicPartition(
                topic,
                partition,
                last_offset + 1,
            )
        ],
        asynchronous=False,
    )

    if result is None:
        raise RuntimeError(
            f"No commit result for {topic} partition {partition}"
        )

    for committed_partition in result:
        if committed_partition.error is not None:
            raise RuntimeError(
                f"Offset commit failed for {topic} "
                f"partition {partition}: "
                f"{committed_partition.error}"
            )


# ============================================================
# PARTITION BATCH FLUSH
# ============================================================

def flush_partition(
    consumer,
    s3_client,
    buffers,
    topic,
    partition,
    report,
):
    """
    Flush one topic-partition batch.

    Required order:

    1. Persist all records to Bronze.
    2. Verify Bronze remotely.
    3. Identify invalid records.
    4. Persist invalid records to quarantine.
    5. Verify quarantine remotely.
    6. Commit Kafka offset.
    7. Update report counters.
    8. Execute interruption-test hook if configured.

    If either required storage write or verification fails,
    Kafka offsets remain uncommitted.
    """

    key = (topic, partition)

    batch = buffers.get(key)

    if not batch or not batch["records"]:
        return

    records = batch["records"]

    last_offset = records[-1]["kafka"]["offset"]

    # --------------------------------------------------------
    # STEP 1: Persist and verify every record in Bronze
    # --------------------------------------------------------

    bronze_result = upload_and_verify(
        s3_client,
        topic,
        partition,
        records,
        report["storage_prefix"],
    )

    # --------------------------------------------------------
    # STEP 2: Identify invalid records
    # --------------------------------------------------------

    invalid_records = [
        record
        for record in records
        if record["validation"]["status"] != "PASS"
    ]

    # --------------------------------------------------------
    # STEP 3: Persist and verify invalid records
    # --------------------------------------------------------

    quarantine_result = None

    if invalid_records:
        quarantine_result = upload_quarantine_and_verify(
            s3_client,
            topic,
            partition,
            invalid_records,
            report["quarantine_prefix"],
        )

    # --------------------------------------------------------
    # STEP 4: Commit only after all required writes succeed
    # --------------------------------------------------------

    commit_partition_offset(
        consumer,
        topic,
        partition,
        last_offset,
    )

    # --------------------------------------------------------
    # STEP 5: Update report after successful commit
    # --------------------------------------------------------

    report["objects"].append(bronze_result)

    report["persisted_records"] += len(records)

    report["valid_records"] += bronze_result["valid_count"]

    report["invalid_records"] += bronze_result["invalid_count"]

    report["committed_partitions"] += 1

    if quarantine_result is not None:
        report["quarantine_objects"].append(
            quarantine_result
        )

        report["quarantined_records"] += len(invalid_records)

    report["topic_counts"][topic] += len(records)

    report["topic_valid"][topic] += bronze_result["valid_count"]

    report["topic_invalid"][topic] += bronze_result["invalid_count"]

    print(
        f"[PASS] Persisted {len(records)} Bronze records: "
        f"{topic} partition={partition} "
        f"offsets={records[0]['kafka']['offset']}-{last_offset}"
    )

    if quarantine_result is not None:
        print(
            f"[PASS] Quarantined {len(invalid_records)} invalid records: "
            f"{topic} partition={partition} "
            f"object={quarantine_result['object_key']}"
        )

    del buffers[key]

    # --------------------------------------------------------
    # STEP 6: Preserve the interruption-test hook
    # --------------------------------------------------------

    # This runs only after successful persistence and commit.

    pause_after = report.get("pause_after_batches", 0)

    if (
        pause_after > 0
        and report["committed_partitions"] == pause_after
    ):
        pause_seconds = report["pause_seconds"]

        print(
            f"\n[TEST PAUSE] {pause_after} batch(es) committed. "
            f"Pausing for {pause_seconds} seconds. "
            "Press Ctrl+C now to simulate consumer interruption."
        )

        time.sleep(pause_seconds)


# ============================================================
# MAIN CONSUMER APPLICATION
# ============================================================

def main():

    parser = argparse.ArgumentParser(
        description=(
            "Consume AETHER Kafka events and persist them to Silo "
            "with separate invalid-event quarantine storage."
        )
    )

    parser.add_argument(
        "--max-messages",
        type=int,
        default=10000,
    )

    parser.add_argument(
        "--batch-size",
        type=int,
        default=500,
    )

    parser.add_argument(
        "--flush-interval",
        type=float,
        default=5.0,
    )

    parser.add_argument(
        "--storage-prefix",
        default="events/kafka/",
    )

    parser.add_argument(
        "--quarantine-prefix",
        default="events/quarantine/",
        help="Silo prefix for invalid events.",
    )

    parser.add_argument(
        "--report-name",
        default="day2_kafka_consumer_report.json",
    )

    parser.add_argument(
        "--group-id",
        default="aether-day2-bronze-consumer-v1",
    )

    parser.add_argument(
        "--pause-after-batches",
        type=int,
        default=0,
        help=(
            "Test only: pause after this many "
            "successfully committed batches."
        ),
    )

    parser.add_argument(
        "--pause-seconds",
        type=int,
        default=300,
        help=(
            "Test only: duration of the pause "
            "after the selected batch."
        ),
    )

    args = parser.parse_args()

    # --------------------------------------------------------
    # ARGUMENT VALIDATION
    # --------------------------------------------------------

    if args.max_messages <= 0 or args.batch_size <= 0:
        raise ValueError(
            "Message limit and batch size must be positive."
        )

    if args.flush_interval <= 0:
        raise ValueError(
            "Flush interval must be positive."
        )

    if args.pause_after_batches < 0:
        raise ValueError(
            "Pause-after-batches cannot be negative."
        )

    if args.pause_seconds <= 0:
        raise ValueError(
            "Pause duration must be positive."
        )

    if (
        Path(args.report_name).name != args.report_name
        or not args.report_name.endswith(".json")
    ):
        raise ValueError(
            "Report name must be a simple .json filename."
        )

    bronze_prefix = validate_storage_prefix(
        args.storage_prefix,
        "Storage prefix",
    )

    quarantine_prefix = validate_storage_prefix(
        args.quarantine_prefix,
        "Quarantine prefix",
    )

    validate_prefix_separation(
        bronze_prefix,
        quarantine_prefix,
    )

    # --------------------------------------------------------
    # STARTUP INFORMATION
    # --------------------------------------------------------

    print(
        "\n========== AETHER KAFKA CONSUMER =========="
    )

    print(
        f"Bootstrap servers: {BOOTSTRAP_SERVERS}"
    )

    print(
        f"Consumer group: {args.group_id}"
    )

    print(
        f"Topics: {len(TOPICS)}"
    )

    print(
        f"Maximum messages: {args.max_messages}"
    )

    print(
        f"Batch size per partition: {args.batch_size}"
    )

    print(
        f"Flush interval: {args.flush_interval}s"
    )

    print(
        f"S3 bucket: {BUCKET_NAME}"
    )

    print(
        f"S3 storage prefix: {bronze_prefix}"
    )

    print(
        f"S3 quarantine prefix: {quarantine_prefix}"
    )

    print(
        f"Report name: {args.report_name}"
    )

    # --------------------------------------------------------
    # INITIALIZE DEPENDENCIES
    # --------------------------------------------------------

    validators = load_validators()

    s3_client = create_s3_client()

    ensure_bucket(s3_client)

    consumer = build_consumer(args.group_id)

    consumer.subscribe(list(TOPICS.keys()))

    buffers = {}

    # --------------------------------------------------------
    # EXECUTION REPORT
    # --------------------------------------------------------

    report = {
        "project": "AETHER",
        "stage": "day2_kafka_to_silo_consumer",
        "run_timestamp_utc": utc_now(),
        "bootstrap_servers": BOOTSTRAP_SERVERS,
        "consumer_group": args.group_id,
        "bucket": BUCKET_NAME,

        "storage_prefix": bronze_prefix,
        "quarantine_prefix": quarantine_prefix,

        "target_messages": args.max_messages,
        "batch_size_per_partition": args.batch_size,

        "pause_after_batches": args.pause_after_batches,
        "pause_seconds": args.pause_seconds,

        "records_consumed": 0,
        "persisted_records": 0,

        "valid_records": 0,
        "invalid_records": 0,

        "quarantined_records": 0,

        "committed_partitions": 0,

        "topic_counts": Counter(),
        "topic_valid": Counter(),
        "topic_invalid": Counter(),

        "objects": [],
        "quarantine_objects": [],
    }

    started = time.monotonic()

    last_message_time = started

    fatal_error = None

    print(
        "\n========== CONSUMPTION STARTED =========="
    )

    # ========================================================
    # CONSUMPTION LOOP
    # ========================================================

    try:

        while report["records_consumed"] < args.max_messages:

            message = consumer.poll(timeout=1.0)

            now = time.monotonic()

            # ------------------------------------------------
            # Handle empty poll
            # ------------------------------------------------

            if message is None:

                if now - last_message_time > 60:
                    raise TimeoutError(
                        "No Kafka messages received for 60 seconds."
                    )

            # ------------------------------------------------
            # Handle Kafka error
            # ------------------------------------------------

            elif message.error():

                raise KafkaException(message.error())

            # ------------------------------------------------
            # Process Kafka event
            # ------------------------------------------------

            else:

                last_message_time = now

                topic = message.topic()

                partition = message.partition()

                offset = message.offset()

                if topic not in validators:
                    raise RuntimeError(
                        f"Unexpected topic: {topic}"
                    )

                # --------------------------------------------
                # Validate original Kafka payload
                # --------------------------------------------

                validation = validate_payload(
                    topic,
                    message.value(),
                    validators,
                )

                timestamp_type, timestamp_ms = (
                    message.timestamp()
                )

                key_bytes = message.key()

                # --------------------------------------------
                # Build raw ingestion record
                # --------------------------------------------

                record = {
                    "kafka": {
                        "topic": topic,
                        "partition": partition,
                        "offset": offset,

                        "key": (
                            key_bytes.decode(
                                "utf-8",
                                errors="replace",
                            )
                            if key_bytes is not None
                            else None
                        ),

                        "timestamp_type": timestamp_type,
                        "timestamp_ms": timestamp_ms,
                    },

                    "ingestion": {
                        "consumed_at_utc": utc_now(),
                    },

                    "validation": {
                        "status": validation["status"],
                        "errors": validation["errors"],
                    },

                    "raw_payload": validation["raw_payload"],

                    "payload_encoding": validation["payload_encoding"],
                }

                # --------------------------------------------
                # Add record to partition buffer
                # --------------------------------------------

                buffer_key = (topic, partition)

                if buffer_key not in buffers:

                    buffers[buffer_key] = {
                        "records": [],
                        "created_at": now,
                    }

                buffers[buffer_key]["records"].append(record)

                report["records_consumed"] += 1

                # --------------------------------------------
                # Flush when batch size is reached
                # --------------------------------------------

                if (
                    len(buffers[buffer_key]["records"])
                    >= args.batch_size
                ):

                    flush_partition(
                        consumer,
                        s3_client,
                        buffers,
                        topic,
                        partition,
                        report,
                    )

            # ------------------------------------------------
            # Flush aged batches
            # ------------------------------------------------

            now = time.monotonic()

            aged_keys = [
                key
                for key, batch in buffers.items()
                if now - batch["created_at"] >= args.flush_interval
            ]

            for topic, partition in aged_keys:

                flush_partition(
                    consumer,
                    s3_client,
                    buffers,
                    topic,
                    partition,
                    report,
                )

        # ====================================================
        # FINAL BATCH FLUSH
        # ====================================================

        print(
            "\n========== FINAL BATCH FLUSH =========="
        )

        for topic, partition in list(buffers.keys()):

            flush_partition(
                consumer,
                s3_client,
                buffers,
                topic,
                partition,
                report,
            )

        # ----------------------------------------------------
        # FINAL PERSISTENCE CHECKS
        # ----------------------------------------------------

        if (
            report["persisted_records"]
            != report["records_consumed"]
        ):

            raise RuntimeError(
                "Consumed and persisted record counts do not match."
            )

        if report["records_consumed"] != args.max_messages:

            raise RuntimeError(
                "Consumer did not reach the requested message count."
            )

        if (
            report["invalid_records"]
            != report["quarantined_records"]
        ):

            raise RuntimeError(
                "Invalid and quarantined record counts do not match."
            )

        quarantine_object_records = sum(
            obj["record_count"]
            for obj in report["quarantine_objects"]
        )

        if (
            quarantine_object_records
            != report["quarantined_records"]
        ):

            raise RuntimeError(
                "Quarantine object counts do not match quarantined records."
            )

        bronze_object_records = sum(
            obj["record_count"]
            for obj in report["objects"]
        )

        if (
            bronze_object_records
            != report["persisted_records"]
        ):

            raise RuntimeError(
                "Bronze object counts do not match persisted records."
            )

    # ========================================================
    # ERROR HANDLING
    # ========================================================

    except KeyboardInterrupt:

        fatal_error = (
            "Interrupted by user. "
            "Unflushed records remain uncommitted."
        )

        print(
            f"\n[WARNING] {fatal_error}"
        )

    except Exception as exc:

        fatal_error = str(exc)

        print(
            f"\n[FAIL] Consumer error: {fatal_error}"
        )

    # ========================================================
    # FINALIZATION AND REPORTING
    # ========================================================

    finally:

        consumer.close()

        elapsed = time.monotonic() - started

        report["elapsed_seconds"] = round(
            elapsed,
            3,
        )

        report["records_per_second"] = (
            round(
                report["persisted_records"] / elapsed,
                2,
            )
            if elapsed > 0
            else 0
        )

        report["completed_at_utc"] = utc_now()

        report["errors"] = (
            [fatal_error]
            if fatal_error
            else []
        )

        report["topic_counts"] = dict(
            report["topic_counts"]
        )

        report["topic_valid"] = dict(
            report["topic_valid"]
        )

        report["topic_invalid"] = dict(
            report["topic_invalid"]
        )

        # ----------------------------------------------------
        # Save execution manifest
        # ----------------------------------------------------

        MANIFEST_DIR.mkdir(
            parents=True,
            exist_ok=True,
        )

        report_path = (
            MANIFEST_DIR / args.report_name
        )

        report_path.write_text(
            json.dumps(
                report,
                indent=4,
            ),
            encoding="utf-8",
        )

        # ----------------------------------------------------
        # Print summary
        # ----------------------------------------------------

        print(
            "\n========== CONSUMER SUMMARY =========="
        )

        print(
            f"Consumed: {report['records_consumed']}"
        )

        print(
            f"Persisted: {report['persisted_records']}"
        )

        print(
            f"Valid: {report['valid_records']}"
        )

        print(
            f"Invalid: {report['invalid_records']}"
        )

        print(
            f"Quarantined: {report['quarantined_records']}"
        )

        print(
            f"Verified Bronze objects: {len(report['objects'])}"
        )

        print(
            f"Verified quarantine objects: "
            f"{len(report['quarantine_objects'])}"
        )

        print(
            f"Committed partition batches: "
            f"{report['committed_partitions']}"
        )

        print(
            f"Elapsed seconds: {report['elapsed_seconds']}"
        )

        print(
            f"Persisted records/sec: "
            f"{report['records_per_second']}"
        )

        print(
            f"Report: {report_path}"
        )

        # ----------------------------------------------------
        # Final status
        # ----------------------------------------------------

        if fatal_error:

            print(
                "[FAIL] Consumer did not complete successfully."
            )

        elif (
            report["persisted_records"] == args.max_messages
            and report["invalid_records"] == 0
            and report["quarantined_records"] == 0
        ):

            print(
                "[PASS] All requested events persisted and verified. "
                "No quarantine records."
            )

        elif (
            report["persisted_records"] == args.max_messages
            and report["invalid_records"]
            == report["quarantined_records"]
        ):

            print(
                "[PASS WITH QUARANTINE] All events persisted; "
                "all invalid records were separately quarantined."
            )

        else:

            fatal_error = (
                "Persistence and quarantine counts are inconsistent."
            )

            report["errors"] = [fatal_error]

            # Persist the failure status in the report.
            report_path.write_text(
                json.dumps(report, indent=4),
                encoding="utf-8",
            )

            print(
                f"[FAIL] {fatal_error}"
            )

    return 1 if fatal_error else 0


# ============================================================
# APPLICATION ENTRY POINT
# ============================================================

if __name__ == "__main__":

    try:
        sys.exit(main())

    except Exception as error:

        print(
            f"\n[FATAL] Consumer startup failed: {error}"
        )

        sys.exit(1)
