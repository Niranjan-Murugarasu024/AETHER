
import hashlib
import json
import sys
import time
import uuid
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaException


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts" / "day2"))

import consume_events as pipeline


def check(condition, message):
    if not condition:
        raise RuntimeError(message)
    print(f"[PASS] {message}")


def make_event(index, invalid=False):
    now = datetime.now(timezone.utc).isoformat()

    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "vehicle.telemetry",
        "schema_version": "1.0.0",
        "event_timestamp": now,
        "produced_at": now,
        "vehicle_id": f"VEH-{index:06d}",
        "latitude": 95.0 if invalid else 40.7128,
        "longitude": -74.0060,
        "speed_kmh": 35.5,
        "heading": 180.0,
        "status": "AVAILABLE",
        "zone_id": 100,
        "trip_id": None,
    }


def create_test_topic(admin, topic):
    futures = admin.create_topics([
        NewTopic(
            topic,
            num_partitions=1,
            replication_factor=1,
        )
    ])

    futures[topic].result(timeout=20)

    metadata = admin.list_topics(
        topic=topic,
        timeout=10,
    )

    topic_metadata = metadata.topics.get(topic)

    check(
        topic_metadata is not None
        and topic_metadata.error is None,
        "Dedicated Kafka integration topic created.",
    )

    check(
        len(topic_metadata.partitions) == 1,
        "Integration topic has exactly one partition.",
    )


def produce_test_events(topic):
    producer = Producer({
        "bootstrap.servers": pipeline.BOOTSTRAP_SERVERS,
        "client.id": "aether-quarantine-integration-producer",
        "acks": "all",
        "enable.idempotence": True,
    })

    delivery_results = []

    events = [
        make_event(900001),
        make_event(900002),
        make_event(900003, invalid=True),
    ]

    for index, event in enumerate(events):
        payload = json.dumps(
            event,
            separators=(",", ":"),
        )

        producer.produce(
            topic,
            key=event["event_id"],
            value=payload.encode("utf-8"),
            on_delivery=lambda error, message: delivery_results.append(
                {
                    "error": str(error) if error else None,
                    "offset": message.offset() if message else None,
                    "partition": message.partition() if message else None,
                }
            ),
        )

        producer.poll(0)

    remaining = producer.flush(30)

    check(
        remaining == 0,
        "Producer delivery queue fully flushed.",
    )

    check(
        len(delivery_results) == 3,
        "All three delivery callbacks received.",
    )

    check(
        all(item["error"] is None for item in delivery_results),
        "All three Kafka messages delivered successfully.",
    )

    offsets = sorted(item["offset"] for item in delivery_results)

    check(
        offsets == [0, 1, 2],
        f"Kafka offsets are contiguous: {offsets}.",
    )

    return events


def consume_test_events(topic, group_id, validators):
    consumer = pipeline.build_consumer(group_id)

    consumer.subscribe([topic])

    records = []
    deadline = time.monotonic() + 45

    try:
        while len(records) < 3 and time.monotonic() < deadline:
            message = consumer.poll(1.0)

            if message is None:
                continue

            if message.error():
                raise KafkaException(message.error())

            check(
                message.topic() == topic,
                "Consumed message belongs to the dedicated test topic.",
            )

            check(
                message.partition() == 0,
                "Consumed message belongs to partition zero.",
            )

            validation = pipeline.validate_payload(
                "vehicle.telemetry.v1",
                message.value(),
                validators,
            )

            timestamp_type, timestamp_ms = message.timestamp()
            key_bytes = message.key()

            record = {
                "kafka": {
                    "topic": message.topic(),
                    "partition": message.partition(),
                    "offset": message.offset(),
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
                    "consumed_at_utc": pipeline.utc_now(),
                },
                "validation": {
                    "status": validation["status"],
                    "errors": validation["errors"],
                },
                "raw_payload": validation["raw_payload"],
                "payload_encoding": validation["payload_encoding"],
            }

            records.append(record)

        check(
            len(records) == 3,
            f"Consumed exactly three records; received {len(records)}.",
        )

        records.sort(
            key=lambda item: item["kafka"]["offset"]
        )

        offsets = [
            item["kafka"]["offset"]
            for item in records
        ]

        check(
            offsets == [0, 1, 2],
            f"Consumed offsets are contiguous: {offsets}.",
        )

        statuses = Counter(
            item["validation"]["status"]
            for item in records
        )

        check(
            statuses == {"PASS": 2, "INVALID": 1},
            f"Schema validation results: {dict(statuses)}.",
        )

        return consumer, records

    except Exception:
        consumer.close()
        raise


def verify_s3_prefix(s3_client, prefix):
    paginator = s3_client.get_paginator("list_objects_v2")

    objects = []

    for page in paginator.paginate(
        Bucket=pipeline.BUCKET_NAME,
        Prefix=prefix,
    ):
        objects.extend(page.get("Contents", []))

    check(
        len(objects) == 1,
        f"Exactly one Silo object exists under {prefix}.",
    )

    decoded_records = []

    for item in objects:
        response = s3_client.get_object(
            Bucket=pipeline.BUCKET_NAME,
            Key=item["Key"],
        )

        try:
            body = response["Body"].read()
        finally:
            response["Body"].close()

        digest = hashlib.sha256(body).hexdigest()

        metadata = s3_client.head_object(
            Bucket=pipeline.BUCKET_NAME,
            Key=item["Key"],
        )

        check(
            metadata["ContentLength"] == len(body),
            f"Remote object size verified: {item['Key']}.",
        )

        check(
            metadata.get("Metadata", {}).get("sha256") == digest,
            f"Remote SHA-256 metadata verified: {item['Key']}.",
        )

        lines = body.decode("utf-8").splitlines()

        decoded_records.extend(
            json.loads(line)
            for line in lines
            if line.strip()
        )

    return decoded_records


def main():
    run_id = datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%S"
    )

    topic = f"aether.quarantine.integration.{run_id}"
    group_id = f"aether-quarantine-integration-{run_id}"

    bronze_prefix = (
        f"events/integration-test/{run_id}/bronze/"
    )

    quarantine_prefix = (
        f"events/integration-test/{run_id}/quarantine/"
    )

    report_path = (
        pipeline.MANIFEST_DIR
        / f"day2_quarantine_integration_{run_id}.json"
    )

    consumer = None

    print("\n========== AETHER QUARANTINE INTEGRATION ==========")
    print(f"Kafka topic:       {topic}")
    print(f"Consumer group:    {group_id}")
    print(f"Bronze prefix:     {bronze_prefix}")
    print(f"Quarantine prefix: {quarantine_prefix}")

    admin = AdminClient({
        "bootstrap.servers": pipeline.BOOTSTRAP_SERVERS,
        "client.id": "aether-quarantine-integration-admin",
    })

    create_test_topic(admin, topic)

    validators = pipeline.load_validators()

    s3_client = pipeline.create_s3_client()
    pipeline.ensure_bucket(s3_client)

    normalized_bronze = pipeline.validate_storage_prefix(
        bronze_prefix,
        "Bronze integration prefix",
    )

    normalized_quarantine = pipeline.validate_storage_prefix(
        quarantine_prefix,
        "Quarantine integration prefix",
    )

    pipeline.validate_prefix_separation(
        normalized_bronze,
        normalized_quarantine,
    )

    check(
        True,
        "Bronze and quarantine prefixes are valid and separate.",
    )

    produce_test_events(topic)

    consumer, records = consume_test_events(
        topic,
        group_id,
        validators,
    )

    report = {
        "storage_prefix": normalized_bronze,
        "quarantine_prefix": normalized_quarantine,
        "records_consumed": len(records),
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
        "pause_after_batches": 0,
        "pause_seconds": 0,
    }

    buffers = {
        (topic, 0): {
            "records": records,
            "created_at": time.monotonic(),
        }
    }

    # Calls the real production flush function.
    # This performs real Silo writes, remote verification,
    # quarantine persistence, and synchronous Kafka commit.
    pipeline.flush_partition(
        consumer,
        s3_client,
        buffers,
        topic,
        0,
        report,
    )

    check(
        (topic, 0) not in buffers,
        "Successfully persisted batch removed from memory.",
    )

    check(
        report["persisted_records"] == 3,
        "Bronze persistence counter equals three.",
    )

    check(
        report["valid_records"] == 2,
        "Valid-event counter equals two.",
    )

    check(
        report["invalid_records"] == 1,
        "Invalid-event counter equals one.",
    )

    check(
        report["quarantined_records"] == 1,
        "Quarantine counter equals one.",
    )

    check(
        report["committed_partitions"] == 1,
        "Exactly one partition offset commit recorded.",
    )

    # ----------------------------------------------------
    # Independently inspect committed Kafka offset
    # ----------------------------------------------------

    committed = consumer.committed(
        [TopicPartition(topic, 0)],
        timeout=10,
    )

    committed_offset = committed[0].offset

    check(
        committed_offset == 3,
        f"Kafka committed next offset is 3 (actual: {committed_offset}).",
    )

    # ----------------------------------------------------
    # Independently download and inspect Silo objects
    # ----------------------------------------------------

    bronze_records = verify_s3_prefix(
        s3_client,
        normalized_bronze,
    )

    quarantine_records = verify_s3_prefix(
        s3_client,
        normalized_quarantine,
    )

    check(
        len(bronze_records) == 3,
        "Bronze contains all three original Kafka records.",
    )

    check(
        len(quarantine_records) == 1,
        "Quarantine contains exactly one invalid record.",
    )

    bronze_offsets = sorted(
        item["kafka"]["offset"]
        for item in bronze_records
    )

    check(
        bronze_offsets == [0, 1, 2],
        f"Bronze offsets match Kafka: {bronze_offsets}.",
    )

    quarantine_event = quarantine_records[0]

    check(
        quarantine_event["validation"]["status"] == "INVALID",
        "Quarantine record retains INVALID validation status.",
    )

    check(
        bool(quarantine_event["validation"]["errors"]),
        "Quarantine record retains schema validation errors.",
    )

    check(
        quarantine_event["kafka"]["offset"] == 2,
        "Quarantine record retains its original Kafka offset.",
    )

    check(
        sum(
            item["validation"]["status"] == "PASS"
            for item in bronze_records
        ) == 2,
        "Bronze retains both valid events.",
    )

    check(
        sum(
            item["validation"]["status"] == "INVALID"
            for item in bronze_records
        ) == 1,
        "Bronze also retains the invalid event.",
    )

    # ----------------------------------------------------
    # Save an auditable integration report
    # ----------------------------------------------------

    report_output = {
        "test": "day2_quarantine_integration",
        "run_id": run_id,
        "topic": topic,
        "consumer_group": group_id,
        "bronze_prefix": normalized_bronze,
        "quarantine_prefix": normalized_quarantine,
        "expected_records": 3,
        "consumed_records": len(records),
        "bronze_records": len(bronze_records),
        "quarantine_records": len(quarantine_records),
        "valid_records": report["valid_records"],
        "invalid_records": report["invalid_records"],
        "committed_offset": committed_offset,
        "bronze_objects": report["objects"],
        "quarantine_objects": report["quarantine_objects"],
        "status": "PASS",
        "completed_at_utc": datetime.now(timezone.utc).isoformat(),
    }

    report_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    report_path.write_text(
        json.dumps(
            report_output,
            indent=2,
            default=str,
        ),
        encoding="utf-8",
    )

    print("\n========== INTEGRATION SUMMARY ==========")
    print("Kafka messages produced:       3")
    print("Kafka messages consumed:       3")
    print("Bronze records verified:       3")
    print("Quarantine records verified:   1")
    print("Valid records:                 2")
    print("Invalid records:               1")
    print(f"Committed Kafka offset:        {committed_offset}")
    print("Remote Silo SHA-256 checks:    PASS")
    print("Remote Silo content checks:    PASS")
    print("Overall status:                PASS")
    print(f"Report: {report_path}")

    consumer.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print("\n[FAIL] Quarantine integration test failed.")
        print(f"Reason: {exc}")
        raise
