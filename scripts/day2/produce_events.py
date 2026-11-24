
import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import KafkaException, Producer
from jsonschema import Draft202012Validator, FormatChecker


ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "data" / "raw" / "events" / "generated"
SCHEMA_DIR = ROOT / "config" / "schemas"
MANIFEST_FILE = DATA_DIR / "generation_manifest.json"
REPORT_FILE = ROOT / "data" / "manifests" / "day2_kafka_producer_report.json"

TOPIC_SCHEMAS = {
    "vehicle.telemetry.v1": "vehicle_telemetry_v1.json",
    "trip.lifecycle.v1": "trip_lifecycle_v1.json",
    "fare.payment.v1": "fare_payment_v1.json",
}

MAX_REPORTED_ERRORS = 20


def load_json(path):
    with path.open("r", encoding="utf-8") as file:
        return json.load(file)


def load_validators():
    validators = {}

    for topic, schema_name in TOPIC_SCHEMAS.items():
        schema = load_json(SCHEMA_DIR / schema_name)
        Draft202012Validator.check_schema(schema)

        validators[topic] = Draft202012Validator(
            schema,
            format_checker=FormatChecker(),
        )

    return validators


def get_message_key(topic, event):
    if topic == "vehicle.telemetry.v1":
        return event["vehicle_id"]

    if topic == "trip.lifecycle.v1":
        return event["trip_id"]

    if topic == "fare.payment.v1":
        return event["trip_id"]

    raise ValueError(f"Unsupported Kafka topic: {topic}")


def preflight_validation(validators, manifest):
    print("\n========== PRODUCER PREFLIGHT ==========")

    total_records = 0
    seen_event_ids = set()
    errors = []

    expected_counts = manifest.get("topic_counts", {})

    for topic in TOPIC_SCHEMAS:
        file_path = DATA_DIR / f"{topic}.jsonl"

        if not file_path.exists():
            raise FileNotFoundError(f"Missing input file: {file_path}")

        topic_count = 0

        with file_path.open("r", encoding="utf-8") as file:
            for line_number, line in enumerate(file, start=1):
                if not line.strip():
                    continue

                try:
                    event = json.loads(line)
                except json.JSONDecodeError as exc:
                    errors.append(
                        f"{topic}, line {line_number}: invalid JSON: {exc}"
                    )
                    continue

                topic_count += 1

                validation_errors = list(
                    validators[topic].iter_errors(event)
                )

                if validation_errors:
                    errors.append(
                        f"{topic}, line {line_number}: "
                        f"{validation_errors[0].message}"
                    )

                expected_type = topic.removesuffix(".v1")
                if event.get("event_type") != expected_type:
                    errors.append(
                        f"{topic}, line {line_number}: "
                        f"event_type does not match topic"
                    )

                event_id = event.get("event_id")
                if not event_id:
                    errors.append(
                        f"{topic}, line {line_number}: missing event_id"
                    )
                elif event_id in seen_event_ids:
                    errors.append(
                        f"{topic}, line {line_number}: duplicate event_id"
                    )
                else:
                    seen_event_ids.add(event_id)

                try:
                    get_message_key(topic, event)
                except (KeyError, ValueError) as exc:
                    errors.append(
                        f"{topic}, line {line_number}: invalid message key: {exc}"
                    )

                if len(errors) >= MAX_REPORTED_ERRORS:
                    break

        expected = expected_counts.get(topic)

        print(
            f"{topic}: actual={topic_count}, manifest={expected}"
        )

        if topic_count != expected:
            errors.append(
                f"{topic}: expected {expected} records, found {topic_count}"
            )

        total_records += topic_count

        if len(errors) >= MAX_REPORTED_ERRORS:
            break

    expected_total = manifest.get("total_events")

    if total_records != expected_total:
        errors.append(
            f"Total record mismatch: expected {expected_total}, "
            f"found {total_records}"
        )

    if errors:
        print("\n[FAIL] Producer preflight failed:")
        for error in errors[:MAX_REPORTED_ERRORS]:
            print(f"[ERROR] {error}")
        raise ValueError("Input data failed producer preflight.")

    print(f"[PASS] {total_records} records passed producer preflight.")
    return total_records


def percentile(values, percent):
    if not values:
        return None

    ordered = sorted(values)
    index = round((percent / 100) * (len(ordered) - 1))
    return round(ordered[index], 3)


def produce_events(args):
    if not MANIFEST_FILE.exists():
        raise FileNotFoundError(f"Missing manifest: {MANIFEST_FILE}")

    manifest = load_json(MANIFEST_FILE)
    validators = load_validators()

    expected_total = preflight_validation(validators, manifest)

    stats = {
        "delivered": 0,
        "failed": 0,
        "latencies_ms": [],
        "errors": [],
        "topic_delivered": {topic: 0 for topic in TOPIC_SCHEMAS},
    }

    producer_config = {
        "bootstrap.servers": args.bootstrap_servers,
        "client.id": "aether-day2-producer",
        "acks": "all",
        "enable.idempotence": True,
        "max.in.flight.requests.per.connection": 5,
        "compression.type": args.compression,
        "batch.size": args.batch_size,
        "linger.ms": args.linger_ms,
        "message.timeout.ms": 120000,
    }

    print("\n========== KAFKA PRODUCER CONFIGURATION ==========")
    print(f"Bootstrap servers: {args.bootstrap_servers}")
    print("Acknowledgements: all")
    print("Idempotence: enabled")
    print(f"Compression: {args.compression}")
    print(f"Batch size: {args.batch_size} bytes")
    print(f"Linger: {args.linger_ms} ms")
    print(f"Expected records: {expected_total}")

    try:
        producer = Producer(producer_config)
    except KafkaException as exc:
        raise RuntimeError(f"Could not create Kafka producer: {exc}") from exc

    def make_delivery_callback(queued_at):
        def on_delivery(error, message):
            latency_ms = (time.perf_counter() - queued_at) * 1000
            stats["latencies_ms"].append(latency_ms)

            if error is not None:
                stats["failed"] += 1

                if len(stats["errors"]) < MAX_REPORTED_ERRORS:
                    stats["errors"].append(str(error))
                return

            stats["delivered"] += 1
            stats["topic_delivered"][message.topic()] += 1

        return on_delivery

    started_at = time.perf_counter()
    flush_remaining = None

    try:
        for topic in TOPIC_SCHEMAS:
            file_path = DATA_DIR / f"{topic}.jsonl"

            print(f"\nPublishing: {topic}")

            with file_path.open("r", encoding="utf-8") as file:
                for line_number, line in enumerate(file, start=1):
                    if not line.strip():
                        continue

                    event = json.loads(line)

                    validation_errors = list(
                        validators[topic].iter_errors(event)
                    )

                    if validation_errors:
                        raise ValueError(
                            f"Record changed or became invalid: "
                            f"{topic}, line {line_number}: "
                            f"{validation_errors[0].message}"
                        )

                    key = get_message_key(topic, event)
                    value = json.dumps(
                        event,
                        separators=(",", ":"),
                        ensure_ascii=False,
                    ).encode("utf-8")

                    queued_at = time.perf_counter()
                    callback = make_delivery_callback(queued_at)

                    while True:
                        try:
                            producer.produce(
                                topic=topic,
                                key=key.encode("utf-8"),
                                value=value,
                                on_delivery=callback,
                            )
                            break
                        except BufferError:
                            producer.poll(0.5)

                    producer.poll(0)

                    submitted = (
                        stats["delivered"] + stats["failed"]
                    )

                    if submitted and submitted % 1000 == 0:
                        print(
                            f"Delivery callbacks received: {submitted}"
                        )

        print("\nWaiting for outstanding Kafka deliveries...")
        flush_remaining = producer.flush(120)

    finally:
        # Flush is attempted above. This poll allows pending callbacks
        # to be serviced if the main publishing loop raises an exception.
        producer.poll(0)

    elapsed_seconds = time.perf_counter() - started_at
    callback_total = stats["delivered"] + stats["failed"]

    report = {
        "project": "AETHER",
        "stage": "day2_kafka_producer",
        "run_timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "bootstrap_servers": args.bootstrap_servers,
        "producer_configuration": {
            "acks": "all",
            "enable_idempotence": True,
            "compression": args.compression,
            "batch_size_bytes": args.batch_size,
            "linger_ms": args.linger_ms,
        },
        "input": {
            "directory": str(DATA_DIR.relative_to(ROOT)),
            "expected_total_events": expected_total,
            "generation_seed": manifest.get("seed"),
        },
        "delivery": {
            "delivered": stats["delivered"],
            "failed": stats["failed"],
            "callbacks_received": callback_total,
            "flush_remaining": flush_remaining,
            "topic_delivered": stats["topic_delivered"],
        },
        "performance": {
            "elapsed_seconds": round(elapsed_seconds, 3),
            "delivered_events_per_second": round(
                stats["delivered"] / elapsed_seconds, 2
            ) if elapsed_seconds > 0 else 0,
            "delivery_latency_ms_p50": percentile(
                stats["latencies_ms"], 50
            ),
            "delivery_latency_ms_p95": percentile(
                stats["latencies_ms"], 95
            ),
            "delivery_latency_ms_max": round(
                max(stats["latencies_ms"]), 3
            ) if stats["latencies_ms"] else None,
        },
        "errors": stats["errors"],
    }

    REPORT_FILE.parent.mkdir(parents=True, exist_ok=True)

    with REPORT_FILE.open("w", encoding="utf-8") as file:
        json.dump(report, file, indent=2)

    print("\n========== KAFKA DELIVERY SUMMARY ==========")
    print(f"Expected events:       {expected_total}")
    print(f"Delivered:             {stats['delivered']}")
    print(f"Failed:                {stats['failed']}")
    print(f"Callbacks received:    {callback_total}")
    print(f"Outstanding at flush:  {flush_remaining}")
    print(f"Elapsed seconds:       {elapsed_seconds:.3f}")
    print(
        "Delivered events/sec: "
        f"{report['performance']['delivered_events_per_second']}"
    )
    print(
        "Delivery latency p50: "
        f"{report['performance']['delivery_latency_ms_p50']} ms"
    )
    print(
        "Delivery latency p95: "
        f"{report['performance']['delivery_latency_ms_p95']} ms"
    )

    for topic, count in stats["topic_delivered"].items():
        print(f"{topic}: {count} delivered")

    print(f"\nReport: {REPORT_FILE}")

    success = (
        stats["delivered"] == expected_total
        and stats["failed"] == 0
        and callback_total == expected_total
        and flush_remaining == 0
    )

    if success:
        print("\n[PASS] All events received successful Kafka delivery callbacks.")
        return 0

    print("\n[FAIL] Kafka delivery was incomplete. Inspect the report.")
    return 1


def parse_args():
    parser = argparse.ArgumentParser(
        description="Publish validated AETHER events to Kafka."
    )

    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9092",
    )
    parser.add_argument(
        "--compression",
        choices=["none", "gzip", "snappy", "lz4", "zstd"],
        default="zstd",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=32768,
    )
    parser.add_argument(
        "--linger-ms",
        type=int,
        default=10,
    )

    return parser.parse_args()


if __name__ == "__main__":
    try:
        sys.exit(produce_events(parse_args()))
    except Exception as exc:
        print(f"\n[FATAL] Kafka producer stopped: {exc}")
        sys.exit(1)
