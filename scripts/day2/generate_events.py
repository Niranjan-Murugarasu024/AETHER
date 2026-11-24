
import argparse
import csv
import hashlib
import json
import random
import uuid

from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
ZONE_FILE = ROOT / "data" / "reference" / "taxi_zone_lookup.csv"
DEFAULT_OUTPUT = ROOT / "data" / "raw" / "events" / "generated"

NAMESPACE = uuid.UUID("a9c48e7c-7b89-4e3b-a7d0-8a54b81d0e21")

TOPICS = (
    "vehicle.telemetry.v1",
    "trip.lifecycle.v1",
    "fare.payment.v1",
)


def load_zone_ids():
    if not ZONE_FILE.exists():
        raise FileNotFoundError(f"Taxi zone reference not found: {ZONE_FILE}")

    with ZONE_FILE.open("r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)

        if not reader.fieldnames or "LocationID" not in reader.fieldnames:
            raise ValueError("Taxi zone CSV must contain LocationID")

        zone_ids = sorted({
            int(row["LocationID"])
            for row in reader
            if row.get("LocationID", "").strip()
        })

    if not zone_ids:
        raise ValueError("No valid taxi zone IDs found")

    return zone_ids


def iso_utc(value):
    return value.astimezone(timezone.utc).isoformat(
        timespec="milliseconds"
    ).replace("+00:00", "Z")


def make_event_id(seed, topic, index):
    identity = f"{seed}:{topic}:{index}"
    return str(uuid.uuid5(NAMESPACE, identity))


def make_common_fields(seed, topic, index, event_time):
    return {
        "event_id": make_event_id(seed, topic, index),
        "event_type": topic.removesuffix(".v1"),
        "schema_version": "1.0.0",
        "event_timestamp": iso_utc(event_time),
        "produced_at": iso_utc(event_time + timedelta(milliseconds=250)),
    }


def generate_telemetry(rng, zones, seed, index, event_time):
    topic = "vehicle.telemetry.v1"
    event = make_common_fields(seed, topic, index, event_time)

    trip_number = index // 3 + 1
    status = rng.choice(["AVAILABLE", "ON_TRIP", "OFFLINE"])

    event.update({
        "vehicle_id": f"VEH-{rng.randint(1, 5000):06d}",
        "latitude": round(rng.uniform(40.50, 40.92), 6),
        "longitude": round(rng.uniform(-74.25, -73.70), 6),
        "speed_kmh": round(rng.uniform(0, 90), 2),
        "heading": round(rng.uniform(0, 359.99), 2),
        "status": status,
        "zone_id": rng.choice(zones) if rng.random() > 0.05 else None,
        "trip_id": (
            f"TRIP-{trip_number:010d}"
            if status == "ON_TRIP"
            else None
        ),
    })

    return event


def generate_lifecycle(rng, zones, seed, index, event_time):
    topic = "trip.lifecycle.v1"
    event = make_common_fields(seed, topic, index, event_time)

    trip_number = index // 3 + 1

    event.update({
        "trip_id": f"TRIP-{trip_number:010d}",
        "vehicle_id": f"VEH-{rng.randint(1, 5000):06d}",
        "event_status": rng.choice([
            "REQUESTED",
            "ACCEPTED",
            "PICKED_UP",
            "COMPLETED",
            "CANCELLED",
        ]),
        "pickup_zone_id": rng.choice(zones),
        "dropoff_zone_id": rng.choice(zones),
    })

    return event


def generate_payment(rng, zones, seed, index, event_time):
    topic = "fare.payment.v1"
    event = make_common_fields(seed, topic, index, event_time)

    trip_number = index // 3 + 1
    fare = round(rng.uniform(5, 150), 2)
    tip = round(rng.uniform(0, 30), 2)

    event.update({
        "trip_id": f"TRIP-{trip_number:010d}",
        "payment_id": f"PAY-{trip_number:010d}",
        "payment_method": rng.choice(["CASH", "CARD", "WALLET"]),
        "fare_amount": fare,
        "tip_amount": tip,
        "total_amount": round(fare + tip, 2),
        "currency": "USD",
        "payment_status": rng.choice([
            "INITIATED",
            "AUTHORIZED",
            "CAPTURED",
            "FAILED",
            "REFUNDED",
        ]),
    })

    return event


GENERATORS = {
    "vehicle.telemetry.v1": generate_telemetry,
    "trip.lifecycle.v1": generate_lifecycle,
    "fare.payment.v1": generate_payment,
}


def sha256_file(path):
    digest = hashlib.sha256()

    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def generate_events(total_events, seed, start_time, output_dir):
    if total_events < 1:
        raise ValueError("Event count must be greater than zero")

    rng = random.Random(seed)
    zones = load_zone_ids()

    start = datetime.fromisoformat(
        start_time.replace("Z", "+00:00")
    )

    if start.tzinfo is None:
        raise ValueError("Start time must include a timezone")

    start = start.astimezone(timezone.utc)

    output_dir.mkdir(parents=True, exist_ok=True)

    files = {
        topic: (output_dir / f"{topic}.jsonl").open(
            "w", encoding="utf-8", newline="\n"
        )
        for topic in TOPICS
    }

    counts = Counter()

    try:
        for index in range(total_events):
            topic = TOPICS[index % len(TOPICS)]
            generator = GENERATORS[topic]

            event = generator(
                rng,
                zones,
                seed,
                index,
                start + timedelta(seconds=index),
            )

            files[topic].write(
                json.dumps(event, separators=(",", ":"), sort_keys=True)
                + "\n"
            )

            counts[topic] += 1

    finally:
        for file in files.values():
            file.close()

    manifest = {
        "project": "AETHER",
        "generator_version": "1.0.0",
        "seed": seed,
        "total_events": total_events,
        "start_time": iso_utc(start),
        "zone_reference_count": len(zones),
        "topic_counts": dict(counts),
        "files": {
            topic: {
                "path": f"{topic}.jsonl",
                "sha256": sha256_file(
                    output_dir / f"{topic}.jsonl"
                ),
            }
            for topic in TOPICS
        },
    }

    manifest_path = output_dir / "generation_manifest.json"

    manifest_path.write_text(
        json.dumps(manifest, indent=2),
        encoding="utf-8",
    )

    return manifest


def main():
    parser = argparse.ArgumentParser(
        description="Generate deterministic AETHER mobility events."
    )

    parser.add_argument("--events", type=int, default=10000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--start-time",
        default="2026-11-24T00:00:00Z",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT,
    )

    args = parser.parse_args()

    manifest = generate_events(
        total_events=args.events,
        seed=args.seed,
        start_time=args.start_time,
        output_dir=args.output_dir,
    )

    print("\n========== AETHER EVENT GENERATION ==========")
    print(f"Total events: {manifest['total_events']}")
    print(f"Seed: {manifest['seed']}")
    print(f"Taxi zones loaded: {manifest['zone_reference_count']}")

    for topic, count in manifest["topic_counts"].items():
        print(f"{topic}: {count}")

    print("\n========== OUTPUT CHECKSUMS ==========")

    for topic, details in manifest["files"].items():
        print(f"{topic}: {details['sha256']}")

    print("\nGeneration completed successfully.")
    print(f"Output: {args.output_dir}")


if __name__ == "__main__":
    main()
