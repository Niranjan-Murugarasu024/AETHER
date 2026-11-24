
import json
import sys
from collections import Counter
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker


ROOT = Path(__file__).resolve().parents[2]
SCHEMA_DIR = ROOT / "config" / "schemas"
DATA_DIR = ROOT / "data" / "raw" / "events" / "generated"
REFERENCE_FILE = ROOT / "data" / "reference" / "taxi_zone_lookup.csv"
MANIFEST_FILE = DATA_DIR / "generation_manifest.json"

TOPIC_FILES = {
    "vehicle.telemetry.v1": "vehicle_telemetry_v1.json",
    "trip.lifecycle.v1": "trip_lifecycle_v1.json",
    "fare.payment.v1": "fare_payment_v1.json",
}

MAX_REPORTED_ERRORS = 20


def load_zone_ids():
    import csv

    with REFERENCE_FILE.open("r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)
        return {
            int(row["LocationID"])
            for row in reader
            if row.get("LocationID")
        }


def load_validators():
    validators = {}

    for topic, schema_name in TOPIC_FILES.items():
        schema_path = SCHEMA_DIR / schema_name

        with schema_path.open("r", encoding="utf-8") as file:
            schema = json.load(file)

        Draft202012Validator.check_schema(schema)

        validators[topic] = Draft202012Validator(
            schema,
            format_checker=FormatChecker(),
        )

    return validators


def validate():
    print("\n========== AETHER GENERATED EVENT VALIDATION ==========")

    if not MANIFEST_FILE.exists():
        raise FileNotFoundError(f"Manifest not found: {MANIFEST_FILE}")

    with MANIFEST_FILE.open("r", encoding="utf-8") as file:
        manifest = json.load(file)

    validators = load_validators()
    valid_zone_ids = load_zone_ids()

    seen_event_ids = set()
    counts = Counter()
    errors = []
    duplicate_ids = 0
    invalid_zones = 0
    schema_failures = 0
    parse_failures = 0
    wrong_topic_events = 0

    for topic, schema_name in TOPIC_FILES.items():
        file_path = DATA_DIR / f"{topic}.jsonl"

        if not file_path.exists():
            errors.append(f"Missing event file: {file_path}")
            continue

        with file_path.open("r", encoding="utf-8") as file:
            for line_number, line in enumerate(file, start=1):
                if not line.strip():
                    continue

                try:
                    event = json.loads(line)
                except json.JSONDecodeError as exc:
                    parse_failures += 1
                    if len(errors) < MAX_REPORTED_ERRORS:
                        errors.append(
                            f"{topic}, line {line_number}: invalid JSON: {exc}"
                        )
                    continue

                counts[topic] += 1

                validation_errors = list(
                    validators[topic].iter_errors(event)
                )

                if validation_errors:
                    schema_failures += 1
                    if len(errors) < MAX_REPORTED_ERRORS:
                        first_error = validation_errors[0]
                        errors.append(
                            f"{topic}, line {line_number}: "
                            f"schema error at {list(first_error.path)}: "
                            f"{first_error.message}"
                        )

                expected_event_type = topic.removesuffix(".v1")
                if event.get("event_type") != expected_event_type:
                    wrong_topic_events += 1
                    if len(errors) < MAX_REPORTED_ERRORS:
                        errors.append(
                            f"{topic}, line {line_number}: "
                            f"unexpected event_type "
                            f"{event.get('event_type')!r}"
                        )

                event_id = event.get("event_id")
                if event_id:
                    if event_id in seen_event_ids:
                        duplicate_ids += 1
                        if len(errors) < MAX_REPORTED_ERRORS:
                            errors.append(
                                f"{topic}, line {line_number}: "
                                f"duplicate event_id {event_id}"
                            )
                    else:
                        seen_event_ids.add(event_id)

                zone_fields = {
                    "vehicle.telemetry.v1": ["zone_id"],
                    "trip.lifecycle.v1": [
                        "pickup_zone_id",
                        "dropoff_zone_id",
                    ],
                    "fare.payment.v1": [],
                }[topic]

                for field in zone_fields:
                    zone_id = event.get(field)

                    if zone_id is None:
                        continue

                    if zone_id not in valid_zone_ids:
                        invalid_zones += 1
                        if len(errors) < MAX_REPORTED_ERRORS:
                            errors.append(
                                f"{topic}, line {line_number}: "
                                f"{field}={zone_id} is not in the "
                                f"taxi-zone reference dataset"
                            )

    expected_total = manifest.get("total_events")
    actual_total = sum(counts.values())

    print("\n========== STREAM COUNTS ==========")
    for topic in TOPIC_FILES:
        expected = manifest.get("topic_counts", {}).get(topic)
        actual = counts.get(topic, 0)
        status = "PASS" if expected == actual else "FAIL"
        print(
            f"[{status}] {topic}: "
            f"actual={actual}, manifest={expected}"
        )

    print("\n========== VALIDATION SUMMARY ==========")
    print(f"Actual records:       {actual_total}")
    print(f"Manifest total:       {expected_total}")
    print(f"Unique event IDs:     {len(seen_event_ids)}")
    print(f"Duplicate event IDs:  {duplicate_ids}")
    print(f"Schema failures:      {schema_failures}")
    print(f"JSON parse failures:  {parse_failures}")
    print(f"Wrong topic events:   {wrong_topic_events}")
    print(f"Invalid zone IDs:     {invalid_zones}")
    print(f"Reference zones:      {len(valid_zone_ids)}")

    count_check = (
        actual_total == expected_total
        and all(
            counts.get(topic, 0)
            == manifest.get("topic_counts", {}).get(topic)
            for topic in TOPIC_FILES
        )
    )

    unique_check = len(seen_event_ids) == actual_total

    all_passed = (
        count_check
        and unique_check
        and duplicate_ids == 0
        and schema_failures == 0
        and parse_failures == 0
        and wrong_topic_events == 0
        and invalid_zones == 0
        and not errors
    )

    if errors:
        print("\n========== ERROR DETAILS ==========")
        for error in errors:
            print(f"[ERROR] {error}")

        if (
            schema_failures
            + parse_failures
            + duplicate_ids
            + invalid_zones
            + wrong_topic_events
            > MAX_REPORTED_ERRORS
        ):
            print(
                f"... additional errors omitted "
                f"(maximum displayed: {MAX_REPORTED_ERRORS})"
            )

    print("\n========== FINAL RESULT ==========")
    if all_passed:
        print("[PASS] All generated events passed validation.")
        return 0

    print("[FAIL] Generated event validation requires correction.")
    return 1


if __name__ == "__main__":
    try:
        sys.exit(validate())
    except Exception as exc:
        print(f"[FATAL] Validation could not complete: {exc}")
        sys.exit(2)
