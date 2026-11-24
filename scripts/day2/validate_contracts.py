
import json
import sys
from pathlib import Path
from jsonschema import Draft202012Validator, FormatChecker

ROOT = Path(__file__).resolve().parents[2]
SCHEMA_DIR = ROOT / "config" / "schemas"

SAMPLES = {
    "vehicle_telemetry_v1.json": {
        "event_id": "123e4567-e89b-12d3-a456-426614174000",
        "event_type": "vehicle.telemetry",
        "schema_version": "1.0.0",
        "event_timestamp": "2026-11-24T06:00:00Z",
        "produced_at": "2026-11-24T06:00:01Z",
        "vehicle_id": "VEH-000001",
        "latitude": 40.7128,
        "longitude": -74.0060,
        "speed_kmh": 35.5,
        "heading": 180.0,
        "status": "ON_TRIP",
        "zone_id": 161,
        "trip_id": "TRIP-0000000001"
    },
    "trip_lifecycle_v1.json": {
        "event_id": "123e4567-e89b-12d3-a456-426614174001",
        "event_type": "trip.lifecycle",
        "schema_version": "1.0.0",
        "event_timestamp": "2026-11-24T06:00:00Z",
        "produced_at": "2026-11-24T06:00:01Z",
        "trip_id": "TRIP-0000000001",
        "vehicle_id": "VEH-000001",
        "event_status": "PICKED_UP",
        "pickup_zone_id": 161,
        "dropoff_zone_id": 236
    },
    "fare_payment_v1.json": {
        "event_id": "123e4567-e89b-12d3-a456-426614174002",
        "event_type": "fare.payment",
        "schema_version": "1.0.0",
        "event_timestamp": "2026-11-24T06:00:00Z",
        "produced_at": "2026-11-24T06:00:01Z",
        "trip_id": "TRIP-0000000001",
        "payment_id": "PAY-0000000001",
        "payment_method": "CARD",
        "fare_amount": 18.50,
        "tip_amount": 3.00,
        "total_amount": 21.50,
        "currency": "USD",
        "payment_status": "CAPTURED"
    }
}


def main():
    passed = 0
    failed = 0

    for filename, sample in SAMPLES.items():
        schema_path = SCHEMA_DIR / filename

        try:
            with schema_path.open("r", encoding="utf-8") as file:
                schema = json.load(file)

            Draft202012Validator.check_schema(schema)

            validator = Draft202012Validator(
                schema,
                format_checker=FormatChecker()
            )

            errors = list(validator.iter_errors(sample))

            if errors:
                raise ValueError("; ".join(error.message for error in errors))

            print(f"[PASS] Valid payload: {filename}")
            passed += 1

            # Negative test: remove a required field.
            invalid_sample = dict(sample)
            invalid_sample.pop("event_id")

            if not list(validator.iter_errors(invalid_sample)):
                raise AssertionError(
                    f"{filename} accepted a payload without event_id"
                )

            print(f"[PASS] Missing event_id rejected: {filename}")
            passed += 1

            # Negative test: reject an unexpected field.
            invalid_sample = dict(sample)
            invalid_sample["unexpected_field"] = "not-allowed"

            if not list(validator.iter_errors(invalid_sample)):
                raise AssertionError(
                    f"{filename} accepted an unexpected field"
                )

            print(f"[PASS] Unexpected field rejected: {filename}")
            passed += 1

        except Exception as exc:
            print(f"[FAIL] {filename}: {exc}")
            failed += 1

    print("\n========== CONTRACT TEST SUMMARY ==========")
    print(f"Passed: {passed}")
    print(f"Failed: {failed}")

    if failed:
        sys.exit(1)

    print("All event contract checks passed.")


if __name__ == "__main__":
    main()
