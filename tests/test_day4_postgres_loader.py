import json
import sys
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DAY4_SCRIPT_DIR = PROJECT_ROOT / "scripts" / "day4"
sys.path.insert(0, str(DAY4_SCRIPT_DIR))

import load_tlc_silver as loader


SOURCE_KEY = (
    "nyc_tlc/yellow_tripdata/year=2024/month=01/"
    "yellow_tripdata_2024-01.parquet"
)
SOURCE_SHA256 = "c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510"


def valid_manifest(silver_path):
    return {
        "project": "AETHER",
        "stage": "DAY_3_LOCAL_SILVER_TRANSFORMATION",
        "status": "PASS",
        "run_id": loader.EXPECTED_RUN_ID,
        "created_at_utc": "2026-11-25T06:15:25.084600+00:00",
        "source_month": "2024-01",
        "source": {
            "bucket": "aether-bronze",
            "parquet_key": SOURCE_KEY,
            "reference_key": "reference/taxi_zone_lookup.csv",
            "parquet_verification": {
                "bucket": "aether-bronze",
                "object_key": SOURCE_KEY,
                "size_bytes": 49961641,
                "sha256": SOURCE_SHA256,
                "verified": True,
            },
            "reference_verification": {
                "bucket": "aether-bronze",
                "object_key": "reference/taxi_zone_lookup.csv",
                "size_bytes": 12331,
                "sha256": "1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed",
                "verified": True,
            },
        },
        "row_counts": {
            "input": 2964624,
            "silver": loader.EXPECTED_ROWS,
            "quarantine": 74,
            "reconciled": True,
            "readback_silver": loader.EXPECTED_ROWS,
            "readback_quarantine": 74,
            "readback_reconciled": True,
        },
        "outputs": {
            "silver_local_path": "silver",
            "format": "parquet",
            "readback_verified": True,
            "published_to_silo": False,
        },
        "bronze_modified": False,
    }


def valid_row():
    row = {column: None for column in loader.COLUMNS}
    row.update({
        "VendorID": 1,
        "tpep_pickup_datetime": None,
        "tpep_dropoff_datetime": None,
        "passenger_count": None,
        "trip_distance": 1.25,
        "RatecodeID": None,
        "store_and_fwd_flag": None,
        "PULocationID": 132,
        "DOLocationID": 265,
        "payment_type": 1,
        "fare_amount": 12.50,
        "extra": 1.0,
        "mta_tax": 0.5,
        "tip_amount": 2.75,
        "tolls_amount": 0.0,
        "improvement_surcharge": 1.0,
        "total_amount": 17.75,
        "congestion_surcharge": None,
        "Airport_fee": None,
        "pickup_borough": "Manhattan",
        "pickup_zone": "JFK Airport",
        "pickup_service_zone": "Airports",
        "dropoff_borough": "Queens",
        "dropoff_zone": "Astoria",
        "dropoff_service_zone": "Boro Zone",
        "source_object_key": SOURCE_KEY,
        "quality_warning_reasons": "null_passenger_count",
        "quality_warning_count": 1,
        "source_month": "2024-01",
    })
    return row


class TestDay4NumericConversion(unittest.TestCase):

    def test_decimal_value_preserved(self):
        self.assertEqual(
            loader.to_decimal(Decimal("12.50"), "fare_amount"),
            Decimal("12.50"),
        )

    def test_float_value_converted_without_binary_artifact(self):
        self.assertEqual(
            loader.to_decimal(12.34, "fare_amount"),
            Decimal("12.34"),
        )

    def test_null_numeric_value_preserved(self):
        self.assertIsNone(loader.to_decimal(None, "fare_amount"))

    def test_non_finite_value_rejected(self):
        for value in (float("nan"), float("inf"), float("-inf")):
            with self.subTest(value=value):
                with self.assertRaises(loader.LoaderError):
                    loader.to_decimal(value, "fare_amount")

    def test_more_than_two_decimal_places_rejected(self):
        with self.assertRaisesRegex(loader.LoaderError, "more than two"):
            loader.to_decimal(1.234, "fare_amount")

    def test_numeric_12_2_upper_boundary_rejected(self):
        with self.assertRaisesRegex(loader.LoaderError, "NUMERIC"):
            loader.to_decimal("10000000000.00", "fare_amount")

    def test_numeric_12_2_negative_boundary_rejected(self):
        with self.assertRaisesRegex(loader.LoaderError, "NUMERIC"):
            loader.to_decimal("-10000000000.00", "fare_amount")

    def test_large_exponent_rejected_as_loader_error(self):
        with self.assertRaises(loader.LoaderError):
            loader.to_decimal("1E+100", "fare_amount")


class TestDay4RowConversion(unittest.TestCase):

    def test_optional_nulls_are_preserved(self):
        row = valid_row()
        converted = loader.convert_row(row, SOURCE_KEY, "2024-01")
        result = dict(zip(loader.COLUMNS, converted))

        self.assertIsNone(result["passenger_count"])
        self.assertIsNone(result["RatecodeID"])
        self.assertIsNone(result["store_and_fwd_flag"])
        self.assertIsNone(result["congestion_surcharge"])
        self.assertIsNone(result["Airport_fee"])

    def test_numeric_fields_become_decimal(self):
        converted = loader.convert_row(
            valid_row(), SOURCE_KEY, "2024-01"
        )
        result = dict(zip(loader.COLUMNS, converted))

        self.assertEqual(result["fare_amount"], Decimal("12.50"))
        self.assertEqual(result["trip_distance"], Decimal("1.25"))
        self.assertEqual(result["mta_tax"], Decimal("0.50"))

    def test_integer_fields_become_integers(self):
        converted = loader.convert_row(
            valid_row(), SOURCE_KEY, "2024-01"
        )
        result = dict(zip(loader.COLUMNS, converted))

        self.assertEqual(result["VendorID"], 1)
        self.assertEqual(result["PULocationID"], 132)
        self.assertEqual(result["quality_warning_count"], 1)

    def test_required_null_rejected(self):
        row = valid_row()
        row["quality_warning_reasons"] = None

        with self.assertRaisesRegex(loader.LoaderError, "Required"):
            loader.convert_row(row, SOURCE_KEY, "2024-01")

    def test_wrong_source_key_rejected(self):
        row = valid_row()
        row["source_object_key"] = "unexpected/source.parquet"

        with self.assertRaisesRegex(loader.LoaderError, "source_object_key"):
            loader.convert_row(row, SOURCE_KEY, "2024-01")

    def test_wrong_source_month_rejected(self):
        row = valid_row()
        row["source_month"] = "2024-02"

        with self.assertRaisesRegex(loader.LoaderError, "source_month"):
            loader.convert_row(row, SOURCE_KEY, "2024-01")


class TestDay4ManifestValidation(unittest.TestCase):

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / "silver").mkdir()
        self.manifest_path = self.root / "manifest.json"

    def write_manifest(self, manifest):
        self.manifest_path.write_text(
            json.dumps(manifest),
            encoding="utf-8",
        )

    def validate(self, manifest):
        self.write_manifest(manifest)
        with patch.object(loader, "ROOT", self.root):
            return loader.load_and_validate_manifest(self.manifest_path)

    def test_valid_manifest_accepted(self):
        result = self.validate(valid_manifest(self.root / "silver"))
        self.assertEqual(result["run_id"], loader.EXPECTED_RUN_ID)
        self.assertEqual(
            Path(result["_resolved_silver_path"]),
            (self.root / "silver").resolve(),
        )

    def test_non_pass_manifest_rejected(self):
        manifest = valid_manifest(self.root / "silver")
        manifest["status"] = "FAILED"

        with self.assertRaisesRegex(loader.LoaderError, "status"):
            self.validate(manifest)

    def test_unverified_source_rejected(self):
        manifest = valid_manifest(self.root / "silver")
        manifest["source"]["parquet_verification"]["verified"] = False

        with self.assertRaisesRegex(loader.LoaderError, "checksum"):
            self.validate(manifest)

    def test_invalid_checksum_rejected(self):
        manifest = valid_manifest(self.root / "silver")
        manifest["source"]["parquet_verification"]["sha256"] = "invalid"

        with self.assertRaisesRegex(loader.LoaderError, "SHA-256"):
            self.validate(manifest)

    def test_path_escape_rejected(self):
        manifest = valid_manifest(self.root / "silver")
        manifest["outputs"]["silver_local_path"] = ".."

        with self.assertRaisesRegex(loader.LoaderError, "outside"):
            self.validate(manifest)

    def test_missing_silver_directory_rejected(self):
        manifest = valid_manifest(self.root / "silver")
        manifest["outputs"]["silver_local_path"] = "missing"

        with self.assertRaisesRegex(loader.LoaderError, "does not exist"):
            self.validate(manifest)


if __name__ == "__main__":
    unittest.main(verbosity=2)
