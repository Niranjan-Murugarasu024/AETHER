
import sys
import unittest
from collections import Counter
from pathlib import Path
from unittest.mock import call, patch, Mock


# Make scripts/day2 importable.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
DAY2_SCRIPT_DIR = PROJECT_ROOT / "scripts" / "day2"

sys.path.insert(0, str(DAY2_SCRIPT_DIR))

import consume_events


TOPIC = "vehicle.telemetry.v1"
PARTITION = 0


def make_record(offset, validation_status="PASS"):
    """Create a minimal consumer record for flush_partition()."""

    return {
        "kafka": {
            "topic": TOPIC,
            "partition": PARTITION,
            "offset": offset,
        },
        "validation": {
            "status": validation_status,
            "errors": [],
        },
        "event": {
            "event_id": f"test-event-{offset}",
        },
    }


def make_report():
    """Create the report fields required by flush_partition()."""

    return {
        "storage_prefix": "events/test-bronze/",
        "quarantine_prefix": "events/test-quarantine/",
        "pause_after_batches": 0,
        "pause_seconds": 0,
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


def make_buffers(records):
    return {
        (TOPIC, PARTITION): {
            "records": records,
        }
    }


class TestDay2QuarantineFlow(unittest.TestCase):

    def setUp(self):
        self.consumer = Mock()
        self.s3_client = Mock()

    def bronze_result(self, records):
        valid_count = sum(
            record["validation"]["status"] == "PASS"
            for record in records
        )

        invalid_count = len(records) - valid_count

        return {
            "object_key": "events/test-bronze/test.jsonl",
            "record_count": len(records),
            "valid_count": valid_count,
            "invalid_count": invalid_count,
            "sha256": "test-bronze-hash",
        }

    def quarantine_result(self, records):
        return {
            "object_key": "events/test-quarantine/test.jsonl",
            "record_count": len(records),
            "valid_count": 0,
            "invalid_count": len(records),
            "sha256": "test-quarantine-hash",
            "storage_type": "quarantine",
        }

    @patch.object(consume_events, "commit_partition_offset")
    @patch.object(consume_events, "upload_quarantine_and_verify")
    @patch.object(consume_events, "upload_and_verify")
    def test_valid_only_batch(
        self,
        mock_bronze,
        mock_quarantine,
        mock_commit,
    ):
        """Valid records go to Bronze; no quarantine write."""

        records = [
            make_record(0),
            make_record(1),
        ]

        buffers = make_buffers(records)
        report = make_report()

        mock_bronze.return_value = self.bronze_result(records)

        consume_events.flush_partition(
            self.consumer,
            self.s3_client,
            buffers,
            TOPIC,
            PARTITION,
            report,
        )

        mock_bronze.assert_called_once()
        mock_quarantine.assert_not_called()
        mock_commit.assert_called_once_with(
            self.consumer,
            TOPIC,
            PARTITION,
            1,
        )

        self.assertEqual(report["persisted_records"], 2)
        self.assertEqual(report["valid_records"], 2)
        self.assertEqual(report["invalid_records"], 0)
        self.assertEqual(report["quarantined_records"], 0)
        self.assertEqual(report["committed_partitions"], 1)

        self.assertEqual(len(report["objects"]), 1)
        self.assertEqual(len(report["quarantine_objects"]), 0)

        self.assertNotIn(
            (TOPIC, PARTITION),
            buffers,
        )

    @patch.object(consume_events, "commit_partition_offset")
    @patch.object(consume_events, "upload_quarantine_and_verify")
    @patch.object(consume_events, "upload_and_verify")
    def test_mixed_batch_write_order(
        self,
        mock_bronze,
        mock_quarantine,
        mock_commit,
    ):
        """Bronze and quarantine must finish before offset commit."""

        records = [
            make_record(0, "PASS"),
            make_record(1, "INVALID"),
            make_record(2, "PASS"),
            make_record(3, "INVALID"),
        ]

        buffers = make_buffers(records)
        report = make_report()

        invalid_records = [
            record
            for record in records
            if record["validation"]["status"] != "PASS"
        ]

        operations = []

        def bronze_side_effect(*args, **kwargs):
            operations.append("bronze")
            return self.bronze_result(records)

        def quarantine_side_effect(*args, **kwargs):
            operations.append("quarantine")
            return self.quarantine_result(invalid_records)

        def commit_side_effect(*args, **kwargs):
            operations.append("commit")

        mock_bronze.side_effect = bronze_side_effect
        mock_quarantine.side_effect = quarantine_side_effect
        mock_commit.side_effect = commit_side_effect

        consume_events.flush_partition(
            self.consumer,
            self.s3_client,
            buffers,
            TOPIC,
            PARTITION,
            report,
        )

        self.assertEqual(
            operations,
            ["bronze", "quarantine", "commit"],
        )

        self.assertEqual(report["persisted_records"], 4)
        self.assertEqual(report["valid_records"], 2)
        self.assertEqual(report["invalid_records"], 2)
        self.assertEqual(report["quarantined_records"], 2)
        self.assertEqual(report["committed_partitions"], 1)

        self.assertEqual(
            sum(
                obj["record_count"]
                for obj in report["quarantine_objects"]
            ),
            2,
        )

        self.assertNotIn(
            (TOPIC, PARTITION),
            buffers,
        )

    @patch.object(consume_events, "commit_partition_offset")
    @patch.object(consume_events, "upload_quarantine_and_verify")
    @patch.object(consume_events, "upload_and_verify")
    def test_quarantine_failure_prevents_commit(
        self,
        mock_bronze,
        mock_quarantine,
        mock_commit,
    ):
        """Failed quarantine persistence must prevent offset commit."""

        records = [
            make_record(0, "PASS"),
            make_record(1, "INVALID"),
        ]

        buffers = make_buffers(records)
        report = make_report()

        mock_bronze.return_value = self.bronze_result(records)

        mock_quarantine.side_effect = RuntimeError(
            "Simulated quarantine upload/verification failure"
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "quarantine upload/verification failure",
        ):
            consume_events.flush_partition(
                self.consumer,
                self.s3_client,
                buffers,
                TOPIC,
                PARTITION,
                report,
            )

        mock_bronze.assert_called_once()
        mock_quarantine.assert_called_once()
        mock_commit.assert_not_called()

        # The batch remains available for retry.
        self.assertIn(
            (TOPIC, PARTITION),
            buffers,
        )

        # No successful persistence/commit is reported.
        self.assertEqual(report["persisted_records"], 0)
        self.assertEqual(report["quarantined_records"], 0)
        self.assertEqual(report["committed_partitions"], 0)

    @patch.object(consume_events, "commit_partition_offset")
    @patch.object(consume_events, "upload_quarantine_and_verify")
    @patch.object(consume_events, "upload_and_verify")
    def test_bronze_failure_prevents_quarantine_and_commit(
        self,
        mock_bronze,
        mock_quarantine,
        mock_commit,
    ):
        """Failed Bronze persistence must stop the entire batch."""

        records = [
            make_record(0, "PASS"),
            make_record(1, "INVALID"),
        ]

        buffers = make_buffers(records)
        report = make_report()

        mock_bronze.side_effect = RuntimeError(
            "Simulated Bronze upload/verification failure"
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "Bronze upload/verification failure",
        ):
            consume_events.flush_partition(
                self.consumer,
                self.s3_client,
                buffers,
                TOPIC,
                PARTITION,
                report,
            )

        mock_bronze.assert_called_once()
        mock_quarantine.assert_not_called()
        mock_commit.assert_not_called()

        self.assertIn(
            (TOPIC, PARTITION),
            buffers,
        )

        self.assertEqual(report["persisted_records"], 0)
        self.assertEqual(report["committed_partitions"], 0)

    @patch.object(consume_events, "commit_partition_offset")
    @patch.object(consume_events, "upload_quarantine_and_verify")
    @patch.object(consume_events, "upload_and_verify")
    def test_commit_failure_does_not_update_report(
        self,
        mock_bronze,
        mock_quarantine,
        mock_commit,
    ):
        """Failed Kafka commit must not mark the batch successful."""

        records = [
            make_record(0, "PASS"),
            make_record(1, "INVALID"),
        ]

        buffers = make_buffers(records)
        report = make_report()

        invalid_records = [records[1]]

        mock_bronze.return_value = self.bronze_result(records)

        mock_quarantine.return_value = self.quarantine_result(
            invalid_records
        )

        mock_commit.side_effect = RuntimeError(
            "Simulated Kafka offset commit failure"
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "Kafka offset commit failure",
        ):
            consume_events.flush_partition(
                self.consumer,
                self.s3_client,
                buffers,
                TOPIC,
                PARTITION,
                report,
            )

        mock_bronze.assert_called_once()
        mock_quarantine.assert_called_once()
        mock_commit.assert_called_once()

        # The writes happened, but the batch is not reported committed.
        self.assertEqual(report["persisted_records"], 0)
        self.assertEqual(report["quarantined_records"], 0)
        self.assertEqual(report["committed_partitions"], 0)

        # Retain the batch for retry after commit failure.
        self.assertIn(
            (TOPIC, PARTITION),
            buffers,
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
