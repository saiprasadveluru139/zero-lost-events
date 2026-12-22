"""Unit tests for the deterministic load generator and its manifest."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "load_generator"))

from generate_load import (  # noqa: E402
    count_events_per_account,
    generate_transaction_events,
    write_expected_events_manifest,
)


class LoadGeneratorDeterminismTests(unittest.TestCase):
    def test_same_seed_produces_same_event_id_sequence(self):
        first_run = generate_transaction_events(seed=42, transaction_count=500, account_count=25)
        second_run = generate_transaction_events(seed=42, transaction_count=500, account_count=25)
        self.assertEqual([event["event_id"] for event in first_run], [event["event_id"] for event in second_run])
        self.assertEqual(first_run, second_run)

    def test_different_seed_produces_different_assignments(self):
        first_run = generate_transaction_events(seed=42, transaction_count=200, account_count=25)
        second_run = generate_transaction_events(seed=7, transaction_count=200, account_count=25)
        self.assertNotEqual(
            [event["account_id"] for event in first_run],
            [event["account_id"] for event in second_run],
        )

    def test_same_seed_produces_same_per_account_counts(self):
        first_counts = count_events_per_account(generate_transaction_events(seed=99, transaction_count=1000, account_count=10))
        second_counts = count_events_per_account(generate_transaction_events(seed=99, transaction_count=1000, account_count=10))
        self.assertEqual(first_counts, second_counts)
        self.assertEqual(sum(first_counts.values()), 1000)

    def test_event_ids_are_unique_and_sequential(self):
        events = generate_transaction_events(seed=42, transaction_count=100, account_count=5)
        event_ids = [event["event_id"] for event in events]
        self.assertEqual(len(set(event_ids)), 100)
        self.assertEqual(event_ids[0], "event-42-00000000")
        self.assertEqual(event_ids[-1], "event-42-00000099")

    def test_events_carry_the_required_fields(self):
        events = generate_transaction_events(seed=1, transaction_count=10, account_count=3)
        for event in events:
            self.assertIn("event_id", event)
            self.assertTrue(event["account_id"].startswith("account-"))
            self.assertGreaterEqual(event["amount_cents"], 1)
            self.assertIn("event_timestamp", event)


class ManifestTests(unittest.TestCase):
    def test_manifest_lines_match_generated_events(self):
        events = generate_transaction_events(seed=42, transaction_count=250, account_count=10)
        with tempfile.TemporaryDirectory() as temporary_directory:
            manifest_path = Path(temporary_directory) / "expected-events-manifest.jsonl"
            summary = write_expected_events_manifest(events, manifest_path)
            manifest_lines = manifest_path.read_text(encoding="utf-8").strip().splitlines()
            self.assertEqual(len(manifest_lines), 250)
            manifest_events = [json.loads(line) for line in manifest_lines]
            self.assertEqual([event["event_id"] for event in manifest_events], [event["event_id"] for event in events])
            self.assertEqual(summary["total_event_count"], 250)

    def test_manifest_summary_per_account_counts_are_correct(self):
        events = generate_transaction_events(seed=5, transaction_count=400, account_count=8)
        with tempfile.TemporaryDirectory() as temporary_directory:
            manifest_path = Path(temporary_directory) / "manifest.jsonl"
            summary = write_expected_events_manifest(events, manifest_path)
            summary_on_disk = json.loads(Path(str(manifest_path) + ".summary.json").read_text(encoding="utf-8"))
            self.assertEqual(summary_on_disk, summary)
            self.assertEqual(summary["event_count_per_account"], count_events_per_account(events))
            self.assertEqual(sum(summary["event_count_per_account"].values()), 400)


if __name__ == "__main__":
    unittest.main()
