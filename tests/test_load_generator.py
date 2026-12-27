"""Unit tests for the deterministic load generator and its manifest."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "load_generator"))

from generate_load import (  # noqa: E402
    build_event_store_record,
    build_kafka_headers,
    build_transaction_record,
    count_events_per_account,
    generate_transaction_events,
    insert_transaction_records,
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


class FakeCursor:
    def __init__(self, connection):
        self.connection = connection

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql):
        self.connection.executed_sql.append(sql)

    def executemany(self, sql, parameter_rows):
        self.connection.executemany_calls.append((sql, list(parameter_rows)))


class FakeConnection:
    def __init__(self, database_url):
        self.database_url = database_url
        self.executed_sql = []
        self.executemany_calls = []
        self.committed = False

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.committed = True


class TransactionRecordTests(unittest.TestCase):
    def test_record_mapping_matches_the_reconciliation_schema(self):
        from datetime import datetime, timezone
        from decimal import Decimal

        events = generate_transaction_events(seed=42, transaction_count=10, account_count=5)
        for event in events:
            record = build_transaction_record(event)
            self.assertEqual(record["transaction_id"], "txn-" + event["event_id"])
            self.assertEqual(record["event_id"], event["event_id"])
            self.assertEqual(record["group_key"], event["account_id"])
            self.assertEqual(
                record["transaction_time"],
                datetime.strptime(event["event_timestamp"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc),
            )
            self.assertEqual(record["amount"], Decimal(event["amount_cents"]).scaleb(-2))

    def test_record_mapping_is_deterministic(self):
        first = [build_transaction_record(e) for e in generate_transaction_events(seed=7, transaction_count=50, account_count=4)]
        second = [build_transaction_record(e) for e in generate_transaction_events(seed=7, transaction_count=50, account_count=4)]
        self.assertEqual(first, second)
        self.assertEqual(len({record["transaction_id"] for record in first}), 50)

    def test_insert_creates_the_table_and_writes_one_row_per_event(self):
        events = generate_transaction_events(seed=42, transaction_count=25, account_count=5)
        connections = []

        def fake_factory(database_url):
            connection = FakeConnection(database_url)
            connections.append(connection)
            return connection

        inserted = insert_transaction_records(events, "postgresql://example.invalid/db", connection_factory=fake_factory)
        self.assertEqual(inserted, 25)
        self.assertEqual(len(connections), 1)
        connection = connections[0]
        self.assertTrue(any("CREATE TABLE IF NOT EXISTS transaction_records" in sql for sql in connection.executed_sql))
        self.assertTrue(any("CREATE TABLE IF NOT EXISTS event_store" in sql for sql in connection.executed_sql))
        self.assertEqual(len(connection.executemany_calls), 2)
        insert_sql, parameter_rows = connection.executemany_calls[0]
        self.assertIn("ON CONFLICT (transaction_id) DO NOTHING", insert_sql)
        self.assertEqual(len(parameter_rows), 25)
        self.assertEqual(parameter_rows[0][0], "txn-" + events[0]["event_id"])
        self.assertEqual(parameter_rows[0][1], events[0]["event_id"])
        self.assertEqual(parameter_rows[0][2], events[0]["account_id"])
        event_store_sql, event_store_rows = connection.executemany_calls[1]
        self.assertIn("INSERT INTO event_store", event_store_sql)
        self.assertIn("ON CONFLICT (event_id) DO NOTHING", event_store_sql)
        self.assertEqual(len(event_store_rows), 25)
        self.assertEqual(event_store_rows[0][0], events[0]["event_id"])
        self.assertEqual(event_store_rows[0][1], "transactions")
        self.assertEqual(event_store_rows[0][2], events[0]["account_id"])
        self.assertEqual(event_store_rows[0][6], "SENT_SUCCESS")
        self.assertTrue(connection.committed)

    def test_event_store_record_matches_the_ledger_mapping(self):
        events = generate_transaction_events(seed=42, transaction_count=10, account_count=5)
        for event in events:
            stored = build_event_store_record(event, "transactions")
            ledger = build_transaction_record(event)
            self.assertEqual(stored["event_id"], event["event_id"])
            self.assertEqual(stored["group_key"], ledger["group_key"])
            self.assertEqual(stored["event_time"], ledger["transaction_time"])
            self.assertEqual(stored["amount"], ledger["amount"])
            self.assertEqual(stored["delivery_status"], "SENT_SUCCESS")

    def test_published_records_carry_the_event_id_header(self):
        # The idempotent consumer rejects records without an event-id header.
        events = generate_transaction_events(seed=42, transaction_count=3, account_count=2)
        for event in events:
            self.assertEqual(build_kafka_headers(event), [("event-id", event["event_id"].encode("utf-8"))])


if __name__ == "__main__":
    unittest.main()
