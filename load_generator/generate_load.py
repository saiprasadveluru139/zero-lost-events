"""Deterministic synthetic transaction load generator for the Zero Lost Events demo.

The generator creates synthetic transaction events (no real accounts, no real
money, no data from any real system), optionally publishes them to a Kafka
topic, and always writes an expected-events manifest. The manifest is the
ground truth the reconciliation and verdict steps check against: one JSON
line per event (event ID, account ID, amount, timestamp) plus a summary file
with the total count and the per-account counts.

Determinism: the same ``--seed``, ``--transactions`` and ``--accounts``
values always produce the same event ID sequence and the same per-account
counts, on any machine. Event IDs are ``event-<seed>-<index>`` so a run can
be reproduced and audited exactly.

Publishing uses the ``kafka-python`` package (see requirements.txt). With
``--dry-run`` nothing is published; the events and the manifest are still
written, which is how the unit tests exercise this module offline.

The generator can also seed the reconciliation engine's business ledger:
when a transaction-records database URL is supplied (the
``--transaction-records-database-url`` option, or the
``TRANSACTION_RECORDS_DATABASE_URL`` environment variable the Compose
stack sets), one ``transaction_records`` row is inserted per generated
event into the primary store database — the same synthetic data as the
manifest, in the shape of kafka-event-reconciliation's reference schema.
That is what gives the demo's reconciliation step a real ledger to compare
against. Insertion is deterministic and idempotent: transaction IDs are
derived from the event IDs, and re-running with the same seed inserts
nothing twice.
"""

import argparse
import json
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

BASE_EVENT_TIME = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)

# The transaction_records DDL mirrors the reference schema shipped in
# kafka-event-reconciliation (src/main/resources/reconciliation-schema.sql),
# so the table the generator seeds is the table the reconciler reads.
TRANSACTION_RECORDS_TABLE_DDL = """
CREATE TABLE IF NOT EXISTS transaction_records (
    transaction_id   VARCHAR(200) PRIMARY KEY,
    event_id         VARCHAR(200) NOT NULL,
    group_key        VARCHAR(200) NOT NULL,
    transaction_time TIMESTAMP WITH TIME ZONE,
    amount           DECIMAL(19, 4) NOT NULL
)
"""
TRANSACTION_RECORDS_INDEX_DDL = """
CREATE INDEX IF NOT EXISTS transaction_records_window_index
    ON transaction_records (group_key, event_id)
"""
TRANSACTION_RECORDS_INSERT_SQL = """
INSERT INTO transaction_records (transaction_id, event_id, group_key, transaction_time, amount)
VALUES (%s, %s, %s, %s, %s)
ON CONFLICT (transaction_id) DO NOTHING
"""


def build_transaction_event(random_generator, event_index, seed, account_count):
    """Build one deterministic synthetic transaction event."""
    account_number = random_generator.randrange(account_count)
    amount_cents = random_generator.randint(1, 50000)
    event_time = BASE_EVENT_TIME + timedelta(seconds=event_index)
    return {
        "event_id": "event-%d-%08d" % (seed, event_index),
        "account_id": "account-%04d" % account_number,
        "amount_cents": amount_cents,
        "event_timestamp": event_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def generate_transaction_events(seed, transaction_count, account_count):
    """Generate the full deterministic event sequence for a run."""
    random_generator = random.Random(seed)
    return [
        build_transaction_event(random_generator, event_index, seed, account_count)
        for event_index in range(transaction_count)
    ]


def count_events_per_account(transaction_events):
    """Count events per account (the manifest's per-key counts)."""
    counts = {}
    for event in transaction_events:
        counts[event["account_id"]] = counts.get(event["account_id"], 0) + 1
    return dict(sorted(counts.items()))


def write_expected_events_manifest(transaction_events, manifest_file_path):
    """Write the manifest JSONL and its summary JSON; return the summary."""
    manifest_path = Path(manifest_file_path)
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    with manifest_path.open("w", encoding="utf-8") as manifest_file:
        for event in transaction_events:
            manifest_file.write(json.dumps(event, sort_keys=True) + "\n")
    summary = {
        "total_event_count": len(transaction_events),
        "event_count_per_account": count_events_per_account(transaction_events),
    }
    summary_path = manifest_path.with_suffix(manifest_path.suffix + ".summary.json")
    with summary_path.open("w", encoding="utf-8") as summary_file:
        json.dump(summary, summary_file, indent=2, sort_keys=True)
        summary_file.write("\n")
    return summary


def build_transaction_record(transaction_event):
    """Map one generated event to its transaction_records row.

    The mapping is a pure function of the event, so the same seed always
    produces the same ledger: the transaction ID is derived from the
    event ID, the group key is the event's account, the transaction time
    is the event time, and the amount is the event amount in dollars.
    """
    return {
        "transaction_id": "txn-" + transaction_event["event_id"],
        "event_id": transaction_event["event_id"],
        "group_key": transaction_event["account_id"],
        "transaction_time": datetime.strptime(
            transaction_event["event_timestamp"], "%Y-%m-%dT%H:%M:%SZ"
        ).replace(tzinfo=timezone.utc),
        "amount": Decimal(transaction_event["amount_cents"]).scaleb(-2),
    }


def insert_transaction_records(transaction_events, database_url, connection_factory=None):
    """Insert one transaction_records row per event; return the row count.

    Creates the table first if it is missing (same DDL the reconciliation
    engine ships), and conflicts on the derived transaction ID are
    ignored, so re-running a seed never duplicates the ledger. The
    connection factory is injectable so tests can run offline; by default
    ``psycopg`` (see requirements.txt) connects with the given URL.
    """
    if connection_factory is None:
        import psycopg  # imported lazily so generation/manifest runs need no dependency

        connection_factory = psycopg.connect
    transaction_records = [build_transaction_record(event) for event in transaction_events]
    parameter_rows = [
        (
            record["transaction_id"],
            record["event_id"],
            record["group_key"],
            record["transaction_time"],
            record["amount"],
        )
        for record in transaction_records
    ]
    with connection_factory(database_url) as connection:
        with connection.cursor() as cursor:
            cursor.execute(TRANSACTION_RECORDS_TABLE_DDL)
            cursor.execute(TRANSACTION_RECORDS_INDEX_DDL)
            cursor.executemany(TRANSACTION_RECORDS_INSERT_SQL, parameter_rows)
        connection.commit()
    return len(parameter_rows)


def publish_transaction_events(transaction_events, bootstrap_servers, topic_name, rate_per_second, progress_interval=1000):
    """Publish events to Kafka, keyed by account ID, and report progress."""
    from kafka import KafkaProducer  # imported lazily so --dry-run needs no dependency

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks="all",
        retries=5,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, sort_keys=True).encode("utf-8"),
    )
    published_count = 0
    try:
        for event in transaction_events:
            producer.send(topic_name, key=event["account_id"], value=event)
            published_count += 1
            if rate_per_second and rate_per_second > 0:
                time.sleep(1.0 / rate_per_second)
            if published_count % progress_interval == 0:
                print("produced %d / %d events" % (published_count, len(transaction_events)), flush=True)
        producer.flush()
    finally:
        producer.close()
    return published_count


def parse_command_line_arguments(argument_list=None):
    parser = argparse.ArgumentParser(description="Generate deterministic synthetic transaction events for the Zero Lost Events demo.")
    parser.add_argument("--transactions", type=int, default=10000, help="number of events to generate (default 10000; the full proof run uses 1000000)")
    parser.add_argument("--accounts", type=int, default=100, help="number of synthetic accounts the events are spread over (default 100)")
    parser.add_argument("--rate", type=float, default=0.0, help="optional throttle in events per second while publishing (default 0 = unthrottled)")
    parser.add_argument("--seed", type=int, default=42, help="deterministic seed (default 42)")
    parser.add_argument("--bootstrap-servers", default="localhost:19092", help="Kafka bootstrap servers for the primary cluster (default localhost:19092)")
    parser.add_argument("--topic", default="transactions", help="topic to publish to (default transactions)")
    parser.add_argument("--manifest-file-path", default="demo-data/expected-events-manifest.jsonl", help="where to write the expected-events manifest JSONL")
    parser.add_argument("--dry-run", action="store_true", help="generate and write the manifest without publishing to Kafka")
    parser.add_argument(
        "--transaction-records-database-url",
        default=os.environ.get("TRANSACTION_RECORDS_DATABASE_URL", ""),
        help="when set (or when TRANSACTION_RECORDS_DATABASE_URL is in the environment, as the Compose stack sets it), "
        "also insert one transaction_records row per generated event into this PostgreSQL database — the ledger the "
        "reconciliation step compares against. The URL itself is the opt-in; it applies with --dry-run too.",
    )
    return parser.parse_args(argument_list)


def main(argument_list=None):
    arguments = parse_command_line_arguments(argument_list)
    if arguments.transactions < 1:
        print("error: --transactions must be at least 1", file=sys.stderr)
        return 2
    if arguments.accounts < 1:
        print("error: --accounts must be at least 1", file=sys.stderr)
        return 2
    transaction_events = generate_transaction_events(arguments.seed, arguments.transactions, arguments.accounts)
    summary = write_expected_events_manifest(transaction_events, arguments.manifest_file_path)
    if arguments.transaction_records_database_url:
        record_count = insert_transaction_records(transaction_events, arguments.transaction_records_database_url)
        print("transaction records: seeded %d rows into the primary store database" % record_count)
    if arguments.dry_run:
        print("dry run: generated %d events, manifest written to %s (nothing published)" % (len(transaction_events), arguments.manifest_file_path))
    else:
        published_count = publish_transaction_events(transaction_events, arguments.bootstrap_servers, arguments.topic, arguments.rate)
        print("produced %d events to topic %s via %s" % (published_count, arguments.topic, arguments.bootstrap_servers))
    print("expected events: %d across %d accounts" % (summary["total_event_count"], len(summary["event_count_per_account"])))
    print("manifest: %s" % arguments.manifest_file_path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
