"""Rule-based triage for dead-letter records and reconciliation exceptions.

Fully offline and deterministic: no external APIs, no model calls, no
randomness. The same input always produces the same classification, and
every classification names the rule that fired, so a human can audit why a
record was grouped the way it was.

Input records are JSON objects with these fields (all optional except an
identifier):

- ``event_id``       the event the record is about
- ``source``         where the record came from (for example "dead-letter"
                     or "reconciliation")
- ``error_class``    the error class name reported by the component
- ``error_message``  the human-readable error text
- ``attempt_count``  how many delivery/processing attempts were made
- ``first_seen_at``  ISO-8601 timestamp of the first failure
- ``last_seen_at``   ISO-8601 timestamp of the most recent failure
- ``status``         "unresolved" unless a human has resolved the record

Output per record: the original fields plus ``failure_kind`` ("transient"
or "business"), ``likely_cause`` (one of "validation",
"invariant violation", "downstream timeout", "poison payload",
"unknown"), ``rule_that_fired`` and ``suggested_next_action``.

The classification is a triage aid for humans. It is not a verdict: the
deterministic components (reconciliation, the inbox claim) remain the only
authority on whether an event was lost or applied twice.
"""

import argparse
import json
import sys
from pathlib import Path

SUGGESTED_NEXT_ACTION_BY_CAUSE = {
    "downstream timeout": "Wait for the downstream dependency to recover, then replay the affected events through the normal store-and-forward path and let reconciliation re-check the window.",
    "validation": "Fix the producing side (payload shape or schema) before replaying; replaying the unchanged record will fail the same way.",
    "invariant violation": "Route to the team that owns the business rule for manual review; do not replay until the underlying state is understood.",
    "poison payload": "Quarantine the record and inspect the payload by hand; do not auto-replay it, because it will fail identically and can block its partition.",
    "unknown": "Investigate manually: the record matched no known failure pattern, so a human needs to read the original error before any replay.",
}

# Ordered rules: the first rule whose markers appear in the record's error
# text wins, and its name is reported as `rule_that_fired`. Poison payload
# is checked first because an unparseable record must never be auto-replayed
# even if its error text also mentions other problems.
CLASSIFICATION_RULES = [
    (
        "poison-payload-markers",
        "business",
        "poison payload",
        ("poison", "unparseable", "deserialization", "deserialisation", "cannot parse payload", "record too large"),
    ),
    (
        "downstream-timeout-markers",
        "transient",
        "downstream timeout",
        ("timeout", "timed out", "deadline exceeded", "connection refused", "connection reset", "temporarily unavailable", "service unavailable", "http 429", "http 503", "status 429", "status 503"),
    ),
    (
        "validation-markers",
        "business",
        "validation",
        ("validation", "schema", "missing field", "missing required", "invalid amount", "invalid format", "malformed"),
    ),
    (
        "invariant-violation-markers",
        "business",
        "invariant violation",
        ("invariant", "insufficient funds", "negative balance", "limit exceeded", "would overdraw", "duplicate application", "state transition not allowed"),
    ),
]


def record_error_text(record):
    """Combine the record's error fields into one lower-case search text."""
    parts = [str(record.get("error_class", "")), str(record.get("error_message", ""))]
    return " ".join(parts).lower()


def classify_record(record):
    """Classify one record; return a new dict with the triage fields added."""
    classified = dict(record)
    error_text = record_error_text(record)
    failure_kind = "business"
    likely_cause = "unknown"
    rule_that_fired = "no-rule-matched"
    if record.get("retryable") is True:
        failure_kind = "transient"
        rule_that_fired = "explicit-retryable-flag"
    for rule_name, rule_failure_kind, rule_cause, markers in CLASSIFICATION_RULES:
        if any(marker in error_text for marker in markers):
            failure_kind = rule_failure_kind
            likely_cause = rule_cause
            rule_that_fired = rule_name
            break
    if record.get("retryable") is True and likely_cause == "unknown":
        likely_cause = "downstream timeout"
    classified["failure_kind"] = failure_kind
    classified["likely_cause"] = likely_cause
    classified["rule_that_fired"] = rule_that_fired
    classified["suggested_next_action"] = SUGGESTED_NEXT_ACTION_BY_CAUSE[likely_cause]
    return classified


def classify_records(records):
    """Classify a list of records, preserving input order."""
    return [classify_record(record) for record in records]


def build_incident_summary(classified_records):
    """Build the plain-English incident summary for classified records."""
    unresolved_records = [record for record in classified_records if record.get("status", "unresolved") == "unresolved"]
    count_by_failure_kind = {}
    count_by_likely_cause = {}
    for record in classified_records:
        count_by_failure_kind[record["failure_kind"]] = count_by_failure_kind.get(record["failure_kind"], 0) + 1
        count_by_likely_cause[record["likely_cause"]] = count_by_likely_cause.get(record["likely_cause"], 0) + 1
    oldest_unresolved_record = None
    for record in unresolved_records:
        first_seen_at = record.get("first_seen_at", "")
        if oldest_unresolved_record is None or first_seen_at < oldest_unresolved_record.get("first_seen_at", ""):
            oldest_unresolved_record = record
    summary_lines = []
    summary_lines.append("Incident triage summary")
    summary_lines.append("=======================")
    summary_lines.append("Records triaged: %d (%d unresolved)" % (len(classified_records), len(unresolved_records)))
    if not classified_records:
        summary_lines.append("No dead-letter records or reconciliation exceptions were supplied. Nothing to triage.")
        return {
            "total_record_count": 0,
            "unresolved_record_count": 0,
            "count_by_failure_kind": {},
            "count_by_likely_cause": {},
            "oldest_unresolved_event_id": None,
            "suggested_next_action_by_cause": {},
            "summary_text": "\n".join(summary_lines),
        }
    summary_lines.append("")
    summary_lines.append("By failure kind:")
    for failure_kind in sorted(count_by_failure_kind):
        summary_lines.append("  - %s: %d" % (failure_kind, count_by_failure_kind[failure_kind]))
    summary_lines.append("")
    summary_lines.append("By likely cause:")
    for likely_cause in sorted(count_by_likely_cause):
        summary_lines.append("  - %s: %d" % (likely_cause, count_by_likely_cause[likely_cause]))
    summary_lines.append("")
    if oldest_unresolved_record is not None:
        summary_lines.append(
            "Oldest unresolved item: event %s, first seen %s, likely cause: %s."
            % (
                oldest_unresolved_record.get("event_id", "unknown"),
                oldest_unresolved_record.get("first_seen_at", "unknown"),
                oldest_unresolved_record["likely_cause"],
            )
        )
    summary_lines.append("")
    summary_lines.append("Suggested next actions:")
    suggested_next_action_by_cause = {}
    for likely_cause in sorted(count_by_likely_cause):
        action = SUGGESTED_NEXT_ACTION_BY_CAUSE[likely_cause]
        suggested_next_action_by_cause[likely_cause] = action
        summary_lines.append("  - %s: %s" % (likely_cause, action))
    summary_lines.append("")
    summary_lines.append(
        "Note: this summary is a triage aid for a human operator. It does not change any "
        "delivery or reconciliation verdict; repairs happen by replay through the normal "
        "path and are proven by a window that reconciles clean."
    )
    return {
        "total_record_count": len(classified_records),
        "unresolved_record_count": len(unresolved_records),
        "count_by_failure_kind": count_by_failure_kind,
        "count_by_likely_cause": count_by_likely_cause,
        "oldest_unresolved_event_id": oldest_unresolved_record.get("event_id") if oldest_unresolved_record else None,
        "suggested_next_action_by_cause": suggested_next_action_by_cause,
        "summary_text": "\n".join(summary_lines),
    }


def load_records_from_file(file_path):
    """Load records from a JSON file (a list, or JSONL with one record per line)."""
    path = Path(file_path)
    if not path.exists():
        return []
    text = path.read_text(encoding="utf-8").strip()
    if not text:
        return []
    try:
        parsed = json.loads(text)
        if isinstance(parsed, list):
            return parsed
        return [parsed]
    except json.JSONDecodeError:
        return [json.loads(line) for line in text.splitlines() if line.strip()]


def main(argument_list=None):
    parser = argparse.ArgumentParser(description="Triage dead-letter records and reconciliation exceptions (offline, deterministic).")
    parser.add_argument("--dead-letter-file-path", default=None, help="JSON or JSONL file of dead-letter records")
    parser.add_argument("--exceptions-file-path", default=None, help="JSON or JSONL file of reconciliation exception records")
    parser.add_argument("--classified-output-file-path", default=None, help="optional path to write the classified records as JSON")
    arguments = parser.parse_args(argument_list)
    records = []
    if arguments.dead_letter_file_path:
        records.extend(load_records_from_file(arguments.dead_letter_file_path))
    if arguments.exceptions_file_path:
        records.extend(load_records_from_file(arguments.exceptions_file_path))
    classified_records = classify_records(records)
    summary = build_incident_summary(classified_records)
    if arguments.classified_output_file_path:
        output_path = Path(arguments.classified_output_file_path)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        with output_path.open("w", encoding="utf-8") as output_file:
            json.dump(classified_records, output_file, indent=2, sort_keys=True)
            output_file.write("\n")
    print(summary["summary_text"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
