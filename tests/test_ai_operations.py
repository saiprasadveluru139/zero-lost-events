"""Unit tests for the offline AI-operations triage module."""

import sys
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from ai_operations.triage_records import (  # noqa: E402
    build_incident_summary,
    classify_record,
    classify_records,
    load_records_from_file,
)


def make_record(**overrides):
    record = {
        "event_id": "event-test-00000001",
        "source": "dead-letter",
        "error_class": "",
        "error_message": "",
        "attempt_count": 1,
        "first_seen_at": "2026-01-01T00:00:00Z",
        "last_seen_at": "2026-01-01T00:00:00Z",
        "status": "unresolved",
    }
    record.update(overrides)
    return record


class TriageClassificationTests(unittest.TestCase):
    def test_downstream_timeout_is_transient(self):
        classified = classify_record(make_record(error_message="Request timed out after 5000 ms: downstream timeout"))
        self.assertEqual(classified["failure_kind"], "transient")
        self.assertEqual(classified["likely_cause"], "downstream timeout")
        self.assertEqual(classified["rule_that_fired"], "downstream-timeout-markers")

    def test_connection_refused_is_transient_downstream_timeout(self):
        classified = classify_record(make_record(error_message="Connection refused by the downstream store"))
        self.assertEqual(classified["failure_kind"], "transient")
        self.assertEqual(classified["likely_cause"], "downstream timeout")

    def test_validation_error_is_business(self):
        classified = classify_record(make_record(error_message="Validation failed: missing required field 'amount_cents'"))
        self.assertEqual(classified["failure_kind"], "business")
        self.assertEqual(classified["likely_cause"], "validation")
        self.assertEqual(classified["rule_that_fired"], "validation-markers")

    def test_schema_mismatch_is_validation(self):
        classified = classify_record(make_record(error_class="SchemaMismatch", error_message="Payload does not match the registered schema"))
        self.assertEqual(classified["failure_kind"], "business")
        self.assertEqual(classified["likely_cause"], "validation")

    def test_invariant_violation_is_business(self):
        classified = classify_record(make_record(error_message="Invariant violation: applying this event would overdraw the account"))
        self.assertEqual(classified["failure_kind"], "business")
        self.assertEqual(classified["likely_cause"], "invariant violation")
        self.assertEqual(classified["rule_that_fired"], "invariant-violation-markers")

    def test_poison_payload_is_business_and_wins_over_other_markers(self):
        classified = classify_record(
            make_record(error_message="Poison payload: record is unparseable; earlier attempt also reported a timeout")
        )
        self.assertEqual(classified["failure_kind"], "business")
        self.assertEqual(classified["likely_cause"], "poison payload")
        self.assertEqual(classified["rule_that_fired"], "poison-payload-markers")

    def test_unmatched_record_is_unknown_business(self):
        classified = classify_record(make_record(error_message="Something unexpected happened"))
        self.assertEqual(classified["failure_kind"], "business")
        self.assertEqual(classified["likely_cause"], "unknown")
        self.assertEqual(classified["rule_that_fired"], "no-rule-matched")

    def test_explicit_retryable_flag_marks_transient(self):
        classified = classify_record(make_record(error_message="Broker not available", retryable=True))
        self.assertEqual(classified["failure_kind"], "transient")
        self.assertEqual(classified["likely_cause"], "downstream timeout")

    def test_every_classification_carries_a_suggested_action(self):
        for message in (
            "Request timed out",
            "Validation failed: missing required field",
            "Invariant violation: negative balance",
            "Poison payload: unparseable record",
            "Something unexpected happened",
        ):
            classified = classify_record(make_record(error_message=message))
            self.assertTrue(classified["suggested_next_action"])


class IncidentSummaryTests(unittest.TestCase):
    def sample_classified_records(self):
        records = [
            make_record(event_id="event-a", error_message="Request timed out", first_seen_at="2026-01-01T02:00:00Z"),
            make_record(event_id="event-b", error_message="Validation failed: missing required field", first_seen_at="2026-01-01T01:00:00Z"),
            make_record(event_id="event-c", error_message="Request timed out again", first_seen_at="2026-01-01T03:00:00Z"),
            make_record(event_id="event-d", error_message="Validation failed", first_seen_at="2026-01-01T00:30:00Z", status="resolved"),
        ]
        return classify_records(records)

    def test_summary_counts_by_kind_and_cause(self):
        summary = build_incident_summary(self.sample_classified_records())
        self.assertEqual(summary["total_record_count"], 4)
        self.assertEqual(summary["unresolved_record_count"], 3)
        self.assertEqual(summary["count_by_failure_kind"], {"transient": 2, "business": 2})
        self.assertEqual(summary["count_by_likely_cause"], {"downstream timeout": 2, "validation": 2})

    def test_summary_names_oldest_unresolved_item(self):
        summary = build_incident_summary(self.sample_classified_records())
        self.assertEqual(summary["oldest_unresolved_event_id"], "event-b")
        self.assertIn("event-b", summary["summary_text"])

    def test_summary_suggests_an_action_per_cause(self):
        summary = build_incident_summary(self.sample_classified_records())
        self.assertIn("downstream timeout", summary["suggested_next_action_by_cause"])
        self.assertIn("validation", summary["suggested_next_action_by_cause"])
        self.assertIn("Suggested next actions:", summary["summary_text"])

    def test_summary_states_the_triage_boundary(self):
        summary = build_incident_summary(self.sample_classified_records())
        self.assertIn("triage aid", summary["summary_text"])

    def test_empty_input_produces_an_honest_empty_summary(self):
        summary = build_incident_summary([])
        self.assertEqual(summary["total_record_count"], 0)
        self.assertIsNone(summary["oldest_unresolved_event_id"])
        self.assertIn("Nothing to triage", summary["summary_text"])


class SampleFilesTests(unittest.TestCase):
    def test_bundled_samples_classify_into_every_cause(self):
        dead_letters = load_records_from_file(PROJECT_ROOT / "examples" / "sample_dead_letter_records.json")
        exceptions = load_records_from_file(PROJECT_ROOT / "examples" / "sample_reconciliation_exceptions.json")
        classified = classify_records(dead_letters + exceptions)
        causes = {record["likely_cause"] for record in classified}
        self.assertEqual(causes, {"downstream timeout", "validation", "invariant violation", "poison payload", "unknown"})


if __name__ == "__main__":
    unittest.main()
