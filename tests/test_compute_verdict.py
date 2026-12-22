"""Unit tests for the verdict computation from reconciliation output."""

import sys
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "tools"))

from compute_verdict import compute_verdict, parse_reconciliation_counts  # noqa: E402


class ParseReconciliationCountsTests(unittest.TestCase):
    def test_parses_labelled_counts(self):
        counts = parse_reconciliation_counts("window reconciled\nmatched: 10000\nmissing: 0\nduplicated_in_effect: 0\n")
        self.assertEqual(counts, {"matched": 10000, "missing": 0, "duplicated_in_effect": 0})

    def test_parses_count_first_wording(self):
        counts = parse_reconciliation_counts("10000 events matched, 0 events missing, 0 events duplicated in effect")
        self.assertEqual(counts["matched"], 10000)
        self.assertEqual(counts["missing"], 0)
        self.assertEqual(counts["duplicated_in_effect"], 0)

    def test_returns_none_when_counts_are_absent(self):
        self.assertIsNone(parse_reconciliation_counts("reconciliation finished without a summary"))


class ComputeVerdictTests(unittest.TestCase):
    def test_passes_only_when_nothing_is_missing_or_duplicated(self):
        verdict = compute_verdict(10000, {"matched": 10000, "missing": 0, "duplicated_in_effect": 0})
        self.assertEqual(verdict["verdict"], "PASS")

    def test_fails_when_events_are_missing(self):
        verdict = compute_verdict(10000, {"matched": 9999, "missing": 1, "duplicated_in_effect": 0})
        self.assertEqual(verdict["verdict"], "FAIL")

    def test_fails_when_effects_are_duplicated(self):
        verdict = compute_verdict(10000, {"matched": 10000, "missing": 0, "duplicated_in_effect": 3})
        self.assertEqual(verdict["verdict"], "FAIL")

    def test_fails_when_matched_does_not_equal_expected(self):
        verdict = compute_verdict(10000, {"matched": 9000, "missing": 0, "duplicated_in_effect": 0})
        self.assertEqual(verdict["verdict"], "FAIL")


if __name__ == "__main__":
    unittest.main()
