"""Compute the demo's "zero lost events" verdict from reconciliation output.

The verdict is never hard-coded. This tool reads:

- the expected-events manifest summary written by the load generator
  (``<manifest>.summary.json`` with ``total_event_count``), and
- the text output of the kafka-event-reconciliation component, from which
  it parses the matched / missing / duplicated-in-effect counts.

The verdict passes only when missing is 0, duplicated-in-effect is 0, and
matched equals the expected count from the manifest. If the reconciliation
output does not contain parseable counts, the tool exits with code 2 and
says so — it never invents a verdict.
"""

import argparse
import json
import re
import sys
from pathlib import Path

COUNT_PATTERNS = {
    "matched": (
        r"matched(?:_count)?\s*[:=]\s*(\d+)",
        r"(\d+)\s+events?\s+matched",
    ),
    "missing": (
        r"missing(?:_count)?\s*[:=]\s*(\d+)",
        r"(\d+)\s+events?\s+missing",
    ),
    "duplicated_in_effect": (
        r"duplicat\w*(?:_in_effect)?(?:_count)?\s*[:=]\s*(\d+)",
        r"(\d+)\s+events?\s+duplicated",
    ),
}


def parse_reconciliation_counts(reconciliation_output_text):
    """Parse outcome counts from reconciliation output text; None if absent."""
    counts = {}
    lowered_text = reconciliation_output_text.lower()
    for count_name, patterns in COUNT_PATTERNS.items():
        value = None
        for pattern in patterns:
            match = re.search(pattern, lowered_text)
            if match:
                value = int(match.group(1))
                break
        if value is None:
            return None
        counts[count_name] = value
    return counts


def load_expected_event_count(manifest_file_path):
    """Read the expected total from the manifest's summary JSON file."""
    manifest_path = Path(manifest_file_path)
    summary_path = manifest_path.with_suffix(manifest_path.suffix + ".summary.json")
    with summary_path.open("r", encoding="utf-8") as summary_file:
        summary = json.load(summary_file)
    return int(summary["total_event_count"])


def compute_verdict(expected_event_count, reconciliation_counts):
    """Return the verdict dict for the given expected and reconciled counts."""
    missing_count = reconciliation_counts["missing"]
    duplicated_count = reconciliation_counts["duplicated_in_effect"]
    matched_count = reconciliation_counts["matched"]
    passed = missing_count == 0 and duplicated_count == 0 and matched_count == expected_event_count
    return {
        "expected": expected_event_count,
        "consumed_and_matched": matched_count,
        "missing": missing_count,
        "duplicated_in_effect": duplicated_count,
        "verdict": "PASS" if passed else "FAIL",
    }


def format_verdict(verdict):
    lines = [
        "Zero Lost Events verdict",
        "========================",
        "expected:              %d" % verdict["expected"],
        "consumed and matched:  %d" % verdict["consumed_and_matched"],
        "missing:               %d" % verdict["missing"],
        "duplicated in effect:  %d" % verdict["duplicated_in_effect"],
        "verdict:               %s" % verdict["verdict"],
    ]
    if verdict["verdict"] == "PASS":
        lines.append("Every expected event was consumed and matched, none were lost, and none were applied twice.")
    else:
        lines.append("The run did NOT prove zero lost events. Read the reconciliation output above and the triage summary for the exceptions.")
    return "\n".join(lines)


def main(argument_list=None):
    parser = argparse.ArgumentParser(description="Compute the zero-lost-events verdict from reconciliation output.")
    parser.add_argument("--manifest-file-path", required=True, help="path to the expected-events manifest JSONL written by the load generator")
    parser.add_argument("--reconciliation-output-file-path", required=True, help="path to a file containing the reconciliation component's printed output")
    arguments = parser.parse_args(argument_list)
    reconciliation_output_text = Path(arguments.reconciliation_output_file_path).read_text(encoding="utf-8")
    reconciliation_counts = parse_reconciliation_counts(reconciliation_output_text)
    if reconciliation_counts is None:
        print("error: could not parse matched/missing/duplicated counts from the reconciliation output; no verdict can be computed.", file=sys.stderr)
        return 2
    expected_event_count = load_expected_event_count(arguments.manifest_file_path)
    verdict = compute_verdict(expected_event_count, reconciliation_counts)
    print(format_verdict(verdict))
    return 0 if verdict["verdict"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
