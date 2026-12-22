"""Offline, deterministic AI-operations helpers for the Zero Lost Events demo.

This package only helps humans triage operational output (dead-letter
records and reconciliation exceptions). It never decides whether an event
was applied, never closes a reconciliation window, and never replays or
discards a record. The guarantees come from the deterministic machinery
(store-and-forward, the inbox claim, reconciliation); this module only
makes the machinery's output easier to read.
"""
