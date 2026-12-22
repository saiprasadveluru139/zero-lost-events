# Changelog

All notable changes to this project are documented in this file.
The format is based on Keep a Changelog, and this project adheres to
Semantic Versioning.

## [0.1.0] - 2026-12-22

### Added

- Docker Compose stack: two independent KRaft-mode Kafka clusters
  (Apache Kafka 3.9.0, one broker each), MirrorMaker 2 replicating the
  `transactions` topic bidirectionally with `<source>.<topic>` remote
  naming, and two PostgreSQL stores (one per region), with healthchecks
  and dependency ordering throughout.
- The four component services (store-and-forward, idempotent consumer
  profiles A and B, event reconciliation, cluster coordinator) as
  containers built by multi-stage Dockerfiles that clone the component
  repositories from GitHub and build them with Maven; all configuration
  via environment variables, documented in `.env.example`.
- Deterministic Python load generator: synthetic transaction events,
  `--transactions` / `--accounts` / `--rate` / `--seed` options, progress
  and produced-count output, and the expected-events manifest (JSONL plus
  per-account summary) that the verdict is checked against.
- Offline AI operations module: rule-based triage classification of
  dead-letter records and reconciliation exceptions (transient vs
  business; validation / invariant violation / downstream timeout /
  poison payload / unknown; the fired rule is reported per record) and a
  plain-English incident summary.
- `demo.sh` + `DEMO.md`: the scripted seven-step demo, including killing
  the primary cluster mid-run, circuit-breaker failover and replay
  drain, reconciliation, and a verdict computed from reconciliation
  output (never hard-coded). `--scale N` and `--full` (1,000,000)
  options.
- Observability summary script surfacing store depth, replay backlog,
  per-profile consumer lag, topic offsets, and applied counts, measured
  live from the running stack.
- Python unit tests (29) covering generator determinism, manifest
  correctness, triage rules, incident summary contents, and verdict
  computation.
