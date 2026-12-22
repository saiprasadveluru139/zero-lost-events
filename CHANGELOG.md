# Changelog

All notable changes to this project are documented in this file.
The format is based on Keep a Changelog, and this project adheres to
Semantic Versioning.

## [0.1.3] - 2026-12-22

### Changed

- Demo-stack alignment with kafka-idempotent-consumer 0.1.3, which
  records reconciliation outcomes. Both consumer services in the Compose
  file now set `KIC_RECONCILIATION_OUTCOME_ENABLED: "true"` and
  `KIC_RECONCILIATION_OUTCOME_TABLE: reconciliation_event_outcomes`:
  every effect a consumer applies also writes its `APPLIED` row into
  that table in the profile's own database, in the same transaction as
  the idempotency claim and the effect. Previously nothing in the stack
  wrote `reconciliation_event_outcomes`, so reconciliation (demo step 6)
  reported every consumed event as missing downstream; the consumers
  now produce the inbox rows the reconciliation service reads. DEMO.md
  step 6 documents what the rows mean for the verdict.

## [0.1.2] - 2026-12-22

### Added

- The load generator now seeds the reconciliation ledger. Alongside the
  expected-events manifest it inserts one `transaction_records` row per
  generated event — the same synthetic data, in the shape of
  kafka-event-reconciliation's reference schema — into the primary store
  database. The Compose `load-generator` service passes
  `TRANSACTION_RECORDS_DATABASE_URL` (built from the `POSTGRES_*` /
  `PRIMARY_DATABASE_NAME` values) and waits for `postgres-primary` to be
  healthy; the generator's `--transaction-records-database-url` option
  (or the environment variable) is the opt-in when running it by hand.
  Insertion is deterministic and idempotent: transaction IDs derive from
  the event IDs and conflicts are ignored, so re-running a seed never
  duplicates the ledger. Previously nothing in the stack populated
  `transaction_records`, so reconciliation (demo step 6) had no business
  ledger to compare against.

### Changed

- Demo-stack alignment with the components' 0.1.2 releases:
  kafka-idempotent-consumer 0.1.2 ships the PostgreSQL JDBC driver and
  an executable service jar (`java -jar` starts
  `ConsumerApplicationMain`), which is what the consumer services'
  entrypoint runs; kafka-event-reconciliation 0.1.2 renames its inbox
  table to `reconciliation_event_outcomes`, clearing the
  shared-database collision with the consumer's `processed_events`
  claim table (same name, different shape — with `CREATE TABLE IF NOT
  EXISTS` on both sides, whichever was created first won and the other
  component's queries failed).

## [0.1.1] - 2026-12-22

### Fixed

- Compose environment alignment with the component services' actual
  configuration contracts (found by reading each component's main):
  - `store-and-forward` now also receives the exact names its service
    main reads — `PRIMARY_BOOTSTRAP_SERVERS`,
    `SECONDARY_BOOTSTRAP_SERVERS`, and `EVENT_TOPIC_NAME` — alongside
    the existing `*_KAFKA_BOOTSTRAP_SERVERS` / `TOPIC_NAME` aliases.
  - Both idempotent-consumer profiles now receive the full `KIC_*` set
    the consumer's service main requires — `KIC_BOOTSTRAP_SERVERS`,
    `KIC_JDBC_URL`, `KIC_JDBC_USERNAME`, `KIC_JDBC_PASSWORD`,
    `KIC_STREAMS` — plus `KIC_PROFILE_NAME` and the cluster aliases
    (`KIC_LOCAL_CLUSTER_ALIAS` / `KIC_REMOTE_CLUSTER_ALIAS` set to the
    MirrorMaker 2 cluster names), so profile A subscribes to
    `transactions` + `secondary.transactions` and profile B to
    `transactions` + `primary.transactions`. Previously neither consumer
    service received any `KIC_*` variable and both would have failed to
    start as shipped.
- The `KIC_JDBC_PASSWORD` interpolation as first committed carried a
  malformed default (`${POSTGRES_PASSWORD:<redacted>}`) that
  `docker compose config` rejected; corrected to the same
  `zero_lost_events_demo_password` default used by the other services.
- The `event-reconciliation` service no longer forces a default window
  ending 2027-01-01 (which the engine would always defer as not yet
  closed). The window variables are now optional pass-throughs: unset,
  the live reconciliation runnable (kafka-event-reconciliation 0.1.1)
  derives the window from the stored events for the stream; set both
  bounds to reconcile one fixed window.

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
