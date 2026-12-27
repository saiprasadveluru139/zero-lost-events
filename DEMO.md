# DEMO.md — the Zero Lost Events walkthrough

This is the script for presenting the system. `./demo.sh` runs the whole
thing; this document explains what each step does, what to point at while
it runs, and what can go wrong.

**Before you start:** Docker (with Compose v2) must be running. The first
run builds four Java component images by cloning their repositories and
running Maven inside Docker — that takes a while and needs network
access. Later runs reuse the cached images. Python 3 on the host is used
for the verdict and triage steps; if it is missing, the script runs them
in a `python:3.12-slim` container instead.

```bash
./demo.sh                  # 10,000 transactions (the laptop demo)
./demo.sh --scale 50000    # a larger run
./demo.sh --full           # 1,000,000 transactions (the full proof run)
./demo.sh --no-failover    # skip step 5 (quick smoke run)
```

There are no honest timings to quote in advance: every step takes as long
as it takes on the machine in front of you. The load and drain steps are
the long poles at large scales, and the full 1,000,000-transaction run is
an endurance run, not a coffee break. What follows describes what you
will *see*, not how long it will take.

---

## Step 1 — Start the stack

**What happens:** Compose builds and starts two independent Kafka
clusters (KRaft mode, one broker each — `kafka-primary`,
`kafka-secondary`), two PostgreSQL stores (one per region), MirrorMaker 2
replicating the `transactions` topic in both directions, a one-shot
topic-setup job, and the long-running components: store-and-forward and
the two idempotent-consumer profiles. Healthchecks gate the startup
order, so dependents wait for healthy dependencies.

**What to notice:**

- The two clusters are genuinely independent: separate KRaft controllers,
  separate cluster IDs, separate data volumes. Neither is a replica of
  the other at the Kafka level — the *replication between them* is
  MirrorMaker 2's job.
- Remote-topic naming: `transactions` produced on the primary arrives on
  the secondary as `primary.transactions`, and vice versa. That prefix is
  also the loop guard — MirrorMaker 2 never re-replicates a prefixed
  topic.
- One database per region. The event store and the inbox live next to the
  components that use them; nothing in the hot path crosses regions.

## Step 2 — Coordinator: assignment and rebalance

**What happens:** the `kafka-cluster-coordinator` demo runs once and
exits. It registers a set of forwarder instances, computes the assignment
of group keys to instances, then kills one instance and recomputes.

**What to notice:**

- The assignment is a pure function of (key set, instance set): run it
  twice with the same inputs and you get the same map. Ownership is
  computed, not negotiated.
- When the instance dies, only *its* keys move. The rest of the map is
  untouched — that minimal movement is what "zero-downtime rebalancing"
  actually means here: unmoved keys never pause. (It does not mean
  handover is free; the defences during handover are claim leases on the
  producer side and idempotent processing on the consumer side.)

## Step 3 — Load generation

**What happens:** the load generator produces the run's synthetic
transactions — event ID, synthetic account ID (the group key), amount,
timestamp — and publishes them to the primary cluster's `transactions`
topic, keyed by account, with the event ID in the `event-id` header the
idempotent consumer reads. It also writes the **expected-events
manifest**: one JSON line per event plus a summary with the total and
per-account counts. And it seeds the two producer-side tables the
reconciler reads, in the primary store database: one
`transaction_records` row (the business ledger) and one `event_store`
row (the stored/sent record) per event, derived deterministically from
the same events (the Compose stack passes the database URL; re-running
the same seed inserts nothing twice). Say this plainly if asked: in the
Docker stack the generator publishes straight to Kafka, so those two
tables are seeded fixture data for the stored/sent side — the consumer
outcomes they are reconciled against in step 6 are written by the real
consumers applying the real Kafka records, and the store-and-forward
service runs its forwarder loop alongside (step 5).

**What to notice:**

- The run is deterministic: `--seed 42` (the default) always generates
  the same event ID sequence and the same per-account counts. Anyone can
  re-run the generator and reproduce the manifest exactly.
- The manifest is the demo's ground truth. Steps 6 and 7 are checked
  against it — the verdict is not the system grading its own homework
  from its own counters alone; the expectation was written down *before*
  the run by a separate tool.
- All data is synthetic. The accounts do not exist; the amounts are
  random numbers in a range.

## Step 4 — Consumption and the observability summary

**What happens:** the script waits for profile A to settle — its
consumer-group lag on the primary cluster at zero and at least the run's
event count in consumer-written outcome rows in the primary store —
then prints the observability summary: event-store depth and
per-status counts, replay backlog (SENT_FAILED rows), applied counts
from the stores, consumer lag per profile, and topic end offsets on both
clusters.

**What to notice** (these are the design's chapter-15 signals):

- **Store depth** (NEW rows) should saw-tooth near zero in steady state;
  the age of the oldest NEW row is the honest delivery-delay metric.
- **Replay backlog** (SENT_FAILED) should be flat at zero outside the
  failover step.
- **Lag per profile:** profiles A and B consume the same logical stream
  from different clusters; the *difference* between their lags is the
  replication-plus-consumption delay a failover would inherit.
- Every number on this dashboard is measured live from the stack. If a
  signal cannot be read, the script prints "not available" — it never
  fills in a plausible value.

## Step 5 — Kill the primary cluster mid-run

**What happens:** the script records the secondary cluster's topic
offsets, stops the primary Kafka container, waits, and shows the
store-and-forward service's recent logs; then it restarts the primary and
prints the observability summary again so you can watch the store drain.

**What to notice:**

- While the primary is down, sends do not vanish. The forwarder's circuit
  breaker opens on failed callbacks and routes sends to the secondary
  cluster — watch the secondary's local `transactions` topic grow while
  its peer is stopped. Anything that cannot be sent at all stays in the
  event store as NEW / SENT_FAILED rows. Nothing was ever only in memory,
  so nothing is lost.
- Consumers in region B keep applying effects from their local cluster
  the whole time. Losing a cluster is a capacity event and a countdown,
  not a correctness emergency.
- After the primary returns, the replay loop drains the backlog. At the
  default 10,000-transaction scale the backlog may already be small by
  the time the cluster stops — the failover is most dramatic at
  `--scale 50000` and above, where forwarding is genuinely still in
  flight when the kill lands. Either way, step 6 is where the claim gets
  proven; this step is where you watch the mechanism.
- Duplicates after failover are expected — a send whose acknowledgement
  was lost may exist on both clusters. That is precisely what the inbox
  claim exists to absorb, and step 6 counts duplicated *effects*, which
  is the number that must be zero.

## Step 6 — Reconciliation and the verdict

**What happens:** the reconciliation component runs for the demo window
(derived from the seeded `event_store` span for the stream) and prints
its outcome counts and a window event. Before it runs, the script clears
the demo database's window-state rows, so re-running the demo with the
same seed re-judges the same window fresh instead of hitting the
engine's already-reconciled-clean no-op. The script then feeds
that output and the load generator's manifest to
`tools/compute_verdict.py`, which prints:

```
expected:              10000
consumed and matched:  10000
missing:               0
duplicated in effect:  0
verdict:               PASS
```

(the counts shown are the shape of the output, from whatever scale you
ran — they are read from the run, not from this document).

**What to notice:**

- The verdict is *computed*: expected from the manifest, matched /
  missing / duplicated-in-effect parsed from reconciliation's own
  printed output. If reconciliation's output cannot be parsed, the
  verdict tool exits with code 2 and says so — there is no path in this
  repository that prints PASS by assumption.
- Reconciliation's proof of application is a row the consumer itself
  wrote: since kafka-idempotent-consumer 0.1.3, every applied effect
  records an `APPLIED` row in `reconciliation_event_outcomes`, in the
  same transaction as the idempotency claim and the effect. An event
  with no row was genuinely never applied — that is what "missing"
  means here — and a row whose processing count is above one is what
  "duplicated in effect" counts.
- A FAIL is a real result, not a script error: it means reconciliation
  found events unaccounted for, and step 7 exists to help a human work
  through exactly those exceptions.

## Step 7 — AI operations triage

**What happens:** the current contents of the dead-letter topic and any
reconciliation exceptions file are fed through `ai_operations/`, which
prints a triage classification per record and a plain-English incident
summary: counts by failure kind (transient vs business) and likely cause
(validation, invariant violation, downstream timeout, poison payload,
unknown), the oldest unresolved item, and a suggested next action per
cause.

**What to notice:**

- The module is offline and deterministic — standard library only, no
  model, no API keys. Same input, same classification, and every record
  names the rule that fired.
- The boundary is the feature: this module **helps a human read the
  system's output faster**. It does not settle claims, close windows,
  replay, or discard anything. Repairs still happen by replay through
  the normal path and are proven by a window that reconciles clean.
- On a clean run there may be nothing to triage — the summary will say
  exactly that. The bundled files under `examples/` show the module's
  output shape on sample records covering every cause category:

  ```bash
  python3 -m ai_operations.triage_records \
    --dead-letter-file-path examples/sample_dead_letter_records.json \
    --exceptions-file-path examples/sample_reconciliation_exceptions.json
  ```

## After the demo

Run artifacts live in `demo-data/`: the manifest and its summary, the
coordinator output, the reconciliation output, and the classified triage
records. Stop the stack with `docker compose down` (add `-v` to also
delete the clusters' and stores' data volumes).

## Troubleshooting

- **`docker compose up` fails to build a component image.** The
  component Dockerfiles clone the component repositories from GitHub and
  run Maven inside the build — the machine needs network access to
  GitHub and Maven Central, and the sibling repository must exist and
  have a buildable `main`. The build log names the failing step.
- **A Kafka container exits with a storage-format error.** The KRaft
  data volume holds a cluster ID from an earlier, incompatible run.
  `docker compose down -v` removes the volumes; the next `up` formats
  fresh storage.
- **Step 4's lag never reaches zero.** Read the observability summary:
  a growing SENT_FAILED count points at the forwarder or a cluster; a
  growing store depth with zero failures points at drain rate. Check
  `docker compose logs store-and-forward` and the consumer services'
  logs before restarting anything — the store's rows are the evidence.
- **Step 6 exits with code 2 (unparseable reconciliation output).** The
  verdict tool could not find matched/missing/duplicated counts in the
  reconciliation component's printed output, which is saved verbatim in
  `demo-data/reconciliation-output.txt`. Check that file and the
  component's logs; the tool refuses to guess a verdict.
- **Step 6 verdict is FAIL.** Keep the artifacts. The exceptions that
  reconciliation produced are in `demo-data/` and step 7's triage output
  groups them by likely cause. A FAIL at a large scale with a small
  missing count is usually a window that closed before replication and
  consumption fully settled — re-running reconciliation for the same
  window after a pause is the first check.
- **Ports 19092 / 29092 already in use.** Something else on the host is
  bound to the demo's host ports. Set `PRIMARY_KAFKA_HOST_PORT` /
  `SECONDARY_KAFKA_HOST_PORT` in `.env` (see `.env.example`); containers
  talk to each other on the internal network regardless.
