# Zero Lost Events

A runnable, end-to-end demo of a Kafka design whose promise is narrow and
provable: **no accepted event is ever lost, and no event is ever applied
twice.** Delivery is at-least-once by design; consumers are built to absorb
duplicates, so every event's *effect* lands exactly once — and a
reconciliation audit checks that claim instead of asking you to believe it.

This repository is the umbrella demo for the "Zero Lost Events" series. It
composes four component repositories, two Kafka clusters, and two database
stores into one system you can start with a single script, break on
purpose, and watch recover.

## The components

| Component | Repository | What it does |
|---|---|---|
| Store-and-forward producer | [kafka-store-and-forward](https://github.com/saiprasadveluru139/kafka-store-and-forward) | Persists every event in an event store before sending, forwards it under a circuit breaker (primary cluster → secondary cluster), and replays whatever could not be sent. |
| Idempotent consumer | [kafka-idempotent-consumer](https://github.com/saiprasadveluru139/kafka-idempotent-consumer) | Applies each event's effect exactly once via an inbox claim table, even when the event is delivered twice (and in this design it is delivered twice on purpose — see below). |
| Event reconciliation | [kafka-event-reconciliation](https://github.com/saiprasadveluru139/kafka-event-reconciliation) | Compares, per window, what was stored/sent against what was consumed; prints outcome counts and a window event. This is the audit that produces the demo's verdict. |
| Cluster coordinator | [kafka-cluster-coordinator](https://github.com/saiprasadveluru139/kafka-cluster-coordinator) | Assigns group keys to forwarder instances deterministically and rebalances with minimal movement when an instance dies. |

Plus two tools that live in this repository:

- **Load generator** (`load_generator/`) — deterministic synthetic
  transaction events (same seed → same run), with the expected-events
  manifest that reconciliation and the verdict are checked against.
- **AI operations module** (`ai_operations/`) — offline, deterministic
  triage of dead-letter records and reconciliation exceptions for human
  operators. It classifies and summarises; it never decides anything
  about delivery. See "The AI operations boundary" below.

## Architecture

```
                        REGION A                                   REGION B
 ┌────────────────────────────────────────────┐   ┌────────────────────────────────────────────┐
 │                                            │   │                                            │
 │  load generator                            │   │                                            │
 │       │ synthetic events                   │   │                                            │
 │       ▼                                    │   │                                            │
 │  store-and-forward ──► event store (PG A)  │   │                          event store (PG B)│
 │       │  circuit breaker                   │   │                                            │
 │       ├──────────────► Kafka cluster A     │   │     Kafka cluster B ◄──────────────┐       │
 │       │  failover     (local: transactions,│   │     (local: transactions,          │       │
 │       └──────────────►  remote: secondary. │   │      remote: primary.transactions) │       │
 │                         transactions)      │   │                                    │       │
 │                            ▲   │           │   │           │   ▲                    │       │
 │              MirrorMaker 2 │   │ MM2       │   │    MM2    │   │ MirrorMaker 2      │       │
 │                            └───┼───────────┼───┼───────────┘   │                    │       │
 │                                ▼           │   │           ▼                        │       │
 │  consumer profile A (local + remote topics)│   │ consumer profile B (local + remote)│       │
 │       │ inbox claim ► effect applied once  │   │      inbox claim ► effect once     │       │
 └────────────────────────────────────────────┘   └────────────────────────────────────────────┘
        │                                                  │
        └──────────────► event reconciliation ◄────────────┘
                  per window: expected vs consumed vs matched
                  missing / duplicated-in-effect counts + window event
```

The frame, in plain terms:

- **Two clusters, active-active.** Producers write to their local cluster.
  MirrorMaker 2 replicates both ways; a topic named `transactions` on one
  cluster arrives on the other as `<source>.transactions`. Consumers only
  ever read their local cluster — which, thanks to replication, holds the
  full stream.
- **Store before you send.** An event is durable in the event store before
  any send is attempted, so a total cluster outage loses nothing: unsent
  rows wait in the store and the replay loop delivers them later.
- **Duplicates are the exhaust, not a bug.** Replication, failover, and
  replay all re-deliver. The idempotent consumer's inbox claim is what
  keeps "delivered twice" from becoming "applied twice."
- **Dual-profile consumption.** Each region's consumer reads both the
  local topic and the remote copy, so every event is delivered twice by
  design — the price of never depending on one cluster's view.
- **Reconciliation is the proof.** Per window, stored/sent events are
  compared against consumed effects. The demo's verdict is computed from
  reconciliation's printed counts and the load generator's manifest.

## Quickstart: the demo

You need Docker (with Compose v2) and, for two small host-side steps,
Python 3 (the script falls back to a `python:3.12-slim` container if
`python3` is not on the host).

```bash
./demo.sh                  # 10,000 transactions — the laptop demo
./demo.sh --scale 50000    # a larger run
./demo.sh --full           # 1,000,000 transactions — the full proof run
./demo.sh --no-failover    # skip the cluster-kill step (smoke run)
```

The script walks through: stack startup → coordinator assignment and
rebalance → load generation → consumption + observability dashboard →
**killing the primary Kafka cluster mid-run** and watching the producer's
circuit-breaker failover and the replay drain → reconciliation and the
computed verdict (`expected vs consumed vs matched, missing = 0,
duplicated-in-effect = 0`) → AI-operations triage of any dead letters and
exceptions. [DEMO.md](DEMO.md) explains each step, what to notice, and how
to troubleshoot.

## The million-transaction run

```bash
./demo.sh --full
```

That runs the identical pipeline at 1,000,000 transactions. Be aware of
what the design itself predicts (series chapter 16): at this scale the
bottleneck moves from Kafka to the databases — the event store's inserts,
claims, and status updates, and the consumer's per-event inbox
transaction. The run takes as long as it takes on your hardware; this
repository makes no timing or throughput claims, and **no
million-transaction run has been performed by the authors** — the `--full`
path exists so you can perform one and read its reconciliation verdict.

Scaling notes that come from the design, not from benchmarks:

- The forwarder batches its sends *and* its status updates; batching only
  the sends moves the bottleneck rather than removing it.
- Reconciliation windows are bounded by event count as well as by time,
  so a traffic spike subdivides windows instead of inflating them.
- Forwarding parallelism is capped by distinct group keys: a backlog
  concentrated in a few hot keys drains at those keys' serial rates.

## The AI operations boundary

The `ai_operations/` module reads dead-letter records and reconciliation
exception lists (JSON) and produces (a) a triage classification per record
— transient vs business error, a likely-cause category (validation,
invariant violation, downstream timeout, poison payload, unknown), and the
rule that fired — and (b) a plain-English incident summary: counts by
class and cause, the oldest unresolved item, and a suggested next action
per class.

It is deliberately boring technology: offline, deterministic, rule-based,
standard library only, no external APIs or keys. That is the point. The
system's guarantees come from the deterministic machinery — the store,
the inbox claim, the reconciliation verdict. This module only helps
humans triage what that machinery reports. It never settles a claim,
never closes a window, never replays or discards a record.

```bash
python3 -m ai_operations.triage_records \
  --dead-letter-file-path examples/sample_dead_letter_records.json \
  --exceptions-file-path examples/sample_reconciliation_exceptions.json
```

## Repository layout

```
docker-compose.yml        the full stack (2 clusters, MM2, 2 stores, 4 components)
config/                   MirrorMaker 2 configuration
components/               per-component Dockerfiles (clone + Maven build)
load_generator/           deterministic synthetic load + expected-events manifest
ai_operations/            offline triage of dead letters / exceptions
tools/                    verdict computation + observability summary scripts
examples/                 sample dead-letter / exception inputs for the triage module
tests/                    Python unit tests (standard-library unittest)
demo.sh                   the scripted end-to-end demo
DEMO.md                   the walkthrough: what to notice, timings, troubleshooting
```

## Tests

```bash
python3 -m unittest discover   # from the repository root
```

The Python tests cover load-generator determinism (same seed → same event
ID sequence and per-account counts), manifest correctness, every triage
classification rule and the transient/business split, the incident
summary's contents, and the verdict computation. The Java components carry
their own tests in their own repositories.

## Honest limits

- **One broker per cluster.** This is a laptop demo topology. It
  demonstrates failover between *clusters*, not broker-level replication
  inside a cluster; a production deployment would run several brokers per
  cluster.
- **At-least-once is the ceiling.** Nothing here — or anywhere — delivers
  exactly-once across two clusters. The design's claim is
  effectively-once *application* of effects, proven by reconciliation.
- **No global ordering.** Ordering holds per group key (per partition).
  Records for different keys interleave freely, especially after failover
  and replication.
- **The database is the bottleneck at scale.** See "The
  million-transaction run" above.
- **Synthetic data only.** Every account, amount, and event in this
  repository is generated. There is no real-world data of any kind.
- **The demo's verdict is only as strong as its inputs.** If the
  reconciliation component's output cannot be parsed, the verdict tool
  fails loudly (exit code 2) rather than guessing.

## License

MIT — see [LICENSE](LICENSE).
