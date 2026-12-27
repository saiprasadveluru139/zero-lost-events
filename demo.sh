#!/usr/bin/env bash
# Zero Lost Events — scripted end-to-end demo.
#
#   ./demo.sh                 laptop-scale run (10,000 transactions)
#   ./demo.sh --scale 50000   a larger run
#   ./demo.sh --full          the full proof run (1,000,000 transactions)
#   ./demo.sh --no-failover   skip the cluster-kill step (quick smoke run)
#
# The script is idempotent: re-running it reuses the running stack and
# overwrites the previous run's artifacts under demo-data/.
#
# Steps:
#   1. start the compose stack and wait for health
#   2. run the coordinator demo (assignment + rebalance)
#   3. run the load generator into the producer path
#   4. let consumers apply; print the observability summary
#   5. kill the primary cluster mid-run; show circuit-breaker failover
#      and replay draining; restart the primary
#   6. run reconciliation for the window; print the verdict
#   7. triage dead letters / reconciliation exceptions (AI operations)
set -euo pipefail
cd "$(dirname "$0")"

SCALE="${DEMO_TRANSACTION_COUNT:-10000}"
ACCOUNTS="${DEMO_ACCOUNT_COUNT:-100}"
SEED="${DEMO_SEED:-42}"
RUN_FAILOVER=1

while [ $# -gt 0 ]; do
  case "$1" in
    --scale) SCALE="$2"; shift 2 ;;
    --full) SCALE=1000000; shift ;;
    --accounts) ACCOUNTS="$2"; shift 2 ;;
    --seed) SEED="$2"; shift 2 ;;
    --no-failover) RUN_FAILOVER=0; shift ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

if docker compose version >/dev/null 2>&1; then
  COMPOSE="docker compose"
elif command -v docker-compose >/dev/null 2>&1; then
  COMPOSE="docker-compose"
else
  echo "error: Docker Compose is required (docker compose / docker-compose not found)." >&2
  exit 2
fi

HOST_DEMO_DATA_DIRECTORY="$PWD/demo-data"
mkdir -p "$HOST_DEMO_DATA_DIRECTORY"

banner() {
  echo ""
  echo "=================================================================="
  echo "STEP $1: $2"
  echo "=================================================================="
}

wait_for_kafka() {
  service_name="$1"
  echo "waiting for $service_name to answer..."
  for attempt in $(seq 1 60); do
    if $COMPOSE exec -T "$service_name" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1; then
      echo "$service_name is up"
      return 0
    fi
    sleep 5
  done
  echo "error: $service_name did not become healthy in time" >&2
  return 1
}

topic_record_count() {
  cluster_service="$1"
  topic_name="$2"
  offsets="$($COMPOSE exec -T "$cluster_service" /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic "$topic_name" 2>/dev/null || true)"
  if [ -z "$offsets" ]; then
    echo "0"
  else
    echo "$offsets" | awk -F: '{sum += $3} END {print sum + 0}'
  fi
}

copy_from_demo_data_volume() {
  remote_path="$1"
  local_path="$2"
  $COMPOSE run --rm -T --entrypoint cat load-generator "$remote_path" > "$local_path" 2>/dev/null || return 1
}

run_python() {
  if command -v python3 >/dev/null 2>&1; then
    python3 "$@"
  else
    docker run --rm -v "$PWD:/work" -w /work python:3.12-slim python3 "$@"
  fi
}

# ---------------------------------------------------------------- step 1
banner 1 "Start the compose stack and wait for health"
echo "Two Kafka clusters (KRaft, one broker each), MirrorMaker 2 replicating"
echo "bidirectionally, two PostgreSQL stores, and the four component services."
$COMPOSE up -d --build
wait_for_kafka kafka-primary
wait_for_kafka kafka-secondary
$COMPOSE ps

# ---------------------------------------------------------------- step 2
banner 2 "Coordinator demo: registration, deterministic assignment, rebalance"
echo "The coordinator registers forwarder instances, assigns group keys"
echo "deterministically, and rebalances with minimal movement when an"
echo "instance dies. Watch: the same instance set always produces the same"
echo "assignment, and only the dead instance's keys move."
$COMPOSE run --rm cluster-coordinator 2>&1 | tee "$HOST_DEMO_DATA_DIRECTORY/coordinator-output.txt"

# ---------------------------------------------------------------- step 3
banner 3 "Load generator: $SCALE synthetic transactions into the producer path"
echo "Deterministic run: seed $SEED, $ACCOUNTS synthetic accounts."
echo "The generator writes the expected-events manifest that steps 6-7"
echo "check against. Nothing about this data is real: synthetic accounts,"
echo "synthetic amounts, generated on the spot."
$COMPOSE run --rm load-generator \
  --transactions "$SCALE" \
  --accounts "$ACCOUNTS" \
  --seed "$SEED" \
  --bootstrap-servers kafka-primary:9092 \
  --topic "${TRANSACTIONS_TOPIC:-transactions}" \
  --manifest-file-path /demo-data/expected-events-manifest.jsonl
copy_from_demo_data_volume /demo-data/expected-events-manifest.jsonl "$HOST_DEMO_DATA_DIRECTORY/expected-events-manifest.jsonl"
copy_from_demo_data_volume /demo-data/expected-events-manifest.jsonl.summary.json "$HOST_DEMO_DATA_DIRECTORY/expected-events-manifest.jsonl.summary.json"

# ---------------------------------------------------------------- step 4
banner 4 "Consumers apply effects; observability summary"
echo "Waiting for profile A to apply the run before reading the dashboard..."
echo "(Gate: profile A's consumer-group lag on the primary cluster is zero"
echo "with the group actually present, and the primary store holds at least"
echo "$SCALE consumer-written outcome rows. MirrorMaker's internal consumer"
echo "groups are deliberately not counted: their heartbeat/checkpoint lag"
echo "need never sit at exactly zero, so counting them would stall here.)"
LAG_WAIT_BUDGET_SECONDS=$((300 + SCALE / 100))
elapsed=0
gate_passed=0
while [ "$elapsed" -lt "$LAG_WAIT_BUDGET_SECONDS" ]; do
  # Columns: GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG ...
  lag_and_rows="$($COMPOSE exec -T kafka-primary /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group orders-consumer-group 2>/dev/null | awk '$1 == "orders-consumer-group" && $6 ~ /^[0-9]+$/ {sum += $6; rows += 1} END {print (sum + 0) " " (rows + 0)}' || echo "0 0")"
  profile_a_lag="${lag_and_rows%% *}"
  profile_a_rows="${lag_and_rows##* }"
  outcome_count="$($COMPOSE exec -T postgres-primary psql -U "${POSTGRES_USERNAME:-zero_lost_events}" -d "${PRIMARY_DATABASE_NAME:-event_store_primary}" -Atc "SELECT count(*) FROM reconciliation_event_outcomes" 2>/dev/null || echo 0)"
  case "$outcome_count" in ''|*[!0-9]*) outcome_count=0 ;; esac
  echo "profile A lag: $profile_a_lag (partitions reporting: $profile_a_rows); outcome rows in primary store: $outcome_count / $SCALE"
  if [ "$profile_a_rows" -gt 0 ] && [ "$profile_a_lag" -eq 0 ] && [ "$outcome_count" -ge "$SCALE" ]; then
    gate_passed=1
    break
  fi
  sleep 10
  elapsed=$((elapsed + 10))
done
if [ "$gate_passed" -ne 1 ]; then
  echo "warning: profile A did not settle within ${LAG_WAIT_BUDGET_SECONDS}s — continuing anyway;" >&2
  echo "warning: check '$COMPOSE logs idempotent-consumer-profile-a' before trusting step 6." >&2
fi
tools/print_observability_summary.sh "$COMPOSE"

# ---------------------------------------------------------------- step 5
if [ "$RUN_FAILOVER" -eq 1 ]; then
  banner 5 "Kill the primary cluster mid-run: failover, then replay"
  secondary_local_before="$(topic_record_count kafka-secondary "${TRANSACTIONS_TOPIC:-transactions}")"
  secondary_remote_before="$(topic_record_count kafka-secondary "primary.${TRANSACTIONS_TOPIC:-transactions}")"
  echo "secondary cluster before the kill: local topic holds $secondary_local_before records, remote copy of the primary holds $secondary_remote_before"
  echo ""
  echo ">>> stopping the primary Kafka cluster now"
  $COMPOSE stop kafka-primary
  echo ">>> primary cluster is down. The store-and-forward producer's circuit"
  echo ">>> breaker now routes sends to the secondary cluster; anything that"
  echo ">>> cannot be sent stays in the event store as NEW / SENT_FAILED rows"
  echo ">>> for the replay loop. Recent store-and-forward log lines:"
  sleep 15
  $COMPOSE logs --tail 60 store-and-forward || true
  secondary_local_after="$(topic_record_count kafka-secondary "${TRANSACTIONS_TOPIC:-transactions}")"
  echo ""
  echo "secondary cluster local topic now holds $secondary_local_after records (was $secondary_local_before):"
  echo "growth here while the primary is down is the failover channel carrying traffic."
  echo ""
  echo ">>> restarting the primary cluster"
  $COMPOSE start kafka-primary
  wait_for_kafka kafka-primary
  echo ">>> primary is back. The replay loop drains the store backlog;"
  echo ">>> watching the store until the backlog stops shrinking..."
  tools/print_observability_summary.sh "$COMPOSE"
else
  banner 5 "Failover step skipped (--no-failover)"
fi

# ---------------------------------------------------------------- step 6
banner 6 "Reconciliation for the window, and the verdict"
echo "Reconciliation compares what was stored/sent against what was"
echo "consumed for the window, and prints outcome counts plus a window"
echo "event. The verdict below is computed from that output and the load"
echo "generator's manifest — never hard-coded."
# Re-running the demo with the same seed derives the same window, and a
# window that already reconciled clean is a no-op in the engine (it
# prints no counts, so no verdict could be computed). The demo owns this
# database, so clear the window-state rows first and let the engine
# judge the window fresh against the current data. The persisted
# outcome row is upserted by the engine, so nothing else needs clearing.
$COMPOSE exec -T postgres-primary psql -U "${POSTGRES_USERNAME:-zero_lost_events}" -d "${PRIMARY_DATABASE_NAME:-event_store_primary}" -Atc \
  "DO \$\$ BEGIN IF to_regclass('public.reconciliation_windows') IS NOT NULL THEN DELETE FROM reconciliation_windows; END IF; END \$\$;" >/dev/null 2>&1 || true
$COMPOSE run --rm event-reconciliation 2>&1 | tee "$HOST_DEMO_DATA_DIRECTORY/reconciliation-output.txt"
copy_from_demo_data_volume /demo-data/reconciliation-exceptions.json "$HOST_DEMO_DATA_DIRECTORY/reconciliation-exceptions.json" || true
VERDICT_EXIT_CODE=0
run_python tools/compute_verdict.py \
  --manifest-file-path "$HOST_DEMO_DATA_DIRECTORY/expected-events-manifest.jsonl" \
  --reconciliation-output-file-path "$HOST_DEMO_DATA_DIRECTORY/reconciliation-output.txt" || VERDICT_EXIT_CODE=$?

# ---------------------------------------------------------------- step 7
banner 7 "AI operations: triage of dead letters and reconciliation exceptions"
echo "The dead-letter topic's current contents and any reconciliation"
echo "exceptions are fed through the offline triage module. It classifies"
echo "and summarises for a human; it never changes a verdict."
$COMPOSE exec -T kafka-primary /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic dead-letter-transactions \
  --from-beginning --max-messages 10000 --timeout-ms 15000 \
  > "$HOST_DEMO_DATA_DIRECTORY/dead-letter-records.jsonl" 2>/dev/null || true
run_python -m ai_operations.triage_records \
  --dead-letter-file-path "$HOST_DEMO_DATA_DIRECTORY/dead-letter-records.jsonl" \
  --exceptions-file-path "$HOST_DEMO_DATA_DIRECTORY/reconciliation-exceptions.json" \
  --classified-output-file-path "$HOST_DEMO_DATA_DIRECTORY/classified-records.json"

echo ""
echo "=================================================================="
echo "DEMO COMPLETE"
echo "Artifacts for this run are in demo-data/ (manifest, coordinator and"
echo "reconciliation output, verdict inputs, triage classification)."
echo "Stop the stack with: $COMPOSE down   (add -v to also drop the data)"
echo "=================================================================="
if [ "$VERDICT_EXIT_CODE" -ne 0 ]; then
  echo "note: the step 6 verdict did not pass (exit code $VERDICT_EXIT_CODE) — see the verdict and triage output above."
  exit "$VERDICT_EXIT_CODE"
fi
