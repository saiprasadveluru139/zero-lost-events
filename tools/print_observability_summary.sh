#!/usr/bin/env bash
# Print the demo's observability summary (design chapter 15 / design
# details section 11.3): event store depth and per-status counts, replay
# backlog, applied (inbox) counts, consumer lag per profile, replication
# state, and dead-letter depth.
#
# Everything printed here is measured live from the running stack. Any
# signal that cannot be read is printed as "not available" rather than
# guessed. Usage: tools/print_observability_summary.sh [compose-command]
set -uo pipefail

COMPOSE="${1:-docker compose}"
POSTGRES_USER="${POSTGRES_USERNAME:-zero_lost_events}"

section() {
  echo ""
  echo "--- $1"
}

echo "Observability summary (measured live from the running stack)"
echo "=============================================================="

section "Event store depth and status counts (primary store)"
# Generic store readout: for every table in the primary store that has a
# `status` column, print the per-status row counts; for every table,
# print its total row count. NEW rows are the store depth; SENT_FAILED
# rows are the replay backlog.
$COMPOSE exec -T postgres-primary psql -U "$POSTGRES_USER" -d "${PRIMARY_DATABASE_NAME:-event_store_primary}" -Atc "
DO \$\$
DECLARE
  table_record record;
  status_record record;
  row_total bigint;
BEGIN
  FOR table_record IN
    SELECT table_name FROM information_schema.tables
    WHERE table_schema = 'public' AND table_type = 'BASE TABLE' ORDER BY table_name
  LOOP
    EXECUTE format('SELECT count(*) FROM %I', table_record.table_name) INTO row_total;
    RAISE INFO 'table %: % rows', table_record.table_name, row_total;
    IF EXISTS (
      SELECT 1 FROM information_schema.columns
      WHERE table_schema = 'public' AND table_name = table_record.table_name AND column_name = 'status'
    ) THEN
      FOR status_record IN
        EXECUTE format('SELECT status::text AS status_value, count(*) AS status_count FROM %I GROUP BY status ORDER BY status', table_record.table_name)
      LOOP
        RAISE INFO '  status %: %', status_record.status_value, status_record.status_count;
      END LOOP;
    END IF;
  END LOOP;
END
\$\$;" 2>&1 | sed 's/^INFO:  //' | grep -v '^DO$' || echo "store readout not available"

section "Applied effects (secondary store / profile B inbox)"
$COMPOSE exec -T postgres-secondary psql -U "$POSTGRES_USER" -d "${SECONDARY_DATABASE_NAME:-event_store_secondary}" -Atc "
DO \$\$
DECLARE
  table_record record;
  row_total bigint;
BEGIN
  FOR table_record IN
    SELECT table_name FROM information_schema.tables
    WHERE table_schema = 'public' AND table_type = 'BASE TABLE' ORDER BY table_name
  LOOP
    EXECUTE format('SELECT count(*) FROM %I', table_record.table_name) INTO row_total;
    RAISE INFO 'table %: % rows', table_record.table_name, row_total;
  END LOOP;
END
\$\$;" 2>&1 | sed 's/^INFO:  //' | grep -v '^DO$' || echo "secondary store readout not available"

section "Consumer lag per profile (records-lag per group, per cluster)"
echo "profile A (primary cluster):"
$COMPOSE exec -T kafka-primary /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups 2>/dev/null | grep -v '^$' || echo "  not available"
echo "profile B (secondary cluster):"
$COMPOSE exec -T kafka-secondary /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups 2>/dev/null | grep -v '^$' || echo "  not available"

section "Topic end offsets (primary cluster / secondary cluster)"
for cluster_service in kafka-primary kafka-secondary; do
  echo "$cluster_service:"
  for topic_name in transactions primary.transactions secondary.transactions dead-letter-transactions; do
    offsets="$($COMPOSE exec -T "$cluster_service" /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic "$topic_name" 2>/dev/null)"
    if [ -n "$offsets" ]; then
      total="$(echo "$offsets" | awk -F: '{sum += $3} END {print sum}')"
      echo "  $topic_name: $total records"
    fi
  done
done

section "Reconciliation gap rate"
echo "computed by the reconciliation step (demo.sh step 6): see the verdict output."
