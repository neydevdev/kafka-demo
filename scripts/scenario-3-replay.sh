#!/bin/bash
# Scenario 3: events stay in Kafka after they are consumed, so a consumer can replay them.
source "$(dirname "$0")/lib.sh"

ANALYTICS="http://localhost:8088/api/v1"

summary() {
  curl -sf "$ANALYTICS/analytics/summary" | python3 -c '
import json, sys
s = json.load(sys.stdin)
print("   orders=%s customers=%s revenue=$%.2f" % (s["orders"], s["customers"], s["revenueCents"] / 100))'
}

replay() {
  curl -sf -X POST "$ANALYTICS/replay" -H 'Content-Type: application/json' -d "$1" | python3 -c '
import json, sys
r = json.load(sys.stdin)
print("   rows deleted: %s   restart offsets: %s" % (r["rowsDeleted"], r["restartOffsets"]))'
}

step "Start analytics-service (group 'analytics', Postgres read model)"
docker compose --profile apps up -d --wait order-service analytics-service >/dev/null 2>&1
generate_orders 200 40 >/dev/null
wait_for_zero_lag analytics
summary

step "Lose the read model: delete every row in Postgres"
docker compose exec -T postgres psql -q -U "${POSTGRES_USER:-kafkademo}" -d "${POSTGRES_DB:-kafkademo}" \
  -c 'DELETE FROM analytics.orders' >/dev/null
summary

step "Replay from the beginning: rewind group 'analytics' to offset 0 and rebuild"
replay '{"from": "BEGINNING"}'
wait_for_zero_lag analytics
summary
note "Only this group was rewound. inventory and notification did not see the events again."

step "Replay from a timestamp: rebuild only what happened after a point in time"
cutoff=$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)
sleep 1
generate_orders 50 10 >/dev/null
wait_for_zero_lag analytics
summary
replay "{\"from\": \"TIMESTAMP\", \"timestamp\": \"$cutoff\"}"
wait_for_zero_lag analytics
summary
note "Kafka finds the first offset at or after the timestamp in each partition (offsetsForTimes)."

step "Retention: events are kept for a configured time, then deleted"
kafka kafka-configs.sh --alter --entity-type topics --entity-name retention-demo.v1 \
  --add-config retention.ms=15000,segment.ms=5000 >/dev/null
printf 'k:%s\n' one two three four five | kafka kafka-console-producer.sh --topic retention-demo.v1 \
  --property parse.key=true --property key.separator=: >/dev/null
earliest() { kafka kafka-get-offsets.sh --topic retention-demo.v1 --time earliest | awk -F: '{print $3}'; }
latest() { kafka kafka-get-offsets.sh --topic retention-demo.v1 --time latest | awk -F: '{print $3}'; }
echo "   retention-demo.v1: oldest offset $(earliest), next offset $(latest)"
note "retention.ms=15s. Waiting for the broker's retention check (runs every 30 s)..."
sleep 8
echo 'k:roll' | kafka kafka-console-producer.sh --topic retention-demo.v1 \
  --property parse.key=true --property key.separator=: >/dev/null
before=$(earliest)
for _ in $(seq 1 30); do
  [[ "$(earliest)" != "$before" ]] && break
  sleep 3
done
echo "   retention-demo.v1: oldest offset $(earliest), next offset $(latest)"
note "Expired segments are deleted whole; offsets never restart from 0."
kafka kafka-configs.sh --alter --entity-type topics --entity-name retention-demo.v1 \
  --add-config retention.ms=120000,segment.ms=30000 >/dev/null

step "RabbitMQ comparison"
note "A classic queue deletes a message once it is acknowledged: there is nothing to replay."
note "RabbitMQ Streams do keep messages and allow replay by offset or timestamp,"
note "which is the RabbitMQ feature closest to a Kafka topic."
