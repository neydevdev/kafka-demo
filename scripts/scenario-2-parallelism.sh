#!/bin/bash
# Scenario 2: partitions are the unit of parallelism, and order is kept per key.
source "$(dirname "$0")/lib.sh"

EVENTS=240

drain_seconds() {
  local start end
  start=$(date +%s.%N)
  generate_orders "$1" "$2" >/dev/null
  wait_for_zero_lag notification
  end=$(date +%s.%N)
  python3 -c "print(f'{$end - $start:.0f}')"
}

step "notification-service takes 200 ms per event, so one replica handles about 5 events/s"
docker compose --profile apps up -d --wait --scale notification-service=1 order-service notification-service >/dev/null 2>&1
wait_for_zero_lag notification
note "Watch it live in Grafana (make observe): http://localhost:3000"

for replicas in 1 3 6; do
  step "$replicas replica(s): publish $EVENTS orders over 60 customers and time the drain"
  docker compose --profile apps up -d --wait --no-recreate --scale notification-service="$replicas" \
    notification-service >/dev/null 2>&1
  sleep 6
  seconds=$(drain_seconds "$EVENTS" 60)
  echo "   drained $EVENTS events in ${seconds}s, about $((EVENTS / (seconds > 0 ? seconds : 1))) events/s"
done
note "6 partitions, so 6 replicas is the ceiling: a 7th would sit idle (scenario 4)."

step "Hot key: $((EVENTS / 4)) orders from ONE customer, still 6 replicas"
seconds=$(drain_seconds $((EVENTS / 4)) 1)
echo "   drained $((EVENTS / 4)) events in ${seconds}s"
note "One key lives on one partition, and one partition is read by one consumer at a time."
note "Spreading load needs many keys; a hot key is limited to a single consumer."

step "Per-key order held on every replica"
show_replicas notification-service
n=$(replica_count notification-service)
total=0
for i in $(seq 1 "$n"); do
  c=$(curl -sf "$(replica_url notification-service "$i")/api/v1/consumer/stats" \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["outOfOrderEvents"])')
  total=$((total + c))
done
echo "   events older than an earlier event for the same customer: $total"

step "Back to 1 replica"
docker compose --profile apps up -d --wait --no-recreate --scale notification-service=1 notification-service >/dev/null 2>&1

step "RabbitMQ comparison"
note "Competing consumers on one queue scale past any partition count,"
note "but two consumers can process the same customer's events out of order."
note "The runnable RabbitMQ version arrives in M5 (rabbit-compare)."
