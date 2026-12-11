#!/bin/bash
# Scenario 5: Kafka delivers at least once. Make that safe: skip duplicates, retry without
# blocking the partition, park poison events in a dead-letter topic, then replay or discard them.
source "$(dirname "$0")/lib.sh"

DLQ="http://localhost:8090/api/v1/dead-letters"
RUN="r$RANDOM"   # unique customer keys per run, so earlier runs do not get in the way

reservations() {
  curl -sf "$INVENTORY/api/v1/inventory/reservations" | python3 -c '
import json, sys
r = json.load(sys.stdin)
print("   orders reserved=%s  duplicates skipped=%s  dead-lettered=%s" % (
    r["ordersReserved"], r["duplicatesSkipped"], r["deadLettered"]))'
}

failure_mode() {
  curl -sf -X PUT "$INVENTORY/api/v1/demo/failure-mode" -H 'Content-Type: application/json' \
    -d "{\"mode\": \"$1\"}" >/dev/null
  note "inventory failure mode: $1"
}

place_order() { # customerId quantity
  curl -sf -X POST "$ORDER_SERVICE/api/v1/orders" -H 'Content-Type: application/json' \
    -d "{\"customerId\": \"$1\", \"items\": [{\"sku\": \"SKU-1\", \"quantity\": $2, \"unitPriceCents\": 500}]}" \
    | python3 -c 'import json,sys; r=json.load(sys.stdin); print("   sent %s key=%s partition=%s offset=%s" % (r["orderId"], r["customerId"], r["partition"], r["offset"]))'
}

end_offsets() {
  for topic in orders.placed.v1-retry-0 orders.placed.v1-retry-1 orders.placed.v1-retry-2 orders.placed.v1-dlt; do
    total=$(kafka kafka-get-offsets.sh --topic "$topic" | awk -F: '{s+=$3} END {print s+0}')
    printf '   %-26s %s records\n' "$topic" "$total"
  done
}

# Prints "partition offset" of the dead letter for a key, or nothing.
dead_letter_for() {
  curl -sf "$DLQ" | python3 -c '
import json, sys
for d in json.load(sys.stdin)["deadLetters"]:
    if d["key"] == sys.argv[1]:
        print(d["partition"], d["offset"]); break' "$1"
}

show_dead_letter() {
  curl -sf "$DLQ/$1/$2" | python3 -c '
import json, sys
d = json.load(sys.stdin)
print("   key=%s from %s[%s]@%s" % (d["key"], d["originalTopic"], d["originalPartition"], d["originalOffset"]))
print("   exception=%s" % d["exception"])
print("   reason=%s" % (d["reason"] or "")[:110])
print("   payload=%s" % ((d["payload"] or "<not Avro: cannot be decoded>")[:110]))'
}

wait_for_dead_letter() { # key timeout_seconds
  local start=$SECONDS
  until [[ -n "$(dead_letter_for "$1")" ]]; do
    ((SECONDS - start < $2)) || { echo "   no dead letter for $1 after $2 s"; return 1; }
    sleep 1
  done
  echo "   reached the dead-letter topic after $((SECONDS - start)) s"
}

step "Start order-service, 1 inventory replica and dlq-admin"
docker compose --profile apps up -d --wait --scale inventory-service=1 \
  order-service inventory-service dlq-admin >/dev/null 2>&1
INVENTORY=$(replica_url inventory-service 1)
failure_mode OFF
reservations

step "Duplicates: the same event (same eventId) delivered 3 times"
curl -sf -X POST "$ORDER_SERVICE/api/v1/orders/duplicates" -H 'Content-Type: application/json' \
  -d "{\"copies\": 3, \"order\": {\"customerId\": \"dup-$RUN\", \"items\": [{\"sku\": \"SKU-1\", \"quantity\": 1, \"unitPriceCents\": 500}]}}" \
  | python3 -c 'import json,sys; r=json.load(sys.stdin); print("   eventId=%s partition=%s offsets=%s" % (r["eventId"], r["partition"], r["offsets"]))'
wait_for_zero_lag inventory
reservations
note "Three records in Kafka, one reservation: the eventId is inserted into inventory.processed_events"
note "in the same database transaction as the stock change. The 2nd and 3rd copies hit the primary key."

step "Transient failure: the first 2 attempts of every event time out"
failure_mode TRANSIENT
end_offsets
place_order "transient-$RUN" 1
note "Attempt 1 fails on orders.placed.v1, attempt 2 after 1 s on retry-0, attempt 3 after 10 s on retry-1."
start=$SECONDS
until docker compose logs inventory-service --since 2m 2>/dev/null | grep -q "RECEIVED.*key=transient-$RUN topic=orders.placed.v1-retry-1"; do
  ((SECONDS - start < 40)) || break
  sleep 1
done
echo "   reserved after $((SECONDS - start)) s, on its third attempt:"
docker compose logs inventory-service --since 2m --no-log-prefix 2>/dev/null \
  | grep "RECEIVED.*key=transient-$RUN" | sed 's/^/   /' | tail -1 || true
end_offsets
failure_mode OFF

step "Non-blocking: a poison event does not hold up the events behind it"
place_order "poison-$RUN" 500
for _ in 1 2 3; do place_order "poison-$RUN" 1 >/dev/null; done
note "Sent 1 invalid order (500 units, limit 100) followed by 3 valid ones, all with the same key,"
note "so all 4 are in the same partition."
wait_for_dead_letter "poison-$RUN" 30
wait_for_zero_lag inventory
reservations
read -r p o <<<"$(dead_letter_for "poison-$RUN")"
show_dead_letter "$p" "$o"
note "InvalidOrderException is excluded from retries: retrying cannot fix bad data, so it went"
note "straight to the dead-letter topic and the 3 orders behind it were reserved at once."

step "Malformed bytes: a record that is not Avro at all (a poison pill)"
curl -sf -X POST "$ORDER_SERVICE/api/v1/orders/malformed" -H 'Content-Type: application/json' \
  -d "{\"customerId\": \"garbage-$RUN\"}" \
  | python3 -c 'import json,sys; r=json.load(sys.stdin); print("   sent raw JSON bytes key=%s partition=%s offset=%s" % (r["key"], r["partition"], r["offset"]))'
wait_for_dead_letter "garbage-$RUN" 30
read -r gp go <<<"$(dead_letter_for "garbage-$RUN")"
show_dead_letter "$gp" "$go"
note "ErrorHandlingDeserializer caught the failure; the original bytes were kept unchanged."

step "Outage: every attempt fails. Retries at 1 s, 10 s and 60 s, then the dead-letter topic"
failure_mode ALWAYS_FAIL
place_order "outage-$RUN" 2
note "Waiting about 71 s while the event moves through retry-0, retry-1 and retry-2..."
wait_for_dead_letter "outage-$RUN" 120
end_offsets
read -r dp do <<<"$(dead_letter_for "outage-$RUN")"
show_dead_letter "$dp" "$do"
reservations

step "Fix the outage, then replay the dead letter through dlq-admin"
failure_mode OFF
curl -sf -X POST "$DLQ/$dp/$do/replay" | python3 -c '
import json, sys
r = json.load(sys.stdin)
print("   %s -> %s partition=%s offset=%s" % (r["status"], r["targetTopic"], r["targetPartition"], r["targetOffset"]))'
wait_for_zero_lag inventory
reservations
note "Same key and same bytes, so it lands in the same partition as before; the failure and retry"
note "headers are dropped so the event starts again with a full set of retries."

step "Each dead letter is handled once; malformed bytes can only be discarded"
printf '   replay the outage event again: '
curl -s -X POST "$DLQ/$dp/$do/replay" | python3 -c 'import json,sys; print(json.load(sys.stdin)["errorCode"])'
printf '   replay the malformed record:   '
curl -s -X POST "$DLQ/$gp/$go/replay" | python3 -c 'import json,sys; print(json.load(sys.stdin)["errorCode"])'
printf '   discard the malformed record:  '
curl -sf -X POST "$DLQ/$gp/$go/discard" | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"])'
printf '   discard the invalid order:     '
curl -sf -X POST "$DLQ/$p/$o/discard" | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"])'
printf '   dead letters still pending:    '
curl -sf "$DLQ?status=PENDING" | python3 -c 'import json,sys; print(json.load(sys.stdin)["count"])'
note "Kafka records cannot be edited or deleted one by one: dlq-admin keeps the decision in Postgres."

step "RabbitMQ comparison"
note "Duplicates: both brokers deliver at least once; consumers deduplicate the same way (by eventId)."
note "Retries: RabbitMQ nack+requeue puts the message straight back, with no delay. Delayed retries"
note "  need a TTL queue that dead-letters back to the work queue, or the delayed-message plugin."
note "  Kafka has no per-message requeue; Spring Kafka builds delays from retry topics instead."
note "Dead letters: RabbitMQ has them built in (x-dead-letter-exchange, x-death header). Kafka has no"
note "  broker-side DLQ: the consumer publishes to a -dlt topic, which it can keep for 30 days and replay."
note "Ordering: a RabbitMQ requeue and a Kafka retry topic both let later messages overtake the failed"
note "  one. Blocking retries in place keep the order but stall the whole partition."
