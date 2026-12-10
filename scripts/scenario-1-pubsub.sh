#!/bin/bash
# Scenario 1: pub/sub. One producer, several independent subscribers, nobody knows anybody.
source "$(dirname "$0")/lib.sh"

step "Start order-service, inventory-service and notification-service (1 replica each)"
docker compose --profile apps up -d --wait --scale inventory-service=1 --scale notification-service=1 \
  order-service inventory-service notification-service >/dev/null 2>&1
note "order-service publishes to orders.placed.v1; it has no idea who reads it."

step "Publish 20 orders"
generate_orders 20 20
note "Same customerId -> same partition. The response shows how the 20 events spread."

step "Both groups receive every event, independently"
wait_for_zero_lag inventory
wait_for_zero_lag notification
for group in inventory notification; do
  echo "   group=$group"
  group_offsets "$group" | awk '$2 == "-" {printf "     partition %s  no events yet\n", $1; next} {printf "     partition %s  committed offset %-5s lag %s\n", $1, $2, $3}'
done
note "Each group keeps its own committed offset per partition. One message, two deliveries."

step "A brand-new subscriber reads the whole history"
total=$(kafka kafka-get-offsets.sh --topic orders.placed.v1 | awk -F: '{s+=$3} END {print s}')
read_back=$(kafka kafka-console-consumer.sh --topic orders.placed.v1 --group "audit-$RANDOM" \
  --from-beginning --timeout-ms 8000 --property print.value=false --property print.partition=true 2>/dev/null | grep -c Partition || true)
echo "   events in topic: $total   read by new group 'audit': $read_back"
note "Kafka keeps events after delivery, so a subscriber added later still gets them."

step "RabbitMQ comparison"
note "Fanout exchange + one queue per subscriber gives the same fan-out,"
note "but a queue bound later receives only new messages, and acked messages are gone."
note "The runnable RabbitMQ version arrives in M5 (rabbit-compare)."
