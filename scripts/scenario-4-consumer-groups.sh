#!/bin/bash
# Scenario 4: consumer groups. Members of one group split the partitions; groups are independent.
source "$(dirname "$0")/lib.sh"

step "Start with 1 inventory replica and 1 notification replica"
docker compose --profile apps up -d --wait --scale inventory-service=1 --scale notification-service=1 \
  order-service inventory-service notification-service >/dev/null 2>&1
show_replicas inventory-service

step "Scale group 'inventory' to 3 replicas"
docker compose --profile apps up -d --wait --no-recreate --scale inventory-service=3 inventory-service >/dev/null 2>&1
sleep 5
show_replicas inventory-service
note "6 partitions / 3 members = 2 partitions each. Rebalance is logged as REBALANCE lines:"
note "docker compose logs inventory-service | grep REBALANCE"

step "Publish 600 orders: each replica processes only its own partitions"
generate_orders 600 50 >/dev/null
wait_for_zero_lag inventory
show_replicas inventory-service
note "Each event was processed by exactly one replica (counts include events from earlier steps)."

step "Kill one replica: its partitions move to the survivors"
victim=$(docker compose ps -q inventory-service | tail -1)
docker stop "$victim" >/dev/null && docker rm "$victim" >/dev/null
sleep 6
show_replicas inventory-service
note "Group 'notification' did not notice anything:"
show_replicas notification-service

step "Scale to 8 replicas: only 6 can work"
docker compose --profile apps up -d --wait --no-recreate --scale inventory-service=8 inventory-service >/dev/null 2>&1
sleep 6
show_replicas inventory-service
note "A partition is owned by one member of the group, so members beyond the partition count idle."

step "Group membership as the broker sees it"
kafka kafka-consumer-groups.sh --describe --group inventory --members
note "Each replica has 5 members in the group: one per topic it reads (orders.placed.v1, the 3 retry"
note "topics and the dead-letter topic, added in scenario 5). The stats above count only orders.placed.v1."

step "Back to 1 replica"
docker compose --profile apps up -d --wait --no-recreate --scale inventory-service=1 inventory-service >/dev/null 2>&1
sleep 6
show_replicas inventory-service

step "RabbitMQ comparison"
note "Competing consumers on one queue also share work, with no cap at a partition count,"
note "but there is no per-key ordering across consumers, and a second 'group' needs its own queue."
note "The runnable RabbitMQ version arrives in M5 (rabbit-compare)."
