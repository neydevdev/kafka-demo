#!/bin/bash
# Helpers shared by the scenario scripts. Source it; do not run it.
set -euo pipefail

BOOTSTRAP="kafka-1:19092,kafka-2:19092,kafka-3:19092"
ORDER_SERVICE="http://localhost:8085"

step() { printf '\n\033[1;34m== %s\033[0m\n' "$*"; }
note() { printf '\033[0;90m   %s\033[0m\n' "$*"; }

kafka() { docker compose exec -T kafka-1 "/opt/kafka/bin/$1" --bootstrap-server "$BOOTSTRAP" "${@:2}"; }

# Prints "PARTITION CURRENT-OFFSET LAG" lines for a group, sorted by partition.
group_offsets() {
  kafka kafka-consumer-groups.sh --describe --group "$1" 2>/dev/null \
    | awk '$2=="orders.placed.v1" {print $3, $4, $6}' | sort -n
}

group_lag() {
  kafka kafka-consumer-groups.sh --describe --group "$1" 2>/dev/null \
    | awk '$2=="orders.placed.v1" && $6 ~ /^[0-9]+$/ {sum+=$6} END {print sum+0}'
}

wait_for_zero_lag() {
  local group=$1 tries=60
  until [[ "$(group_lag "$group")" == "0" ]]; do
    tries=$((tries - 1))
    if ((tries == 0)); then echo "group $group still has lag $(group_lag "$group")"; return 1; fi
    sleep 1
  done
}

generate_orders() {
  curl -sf -X POST "$ORDER_SERVICE/api/v1/orders/generate" \
    -H 'Content-Type: application/json' -d "{\"count\": $1, \"customers\": ${2:-20}}"
  echo
}

# Host URL of replica N (1-based) of a scaled service.
replica_url() {
  echo "http://$(docker compose port --index "$2" "$1" 8080 | sed 's/0.0.0.0/localhost/')"
}

replica_count() { docker compose ps -q "$1" | wc -l | tr -d ' '; }

# One line per replica: container id, owned partitions, records processed.
show_replicas() {
  local service=$1 n
  n=$(replica_count "$service")
  for i in $(seq 1 "$n"); do
    curl -sf "$(replica_url "$service" "$i")/api/v1/consumer/stats" | python3 -c '
import json, sys
s = json.load(sys.stdin)
owned = ",".join(p.rsplit("-", 1)[1] for p in s["assignedPartitions"]) or "(none, idle)"
print("   %-14s partitions=%-14s processed=%s" % (s["instanceId"], owned, s["processedTotal"]))'
  done
}

wait_for_healthy() {
  local service=$1 tries=90
  until [[ "$(docker compose ps "$service" --format '{{.Health}}' | grep -vc healthy)" == "0" ]]; do
    tries=$((tries - 1)); ((tries > 0)) || { echo "$service not healthy"; return 1; }
    sleep 1
  done
}
