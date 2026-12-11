#!/bin/bash
# Scenario 6: Kafka Streams turns raw events into joined, aggregated results; Kafka Connect copies
# them into Postgres and OpenSearch without any consumer code.
source "$(dirname "$0")/lib.sh"

STREAMS="http://localhost:8091/api/v1/streams"
CONNECT="http://localhost:8083"
OPENSEARCH="http://localhost:9200"

psql_q() {
  docker compose exec -T postgres psql -q -U "${POSTGRES_USER:-kafkademo}" -d "${POSTGRES_DB:-kafkademo}" "$@"
}

# Lag of a consumer group on orders.enriched.v1 (Connect sink groups are named connect-<connector>).
enriched_lag() {
  kafka kafka-consumer-groups.sh --describe --group "$1" 2>/dev/null \
    | awk '$2=="orders.enriched.v1" && $6 ~ /^[0-9]+$/ {sum+=$6} END {print sum+0}'
}

pg_rows() { psql_q -t -A -c 'SELECT count(*) FROM reporting.orders_enriched'; }
os_docs() { curl -sf "$OPENSEARCH/orders/_count" | python3 -c 'import json,sys; print(json.load(sys.stdin)["count"])'; }

# Sink lag never reads 0 here: streams-app writes with exactly-once, so every partition ends with
# a transaction marker that a sink commits just before. Wait for both stores to agree instead.
wait_for_sinks() {
  local tries=90 last="" now
  while ((tries-- > 0)); do
    now="$(pg_rows)/$(os_docs)"
    if [[ "$now" == "$last" && "${now%/*}" == "${now#*/}" ]]; then return 0; fi
    last=$now
    sleep 2
  done
  echo "   sinks did not settle: Postgres/OpenSearch = $now"; return 1
}

wait_for_streams() {
  local tries=90
  until [[ "$(enriched_lag order-enrichment)" == "0" ]] \
        && kafka kafka-consumer-groups.sh --describe --group order-enrichment 2>/dev/null \
           | awk '$6 ~ /^[0-9]+$/ && $6 > 0 {busy=1} END {exit busy}'; do
    tries=$((tries - 1)); ((tries > 0)) || { echo "   streams-app still has lag"; return 1; }
    sleep 1
  done
}

show_country_stats() {
  curl -sf "$STREAMS/country-stats?minutes=${1:-5}" | python3 -c '
import json, sys
from collections import defaultdict
d = json.load(sys.stdin)
totals = defaultdict(lambda: [0, 0])
for w in d["windows"]:
    totals[w["country"]][0] += w["orders"]
    totals[w["country"]][1] += w["revenueCents"]
for country, (orders, cents) in sorted(totals.items()):
    print("   %-8s approved orders=%-4d revenue=$%.2f" % (country, orders, cents / 100))
print("   (%d one-minute windows in the state store for the last %s minutes)" % (d["windowCount"], sys.argv[1]))' "${1:-5}"
}

step "Start order-service, payment-service, streams-app, Kafka Connect and OpenSearch"
docker compose --profile apps up -d --wait order-service payment-service streams-app >/dev/null 2>&1
docker compose --profile connect up -d --wait opensearch kafka-connect >/dev/null 2>&1
./scripts/register-connectors.sh

step "Customers: 20 records on the compacted topic customers.v1 (cust-1 to cust-20)"
curl -sf -X POST "$ORDER_SERVICE/api/v1/customers/seed" -H 'Content-Type: application/json' -d '{"count": 20}' \
  | python3 -c 'import json,sys; r=json.load(sys.stdin); print("   per country: %s" % r["perCountry"])'
note "streams-app reads this topic as a KTable: the latest state of each customer, kept in RocksDB."

step "Orders: 200 orders from 25 customers (cust-21 to cust-25 have no customer record)"
generate_orders 200 25 >/dev/null
note "payment-service (group 'payment') charges each order and publishes PaymentProcessed."
wait_for_streams
sleep 3
show_country_stats 5
note "UNKNOWN: orders from customers missing in customers.v1. The stream-table join is a left join."

step "How streams-app did it (GET /api/v1/streams/topology)"
curl -sf "$STREAMS/topology" | python3 -c '
import json, sys
t = json.load(sys.stdin)
print("   state: %s" % t["state"])
for line in t["description"].splitlines():
    if line.strip().startswith("Sub-topology"):
        print("   " + line.strip())'
note "Internal topics Kafka Streams created for the job:"
kafka kafka-topics.sh --list | grep '^order-enrichment-' | sed 's/^/     /'
note "-repartition: orders and payments re-keyed by orderId so both sides of the join meet."
note "-changelog: backup of each local state store; a restarted instance restores from it."

step "Kafka Connect: the same topic, two sinks, no consumer code"
wait_for_sinks
curl -sf "$CONNECT/connectors?expand=status" | python3 -c '
import json, sys
for name, c in sorted(json.load(sys.stdin).items()):
    s = c["status"]
    print("   %-24s %s, tasks: %s" % (name, s["connector"]["state"], ",".join(t["state"] for t in s["tasks"])))'
echo "   Postgres, reporting.orders_enriched:"
psql_q -c "SELECT coalesce(country, '(none)') AS country, paymentstatus AS payment, count(*) AS orders,
                  round(sum(totalcents) / 100.0, 2) AS revenue
             FROM reporting.orders_enriched GROUP BY 1, 2 ORDER BY 1, 2" | sed 's/^/   /'
printf '   OpenSearch, index orders: %s documents; declined orders from Portugal: ' "$(os_docs)"
curl -sf "$OPENSEARCH/orders/_count?q=country:PT%20AND%20paymentStatus:DECLINED" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["count"])'

step "Table updates: move cust-1 from BR to PT, then cust-1 orders again"
curl -sf -X PUT "$ORDER_SERVICE/api/v1/customers/cust-1" -H 'Content-Type: application/json' \
  -d '{"name": "Customer 1", "country": "PT", "tier": "GOLD"}' >/dev/null
sleep 2
curl -sf -X POST "$ORDER_SERVICE/api/v1/orders" -H 'Content-Type: application/json' \
  -d '{"customerId": "cust-1", "items": [{"sku": "SKU-1", "quantity": 1, "unitPriceCents": 1000}]}' >/dev/null
wait_for_streams
wait_for_sinks
psql_q -c "SELECT country, count(*) AS orders, max(placedat) AS latest
             FROM reporting.orders_enriched WHERE customerid = 'cust-1' GROUP BY 1 ORDER BY 3" | sed 's/^/   /'
note "Earlier orders keep BR: each order was joined with the customer as it was at that moment."

step "Decoupled sinks: pause the OpenSearch sink, keep sending orders"
curl -sf -X PUT "$CONNECT/connectors/orders-opensearch-sink/pause" >/dev/null
sleep 3
generate_orders 50 20 >/dev/null
wait_for_streams
sleep 5
echo "   paused: Postgres rows=$(pg_rows), OpenSearch documents=$(os_docs)"
note "Each connector is its own consumer group: Postgres is current, OpenSearch waits at its offset."
curl -sf -X PUT "$CONNECT/connectors/orders-opensearch-sink/resume" >/dev/null
wait_for_sinks
echo "   resumed: Postgres rows=$(pg_rows), OpenSearch documents=$(os_docs)"
note "Both sinks upsert by orderId, so a replayed or duplicated record overwrites instead of adding."

step "RabbitMQ comparison"
note "Stream processing: RabbitMQ has no Kafka Streams equivalent. Joins, windows and state stores"
note "  are code you write in each consumer, or a separate engine (Flink, Spark) next to the broker."
note "Integration: RabbitMQ Shovel and Federation move messages between brokers. Writing to databases"
note "  or search indexes takes a consumer you write, or a framework such as Apache Camel."
note "Replay into a new sink: a new Kafka Connect sink can start from offset 0 of a 7-day topic. A"
note "  RabbitMQ queue only holds what arrived after it was bound."
