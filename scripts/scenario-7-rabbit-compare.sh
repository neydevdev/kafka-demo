#!/bin/bash
# Scenario 7: the same workload on Kafka and on RabbitMQ, results side by side.
# Needs: make up && make compare. rabbit-compare does the publishing and consuming on both brokers.
source "$(dirname "$0")/lib.sh"

COMPARE="http://localhost:8092/api/v1/compare"

run() { # experiment json-body python-formatter
  curl -sf -X POST "$COMPARE/$1" -H 'Content-Type: application/json' -d "$2" | python3 -c "$3"
}

TAKEAWAY='
import textwrap
for line in textwrap.wrap(r["takeaway"], 96):
    print("   \033[0;90m" + line + "\033[0m")'

step "1. Pub/sub: 500 messages, 3 subscribers, then a 4th subscriber joins late"
run pubsub '{"messages": 500, "subscribers": 3}' '
import json, sys
r = json.load(sys.stdin)
print("   %-10s %-22s %s" % ("", "each subscriber got", "late subscriber got"))
for name, side in (("Kafka", r["kafka"]), ("RabbitMQ", r["rabbitmq"])):
    print("   %-10s %-22s %s" % (name, ", ".join(map(str, side["receivedPerSubscriber"])),
                                side["lateSubscriberReceived"]))
'"$TAKEAWAY"

step "2. Per-key order: 10 customers x 50 events, 6 parallel consumers"
run ordering '{"keys": 10, "messagesPerKey": 50, "consumers": 6}' '
import json, sys
r = json.load(sys.stdin)
print("   %-34s %-8s %-13s %-14s %s" % ("", "active", "out of order", "keys affected", "time"))
for name, side in (("Kafka, 4 partitions", r["kafka"]),
                   ("RabbitMQ, competing consumers", r["rabbitmqCompeting"]),
                   ("RabbitMQ, single active consumer", r["rabbitmqSingleActive"])):
    print("   %-34s %-8s %-13s %-14s %s ms" % (name, "%d/%d" % (side["activeConsumers"], side["consumers"]),
          side["outOfOrder"], side["keysAffected"], side["elapsedMs"]))
'"$TAKEAWAY"

step "3. Replay: publish 1,000 messages once, read them, then read them again"
run replay '{"messages": 1000}' '
import json, sys
r = json.load(sys.stdin)
print("   %-26s %-12s %s" % ("", "first read", "second read"))
for name, side in (("Kafka topic", r["kafka"]), ("RabbitMQ classic queue", r["rabbitmqClassic"]),
                   ("RabbitMQ stream", r["rabbitmqStream"])):
    print("   %-26s %-12s %s" % (name, side["firstRead"], side["secondRead"]))
'"$TAKEAWAY"

step "4. Retry later, then dead-letter: one message that always fails, 4 attempts"
run retry '{"maxAttempts": 4}' '
import json, sys
r = json.load(sys.stdin)
attempts = ", ".join("%d ms" % t for t in r["attemptsAtMs"])
print("   RabbitMQ (DLX + %d ms TTL queue): attempts at %s" % (r["retryDelayMs"], attempts))
print("   parked in compare.retry.parking: %s, after %d ms" % ("yes" if r["parked"] else "no", r["parkedAtMs"]))
print("   Kafka: " + r["kafkaEquivalent"])
'"$TAKEAWAY"

step "Look around"
note "RabbitMQ management UI: http://localhost:15672 (guest / guest), queues compare.*"
note "Kafka UI: http://localhost:8080, topics compare.*"
