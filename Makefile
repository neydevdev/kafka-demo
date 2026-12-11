# Shortcuts for the demo. Every target is a thin wrapper around a docker compose or mvnw
# command, printed before it runs, so you can always run the raw command yourself.

COMPOSE := docker compose
KAFKA   := $(COMPOSE) exec -T kafka-1 /opt/kafka/bin
BOOT    := kafka-1:19092,kafka-2:19092,kafka-3:19092
TOPIC   ?= orders.placed.v1

.DEFAULT_GOAL := help
.PHONY: help up down reset ps logs topics describe groups smoke build verify apps apps-down observe scenario-1 scenario-2 scenario-3 scenario-4 scenario-5 scenario-6 scenario-7 connect connect-down compare compare-down demo

help: ## List targets
	@grep -E '^[a-z0-9-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-13s %s\n", $$1, $$2}'

up: ## Start the core stack and create topics
	$(COMPOSE) up -d --wait kafka-1 kafka-2 kafka-3 postgres schema-registry kafka-ui
	$(COMPOSE) run --rm topic-init

down: ## Stop containers, keep data
	$(COMPOSE) --profile apps --profile connect --profile compare --profile observe down

reset: ## Stop containers and delete all data (topics, offsets, schemas, tables)
	$(COMPOSE) --profile apps --profile connect --profile compare --profile observe down --volumes --remove-orphans

ps: ## Show container status
	$(COMPOSE) ps -a

logs: ## Follow logs of all services
	$(COMPOSE) logs -f --tail=100

topics: ## List topics with partition and replica counts
	$(KAFKA)/kafka-topics.sh --bootstrap-server $(BOOT) --describe --exclude-internal | grep -E '^Topic:'

describe: ## Show partition leaders and replicas: make describe TOPIC=clickstream.v1
	$(KAFKA)/kafka-topics.sh --bootstrap-server $(BOOT) --describe --topic $(TOPIC)

groups: ## Show every consumer group with lag per partition
	$(KAFKA)/kafka-consumer-groups.sh --bootstrap-server $(BOOT) --describe --all-groups

smoke: ## Produce 3 keyed messages to retention-demo.v1 and read them back
	printf 'k1:hello\nk2:from\nk3:kafka\n' | $(KAFKA)/kafka-console-producer.sh --bootstrap-server $(BOOT) \
		--topic retention-demo.v1 --property parse.key=true --property key.separator=:
	$(KAFKA)/kafka-console-consumer.sh --bootstrap-server $(BOOT) --topic retention-demo.v1 \
		--from-beginning --max-messages 3 --timeout-ms 10000 \
		--property print.key=true --property print.partition=true --property print.offset=true

SERVICES := order-service inventory-service notification-service analytics-service dlq-admin \
            payment-service streams-app

apps: build ## Build jars and images, start the Spring Boot services
	$(COMPOSE) --profile apps up -d --build --wait $(SERVICES)

apps-down: ## Stop the Spring Boot services, keep Kafka running
	$(COMPOSE) --profile apps rm -sf $(SERVICES)

connect: ## Start Kafka Connect and OpenSearch, register the Postgres and OpenSearch sinks
	./mvnw -B -ntp -q -pl kafka-connect package
	$(COMPOSE) --profile connect up -d --build --wait opensearch kafka-connect
	./scripts/register-connectors.sh

connect-down: ## Stop Kafka Connect and OpenSearch
	$(COMPOSE) --profile connect rm -sf kafka-connect opensearch

compare: ## Start RabbitMQ and rabbit-compare (http://localhost:15672, guest / guest)
	./mvnw -B -ntp -q -pl rabbit-compare -am package -DskipTests
	$(COMPOSE) --profile compare up -d --build --wait rabbitmq rabbit-compare

compare-down: ## Stop RabbitMQ and rabbit-compare
	$(COMPOSE) --profile compare rm -sf rabbit-compare rabbitmq

observe: ## Start kafka-exporter, Prometheus and Grafana (http://localhost:3000)
	$(COMPOSE) --profile observe up -d kafka-exporter prometheus grafana

scenario-1: ## Pub/sub: one producer, independent subscribers, late subscriber reads history
	./scripts/scenario-1-pubsub.sh

scenario-2: ## Parallelism: drain time with 1, 3, 6 replicas; hot key; per-key order
	./scripts/scenario-2-parallelism.sh

scenario-3: ## Replay: rebuild the analytics read model from offset 0 or a timestamp; retention
	./scripts/scenario-3-replay.sh

scenario-4: ## Consumer groups: scale, kill a member, exceed partition count
	./scripts/scenario-4-consumer-groups.sh

scenario-5: ## Reliability: duplicates, retry topics, poison pills, dead letters and replay
	./scripts/scenario-5-reliability.sh

scenario-6: ## Streams and Connect: joins, windowed totals, sinks to Postgres and OpenSearch
	./scripts/scenario-6-streams-connect.sh

scenario-7: ## RabbitMQ comparison: pub/sub, per-key order, replay, retry and dead letters
	./scripts/scenario-7-rabbit-compare.sh

demo: up apps connect compare ## Start everything and run scenarios 1 to 7 in order
	@for n in 1 2 3 4 5 6 7; do $(MAKE) --no-print-directory scenario-$$n || exit 1; done

build: ## Compile and package all modules, skipping tests
	./mvnw -B -ntp package -DskipTests

verify: ## Format check, static analysis, tests and coverage
	./mvnw -B -ntp verify
