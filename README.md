# kafka-demo

Runnable examples of the main Apache Kafka features, built with Spring Boot and compared with
RabbitMQ where the difference is worth seeing:

1. Pub/Sub messaging
2. Partitioning and parallelism
3. Message persistence and replay
4. Consumer groups
5. Stream processing (Kafka Streams) and integration (Kafka Connect)

Plus the reliability patterns every real consumer needs: retries, duplicate events and
dead-letter handling.

> Status: **M0, foundations.** The local Kafka cluster, Schema Registry, Kafka UI, Postgres, topics
> and event schemas are in place. Services and scenarios arrive in milestones M1 to M5 (see
> [Roadmap](#roadmap)).

## Requirements

| Tool | Version |
| --- | --- |
| Docker with Compose v2 | 24+ |
| JDK | 25 |
| Free RAM for the core stack | about 4 GB |

Maven is not needed: use the wrapper `./mvnw`.

## Quick start

```bash
make up        # docker compose up + create topics (about 30 s)
make smoke     # produce 3 keyed messages and read them back
make topics    # list topics with partitions and replicas
```

Without `make`:

```bash
docker compose up -d --wait kafka-1 kafka-2 kafka-3 postgres schema-registry kafka-ui
docker compose run --rm topic-init
```

| What | URL |
| --- | --- |
| Kafka UI (topics, messages, consumer groups, lag) | http://localhost:8080 |
| Schema Registry (Apicurio UI and API) | http://localhost:8081 |
| Confluent-compatible registry API | http://localhost:8081/apis/ccompat/v7 |
| Kafka bootstrap from the host | `localhost:9092,localhost:9093,localhost:9094` |
| Kafka bootstrap from containers | `kafka-1:19092,kafka-2:19092,kafka-3:19092` |
| Postgres | `localhost:5432`, database `kafkademo`, user and password `kafkademo` |

Stop with `make down` (keeps data) or `make reset` (deletes topics, offsets, schemas and tables).
Run `make help` for every target.

## What runs

| Service | Image | Why it is here |
| --- | --- | --- |
| `kafka-1`, `kafka-2`, `kafka-3` | `apache/kafka:4.4.0` | 3 brokers in KRaft mode (no ZooKeeper), each also a controller. Three brokers make partition leadership, replication and failover visible. |
| `topic-init` | `apache/kafka:4.4.0` | One-shot job that creates the topics in [`docker/kafka/topics.csv`](docker/kafka/topics.csv). |
| `schema-registry` | `apicurio/apicurio-registry:3.4.0` | Stores Avro schemas, checks compatibility. Apache-licensed; stores data in Postgres. |
| `kafka-ui` | `kafbat/kafka-ui` | Browse topics, partitions, offsets, messages and consumer group lag. |
| `postgres` | `postgres:17-alpine` | Read models, the dedup table for idempotent consumers, and later the Kafka Connect JDBC sink target. |

Cluster settings worth knowing (see [`docker-compose.yml`](docker-compose.yml)):

- `default.replication.factor=3` and `min.insync.replicas=2`: with `acks=all`, a write survives
  one broker going down.
- `auto.create.topics.enable=false`: a typo in a topic name fails fast instead of silently
  creating a new topic.

## Topics

Defined once in [`docker/kafka/topics.csv`](docker/kafka/topics.csv) and mirrored as constants in
[`Topics.java`](common-events/src/main/java/dev/kafkademo/events/Topics.java). A unit test fails
the build if the two drift apart.

| Topic | Partitions | Retention or cleanup | Used for |
| --- | --- | --- | --- |
| `orders.placed.v1` | 6 | 7 days | Main event stream, key = `customerId` |
| `payments.processed.v1` | 6 | 7 days | Joined with orders in Kafka Streams |
| `customers.v1` | 6 | compacted | Latest state per customer, read as a KTable |
| `order-stats.v1` | 6 | 1 day | Kafka Streams output |
| `orders.placed.v1-dlt` | 6 | 30 days | Dead-letter topic, replayable |
| `clickstream.v1` | 12 | 1 hour | Load for the parallelism scenario |
| `retention-demo.v1` | 1 | 2 minutes | Watch old segments get deleted |

## Event schemas

Avro schemas live in [`common-events/src/main/avro`](common-events/src/main/avro); Java classes
are generated at build time into `dev.kafkademo.events.avro`.

| Schema | Key | Notes |
| --- | --- | --- |
| `OrderPlaced` | `customerId` | Carries `eventId`, used by consumers to drop duplicates |
| `PaymentProcessed` | `customerId` | Status `APPROVED` or `DECLINED` |
| `Customer` | `customerId` | Compacted: only the latest value per key is kept |

`OrderPlacedSchemaTest` shows the schema-evolution rule the registry enforces: adding an optional
field with a default is backward compatible; adding a required field is not.

Avro 1.12 only deserializes classes from trusted packages. The build sets
`org.apache.avro.SERIALIZABLE_PACKAGES=dev.kafkademo.events.avro` for tests; services set the same
property at startup.

## Build and quality checks

```bash
./mvnw verify
```

Runs, in order: Error Prone at compile time, unit tests, Spotless (google-java-format, AOSP
style), Checkstyle, SpotBugs, and JaCoCo (90% line coverage on hand-written code; generated Avro
classes are excluded). Fix formatting with `./mvnw spotless:apply`.

Optional pre-commit hook:

```bash
cat > .git/hooks/pre-commit <<'HOOK'
#!/bin/sh
./mvnw -q -ntp spotless:check checkstyle:check || {
  echo "Lint or format check failed. Run ./mvnw spotless:apply to fix formatting."
  exit 1
}
HOOK
chmod +x .git/hooks/pre-commit
```

## Repository layout

```
kafka-demo/
├── common-events/          Avro schemas, generated classes, topic names
├── config/                 Checkstyle and SpotBugs rules
├── docker/
│   ├── kafka/              topics.csv and the topic-init script
│   └── postgres/init/      Creates the registry database on first start
├── docker-compose.yml
├── Makefile
└── pom.xml                 Parent POM: Spring Boot 4.2, Java 25, quality plugins
```

## Roadmap

| Milestone | Adds | Done when |
| --- | --- | --- |
| M0 Foundations | Cluster, registry, UI, topics, schemas, build | `make up` and `./mvnw verify` pass |
| M1 Pub/Sub and consumer groups | `order-service`, `inventory-service`, `notification-service` | Scenarios 1 and 4 pass |
| M2 Partitions and replay | Load generator, `analytics-service` replay, Grafana lag dashboard | Scenarios 2 and 3 pass |
| M3 Reliability | Retry topics, dedup table, DLT and `dlq-admin` | Reliability tests pass |
| M4 Streams and Connect | `streams-app`, JDBC and Elasticsearch sinks | Scenario 5 passes |
| M5 RabbitMQ comparison | `rabbit-compare`, demo script | Full demo runs end to end |

## License

[Eclipse Public License 2.0](LICENSE)
