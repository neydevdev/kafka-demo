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

> Status: **M1, pub/sub and consumer groups.** The cluster, registry and schemas from M0, plus
> `order-service`, `inventory-service` and `notification-service`, and runnable scenarios 1 and 4.
> Later scenarios arrive in M2 to M5 (see [Roadmap](#roadmap)).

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

Then start the services and run the scenarios:

```bash
make apps        # build jars and images, start the 3 services (needs JDK 25)
make scenario-1  # pub/sub
make scenario-4  # consumer groups
```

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

Services (profile `apps`, built from this repo):

| Service | Host port | Consumer group | What it does |
| --- | --- | --- | --- |
| `order-service` | 8085 | none (producer) | `POST /api/v1/orders` and `POST /api/v1/orders/generate` publish `OrderPlaced`, keyed by `customerId` |
| `inventory-service` | 8100 to 8111, one per replica | `inventory` | Reserves stock per SKU. Scale it to watch partitions move between members. |
| `notification-service` | 8120 to 8125, one per replica | `notification` | Sends a fake confirmation, 200 ms each (`NOTIFICATION_DELAY`), so lag builds up in this group only |

Every consumer exposes `GET /api/v1/consumer/stats` (partitions it owns, records processed per
partition) and logs `REBALANCE` lines when partitions move. Ready-made requests are in
[`scenarios.http`](scenarios.http).

Cluster settings worth knowing (see [`docker-compose.yml`](docker-compose.yml)):

- `default.replication.factor=3` and `min.insync.replicas=2`: with `acks=all`, a write survives
  one broker going down.
- `auto.create.topics.enable=false`: a typo in a topic name fails fast instead of silently
  creating a new topic.

## Scenarios

### 1. Pub/sub (`make scenario-1`)

1. `order-service` publishes 20 orders to `orders.placed.v1`. It knows nothing about consumers.
2. Groups `inventory` and `notification` each receive all 20, with their own committed offsets.
3. A brand-new group reads the topic from the beginning and gets every event ever published.

**Compared with RabbitMQ:** a fanout exchange with one queue per subscriber also fans out, but a
queue bound later only receives new messages, and a message is deleted once acknowledged.

### 4. Consumer groups (`make scenario-4`)

1. Scale `inventory-service` from 1 to 3 replicas: the 6 partitions are split 2, 2, 2.
2. Publish 600 orders: each replica processes only the partitions it owns, and every event is
   processed once in the group.
3. Kill a replica: its partitions move to the survivors within seconds. Group `notification` is
   not affected.
4. Scale to 8 replicas: 6 get one partition each, 2 sit idle. Partitions cap a group's parallelism.

The services use the broker-driven rebalance protocol from KIP-848 (`group.protocol=consumer`,
default since Kafka 4.0). To compare it with the older client-driven protocol, run
`GROUP_PROTOCOL=classic make scenario-4`. Switching recreates the containers, and with `classic`
a new member can wait about 45 s for the old member's session to expire before it gets partitions.
That wait is one of the problems KIP-848 removes.

**Compared with RabbitMQ:** competing consumers on one queue share work with no partition cap, but
lose per-key ordering once there is more than one consumer, and a second independent "group" needs
its own queue fed by an exchange.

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
`org.apache.avro.SERIALIZABLE_PACKAGES=dev.kafkademo.events.avro` for tests, and every service calls
`AvroTrustedPackages.register()` first thing in `main`.

Producers and consumers use Apicurio's Avro serde. Schemas are registered on first send under the
subject `orders.placed.v1-value`. Kafka UI decodes the values through the registry.

## Build and quality checks

```bash
./mvnw verify
```

Integration tests start Kafka and Apicurio with Testcontainers, so Docker must be running.

Runs, in order: Error Prone at compile time, unit and integration tests, Spotless (google-java-format, AOSP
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
├── common-kafka/           Partition assignment tracking and consumer stats endpoint
├── test-support/           Testcontainers Kafka and Apicurio for integration tests
├── order-service/          Producer: REST to OrderPlaced
├── inventory-service/      Consumer group "inventory"
├── notification-service/   Consumer group "notification", deliberately slow
├── config/                 Checkstyle and SpotBugs rules
├── docker/
│   ├── kafka/              topics.csv and the topic-init script
│   ├── postgres/init/      Creates the registry database on first start
│   └── service.Dockerfile  Runtime image for every service
├── scripts/                Scenario scripts
├── scenarios.http          Ready-made REST requests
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
