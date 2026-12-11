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

> Status: **M3, reliability.** Scenarios 1 to 5 run end to end: pub/sub, parallelism, replay,
> consumer groups, and duplicates, retries and dead letters with `dlq-admin`. Streams and Connect
> (M4) and the RabbitMQ side (M5) come next (see [Roadmap](#roadmap)).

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
make apps        # build jars and images, start the 5 services (needs JDK 25)
make observe     # optional: Grafana lag dashboard on http://localhost:3000
make scenario-1  # pub/sub
make scenario-2  # partitions and parallelism
make scenario-3  # persistence and replay
make scenario-4  # consumer groups
make scenario-5  # duplicates, retries, dead letters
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
| `order-service` | 8085 | none (producer) | `POST /api/v1/orders` and `POST /api/v1/orders/generate` publish `OrderPlaced`, keyed by `customerId`. `/orders/duplicates` and `/orders/malformed` send bad input on purpose. |
| `inventory-service` | 8100 to 8111, one per replica | `inventory` | Reserves stock per SKU in Postgres, once per `eventId`. Retries through retry topics, gives up to `orders.placed.v1-dlt`. `PUT /api/v1/demo/failure-mode` injects failures. Scale it to watch partitions move between members. |
| `notification-service` | 8120 to 8125, one per replica | `notification` | Sends a fake confirmation, 200 ms each (`NOTIFICATION_DELAY`), so lag builds up in this group only |
| `analytics-service` | 8088 | `analytics` | Writes every order to a Postgres read model (`analytics.orders`) and rebuilds it with `POST /api/v1/replay` |
| `dlq-admin` | 8090 | none (reads by offset) | Lists, inspects, replays and discards records in the dead-letter topic: `/api/v1/dead-letters` |

Observability (profile `observe`, `make observe`):

| Service | URL | Notes |
| --- | --- | --- |
| Grafana | http://localhost:3000 | No login. Home dashboard: members, lag and throughput per group, lag per partition |
| Prometheus | http://localhost:9090 | Scrapes `kafka-exporter` every 5 s |

Every consumer exposes `GET /api/v1/consumer/stats` (partitions it owns, records processed per
partition, and `outOfOrderEvents`: events older than an earlier event with the same key) and logs
`REBALANCE` lines when partitions move. Ready-made requests are in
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

### 2. Partitions and parallelism (`make scenario-2`)

1. `notification-service` takes 200 ms per event. Publish 240 orders over 60 customers with 1, 3,
   then 6 replicas and time how long the group takes to catch up.
2. Publish 60 orders from a single customer with 6 replicas: one key lives on one partition, so
   only one replica can work on it.
3. Check `outOfOrderEvents` on every replica: 0, because order is kept per partition and a key
   always maps to the same partition.

Measured locally (a laptop-sized Docker host; the spread of 60 keys over 6 partitions is uneven):

| Replicas | 240 events drained in | Events/s |
| --- | --- | --- |
| 1 | 49 s | about 5 |
| 3 | 24 s | about 10 |
| 6 | 16 s | about 15 |
| 6, all events from one customer (60 events) | 13 s | about 5 |

**Compared with RabbitMQ:** competing consumers on one queue scale past any partition count, but
two consumers can process the same customer's events out of order.

### 3. Persistence and replay (`make scenario-3`)

1. `analytics-service` writes 200 orders into Postgres.
2. Delete every row of the read model.
3. `POST /api/v1/replay {"from": "BEGINNING"}` stops the listener, rewinds group `analytics` to
   offset 0, and restarts it: the read model is rebuilt with the same totals. Other groups are not
   affected.
4. `POST /api/v1/replay {"from": "TIMESTAMP", "timestamp": "..."}` finds the first offset at or
   after the timestamp in each partition (`offsetsForTimes`), deletes only the rows read from those
   positions, and replays from there.
5. Retention: `retention-demo.v1` is set to 15 s and its old segment disappears; the oldest offset
   moves forward and offsets never restart from 0.

Replays are safe to repeat: each row is keyed by `order_id` and inserted with
`ON CONFLICT DO NOTHING`, and stores the partition and offset it came from. Because replay stops
this instance's listener, `analytics-service` runs as a single replica.

**Compared with RabbitMQ:** a classic queue deletes a message once acknowledged, so there is nothing
to replay. RabbitMQ Streams keep messages and can be read from an offset or timestamp, which is the
RabbitMQ feature closest to a Kafka topic.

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

### 5. Reliability: duplicates, retries and dead letters (`make scenario-5`)

Kafka delivers **at least once**: after a crash, a rebalance or a producer resend, a consumer can
see the same event again. The scenario takes about 2 minutes (most of it is the 60 s retry).

| Step | What you send | What happens |
| --- | --- | --- |
| Duplicates | One event 3 times, same `eventId` (`POST /orders/duplicates`) | Reserved once. `inventory.processed_events` has `event_id` as primary key and is written in the same transaction as the stock change; copies 2 and 3 are skipped. |
| Transient failure | `TRANSIENT` mode: the first 2 attempts of each event fail | Attempt 2 runs after 1 s on `orders.placed.v1-retry-0`, attempt 3 after 10 s on `-retry-1` and succeeds. |
| Invalid event | An order for 500 units (the limit is 100) followed by 3 valid orders with the same key | `InvalidOrderException` is excluded from retries, so the event goes straight to `orders.placed.v1-dlt`. The 3 orders behind it in the same partition are reserved at once. |
| Poison pill | Bytes that are not Avro (`POST /orders/malformed`) | `ErrorHandlingDeserializer` catches it; the original bytes go to the DLT unchanged. |
| Outage | `ALWAYS_FAIL` mode | Retries after 1 s, 10 s and 60 s, then the DLT with the exception in its headers. |
| Replay | Fix the outage, `POST /api/v1/dead-letters/{partition}/{offset}/replay` | `dlq-admin` publishes the same key and bytes to `orders.placed.v1` without the failure headers, and the order is reserved. |
| Handle once | Replay again; replay the poison pill; discard | `409 DEAD_LETTER_ALREADY_HANDLED`, `409 PAYLOAD_UNDECODABLE`, then `DISCARDED`. |

How the retries work: `@RetryableTopic` on the `inventory` listener. A failed event is published
to the next retry topic with a "not before" timestamp, and the main topic keeps flowing. That is
why it is called a **non-blocking** retry. The price is ordering: a retried event is processed
after newer events with the same key. If per-key order matters more than throughput, use blocking
retries (`DefaultErrorHandler` with a back-off) and accept that the partition waits.

Kafka records cannot be edited or deleted one at a time, so `dlq-admin` stores what was done with
each dead letter (`dlq.actions`, keyed by DLT partition and offset). The DLT keeps 30 days of
records, so a dead letter can be replayed long after the failure.

Tune the delays with `RETRY_INITIAL_DELAY_MS`, `RETRY_MULTIPLIER` and `RETRY_MAX_DELAY_MS`
(defaults 1000, 10, 60000) before `make apps`.

**Compared with RabbitMQ:**

| | Kafka (this demo) | RabbitMQ |
| --- | --- | --- |
| Duplicates | At-least-once; consumer deduplicates by `eventId` | Same: at-least-once, same dedup table |
| Retry with delay | Retry topics, built by Spring Kafka | `nack` + requeue retries at once; a delay needs a TTL queue that dead-letters back, or the delayed-message plugin |
| Dead letters | No broker feature: the consumer publishes to a `-dlt` topic | Built in: `x-dead-letter-exchange`, with an `x-death` header counting attempts |
| After the failure | DLT is a log: browse by offset, replay any time within retention | DLQ is a queue: a message is gone once consumed, so inspect with care |
| Ordering | Retry topics let newer events overtake the failed one | Requeue does the same; a single consumer with blocking retry keeps order |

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
| `orders.placed.v1-retry-0`, `-1`, `-2` | 6 | 7 days | Retry topics: attempts 2, 3 and 4 of a failed event |
| `orders.placed.v1-dlt` | 6 | 30 days | Dead-letter topic, replayable through `dlq-admin` |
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

Integration tests start Kafka, Apicurio and Postgres with Testcontainers, so Docker must be running.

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
├── inventory-service/      Consumer group "inventory": dedup table, retry topics, DLT
├── notification-service/   Consumer group "notification", deliberately slow
├── analytics-service/      Consumer group "analytics": Postgres read model and replay
├── dlq-admin/              Browse, replay and discard dead letters
├── config/                 Checkstyle and SpotBugs rules
├── docker/
│   ├── kafka/              topics.csv and the topic-init script
│   ├── postgres/init/      Creates the registry database on first start
│   ├── prometheus/         Scrape config
│   ├── grafana/            Datasource, dashboard provisioning and the lag dashboard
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
| M2 Partitions and replay | Parallelism and ordering checks, `analytics-service` replay, Grafana lag dashboard | Scenarios 2 and 3 pass |
| M3 Reliability | Retry topics, dedup table, DLT and `dlq-admin` | Scenario 5 and reliability tests pass |
| M4 Streams and Connect | `streams-app`, JDBC and Elasticsearch sinks | Scenario 6 passes |
| M5 RabbitMQ comparison | `rabbit-compare`, demo script | Full demo runs end to end |

## License

[Eclipse Public License 2.0](LICENSE)
