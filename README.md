# <span style="color:hsl(339,80%,58%)">Learning Kafka</span>

<img src="image/apache-kafka-logo.png" alt="Apache Kafka" width="90"/>

<a id="table-of-contents"></a>
## <span style="color:hsl(117,80%,58%)"><a name="h-00-table-of-contents"><img src="images/icons/heading/README/00-table-of-contents.svg" height="36" align="middle" alt="Table of contents"></a></span>

1. 🏗️ [Project Structure](#project-structure)
2. 📨 [Part 1 — Core Kafka Concepts](#part-1--core-kafka-concepts-grounded-in-this-codebase)
3. 📨 [Part 2 — Component & Message-Flow Diagrams](#part-2--component--message-flow-diagrams)
4. 🧰 [Tech Stack](#tech-stack)
5. 🏗️ [Gang of Four Design Patterns Applied](#gang-of-four-design-patterns-applied)
6. 🚀 [Quick Start](#quick-start)
7. 🌐 [API Reference — Events Producer](#api-reference--events-producer-port-8080)
8. 📈 [Observability](#observability)
9. 🧪 [Running Tests](#running-tests)
10. 🏗️ [Module Details](#module-details)

A multi-module Maven project demonstrating Apache Kafka with Spring Boot 4.1, Java 27, Confluent Schema Registry, and Kafka Streams. Unlike a toy "hello world," each module wires up the pieces you actually need in production: retryable consumers with dead-letter routing, Avro schema evolution against a real Schema Registry, and a stateful Kafka Streams topology with interactive queries.

This document is a **conceptual deep-dive** — it explains *why* Kafka is shaped the way it is, and then shows exactly where in this codebase each concept is implemented. For step-by-step run instructions specific to one module, see the per-module READMEs linked throughout.

---

<a id="project-structure"></a>
## <span style="color:hsl(254,80%,58%)">1. 🏗️ <a name="h-01-project-structure"><img src="images/icons/heading/README/01-project-structure.svg" height="36" align="middle" alt="Project Structure"></a></span>

```
learning-kafka/                       ← root POM (spring-boot-starter-parent)
├── kafka-core/                       ← Avro + Schema Registry on a 3-broker KRaft cluster (README: kafka-core/README.md)
│   ├── schemas/                      ← the event contract: Avro schemas + base event (EventMetadata, BaseEvent)
│   ├── events-producer/              ← REST API → Kafka: library events, coffee orders, key routing; 2 custom partitioners, zstd (port 8080)
│   ├── events-consumer-a/            ← Kafka → PostgreSQL, transactional + idempotent, retry topics, share group, replay (port 8081)
│   ├── events-consumer-b/            ← same code as a, same groups, KIP-848 group protocol (port 8086)
│   └── connect/                      ← Kafka Connect: JDBC sink → PostgreSQL "events", Debezium outbox → "coffee-orders"; reconciliation SQL
└── kafka-stream/                     ← Kafka Streams (README: kafka-stream/README.md)
    ├── orders-domain/                ← shared domain records (library JAR)
    └── orders-streams-app/           ← order count & revenue topology (port 8082)
```

---

<a id="part-1--core-kafka-concepts-grounded-in-this-codebase"></a>
## <span style="color:hsl(32,80%,58%)">2. 📨 <a name="h-02-part-1-core-kafka-concepts-grounded-in-this-codebase"><img src="images/icons/heading/README/02-part-1-core-kafka-concepts-grounded-in-this-codebase.svg" height="36" align="middle" alt="Part 1 — Core Kafka Concepts, Grounded in This Codebase"></a></span>

Kafka is a distributed, append-only, partitioned commit log. Everything else — topics, consumer groups, delivery guarantees, Streams, Schema Registry — is built on top of that one idea. The sections below explain the core vocabulary and immediately point at the line of code in this repository that exercises it.

### <span style="color:hsl(169,80%,58%)">Topics and partitions</span>

A **topic** is a named, ordered, immutable log of records. Kafka splits a topic into **partitions** so it can be written to and read from in parallel across brokers. Every record appended to a partition gets a monotonically increasing **offset** — its position in that partition's log. Ordering is only guaranteed *within* a partition, never across partitions of the same topic.

<p align="center">
  <img src="image/kafka-topic-anatomy.png" alt="Anatomy of a topic: three partitions, each an append-only sequence of numbered records, new writes appended at the end" width="420"/>
</p>

<p align="center"><sub>Each partition is an append-only log; offsets grow left to right. Diagram: <a href="https://kafka.apache.org/documentation/#intro_concepts_and_terms">Apache Kafka documentation</a>, Apache-2.0.</sub></p>

This repo declares its topics, mostly with Spring Kafka's [`TopicBuilder`][TopicBuilder], instead of relying on broker auto-create, so partition counts are explicit and version-controlled:

<img src="images/tables/README/topics-and-partitions.webp" width="700" alt="Table: Topics and partitions (library-events, library-events.retry, library-events.DLT, library-book-state (compacted), key-routing, orders, stores, coffee-orders, coffee-orders-retry-0/1/2, coffee-orders-dlt)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Topics and partitions -->
| Topic                | Partitions     | Declared in                                                                      |
|----------------------|----------------|----------------------------------------------------------------------------------|
| `library-events`     | 3              | `kafka-core/events-producer/.../config/AutoCreateConfig.java`                    |
| `library-events.retry`, `library-events.DLT`, `library-book-state` (compacted) | 3 | `kafka-core/events-consumer-a/.../config/LibraryEventsConsumerConfig.java` |
| `key-routing`        | 3              | `kafka-core/events-producer/.../config/AutoCreateConfig.java`                    |
| `orders`             | 2              | `kafka-stream/orders-streams-app/.../config/OrdersStreamsConfiguration.java`     |
| `stores`             | 2              | `kafka-stream/orders-streams-app/.../config/OrdersStreamsConfiguration.java`     |
| `coffee-orders`      | 3              | `kafka-core/docker-compose.yml` (`kafka-init`); written by the Debezium outbox   |
| `coffee-orders-retry-0/1/2`, `coffee-orders-dlt` | 3 | created by `@RetryableTopic` on `CoffeeOrdersConsumer` |

</details>

The **key** a producer assigns to a record determines which partition it lands on (`hash(key) % numPartitions`, by default). `LibraryEventProducer` keys every record by `libraryEventId` (an [`Integer`][Integer]; a new event has no id yet, so its key is `null` and the client picks the partition); `OrdersTopology` re-keys the incoming order stream by `locationId` via `.selectKey((key, order) -> order.locationId())` specifically so that all orders for the same store land on the same partition — which is what makes per-store aggregation with a local state store possible ([kafka-stream §4](kafka-stream/README.md#4-the-topology-end-to-end)).

With the kafka-core docker compose (3 brokers), the one-shot `kafka-init` container creates the `library-*`, `key-routing` and `coffee-orders` topics first, with ***replication factor 3*** and `min.insync.replicas=2`, so each partition has a leader and two followers spread across the brokers.

### <span style="color:hsl(307,80%,58%)">Offsets and consumer position</span>

Kafka does not track "read" vs "unread" the way a queue does. Instead, each **consumer group** tracks a *committed offset* per partition — the position it will resume from after a restart or rebalance. The broker's `__consumer_offsets` internal topic stores this.

<ul>

- `events-consumer-a` / `-b` commit offsets ***inside a Kafka transaction***: Kafka's own `enable.auto.commit` is off, and the listener container sends each consumed offset with `sendOffsetsToTransaction` after the listener returns, atomically with anything the record caused to be published (state topic, retry topic, DLT). A record that throws rolls the transaction back and is retried or recovered by the `AfterRollbackProcessor`.
- `LibraryEventsConsumerManualOffset` (active only under the `manual-offset` profile, which switches the default listener off) demonstrates the alternative: [`AcknowledgingMessageListener`][AcknowledgingMessageListener] with `MANUAL_IMMEDIATE` ack mode, where the listener itself decides when a record counts as done, by calling `acknowledgment.acknowledge()`. It is a demo that only logs; [events-consumer §8](kafka-core/events-consumer-a/README.md#8-manual-offset-commits) explains the ack modes.

</ul>

`auto-offset-reset: earliest` is set on the kafka-core consumers and the streams app, meaning a *brand new* consumer group with no committed offset starts from the beginning of the topic rather than only seeing new records.

### <span style="color:hsl(84,80%,58%)">Consumer groups and parallelism</span>

A **consumer group** is a set of consumer instances that cooperatively read a topic — Kafka guarantees each partition is assigned to at most one consumer *within* the group at a time, so work is load-balanced without any two group members processing the same partition simultaneously. Add more consumers than partitions and the extras sit idle; that's why partition count is the real upper bound on consumer parallelism.

<p align="center">
  <img src="image/kafka-consumer-groups.png" alt="Two servers holding partitions P0-P3; consumer group A with two consumers and group B with four consumers each receive every partition exactly once" width="480"/>
</p>

<p align="center"><sub>Every group gets all partitions; inside a group each partition goes to exactly one consumer. Diagram: <a href="https://kafka.apache.org/documentation/#intro_concepts_and_terms">Apache Kafka documentation</a>, Apache-2.0.</sub></p>

kafka-core shows group membership across ***two separate apps***: `events-consumer-a` and `events-consumer-b` share `library-events-listener-group` (and `coffee-orders-listener-group`), each with one listener thread (`spring.kafka.listener.concurrency: 1`). The group coordinator splits the 3 partitions between them — e.g. a gets P0+P1, b gets P2 — and gives all three to the survivor if one app stops. Raising `concurrency` adds listener threads inside one JVM instead; either way, partition count caps the useful parallelism.

### <span style="color:hsl(222,80%,58%)">Delivery semantics: at-least-once, at-most-once, exactly-once</span>

<img src="images/tables/README/delivery-semantics-at-least-once-at-most-once-exac.webp" width="700" alt="Table: Delivery semantics: at-least-once, at-most-once, exactly-once (At-most-once, At-least-once, Exactly-once (EOS))">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Delivery semantics: at-least-once, at-most-once, exactly-once -->
| Semantic           | Guarantee                               | Cost                                                                                            |
|--------------------|-----------------------------------------|-------------------------------------------------------------------------------------------------|
| At-most-once       | Each record delivered zero or one times | Commit offset *before* processing — a crash mid-processing loses the record                     |
| At-least-once      | Each record delivered one or more times | Commit offset *after* processing — a crash before commit causes redelivery (must be idempotent) |
| Exactly-once (EOS) | Each record has effect exactly once     | Requires idempotent producer + transactions across the read-process-write cycle                 |

</details>

What this codebase guarantees:

<ul>

- `events-producer` sets `acks: all` (wait for all in-sync replicas) with `enable.idempotence: true` and `retries: 10` — *producer-side* sends are idempotent (no duplicate writes from producer retries) and durable.
- `events-consumer-a` / `-b` use ***Kafka transactions*** (offset + retry-topic/DLT forward commit atomically) plus an ***idempotent consumer***: the `processed_event` table in PostgreSQL records `(group, topic, partition, offset)` and the base event's `eventId` in the same database transaction as the business write. Delivery is still at-least-once (a crash between the DB commit and the Kafka commit redelivers the record), but the redelivery is skipped, so each record changes the database ***effectively exactly once***. Details: events-consumer [§5](kafka-core/events-consumer-a/README.md#5-kafka-transactions), [§6](kafka-core/events-consumer-a/README.md#6-idempotent-consumer) and [§9](kafka-core/events-consumer-a/README.md#9-delivery-semantics).
- Kafka Streams uses `processing.guarantee=at_least_once` by default (not overridden anywhere in `OrdersStreamsConfiguration`), so the count/revenue aggregations can, in rare failure-and-reprocessing scenarios, double-count a record. Enabling exactly-once semantics for the streams app would mean setting `processing.guarantee=exactly_once_v2`, which turns on transactional writes to the state-store changelog topics and the output topics together.

</ul>

### <span style="color:hsl(359,80%,58%)">Retention, compaction, and the internal topics you don't see</span>

Kafka retains records for a configured time/size window (topic retention), independent of whether they've been consumed — this is what lets Kafka Streams *replay* a topic from the beginning to rebuild a KTable on startup ([kafka-stream §5](kafka-stream/README.md#5-the-materialized-state-stores)). Internal topics like `__consumer_offsets` and the Kafka Streams changelog topics (e.g. `<application-id>-<store-name>-changelog`) use **log compaction** instead of time-based retention: only the latest value per key is kept forever, because they represent current state, not an event history.

---

<a id="part-2--component--message-flow-diagrams"></a>
## <span style="color:hsl(137,80%,58%)">3. 📨 <a name="h-03-part-2-component-message-flow-diagrams"><img src="images/icons/heading/README/03-part-2-component-message-flow-diagrams.svg" height="36" align="middle" alt="Part 2 — Component &amp; Message-Flow Diagrams"></a></span>

### <span style="color:hsl(274,80%,58%)">3.1 System component diagram</span>

consumer-b runs the same code as consumer-a, so the arrows for retry, dead letters and schemas are drawn for consumer-a only.

<img src="images/diagrams/readme-01-system-component-diagram.jpg" width="1000" alt="System component diagram">

### <span style="color:hsl(52,80%,50%)">3.2 Sequence diagram — an update that can't succeed</span>

This follows one event from the HTTP request to the dead-letter topic: a `PUT /v1/libraryevent` for an id that isn't in the consumers' database. Trying again would fail in the same way each time, so the consumer doesn't retry it.

<img src="images/diagrams/readme-02-sequence-diagram-an-update-that-can-t-succeed.jpg" width="1000" alt="Sequence diagram — an update that can&#x27;t succeed">

The caller sees `200 OK` although the update never happens. That is the price of answering before the event is processed; someone has to watch the dead-letter topic.

A failure that ***can*** go away takes another path. When PostgreSQL or Schema Registry is unavailable, `RetryRouter` moves the record to `library-events.retry`, and the scheduled `RetryTopicDrainer` tries it again later. Only after `app.retry.max-attempts` failed attempts does it land on the DLT too. The rules and the timeline: [events-consumer §7](kafka-core/events-consumer-a/README.md#7-error-handling-retries-recovery-dead-letter-topic).

---

<a id="tech-stack"></a>
## <span style="color:hsl(189,80%,58%)">4. 🧰 <a name="h-04-tech-stack"><img src="images/icons/heading/README/04-tech-stack.svg" height="36" align="middle" alt="Tech Stack"></a></span>

<img src="images/tables/README/tech-stack.webp" width="860" alt="Table: Tech Stack (Language, Framework, Messaging, Schema, Streams, Persistence, Logging, Observability, API Docs, Testing, Build, UI)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Tech Stack -->
| Concern       | Technology                                                                      |
|---------------|---------------------------------------------------------------------------------|
| Language      | Java 27 with virtual threads (Project Loom)                                     |
| Framework     | Spring Boot 4.1.2 / Spring Kafka 4.1.2 (via super-pom 1.2.2, as of 2026)          |
| Messaging     | Apache Kafka 4.2 clients, Confluent Platform 8.3.2 broker — KRaft only (ZooKeeper removed in Kafka 4) |
| Schema        | Confluent Schema Registry 8.3.2 + Apache Avro 1.12.2                            |
| Streams       | Kafka Streams (via Spring Kafka)                                                |
| Persistence   | Spring Data JPA + PostgreSQL, schema by Flyway                                  |
| Logging       | Logback (`logback-spring.xml`: console + rolling file)                          |
| Observability | Spring Actuator + Micrometer + Prometheus + Grafana                             |
| API Docs      | springdoc-openapi (Swagger UI at `/swagger-ui.html`)                            |
| Testing       | JUnit 6, Mockito, Awaitility, Spring Kafka Test (EmbeddedKafka), Testcontainers 2 |
| Build         | Maven 3.9 (multi-module)                                                        |
| UI            | Kafdrop (topic browser)                                                         |

</details>

---

<a id="gang-of-four-design-patterns-applied"></a>
## <span style="color:hsl(327,80%,58%)">5. 🏗️ <a name="h-05-gang-of-four-design-patterns-applied"><img src="images/icons/heading/README/05-gang-of-four-design-patterns-applied.svg" height="36" align="middle" alt="Gang of Four Design Patterns Applied"></a></span>

### <span style="color:hsl(104,80%,58%)">Creational</span>

<img src="images/tables/README/creational.webp" width="700" alt="Table: Creational (Factory Method, Builder)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Creational -->
| Pattern            | Where                                                                                                                                                            |
|--------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Factory Method** | [`@Bean`][Bean] methods in `LibraryEventsConsumerConfig`, `AutoCreateConfig`, `OrdersStreamsConfiguration` — Spring's IoC container is the concrete factory      |
| **Builder**        | `Book`, `LibraryEvent` records use Lombok [`@Builder`][Builder] to set only the fields a call needs |

</details>

### <span style="color:hsl(242,80%,58%)">Structural</span>

<img src="images/tables/README/structural.webp" width="700" alt="Table: Structural (Decorator)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Structural -->
| Pattern       | Where                                                                                                                                                                                              |
|---------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Decorator** | `ErrorHandlingDeserializer` wraps `KafkaAvroDeserializer`: same interface, but bytes that can't be read become an exception the listener container can handle instead of a consumer that is stuck |

</details>

### <span style="color:hsl(19,80%,58%)">Behavioural</span>

<img src="images/tables/README/behavioural.webp" width="700" alt="Table: Behavioural (Strategy, Observer)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Behavioural -->
| Pattern             | Where                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
|---------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Strategy**        | One interface, exchangeable implementations: `RetryRouter` ([`ConsumerRecordRecoverer`][ConsumerRecordRecoverer]) decides what happens to a failed record, `KeySubstringPartitioner` (Kafka's `Partitioner`) picks the partition, `OrderTimeStampExtractor` (`TimestampExtractor`) decides which time counts, and `StreamsProcessorCustomErrorHandler` ([`StreamsUncaughtExceptionHandler`][StreamsUncaughtExceptionHandler]) what happens when a stream thread dies |
| **Observer**        | `LibraryEventsConsumer` annotated with [`@KafkaListener`][KafkaListener] — Spring Kafka registers it as an observer that reacts to each Kafka record                                                                                                                                                                                                                                                                                                                                |

</details>

---

<a id="quick-start"></a>
## <span style="color:hsl(157,80%,58%)">6. 🚀 <a name="h-06-quick-start"><img src="images/icons/heading/README/06-quick-start.svg" height="36" align="middle" alt="Quick Start"></a></span>

### <span style="color:hsl(294,80%,58%)">1. Start the infrastructure</span>

The database is the PostgreSQL 19 installed on the machine itself: `localhost:5432`, database `postgres`, user and password `admin`. All my projects share it, each with its own schema. On a new machine, [install PostgreSQL](https://www.postgresql.org/download/), set `wal_level = logical` in its `postgresql.conf` and create the user with `sudo -u postgres psql -c "create role admin superuser login password 'admin'"`. The containers reach it as `host.docker.internal`, a name that Docker Desktop provides.

```bash
docker compose up -d
```

The root `docker-compose.yml` `include:`s [`kafka-core/docker-compose.yml`](kafka-core/docker-compose.yml) — the single definition of the Kafka stack — and adds Prometheus and Grafana. Both files use the Compose project name `kafka-core`, so `docker compose up -d` here or in `kafka-core/` manages the ***same*** containers and volumes (run `kafka-core/` alone if you don't need the observability pair).

<img src="images/tables/README/start-the-infrastructure.webp" width="860" alt="Table: Start the infrastructure (Kafka (KRaft, 3 brokers), Schema Registry, PostgreSQL, Kafka Connect, Kafdrop (Kafka UI), Prometheus, Grafana, Swagger UI (producer))">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Start the infrastructure -->
| Service | URL / port | Notes |
|---|---|---|
| Kafka (KRaft, 3 brokers) | `localhost:9092`, `9093`, `9094` | `broker,controller` on each node; topics and SCRAM users created by `kafka-init`; ***SASL_SSL*** for apps on the host ([kafka-core §11](kafka-core/README.md#11-security-sasl-scram-over-tls)) |
| Schema Registry | http://localhost:8085 | Avro schemas |
| PostgreSQL | `localhost:5432` (admin/admin), shared by all my projects | schemas `library` and `coffee`: consumer data, idempotency table, Connect replica, coffee outbox (`wal_level=logical`) |
| Kafka Connect | http://localhost:8083 | JDBC sink → `events` table; Debezium outbox → `coffee-orders` |
| Kafdrop (Kafka UI) | http://localhost:9001 | Avro-aware |
| Prometheus | http://localhost:9091 | scrapes the apps via `host.docker.internal` |
| Grafana | http://localhost:3001 (admin/admin) | ***Learning Kafka*** dashboard, provisioned |
| Swagger UI (producer) | http://localhost:8080/swagger-ui.html | |

</details>

### <span style="color:hsl(72,80%,58%)">2. Build all modules</span>

```bash
mvn clean install -DskipTests
```

### <span style="color:hsl(209,80%,58%)">3. Run the applications</span>

```bash
# Terminal 1 — Producer
mvn spring-boot:run -pl kafka-core/events-producer

# Terminals 2 and 3 — two consumers in the same group (they split the partitions)
mvn spring-boot:run -pl kafka-core/events-consumer-a
mvn spring-boot:run -pl kafka-core/events-consumer-b

# Terminal 4 — Streams
mvn spring-boot:run -pl kafka-stream/orders-streams-app
```

---

<a id="api-reference--events-producer-port-8080"></a>
## <span style="color:hsl(347,80%,58%)">7. 🌐 <a name="h-07-api-reference-events-producer-port-8080"><img src="images/icons/heading/README/07-api-reference-events-producer-port-8080.svg" height="36" align="middle" alt="API Reference — Events Producer (port 8080)"></a></span>

### <span style="color:hsl(124,80%,58%)">POST /v1/libraryevent — Publish a new library event</span>

```json
POST http://localhost:8080/v1/libraryevent
Content-Type: application/json

{
  "libraryEventId": null,
  "book": {
    "bookId": 456,
    "bookName": "Kafka Using Spring Boot",
    "bookAuthor": "Dilip"
  }
}
```

Optional header `X-Correlation-Id: <anything>` — copied into the event's metadata. A `libraryEventId` in a POST is rejected with `400` (the consumers' database assigns it).

Response `201 Created` — the event as published, with its base-event metadata ([events-producer §3](kafka-core/events-producer/README.md#3-base-event-common-metadata-for-every-event)):
```json
{
  "metadata": {
    "eventId": "44b660dc-ca14-4d49-a939-438d4ca0b7cc",
    "eventType": "LibraryEvent.NEW",
    "eventVersion": 1,
    "occurredAt": "2026-10-14T05:47:01.773Z",
    "source": "events-producer",
    "correlationId": "e2e-req-1"
  },
  "libraryEventId": null,
  "libraryEventType": "NEW",
  "book": { "bookId": 456, "bookName": "Kafka Using Spring Boot", "bookAuthor": "Dilip" }
}
```

### <span style="color:hsl(262,80%,58%)">PUT /v1/libraryevent — Update an existing library event</span>

```json
PUT http://localhost:8080/v1/libraryevent
Content-Type: application/json

{
  "libraryEventId": 1,
  "book": {
    "bookId": 456,
    "bookName": "Kafka Using Spring Boot 3.x",
    "bookAuthor": "Dilip"
  }
}
```

Response `200 OK` with the same shape (`eventType: LibraryEvent.UPDATE`); `400` if `libraryEventId` is missing.

### <span style="color:hsl(18,80%,58%)">POST /v1/coffee-orders — Place a coffee order</span>

```json
{ "name": "Ada", "nickName": "Countess" }
```

Response `201 Created`: the order's id, name, status, ordered time and its `metadata` (`eventType: CoffeeOrder.PLACED`). VIP customers (`Ada`, `Grace`) go to partition 0 — see [events-producer §7](kafka-core/events-producer/README.md#7-custom-partitioner-and-compression). The order and its event are committed to PostgreSQL in one transaction (transactional outbox) and Debezium publishes the event — see [events-producer §8](kafka-core/events-producer/README.md#8-transactional-outbox-for-coffee-orders-debezium).

### <span style="color:hsl(220,80%,58%)">POST /v1/key-routing — Send a record whose key picks the partition</span>

```json
{ "key": "order-VIP-1001", "message": "VIP order" }
```

Response `201 Created`: `{"key": "order-VIP-1001", "matchedSubstring": "VIP", "partition": 0, "offset": 0}`. `KeySubstringPartitioner` sends every key containing a configured substring to one partition (`VIP` → 0, `UK` → 1, `US` → 2); other keys are hashed like Kafka's default — see [events-producer §7](kafka-core/events-producer/README.md#7-custom-partitioner-and-compression).

### <span style="color:hsl(357,80%,58%)">POST /v1/key-routing/partitions/{partition} — Send a record to a partition you choose</span>

```json
{ "key": "order-VIP-1002", "message": "pinned by the caller" }
```

Response `201 Created` for `/partitions/2`: `{"key": "order-VIP-1002", "matchedSubstring": null, "partition": 2, "offset": 0}`. An explicit partition skips the partitioner, so even a VIP key lands where you said. A partition the topic doesn't have returns `400` — see [events-producer §5](kafka-core/events-producer/README.md#5-producers).

---

<a id="observability"></a>
## <span style="color:hsl(39,80%,58%)">8. 📈 <a name="h-08-observability"><img src="images/icons/heading/README/08-observability.svg" height="36" align="middle" alt="Observability"></a></span>

All modules expose Actuator endpoints:

<img src="images/tables/README/all-modules-expose-actuator-endpoints.webp" width="700" alt="Table: All modules expose Actuator endpoints (/actuator/health, /actuator/prometheus, /actuator/info)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: All modules expose Actuator endpoints -->
| Endpoint               | Description                      |
|------------------------|----------------------------------|
| `/actuator/health`     | Liveness and readiness           |
| `/actuator/prometheus` | Prometheus metrics scrape target |
| `/actuator/info`       | Application metadata             |

</details>

Prometheus (root compose, `localhost:9091`) scrapes `/actuator/prometheus` of the producer (8080), consumer-a (8081), consumer-b (8086) and the Streams app (8082) on the host. Grafana (`localhost:3001`, admin/admin) is provisioned with the Prometheus datasource and the ***Learning Kafka*** dashboard (folder *Learning Kafka*):

<img src="images/tables/README/observability.webp" width="700" alt="Table: Observability (Apps, Producers, Consumers, Kafka Streams, JVM, HTTP and database)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Observability -->
| Row | Panels |
|---|---|
| Apps | scrape targets UP/DOWN |
| Producers | records sent per second; `KafkaTemplate` send time; ***compression ratio*** (compressed ÷ raw batch) and bytes sent per second, per producer `client_id` |
| Consumers | records processed per second ***by result*** (every listener container, incl. retry and DLT); listener processing time; consumer lag; records fetched per second |
| Kafka Streams | stream threads alive/failed; commit latency |
| JVM, HTTP and database | HTTP requests per second; heap; Hikari connections in use; process CPU |

</details>

Every panel query was checked against live Prometheus data. The dashboard is a JSON file in `docker/grafana/provisioning/dashboards/` (read-only in the UI — edit the file).

Each module has its own Insomnia collection — import either or both: [`kafka-core/insomnia-collection.json`](kafka-core/insomnia-collection.json) (library events, coffee orders, key routing, replay, Schema Registry, Kafka Connect, actuator) and [`kafka-stream/insomnia-collection.json`](kafka-stream/insomnia-collection.json) (Streams queries incl. windows and the stores join, actuator).

<a id="logs-in-splunk"></a>
### <span style="color:hsl(100,80%,45%)">Logs in Splunk</span>

Every application writes its log to the console as text, and as JSON to its own file in the folder `logs`, for example `logs/events-consumer-a.log`. Splunk can collect these files and make them searchable. The code doesn't know about Splunk.

Splunk starts only when you accept its [General Terms](https://www.splunk.com/en_us/legal/splunk-general-terms.html). If you do, copy `.env.example` to `.env` and remove the `#` before the two settings. Then:

```bash
docker compose up -d splunk        # the first start takes a minute or two
docker compose rm -sfv splunk      # stop it and delete what it has collected
```

Open http://localhost:8000 (`admin` / `observability`), choose "Search & Reporting" and search for `index=services`, or for one application with `index=services service=events-consumer-a`. `index=services level=ERROR` shows only the errors.

Splunk reads the folder `logs` of this repo. `mvn spring-boot:run` always writes there; in all other cases, start the applications in the main folder of the repo, or set `LOG_DIR`. All `learning-*` projects use port 8000 for Splunk, so run it for one project at a time. [learning-observability](https://github.com/himnay/learning-observability#9-logs-in-splunk) explains how it works, and how it is done in production.

---

<a id="running-tests"></a>
## <span style="color:hsl(177,80%,58%)">9. 🧪 <a name="h-09-running-tests"><img src="images/icons/heading/README/09-running-tests.svg" height="36" align="middle" alt="Running Tests"></a></span>

```bash
# Unit + integration tests (all modules)
mvn test

# Only kafka-core tests (schemas, producer, consumer-a, consumer-b)
cd kafka-core && mvn test
```

<img src="images/tables/README/running-tests.webp" width="700" alt="Table: Running Tests (kafka-core/schemas, kafka-core/events-producer, kafka-core/events-consumer-a / -b, kafka-stream/orders-streams-app)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Running Tests -->
| Module | Tests |
|---|---|
| `kafka-core/schemas` | 5 — base-event metadata (Java ↔ Avro) |
| `kafka-core/events-producer` | 56 — incl. the key-substring partitioner and VIP rule, the coffee outbox against a real PostgreSQL (logical decoding) and its startup checks, key routing end to end, explicit partitions, and a compression test (500-event burst, `compression-rate-avg` < 0.5) |
| `kafka-core/events-consumer-a` / `-b` | 54 each (b on the KIP-848 protocol) — incl. the retry topic, a real database outage and the scheduled drain |
| `kafka-stream/orders-streams-app` | 25 — topology incl. windows (and their retention) and the stores join, REST layer, Spring/EmbeddedKafka integration, config (zstd producer) |

</details>

Most Kafka integration tests use [`@EmbeddedKafka`][EmbeddedKafka] and Confluent's in-memory `mock://` Schema Registry. The kafka-core producer and consumer tests also need Docker: they run against a real PostgreSQL via Testcontainers, and `LibraryEventsConsumerContainerTest` also uses a real `cp-kafka:8.3.2` broker ([`ConfluentKafkaContainer`][ConfluentKafkaContainer]).

---

<a id="module-details"></a>
## <span style="color:hsl(314,80%,58%)">10. 🏗️ <a name="h-10-module-details"><img src="images/icons/heading/README/10-module-details.svg" height="36" align="middle" alt="Module Details"></a></span>

### <span style="color:hsl(92,80%,58%)">kafka-core/events-producer</span>

<ul>

- REST endpoints: `POST /v1/libraryevent`, `PUT /v1/libraryevent`, `POST /v1/coffee-orders`, `POST /v1/key-routing`, `POST /v1/key-routing/partitions/{partition}`
- `KeySubstringPartitioner` on the key-routing template (keys sharing a substring → one partition); coffee orders get their partition from `VipPartitionRule` (VIP customers → partition 0) through the outbox
- Coffee orders: ***transactional outbox*** (schema `coffee`, Flyway) published by Debezium's Outbox Event Router
- `zstd` compression of every batch before it is sent, with `linger.ms=20` so batches fill
- Publishes Avro via Confluent [`KafkaAvroSerializer`][KafkaAvroSerializer]; schemas registered automatically to `http://localhost:8085`
- Kafka producer with async [`CompletableFuture`][CompletableFuture]-based send; idempotent (`acks=all`)
- Custom headers per record (`event-source: scanner`)
- [`@ControllerAdvice`][ControllerAdvice] for validation error mapping
- Deep dive: [events-producer README](kafka-core/events-producer/README.md)

</ul>

### <span style="color:hsl(229,80%,58%)">kafka-core/events-consumer-a and -b</span>

<ul>

- Same code, two apps (ports 8081 / 8086) in the same consumer groups — Kafka splits the partitions between them
- [`@KafkaListener`][KafkaListener]s on `library-events` and `coffee-orders`; Confluent [`KafkaAvroDeserializer`][KafkaAvroDeserializer] (wrapped in `ErrorHandlingDeserializer`) with `specific.avro.reader=true`
- Persists `LibraryEvent` + `Book` entities to PostgreSQL via Spring Data JPA; schema owned by Flyway migrations
- Kafka transactions + idempotent consumer (`processed_event` table) — effectively exactly-once into the database
- Publishes the latest state per id to the compacted topic `library-book-state` inside the Kafka transaction
- Coffee orders: non-blocking retry topics (`@RetryableTopic` → `coffee-orders-retry-0/1/2` → `coffee-orders-dlt`) and a share group (`coffee-baristas`, KIP-932) on the same topic
- consumer-b uses the KIP-848 group protocol in the same groups as classic consumer-a; replay API (`/v1/library-events/replay`) seeks owned partitions back
- `DefaultAfterRollbackProcessor` with [`FixedBackOff`][FixedBackOff] (1 s delay, 2 retries — 3 attempts total); [`IllegalArgumentException`][IllegalArgumentException] and undeserializable records go straight to `library-events.DLT`; transient failures (the database or Schema Registry being down) go to `library-events.retry`, retried by a scheduled drain job (`app.retry.*`) and dead-lettered after `max-attempts`
- Deep dive: [events-consumer README](kafka-core/events-consumer-a/README.md)

</ul>

### <span style="color:hsl(7,80%,58%)">kafka-stream/orders-streams-app</span>

<ul>

- [`@EnableKafkaStreams`][EnableKafkaStreams] Spring Boot integration
- `OrdersTopology` builds the Kafka Streams topology: re-key by `locationId`, branch orders by type (`GENERAL` / `RESTAURANT`), aggregate per-store count and running revenue into materialized state stores — all-time ***and per 30 s tumbling window*** (event time, 10 s grace) — and ***join*** the revenue table with the `stores` table (KTable-KTable join) into `TotalRevenueWithAddress`
- Custom deserialization ([`RecoveringDeserializationExceptionHandler`][RecoveringDeserializationExceptionHandler] + log-and-skip) and serialization (`StreamsSerializationExceptionHandler`) exception handlers, plus a custom [`StreamsUncaughtExceptionHandler`][StreamsUncaughtExceptionHandler] that decides between replacing the stream thread and shutting the app down
- `OrdersController` / `OrderStoreService` expose the state stores as a queryable REST API (interactive queries): counts, revenue, revenue with store address, windowed counts and revenue (optional `from_time`/`to_time`); `503` while the stores aren't ready, `400` for an unknown order type
- Deep dive: [`kafka-stream/README.md`](kafka-stream/README.md)

</ul>

### <span style="color:hsl(144,80%,58%)">kafka-core/schemas</span>

<ul>

- The event ***contract*** shared by the producer and both consumers
- Avro `.avsc` schema definitions for `LibraryEvent` (generated as `LibraryEventAvro`), `CoffeeOrder`, `OrderLineItem`, `Store`, `Address`, `OrderId`, `CoffeeUpdateEvent`, and the base event `EventMetadata` (generated as `EventMetadataAvro`) that every event embeds as its `metadata` field
- Hand-written Java for the base event: `BaseEvent` (interface), `EventMetadata` (record, Java ↔ Avro, `of(anyEvent)`), `ReceivedEvent` (consumer-side view of any Avro event)
- `avro-maven-plugin` generates Java classes into `target/generated-sources/avro` at build time
- Deep dive: schema evolution and compatibility modes in [kafka-core §4–§5](kafka-core/README.md#4-why-avro--schema-registry-instead-of-json); the event schemas, the base event and logical types in [events-producer §2–§4](kafka-core/events-producer/README.md#2-the-library-event-libraryeventavsc)

</ul>

<!-- Library classes mentioned above, linked to their source at the versions this project builds with. -->

[AcknowledgingMessageListener]: https://github.com/spring-projects/spring-kafka/blob/v4.1.2/spring-kafka/src/main/java/org/springframework/kafka/listener/AcknowledgingMessageListener.java
[Bean]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-context/src/main/java/org/springframework/context/annotation/Bean.java
[Builder]: https://github.com/projectlombok/lombok/blob/v1.18.48/src/core/lombok/Builder.java
[CompletableFuture]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/util/concurrent/CompletableFuture.java
[ConfluentKafkaContainer]: https://github.com/testcontainers/testcontainers-java/blob/2.0.5/modules/kafka/src/main/java/org/testcontainers/kafka/ConfluentKafkaContainer.java
[ConsumerRecordRecoverer]: https://github.com/spring-projects/spring-kafka/blob/v4.1.2/spring-kafka/src/main/java/org/springframework/kafka/listener/ConsumerRecordRecoverer.java
[ControllerAdvice]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-web/src/main/java/org/springframework/web/bind/annotation/ControllerAdvice.java
[EmbeddedKafka]: https://github.com/spring-projects/spring-kafka/blob/v4.1.2/spring-kafka-test/src/main/java/org/springframework/kafka/test/context/EmbeddedKafka.java
[EnableKafkaStreams]: https://github.com/spring-projects/spring-kafka/blob/v4.1.2/spring-kafka/src/main/java/org/springframework/kafka/annotation/EnableKafkaStreams.java
[FixedBackOff]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-core/src/main/java/org/springframework/util/backoff/FixedBackOff.java
[IllegalArgumentException]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/lang/IllegalArgumentException.java
[Integer]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/lang/Integer.java
[KafkaAvroDeserializer]: https://github.com/confluentinc/schema-registry/blob/v8.4.1/avro-serializer/src/main/java/io/confluent/kafka/serializers/KafkaAvroDeserializer.java
[KafkaAvroSerializer]: https://github.com/confluentinc/schema-registry/blob/v8.4.1/avro-serializer/src/main/java/io/confluent/kafka/serializers/KafkaAvroSerializer.java
[KafkaListener]: https://github.com/spring-projects/spring-kafka/blob/v4.1.2/spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListener.java
[RecoveringDeserializationExceptionHandler]: https://github.com/spring-projects/spring-kafka/blob/v4.1.2/spring-kafka/src/main/java/org/springframework/kafka/streams/RecoveringDeserializationExceptionHandler.java
[StreamsUncaughtExceptionHandler]: https://github.com/apache/kafka/blob/4.2.2/streams/src/main/java/org/apache/kafka/streams/errors/StreamsUncaughtExceptionHandler.java
[TopicBuilder]: https://github.com/spring-projects/spring-kafka/blob/v4.1.2/spring-kafka/src/main/java/org/springframework/kafka/config/TopicBuilder.java
