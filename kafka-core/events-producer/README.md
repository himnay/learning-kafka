# <span style="color:hsl(112,80%,58%)">events-producer — REST → Kafka (Avro), key routing and the coffee outbox</span>

<a id="table-of-contents"></a>
## <span style="color:hsl(139,80%,58%)"><a name="h-00-table-of-contents"><img src="images/icons/heading/README/00-table-of-contents.svg" height="36" align="middle" alt="Table of contents"></a></span>

1. 🧭 [Overview](#1-overview)
2. 📨 [The library event: `LibraryEvent.avsc`](#2-the-library-event-libraryeventavsc)
3. 🧱 [Base event: common metadata for every event](#3-base-event-common-metadata-for-every-event)
4. ☕ [The coffee orders domain](#4-the-coffee-orders-domain)
5. 📤 [Producers](#5-producers)
6. 🪪 [Idempotent producer and transactions](#6-idempotent-producer)
7. 🎯 [Custom partitioners and compression](#7-custom-partitioner-and-compression)
8. 📮 [Transactional outbox for coffee orders (Debezium)](#8-transactional-outbox-for-coffee-orders-debezium)
9. 🎯 [Delivery semantics](#9-delivery-semantics)
10. 📚 [Producer concepts, and where this app uses them](#10-producer-concepts)
11. ⚙️ [Configuration](#11-configuration)
12. 🪤 [Gotchas (Avro 1.12 / Spring Boot 4)](#12-gotchas)
13. 🧪 [Tests](#13-tests)
14. ❓ [Q&A](#14-q-and-a)
    - ❓ [14.1 What is zombie fencing, and why doesn't events-producer need it?](#14-1-zombie-fencing)
    - ❓ [14.2 🔥 `POST /v1/libraryevent` answered `201`, but the event never reached Kafka. How?](#14-2-201-but-no-event)
    - ❓ [14.3 🔥 Why not save the coffee order and then call `kafkaTemplate.send()`?](#14-3-why-not-save-the-coffee-order-and-then-call)
    - ❓ [14.4 🔥 With `acks=all` and idempotence on, can a library event still end up on the topic twice?](#14-4-with-acks-all-and-idempotence-on-can-a-library-event)
    - ❓ [14.5 A VIP key sent to `POST /v1/key-routing/partitions/2` lands on partition 2, not 0. Bug?](#14-5-a-vip-key-sent-to-post-v1-key-routing-partitions-2)
    - ❓ [14.6 Why does zstd make key-routing batches bigger, but library-event batches 4× smaller?](#14-6-why-does-zstd-make-key-routing-batches-bigger-but)
    - ❓ [14.7 🔥 Schema Registry is down. What still works in events-producer?](#14-7-schema-registry-is-down-what-still-works-in-events)
    - ❓ [14.8 🔥 Why must `max.in.flight.requests.per.connection` stay ≤ 5 when the producer sends batches?](#14-8-max-in-flight-5)
    - ❓ [14.9 🔥 Idempotence on, `acks=all`, and sends fail with `ClusterAuthorizationException`. Why, and how do I fix it?](#14-9-cluster-authorization-failed)
    - ❓ [14.10 🔥 Does the producer id (PID) change when the app restarts, or when a producer dies and a new one is created?](#14-10-does-the-pid-change-on-restart)
    - ❓ [14.11 🔥 Sends fail with `TopicAuthorizationException`. Why, and how do I fix it?](#14-11-topic-authorization-failed)
    - ❓ [14.12 🔥 What does `producerId=-1` mean?](#14-12-producer-id-minus-one)

---

The producer side of [kafka-core](../README.md): ***events-producer***, a Spring Boot app on port `8080`. It publishes ***library events*** (Avro, idempotent, zstd-compressed) and ***key-routing*** records straight to Kafka, and stores ***coffee orders*** with their event in PostgreSQL for Debezium to publish (transactional outbox). It also owns the event contracts: the Avro schemas in `kafka-core/schemas` and the base-event metadata.

The cluster, Schema Registry and security live in the [kafka-core README](../README.md); the consumers in [events-consumer-a](../events-consumer-a/README.md).


---

<a id="1-overview"></a>
## <span style="color:hsl(230,80%,58%)">1. 🧭 <a name="h-01-overview"><img src="images/icons/heading/README/01-overview.svg" height="36" align="middle" alt="Overview"></a></span>

| Endpoint | Writes to | How |
|---|---|---|
| `POST` / `PUT /v1/libraryevent` | `library-events` (Avro) | `LibraryEventProducer` → `KafkaTemplate` ([§5](#5-producers)) |
| `POST /v1/coffee-orders` | PostgreSQL schema `coffee` → `coffee-orders` | transactional outbox + Debezium ([§8](#8-transactional-outbox-for-coffee-orders-debezium)) |
| `POST /v1/key-routing` | `key-routing` (String) | `KeyRoutingProducer` + `KeySubstringPartitioner` ([§7](#7-custom-partitioner-and-compression)) |
| `POST /v1/key-routing/partitions/{partition}` | `key-routing` (String) | explicit partition, partitioner skipped ([§5](#5-producers)) |

```bash
# from the repo root, after `docker compose up -d` in kafka-core (kafka-core §8)
mvn spring-boot:run -pl kafka-core/events-producer
```

***Try it***

```bash
# Library event (NEW)
curl -X POST localhost:8080/v1/libraryevent -H 'Content-Type: application/json' \
  -d '{"libraryEventType":"NEW","book":{"bookId":1,"bookName":"Kafka","bookAuthor":"Me"}}'

# Coffee order (same producer)
curl -X POST localhost:8080/v1/coffee-orders -H 'Content-Type: application/json' \
  -d '{"name": "Ada", "nickName": "Countess"}'
```

- ***Coffee orders need the outbox infrastructure*** — PostgreSQL with `wal_level=logical` and Debezium's replication slot, both from `docker compose up -d`. Without them the producer refuses to start (`OutboxCaptureCheck`, [§8](#8-transactional-outbox-for-coffee-orders-debezium)); `--app.coffee.require-outbox-slot=false` starts it anyway, and orders are then stored but not published.
- More ready-made requests (all PUT variants, DLT cases, coffee orders, Schema Registry, actuator) are in this module's [`insomnia-collection.json`](../insomnia-collection.json).
- If port `8080` is already taken on your machine, start the producer with `--server.port=8090` (or `-Dspring-boot.run.arguments=--server.port=8090`).

---

<a id="2-the-library-event-libraryeventavsc"></a>
## <span style="color:hsl(282,80%,58%)">2. 📨 <a name="h-02-the-library-event-libraryevent-avsc"><img src="images/icons/heading/README/02-the-library-event-libraryevent-avsc.svg" height="36" align="middle" alt="The library event: LibraryEvent.avsc"></a></span>

`schemas/src/main/avro/LibraryEvent.avsc` → generated `LibraryEventAvro`, `BookAvro`, `LibraryEventTypeAvro` (package `com.learnkafka.avro`):

```json
{
  "name": "LibraryEventAvro", "aliases": ["LibraryEvent"], "namespace": "com.learnkafka.avro", "type": "record",
  "fields": [
    { "name": "metadata", "type": ["null", "com.learnkafka.avro.EventMetadataAvro"], "default": null },   // base event, §3
    { "name": "libraryEventId",   "type": ["null", "int"], "default": null },
    { "name": "libraryEventType", "type": { "type": "enum", "name": "LibraryEventTypeAvro", "aliases": ["LibraryEventType"], "symbols": ["NEW", "UPDATE"] } },
    { "name": "book", "type": { "type": "record", "name": "BookAvro", "aliases": ["Book"], "fields": [
        { "name": "bookId",     "type": "int" },
        { "name": "bookName",   "type": "string" },
        { "name": "bookAuthor", "type": "string" } ] } }
  ]
}
```

- ***`libraryEventId` is optional*** (`["null","int"]`, default `null`): a NEW event has no id yet, because the consumer's database assigns it.
- ***Why the `Avro` suffix?*** The producer's REST records and the consumers' JPA entities are also called `LibraryEvent` / `Book` / `LibraryEventType`. Distinct generated names let every file import plain class names — no package-qualified names anywhere.
- ***Why the `aliases`?*** Version 1 of the schema used the names without the suffix. Avro treats a renamed record as a different type unless the new schema lists the old name as an alias. With the aliases, Schema Registry accepted the rename as a `BACKWARD`-compatible ***version 2***, and consumers still read records written with version 1 (verified with a v1 record sent through `kafka-avro-console-producer`).
- ***Registered as subject `library-events-value`*** the first time the producer sends.
- ***Three shapes, two mappings*** — each side still keeps its own Java model, and only the Avro record crosses the wire:

| Where | Type | Role |
|---|---|---|
| producer REST layer | `com.learnkafka.domain.LibraryEvent` (record + Bean Validation) | validated HTTP input |
| on the wire | `com.learnkafka.avro.LibraryEventAvro` (generated) | `LibraryEventAvroMapper.toAvro()` in the producer |
| consumer database | `com.learnkafka.entity.LibraryEvent` (JPA [`@Entity`][Entity]) | `LibraryEventEntityMapper.toEntity()` in the consumers |

- ***Key*** = `libraryEventId` (an [`Integer`][Integer], [`IntegerSerializer`][IntegerSerializer]/[`IntegerDeserializer`][IntegerDeserializer]). Events for the *same* id always land on the same partition, which preserves per-entity ordering — an `UPDATE` must never be processed before the `NEW` that created it, and per-partition ordering is Kafka's only ordering guarantee.
- ***NEW events have a `null` key***, so the producer's sticky partitioner batches them onto one partition at a time. Keyed UPDATE events spread by key hash.

---

<a id="3-base-event-common-metadata-for-every-event"></a>
## <span style="color:hsl(26,80%,58%)">3. 🧱 <a name="h-03-base-event-common-metadata-for-every-event"><img src="images/icons/heading/README/03-base-event-common-metadata-for-every-event.svg" height="36" align="middle" alt="Base event: common metadata for every event"></a></span>

Every event — library events and coffee orders, on the producer and on the consumer side — carries the same ***base-event metadata***:

| Field | Type | Meaning |
|---|---|---|
| `eventId` | UUID | unique per event; consumers dedupe on it |
| `eventType` | string | `<Aggregate>.<Action>`: `LibraryEvent.NEW`, `LibraryEvent.UPDATE`, `CoffeeOrder.PLACED` |
| `eventVersion` | int (default 1) | version of the event's payload contract |
| `occurredAt` | timestamp-millis | when the event happened |
| `source` | string | producing application (`spring.application.name`) |
| `correlationId` | string or null | ties the event to the request that caused it (`X-Correlation-Id` header) |

***In Avro: composition, not inheritance.*** Avro records can't extend each other, so the base event is its own named record, `EventMetadataAvro` (`schemas/src/main/avro/EventMetadata.avsc`), and every event schema embeds it as its first field:

```json
{ "name": "metadata", "type": ["null", "com.learnkafka.avro.EventMetadataAvro"], "default": null }
```

- ***Optional on purpose*** — with `null` as default, the new schemas stay ***BACKWARD-compatible*** with every event already on the topics. Schema Registry accepted them as `library-events-value` ***v3*** and `coffee-orders-value` ***v2***; old events simply read `metadata = null`.
- ***Defined once*** — `EventMetadata.avsc` is compiled first (`<imports>` in `schemas/pom.xml`) and referenced by full name from `LibraryEvent.avsc` and `CoffeeOrder.avsc`, even though `CoffeeOrder` lives in another namespace.
- ***But every generated class `extends SpecificRecordBase`?*** — that is Avro's own runtime base class, the same for every generated record (`Address`, `LibraryEventAvro`, `EventMetadataAvro` …). It has ***no fields***, only plumbing: get/put by field name, schema-based `equals`/`hashCode`/`compareTo`, JSON `toString`, Java serialization and fast custom encode/decode. It is not schema inheritance: the code generator always picks this parent, and a schema has no `extends` to name another record as its parent — so shared fields still have to be embedded. It is also why `EventMetadata.of(Object)` can read `metadata` from any event: `SpecificRecordBase` implements `GenericRecord`.

***In Java: a base interface and child events.*** The shared contract module (`schemas`) holds the Java side, so producer and consumers use the same types:

```mermaid
classDiagram
    class BaseEvent {
        <<interface>>
        +metadata() EventMetadata
        +eventId() UUID
        +eventType() String
        +occurredAt() Instant
    }
    class EventMetadata {
        <<record>>
        eventId · eventType · eventVersion · occurredAt · source · correlationId
        +newEvent(type, source, correlationId)$
        +toAvro() EventMetadataAvro
        +fromAvro(EventMetadataAvro)$
        +of(Object event)$ Optional
    }
    BaseEvent <|.. LibraryEvent : producer (REST + event)
    BaseEvent <|.. CoffeeOrderEvent : producer
    BaseEvent <|.. ReceivedEvent : consumer (any Avro event)
    BaseEvent --> EventMetadata
```

- ***Records can't extend a class*** either, so `BaseEvent` is an interface whose default methods (`eventId()`, `eventType()`, `occurredAt()`) read the composed `metadata()` — the same shape as the Avro schemas.
- ***`EventMetadata.of(event)`*** reads the `metadata` field of ***any*** generated event class (they are all `GenericRecord`s), so common handling doesn't need to know the event type.


***Producer — stamping.*** `EventMetadataFactory` creates the metadata for every event: random id, current time, the app as source, and the `X-Correlation-Id` request header if present. The child events carry it into Avro (`LibraryEventAvroMapper`, `CoffeeOrderService`), and the REST responses return it, so callers learn the eventId. Real response:

```json
"metadata": {"eventId": "44b660dc-ca14-4d49-a939-438d4ca0b7cc", "eventType": "LibraryEvent.NEW", "eventVersion": 1,
             "occurredAt": "2026-10-14T05:47:01.773Z", "source": "events-producer", "correlationId": "e2e-req-1"}
```

How the consumers use the metadata (logging MDC, dedupe by `eventId`, the Kafka Connect replica): [events-consumer §3](../events-consumer-a/README.md#3-base-event-on-the-consumer-side).

---

<a id="4-the-coffee-orders-domain"></a>
## <span style="color:hsl(197,80%,58%)">4. ☕ <a name="h-04-the-coffee-orders-domain"><img src="images/icons/heading/README/04-the-coffee-orders-domain.svg" height="36" align="middle" alt="The coffee orders domain"></a></span>

All coffee schemas live in `schemas/src/main/avro/` next to `LibraryEvent.avsc`. `avro-maven-plugin` (configured in `schemas/pom.xml`) compiles them to `target/generated-sources/avro` at build time — nothing generated is checked in under `src/main/java`, so `mvn clean` truly cleans them.

```mermaid
erDiagram
    CoffeeOrder ||--|| Store : "store"
    CoffeeOrder ||--o{ OrderLineItem : "orderLineItems"
    Store ||--|| Address : "address"

    CoffeeOrder {
        uuid id
        string name
        string nickName "default = empty string"
        long ordered_time "logicalType timestamp-millis"
        enum pick_up "IN_STORE or CURBSIDE"
        string status "default = NEW"
    }
    Store {
        int id
    }
    Address {
        string addressLine1
        string city
        string state_province
        string country "default = USA"
        string zip
    }
    OrderLineItem {
        string name
        enum size "SMALL, MEDIUM or LARGE"
        int quantity
        bytes cost "decimal, precision=3 scale=2"
    }
```

- ***Producer and consumer*** — `POST /v1/coffee-orders` lives in `events-producer` (stored through a transactional outbox, published by Debezium — [§8](#8-transactional-outbox-for-coffee-orders-debezium)), and the `CoffeeOrdersConsumer` listener lives in both consumer apps ([§5](#5-producers), [events-consumer §2](../events-consumer-a/README.md#2-consumers)).
- ***Logical types*** — `CoffeeOrder.id` is `{"type": "string", "logicalType": "uuid"}` and `ordered_time` is `{"type": "long", "logicalType": "timestamp-millis"}`. The generated classes expose idiomatic `UUID` and [`Instant`][Instant] getters/setters (`CoffeeOrderService.buildCoffeeOrder()` calls `.setId(...)` with a random UUID and `.setOrderedTime(...)` with the current time) while the wire format stays a plain string/long. `OrderLineItem.cost` uses a `bytes` logical `decimal` (precision 3, scale 2) so [`BigDecimal`][BigDecimal] round-trips exactly; the plugin turns this on with `<enableDecimalLogicalType>true</enableDecimalLogicalType>`.
- ***A schema not yet wired to any app*** — `CoffeeUpdateEvent.avsc` (`{id, status}`, `status` enum `PROCESSING | READY_FOR_PICK_UP`) compiles alongside the others but nothing produces or consumes it. It would be its own subject (`CoffeeUpdateEvent-value` if published), showing that the registry manages compatibility ***per subject***, not globally.

---

<a id="5-producers"></a>
## <span style="color:hsl(112,80%,58%)">5. 📤 <a name="h-05-producers"><img src="images/icons/heading/README/05-producers.svg" height="36" align="middle" alt="Producers"></a></span>

### <span style="color:hsl(27,80%,58%)">`LibraryEventProducer` (events-producer)</span>

Three send methods, each demonstrating a different Spring Kafka [`KafkaTemplate`][KafkaTemplate] usage pattern. The template's value type is the ***generated Avro class***, `KafkaTemplate<Integer, LibraryEventAvro>`:

| Method                          | Used by                                       | Behavior |
|---------------------------------|-----------------------------------------------|----------|
| `sendLibraryEventWithHeaders()` | `POST` / `PUT /v1/libraryevent`               | Async send via an explicit [`ProducerRecord`][ProducerRecord] carrying a custom header `event-source: scanner`; returns a [`CompletableFuture`][CompletableFuture] the controller does not block on |
| `sendLibraryEvent()`            | available, not wired to a controller endpoint | Async send using `kafkaTemplate.sendDefault()` (the configured default topic) — no custom headers |
| `sendLibraryEventSynchronous()` | available, not wired to a controller endpoint | Blocks up to 1 second via `.get(1, TimeUnit.SECONDS)` — for when the caller genuinely needs a confirmed offset before responding |

`LibraryEventsController` calls `sendLibraryEventWithHeaders()` for both `POST` (sets `LibraryEventType.NEW`, and 400s if a `libraryEventId` is sent — the consumers' database assigns it) and `PUT` (sets `LibraryEventType.UPDATE`, and 400s if `libraryEventId` is missing). Both stamp the base-event metadata (eventId, type, time, source, optional `X-Correlation-Id`, [§3](#3-base-event-common-metadata-for-every-event)) and return it in the response, and they return `201`/`200` ***without waiting for the Kafka send to complete***. Success or failure is only seen by the `whenComplete()` callback, which logs. The REST API's availability is decoupled from Kafka's, at the cost of the HTTP response not saying whether the message reached the topic.

```yaml
spring.kafka.producer:
  key-serializer: org.apache.kafka.common.serialization.IntegerSerializer
  value-serializer: io.confluent.kafka.serializers.KafkaAvroSerializer
  compression-type: zstd       # every batch is compressed before it is sent (§7)
  properties:
    acks: all                  # wait for all in-sync replicas to ack
    retries: 10                # retry transient send failures
    retry.backoff.ms: 1000
    enable.idempotence: "true" # producer-side dedup of retried sends
    linger.ms: 20              # wait up to 20 ms to fill a batch: bigger batches compress better
    schema.registry.url: ${SCHEMA_REGISTRY_URL:http://localhost:8085}
```

- **`acks=all`** — the leader acks only once every in-sync replica has the record. With `min.insync.replicas=2` at least one follower also has it, so a leader crash right after acking doesn't lose data.
- **`enable.idempotence=true`** — see [§6](#6-idempotent-producer).
- **Auto-topic-creation** (`AutoCreateConfig`) declares `library-events` and `key-routing` with `3` partitions via [`NewTopic`][NewTopic], so the app also works against a bare broker. With docker compose, `kafka-init` has already created them with RF 3, so this is a no-op there.

### <span style="color:hsl(165,80%,58%)">Coffee orders: `CoffeeOrdersController` → transactional outbox (also in events-producer)</span>

```java
@Transactional                                                    // CoffeeOrderService.place
public CoffeeOrderResponse place(CoffeeOrderRequest request, String correlationId) {
    ...
    orders.insert(order);                                         // coffee.coffee_order
    outbox.append(new OutboxEvent(eventId, "coffee-orders", orderId, "CoffeeOrder.PLACED",
            payloadSerializer.serialize(order),                   // KafkaAvroSerializer bytes
            vipPartitionRule.partition(name, orderId, partitions), correlationId));   // INSERT + DELETE
}
```

- ***No `KafkaTemplate` for coffee orders*** — the order and its event are stored in one PostgreSQL transaction; Debezium publishes the event ([§8](#8-transactional-outbox-for-coffee-orders-debezium)). A `201` means "committed", even if Kafka is down at that moment.
- ***Same bytes, key and partition as before*** — `KafkaAvroSerializer` produces the Confluent wire format the consumers already read, the key is the order id, and `VipPartitionRule` (the old `CoffeeVipPartitioner` arithmetic) picks the partition.
- ***REST records in `domain`*** — `CoffeeOrderRequest` and `CoffeeOrderResponse` sit next to the library-event records in `com.learnkafka.domain`.

`POST /v1/coffee-orders` (`CoffeeOrderRequest{name, nickName}`) builds a full `CoffeeOrder` — hardcoded `Store`/`Address`/one `Latte` `OrderLineItem` for demo purposes, a real `UUID.randomUUID()` id, [`Instant.now()`][Instant] ordered time (millisecond precision, as Avro's `timestamp-millis` stores it), `PickUp.IN_STORE`, `status = "NEW"` — and stores it with its outbox event. It returns a `CoffeeOrderResponse` record rather than the Avro object ([§12](#12-gotchas)).

### <span style="color:hsl(220,80%,58%)">`KeyRoutingProducer` (also in events-producer)</span>

`POST /v1/key-routing` (`KeyRoutingRequest{key, message}`) sends the message as a plain ***String*** record to `key-routing`, keyed by whatever the caller sends, through a template that uses `KeySubstringPartitioner` ([§7](#7-custom-partitioner-and-compression)). It waits for the broker's ack and returns `KeyRoutingResponse{key, matchedSubstring, partition, offset}`, so you can see where each key landed.

- ***Its own template, not a bean*** — a String/String template built from Boot's producer factory: it inherits `acks`, idempotence, zstd and `linger.ms`, and has its own `client.id` (`events-producer-key-routing-N`). A second `KafkaTemplate` ***bean*** would make Boot's auto-configured one (used by `LibraryEventProducer`) back off.
- ***Rules checked at startup*** — the controller parses `app.key-routing.substring-partitions` itself, so a malformed rule stops the app instead of failing the first send.
- ***Why a separate topic*** — the other keys can't show substring routing: library events are keyed by an Integer id (`null` for NEW) and coffee orders by a random UUID.

`POST /v1/key-routing/partitions/{partition}` sends the same request to the partition ***the caller names***, with [`KafkaTemplate.send(topic, partition, key, value)`][KafkaTemplate]:

- ***The partitioner is skipped*** — a record that carries a partition never reaches `partitioner.class`, so `KeySubstringPartitioner` doesn't run: a VIP key sent to `/partitions/2` lands on 2, not 0. The key still travels with the record, and the response's `matchedSubstring` is `null`.
- ***Checked before sending*** — a partition the topic doesn't have gets `400 Partition 7 does not exist: topic key-routing has partitions 0-2`, checked against `partitionsFor()`. `send()` itself would block for `max.block.ms` (60 s) waiting for that partition, then fail ([§7](#7-custom-partitioner-and-compression)).

---

<a id="6-idempotent-producer"></a>
## <span style="color:hsl(229,80%,58%)">6. 🪪 <a name="h-06-idempotent-producer-and-transactions"><img src="images/icons/heading/README/06-idempotent-producer-and-transactions.svg" height="36" align="middle" alt="Idempotent producer and transactions"></a></span>

- Each producer gets a ***PID***, and each record gets a ***sequence number per partition***. If a retry re-sends a batch the broker already wrote, the broker sees the repeated sequence and drops it.
- It is ***on by default*** in Kafka clients 3.0+, but only if `acks=all`, `retries > 0` and `max.in.flight.requests.per.connection ≤ 5`. This project sets it explicitly so a config change can't quietly turn it off.
- It does ***not*** stop a consumer from processing a record twice.

The consumer half (the `processed_event` table) and the side-by-side comparison: [events-consumer §6](../events-consumer-a/README.md#6-idempotent-consumer). Why retries reorder or duplicate without it: [§10](#10-producer-concepts).

<a id="6-1-how-the-pid-is-created"></a>
### <span style="color:hsl(200,80%,58%)">How the producer gets its PID</span>

<p align="center"><img src="images/diagrams/idempotent-pid-allocation.svg" width="900" alt="Producer asks a broker for a unique ID (InitProducerId); the broker asks the KRaft controller (AllocateProducerIds); the controller picks the next free PID, 1001, and records it in __cluster_metadata; the broker returns PID 1001, epoch 0 to the producer"></p>

1. ***Before its first send***, a producer with `enable.idempotence=true` sends an `InitProducerId` request to a broker. (A transactional producer sends it to its transaction coordinator instead, and keeps its PID across restarts through the `transactional.id` — [§10](#10-producer-concepts), *Transactions and zombie fencing*.)
2. ***The broker can't make the ID up itself*** — a PID must be unique across the whole cluster, so the counter belongs to the ***controller***. The broker asks for IDs with `AllocateProducerIds`.
3. ***The controller picks the next free IDs*** — if everything up to `1000` is taken, the next is `1001` — and writes that to the metadata log (`__cluster_metadata`), so a new controller leader carries on from there and never hands out an ID twice.
4. ***Controller → broker***, then 5. ***broker → producer***: `PID = 1001`, `epoch = 0`. The producer keeps both in memory and stamps them on every batch it sends.

- ***Not one round trip to the controller per producer*** — the controller hands each broker a ***block of 1000 PIDs***; the broker serves `InitProducerId` from that block and asks the controller again only when the block is used up. The diagram shows the request that triggers a new block.
- ***A PID lives only as long as the producer instance*** — restart events-producer and it gets a new PID, with sequences back at 0. Deduplication therefore covers retries ***within one producer session***, not a re-send after a restart ([§14.4](#14-4-with-acks-all-and-idempotence-on-can-a-library-event)).

<a id="6-2-sequence-numbers-per-partition"></a>
### <span style="color:hsl(40,80%,55%)">Where the PID goes: sequence numbers per partition in the record accumulator</span>

<p align="center"><img src="images/diagrams/idempotent-sequence-numbers.svg" width="900" alt="The record accumulator builds one batch per topic-partition; every batch carries PID 1001, a BaseSequence and a LastSequence; Topic-A P0 holds seq 0-2, Topic-A P1 seq 0-1, Topic-B P0 seq 0-3; the next batch for Topic-A P0 starts at seq 3"></p>

- ***The record accumulator*** (stage 3 of `send()`, [§10](#10-producer-concepts), *What `send()` does inside the client*) builds one open batch per topic-partition. Every batch is stamped with the producer's ***PID***, its ***epoch*** and a ***BaseSequence***; each record's sequence is `BaseSequence + its position in the batch`, so `LastSequence = BaseSequence + record count − 1`.
- ***One counter per partition, not per producer*** — `Topic-A/P0`, `Topic-A/P1` and `Topic-B/P0` each start at `0` and count on their own. When Batch1 (`Topic-A/P0`, seq `0–2`) is closed, the next batch for `Topic-A/P0` starts at `3`.
- ***On the broker***, the partition leader keeps, for each `(PID, partition)`, the sequence ranges of the last 5 batches it appended and expects the next batch to start at `LastSequence + 1`:
  - ***same range again*** (a retry of a batch already written) → acknowledged with the original offset, ***not appended twice***;
  - ***a gap*** (e.g. seq `5` when `3` is expected) → rejected with `OUT_OF_ORDER_SEQUENCE`, so the partition never gets records out of order.
- Why the broker remembers exactly 5 batches, and what that means for `max.in.flight.requests.per.connection`: [§14.8](#14-8-max-in-flight-5).

### <span style="color:hsl(320,80%,58%)">Kafka transactions: why events-producer doesn't use them</span>

`events-producer` sets ***no*** `spring.kafka.producer.transaction-id-prefix`, so its `KafkaTemplate` is not transactional and Boot creates no `KafkaTransactionManager`. That is a choice, not a gap:

| Write | Needs | What this app uses |
|---|---|---|
| one library event per request, one partition | no duplicates from retries | ***idempotent producer*** — exactly-once per partition within a producer session, no coordinator round trips |
| one key-routing record per request | same | idempotent producer |
| coffee order row ***and*** its event | PostgreSQL and Kafka atomically | ***transactional outbox*** — a Kafka transaction can't include PostgreSQL (no XA), so the event is written in the database transaction and Debezium publishes it ([§8](#8-transactional-outbox-for-coffee-orders-debezium)) |

- ***A transaction would only add cost here*** — per request an `AddPartitionsToTxn` and an `EndTxn` round trip to the transaction coordinator, plus COMMIT markers in the partition, and every `read_committed` consumer waits at the last stable offset while a transaction is open.
- ***Where producer-side transactions do run in this repo*** — in the ***consumer apps***. Their `KafkaTemplate` is transactional (`transaction-id-prefix: ${spring.application.name}-tx-`): the state record, the retry-topic forward and the DLT publish commit atomically with the consumed offset (consume → process → produce) — [events-consumer §5](../events-consumer-a/README.md#5-kafka-transactions).
- ***When this app would need them*** — several records that must appear together or not at all (an event to two topics, a batch import). Then: set `transaction-id-prefix` unique per instance and stable across restarts (e.g. `events-producer-${HOSTNAME}-tx-`), wrap the sends in `kafkaTemplate.executeInTransaction(ops -> { ops.send(a).join(); ops.send(b).join(); return null; })`; every send must then run inside a transaction. Consumers already read with `isolation.level=read_committed`.
- ***How a transactional producer works*** — transaction coordinator, `__transaction_state`, producer epoch, zombie fencing, choosing the prefix: [§10](#10-producer-concepts) (*Transactions and zombie fencing*) and [§14.1](#14-1-zombie-fencing).

---

<a id="7-custom-partitioner-and-compression"></a>
## <span style="color:hsl(54,80%,58%)">7. 🎯 <a name="h-07-custom-partitioners-and-compression"><img src="images/icons/heading/README/07-custom-partitioners-and-compression.svg" height="36" align="middle" alt="Custom partitioners and compression"></a></span>

The producer app has one custom Kafka partitioner and one partition rule. `KeySubstringPartitioner` is plugged into ***one template only*** (`partitioner.class` is a config override when that template is built). `VipPartitionRule` is not a Kafka partitioner at all: Debezium, not the app, sends coffee orders, so the rule's result is stored in the outbox row ([§8](#8-transactional-outbox-for-coffee-orders-debezium)). Library events keep Kafka's built-in partitioner, including ***sticky partitioning*** for their null keys, which any custom partitioner would turn off.

| Partitioner | Topic | Decides by | Guarantee |
|---|---|---|---|
| `VipPartitionRule` (outbox) | `coffee-orders` | the ***customer name*** in the order | VIP orders get partition 0 ***to themselves*** |
| `KeySubstringPartitioner` | `key-routing` | a ***substring of the key*** | every key containing the substring lands on ***one*** partition |

### <span style="color:hsl(96,80%,50%)">`VipPartitionRule`: reserve a partition</span>

It gives VIP customers partition 0 to themselves and hashes everyone else (murmur2, like Kafka's default) over partitions 1..N-1:

```java
if (partitions < 2 || vipCustomers.contains(customerName)) {
    return 0;
}
return 1 + Utils.toPositive(Utils.murmur2(key.getBytes(UTF_8))) % (partitions - 1);
```

- ***Was a Kafka `Partitioner`*** (`CoffeeVipPartitioner`, plugged into the coffee template). With the outbox the app no longer sends coffee orders, so the rule runs when the outbox row is written (`partition_no`), and Debezium's Outbox Event Router sends the record to that partition. Same arithmetic, so an order id keeps its partition.
- ***Configured by*** `app.coffee.vip-customers: Ada,Grace` and `app.coffee.partitions: 3` (checked against the topic at startup).
- ***Real run*** — `Ada → P0`, `Ada → P0`, `Grace → P0`; `Linus → P2`, `Ken → P1`, `Margaret → P1`, `Barbara → P2`.
- ***Risk*** — a hot VIP partition caps VIP throughput at one consumer.

### <span style="color:hsl(220,80%,58%)">`KeySubstringPartitioner`: keys that share a substring share a partition</span>

Kafka's default hashes the ***whole*** key, so `order-VIP-1` and `order-VIP-2` can land on different partitions. `KeySubstringPartitioner` looks for configured substrings first:

```java
if (key != null) {
    var rule = matchingRule(rules, key.toString());              // first rule whose substring the key contains
    if (rule.isPresent()) {
        return rule.get().partitionFor(topic, numPartitions);    // pinned number, or murmur2(substring) % n
    }
}
if (keyBytes == null) {
    return ThreadLocalRandom.current().nextInt(numPartitions);   // no key
}
return Utils.toPositive(Utils.murmur2(keyBytes)) % numPartitions;   // no match: Kafka's default
```

- ***Rules*** — `app.key-routing.substring-partitions: VIP=0,UK,US`, passed to the partitioner as the producer property `key.substring.partitions`:
  - `VIP=0` — ***pinned***: every key containing `VIP` goes to partition 0.
  - `UK`, `US` — ***hashed***: Kafka's murmur2 hash of the ***substring*** instead of the whole key, so every key containing it gets the same partition. On 3 partitions `UK` → 1 and `US` → 2. You don't pick the number, and adding partitions moves it, as with any key hash; pinned rules stay put.
- ***First match wins***, in configured order: `US-VIP-9` goes to 0. Matching is ***case-sensitive***: `vip` is not `VIP`.
- ***Why*** — Kafka orders records only ***within a partition***. Related records with distinct keys (`order-VIP-1001`, `member-7-VIP`) land on one partition, so one consumer of a group reads all of them, in order.
- ***Pinning doesn't reserve*** — unmatched keys can still hash onto partition 0 (`VipPartitionRule` shows how to reserve one). A busy substring also caps its throughput at one consumer.
- ***Mistakes fail loudly*** — a malformed rule (`VIP=x`, `=1`, `VIP=-1`) stops the app at startup with a `ConfigException`. A pinned partition the topic doesn't have (`VIP=5` on 3 partitions) fails the send with `Rule VIP=5 needs partition 5, but topic key-routing has 3 partitions`. Kafka doesn't check this itself: the record would wait for a partition that never appears, then time out after `delivery.timeout.ms` (2 minutes).
- ***Keyless records*** get a random partition: a custom partitioner can't hand them back to Kafka's sticky logic (returning `-1` is an error).
- ***An explicit partition beats every partitioner*** — a record sent with a partition number (`POST /v1/key-routing/partitions/{partition}`, [§5](#5-producers)) never reaches `partitioner.class`. The producer checks that partition up front instead: one the topic doesn't have makes `send()` block for `max.block.ms` (60 s), then fail with `Partition 7 of topic key-routing with partition count 3 is not present in metadata after 60000 ms.` A partitioner that returns such a partition fails later and slower, after `delivery.timeout.ms` (see ***Mistakes fail loudly***).

Try it with the Insomnia folder ***Kafka Core — Key routing***: `POST /v1/key-routing` with `{"key": "...", "message": "..."}`. Real run on the 3-broker cluster:

| Key | `matchedSubstring` | Partition |
|---|---|---|
| `order-VIP-1001` | `VIP` | 0 |
| `member-7-VIP` | `VIP` | 0 |
| `US-VIP-9` | `VIP` (first rule) | 0 |
| `branch-UK-12` | `UK` | 1 |
| `UK-branch-3` | `UK` | 1 |
| `order-US-42` | `US` | 2 |
| `order-12345` | `null`: whole key hashed | 1 |
| `order-vip-1` | `null`: case-sensitive | 2 |

The topic agrees:

```bash
docker exec kafka-core-kafka-1 kafka-console-consumer --bootstrap-server kafka-1:29092 --topic key-routing \
  --from-beginning --formatter-property print.partition=true --formatter-property print.key=true --timeout-ms 5000
# Partition:0	order-VIP-1001	hi order-VIP-1001
# Partition:0	member-7-VIP	hi member-7-VIP
# Partition:0	US-VIP-9	hi US-VIP-9
# Partition:1	branch-UK-12	hi branch-UK-12
# Partition:1	UK-branch-3	hi UK-branch-3
# Partition:1	order-12345	hi order-12345
# Partition:2	order-US-42	hi order-US-42
# Partition:2	order-vip-1	hi order-vip-1
```

### <span style="color:hsl(160,80%,45%)">Compression: in the producer, before the send</span>

Every producer in the repo compresses with ***zstd***: the three kafka-core apps (`spring.kafka.producer.compression-type: zstd`) and the Kafka Streams app ([kafka-stream §10](../../kafka-stream/README.md#10-configuration)). The Kafka client does it before any byte leaves the app:

```mermaid
flowchart LR
    S["send()"] --> SE["serialize<br/>(Avro / String)"] --> PA[partitioner] --> B["batch for<br/>that partition"]
    B -->|"batch.size full<br/>or linger.ms up"| Z["zstd-compress<br/>the whole batch"] --> BR[("broker<br/>stores it as-is")] --> C["consumer<br/>decompresses"]
```

- ***The batch is the unit*** — records collect in one batch per partition, and the batch is compressed as ***one block***. What repeats from record to record (schema id, event type, source, book name) compresses away. A batch of one record has nothing to share.
- ***The broker doesn't recompress*** — topic `compression.type=producer` (the default) keeps the producer's codec, so batches go to disk and to consumers exactly as sent. A topic set to a different codec would make the broker decompress and recompress every batch.
- ***Consumers decompress transparently*** — the codec is in the batch header; consumers need no setting.
- ***Why not compress the payload in our own code?*** — the bytes must stay plain Avro (magic byte + schema id + data) for the consumers, Kafka Connect and Kafdrop, and one 125-byte record barely compresses on its own. Batch compression is where the gain is.

| Setting | Value | Why |
|---|---|---|
| `compression-type` | `zstd` | best ratio of the four codecs (`gzip`, `snappy`, `lz4`, `zstd`); `lz4` is the low-CPU alternative |
| `linger.ms` | `20` in the producer app (Kafka 4 default: `5`) | wait up to 20 ms for more records: bigger batches, better ratio, at most 20 ms more latency |
| `batch.size` | `16384` (default) | upper bound of one batch, per partition |
| `compression.zstd.level` | `3` (default) | KIP-390 (Kafka 3.8+): higher is smaller and slower |

***Measured*** on the 3-broker cluster with 200 concurrent `POST /v1/libraryevent` calls, read with `kafka-dump-log` on `library-events-0`. Each record's Avro value is 125 bytes, about 155 bytes in a batch with its header and length fields, plus 61 bytes per batch header:

| Batch | Records | Raw (computed) | zstd, on disk |
|---|---|---|---|
| sent on its own | 1 | ~216 B | 215 B: nothing saved |
| from the burst | 20 | ~3,160 B | 767 B (24%) |
| from the burst | 30 | ~4,710 B | 1,120 B (24%) |

- ***Producer metric*** `compression-rate-avg` (compressed batch ÷ raw batch) during that run: ***0.26*** for library events. Key-routing sends one record at a time, and there zstd made the batches ***bigger*** (1.25). The consumer apps' transactional producers write one record per transaction, so they sit around ***1.2***: compression pays off only once records share a batch.
- ***Watch it*** — Grafana ***Learning Kafka*** → ***Producers*** → ***Compression ratio*** and ***Bytes sent per second***, per `client_id`. Or ask the app: `/actuator/metrics/kafka.producer.compression.rate.avg?tag=client.id:events-producer-producer-1`.
- ***On disk*** — `kafka-dump-log` prints `count:` and `compresscodec:` for each batch ([kafka-core §10](../README.md#10-kafka-cli-cheat-sheet)).
- ***Tested*** — `CompressionIntegrationTest` sends 500 events in one burst and gets `compression-rate-avg` ≈ ***0.22*** (asserted below 0.5); all 500 come back intact.

---

<a id="8-transactional-outbox-for-coffee-orders-debezium"></a>
## <span style="color:hsl(300,80%,58%)">8. 📮 <a name="h-08-transactional-outbox-for-coffee-orders-debezium"><img src="images/icons/heading/README/08-transactional-outbox-for-coffee-orders-debezium.svg" height="36" align="middle" alt="Transactional outbox for coffee orders (Debezium)"></a></span>

Writing to a database ***and*** to Kafka in one request is a ***dual write***: the app can commit one and crash before the other, and no transaction spans both (Kafka has no XA). The ***transactional outbox*** removes the second write. The app stores the event in an ***outbox table, in the same database transaction*** as the business row, and something else turns committed outbox rows into Kafka records. Here that is ***Debezium*** reading the PostgreSQL write-ahead log (change data capture): no polling, and the app never talks to Kafka for coffee orders.

```mermaid
flowchart LR
    C([HTTP client]) -->|POST /v1/coffee-orders| P[events-producer<br/>CoffeeOrderService]
    P -->|one DB transaction:<br/>INSERT coffee_order<br/>INSERT + DELETE outbox_event| DB[(PostgreSQL<br/>schema coffee)]
    DB -->|WAL, logical decoding<br/>pgoutput| D[Debezium PostgresConnector<br/>+ Outbox Event Router<br/>Kafka Connect :8083]
    D -->|key = order id<br/>partition = partition_no<br/>value = stored Avro bytes| T[(coffee-orders)]
    T --> CA[events-consumer-a / -b<br/>unchanged]
```

### <span style="color:hsl(77,80%,50%)">What the producer writes</span>

Schema `coffee` (Flyway, `V1__create_coffee_order_and_outbox_event.sql`) in the same `library` database as the consumers' tables:

| Table | Columns | Role |
|---|---|---|
| `coffee_order` | `id`, `name`, `nick_name`, `store_id`, `status`, `pick_up`, `ordered_time` | the business row |
| `outbox_event` | `id` (event id), `aggregatetype` (= topic `coffee-orders`), `aggregateid` (order id = key), `type` (`CoffeeOrder.PLACED`), `payload` (`bytea`), `partition_no`, `correlation_id`, `created_at` | the event, exactly as it should reach Kafka |

- ***One transaction*** — `CoffeeOrderService.place` (`@Transactional`) inserts the order, then `OutboxRepository.append` inserts the event ***and deletes it again*** before the commit. Order and event commit together or not at all.
- ***Why delete at once*** — Debezium reads the WAL, not the table. The INSERT is in the log; the router turns it into the Kafka record and drops the DELETE. The table stays empty, needs no clean-up job, and a connector snapshot can never re-send old events.
- ***`payload` is the Kafka value*** — `KafkaAvroSerializer` output (magic byte + schema id + Avro), the same bytes the old `KafkaTemplate` sent. So Schema Registry is still needed when an order is written (first use of the schema; cached after).
- ***`partition_no`*** — `VipPartitionRule` ([§7](#7-custom-partitioner-and-compression)) with `app.coffee.partitions: 3`. At startup `CoffeeTopicCheck` compares that with the real topic: fewer partitions → the app refuses to start (Debezium would be told to write to a partition that doesn't exist); more → a warning; Kafka unreachable → a warning, because writing an order must not depend on Kafka.

### <span style="color:hsl(214,80%,58%)">The connector</span>

[`connect/coffee-outbox.json`](../connect/coffee-outbox.json), registered by `kafka-connect-init` next to the JDBC sink ([events-consumer §11](../events-consumer-a/README.md#11-data-replication-with-kafka-connect-and-reconciliation)):

| Option | Value | Why |
|---|---|---|
| `connector.class` | `io.debezium.connector.postgresql.PostgresConnector` | Debezium ***3.7.0.Final*** (as of 2026), downloaded by the one-shot `debezium-plugin` service: Confluent Hub only has 3.2.x and the Connect image has no `curl` |
| `plugin.name` | `pgoutput` | PostgreSQL's built-in logical decoding plugin |
| `slot.name` / `publication.name` | `coffee_outbox_slot` / `coffee_outbox_publication` | the replication slot keeps WAL until Debezium has read it; both are created up front by `outbox-slot-init`, and Debezium reuses them |
| `publication.autocreate.mode` | `all_tables` | a `filtered` publication needs `coffee.outbox_event` to exist when the connector starts — but the producer's Flyway creates it only when the producer first runs |
| `table.include.list` | `coffee.outbox_event` | only outbox changes become events |
| `snapshot.mode` | `no_data` | stream from now on; the table is always empty anyway |
| `heartbeat.interval.ms` | `10000` | keeps the slot's confirmed position moving while only other tables change, so PostgreSQL can recycle WAL |
| `extended.headers.enabled` | `false` | otherwise Debezium 3.7 adds four `__debezium.context.*` headers to every record |
| `value.converter` | `io.debezium.converters.BinaryDataConverter` (+ JSON delegate) | writes the `payload` bytes unchanged; the delegate only serializes heartbeats |
| `key.converter` | `StringConverter` | the order id as a String key, as before |
| `transforms.outbox.*` | `EventRouter`, `route.by.field=aggregatetype`, `route.topic.replacement=${routedByValue}`, `table.field.event.key=aggregateid` | topic = `coffee-orders`, key = the order id |
| `transforms.outbox.table.fields.additional.placement` | `type:header:event-type,correlation_id:header:correlation-id,partition_no:partition` | two headers, and the partition the producer chose |

PostgreSQL runs with `wal_level=logical` (compose `command`). The `library` user is a superuser in the official image, so it may replicate and create the publication.

### <span style="color:hsl(351,80%,58%)">Delivery semantics</span>

- ***Atomic on the producer side*** — a `201` means order and event are both committed, even if Kafka or Kafka Connect is down at that moment. The replication slot keeps the event in the WAL until Debezium reads it, so the slot must exist ***before*** the first order: compose creates it as soon as PostgreSQL is up (`outbox-slot-init`), and `OutboxCaptureCheck` makes the producer ***refuse to start*** without it, or with `wal_level` below `logical` — an order written then would be stored but its event lost for good.
- ***At-least-once to Kafka*** — after a crash the connector resumes from its stored WAL position and can send an event again. The coffee consumers only log, so a duplicate is harmless; a consumer that changes state would dedupe on the `id` header (the event id), as the library consumers do with `processed_event` ([§6](#6-idempotent-producer)).
- ***Order*** — WAL order, one connector task.
- ***Consumers unchanged*** — same topic, key type and Avro bytes. New headers `id`, `event-type`, `correlation-id`; without `X-Correlation-Id` the `correlation-id` header is there with a null value.

### <span style="color:hsl(128,80%,45%)">Running it</span>

`docker compose up -d` in `kafka-core` does it all: `debezium-plugin` downloads the plugin once into the `kafka-core-connect-plugins` volume (a version marker is written last, so a failed or partial download is retried, and a version bump installs the new plugin), `outbox-slot-init` creates the publication and the replication slot as soon as PostgreSQL is healthy, `kafka-connect` waits for both (and is healthy only once both the JDBC sink and the Debezium plugin are loaded), and `kafka-connect-init` registers both connectors. Start the producer after that: until the slot exists it refuses to start. On a stack that is already running, the same command recreates `postgres` (new `wal_level`) and `kafka-connect`.

```bash
curl -s localhost:8083/connectors/coffee-outbox/status        # connector and task RUNNING
docker exec kafka-core-postgres psql -U library -d library \
  -c "select slot_name, plugin, active, confirmed_flush_lsn from pg_replication_slots"
```

- ***Tearing down*** — a replication slot keeps WAL until it is read. If you delete the connector but keep PostgreSQL, drop the slot: `select pg_drop_replication_slot('coffee_outbox_slot');` — but orders written after that are never published, which is why the producer refuses to start without the slot. `docker compose up outbox-slot-init` creates it again.

***Real run*** — Debezium 3.7.0.Final on `cp-kafka-connect:8.3.2` against this 3-broker cluster (producer on `:18080`, beside a running stack):

```text
POST /v1/coffee-orders  X-Correlation-Id: e2e-1  {"name":"Ada","nickName":"a"}   → 201
POST /v1/coffee-orders                           {"name":"Linus"}                → 201
coffee.coffee_order: 2 rows      coffee.outbox_event: 0 rows

kafka-console-consumer --topic coffee-orders --property print.partition=true --property print.headers=true --property print.key=true
Partition:0  id:73809e51-…,event-type:CoffeeOrder.PLACED,correlation-id:e2e-1        d8df7768-…   (Ada, VIP)
Partition:2  id:c6ed3336-…,event-type:CoffeeOrder.PLACED,correlation-id:null         19d153dc-…   (Linus)

Kafka Connect stopped → POST {"name":"Grace"} → 201 → Kafka Connect started again
Partition:0  id:99ecf677-…,event-type:CoffeeOrder.PLACED,correlation-id:e2e-outage   628bdfa1-…   (arrived after the restart)
```

`kafka-avro-console-consumer` decodes the values exactly as before, e.g. Ada's `metadata`: `{"eventId": "73809e51-…", "eventType": "CoffeeOrder.PLACED", "source": "events-producer", "correlationId": "e2e-1"}`.

---

<a id="9-delivery-semantics"></a>
## <span style="color:hsl(158,80%,58%)">9. 🎯 <a name="h-09-delivery-semantics"><img src="images/icons/heading/README/09-delivery-semantics.svg" height="36" align="middle" alt="Delivery semantics"></a></span>

- ***Producer → broker: no duplicates from retries.*** `acks=all` + idempotence means a producer retry cannot create a second broker-side write.
- ***Library events, HTTP → Kafka: at-most-once from the caller's view.*** The `201` is sent before the send completes; a send that fails after its retries is only logged ([§14.2](#14-2-201-but-no-event)).
- ***Coffee orders, HTTP → Kafka: at-least-once.*** The `201` means committed in PostgreSQL; Debezium may publish an event twice after a connector restart ([§8](#8-transactional-outbox-for-coffee-orders-debezium)).
- ***No idempotency key on the REST API*** — a client that retries a request sends a second event with a new `eventId`.
- What the consumers make of it (at-least-once delivery, effectively-once database writes): [events-consumer §9](../events-consumer-a/README.md#9-delivery-semantics).

---

<a id="10-producer-concepts"></a>
## <span style="color:hsl(40,80%,58%)">10. 📚 <a name="h-10-producer-concepts-and-where-this-app-uses-them"><img src="images/icons/heading/README/10-producer-concepts-and-where-this-app-uses-them.svg" height="36" align="middle" alt="Producer concepts, and where this app uses them"></a></span>

The producer-side topics of the learning notes (`learning-messaging-kafka*.md`), each tied to this app. Versions: Kafka clients 4.2.2, Spring Kafka 4.1.2, Spring Boot 4.1.2 (as of 2026).

### <span style="color:hsl(185,80%,50%)">Bootstrap, handshake and metadata: how the client finds the cluster</span>

Before the first `send()`, the client only knows `bootstrap-servers: localhost:9092` — ***any one*** broker of the 3-node cluster. Discovery and the handshake settle once (then again only on a timer or an error), ***before*** anything in the next subsection runs:

```mermaid
sequenceDiagram
    participant C as Client
    participant Boot as Bootstrap broker<br/>(any of kafka-1/2/3)
    participant L as Partition leader
    C->>Boot: TCP connect + TLS (SASL_SSL, SCRAM-SHA-512)
    C->>Boot: ApiVersionsRequest
    Boot-->>C: ApiVersionsResponse (api_keys: min/max version per request type)
    C->>Boot: MetadataRequest (library-events, key-routing, coffee-orders)
    Boot-->>C: MetadataResponse (brokers kafka-1/2/3, leader_id per partition, cluster_id)
    Note over C: picks the leader for the target partition
    C->>L: ProduceRequest (the actual batch)
    L-->>C: ProduceResponse (base_offset, error_code)
```

- ***`ApiVersionsRequest`*** is the first real exchange, sent to whichever of kafka-1/2/3 answered the TCP/TLS handshake — which one doesn't matter yet. `api_keys` in the response is how this app's kafka-clients 3.9.2 (not yet upgraded to 4.2.2 — [§14.9](#14-9-cluster-authorization-failed)) and a Kafka 4.2.2 broker agree on a version for every later request type; `error_code: 0` is `NONE`.
- ***`MetadataRequest`*** asks, by name, for the topics this producer needs (`library-events`, `key-routing`, the coffee outbox's `coffee-orders`). Its response is what turns `localhost:9092` into something useful:
  - `brokers` — the real advertised addresses of kafka-1/2/3, not just the one the client happened to connect to ([kafka-core §12.3](../README.md#12-3-why-do-apps-on-the-host-use-localhost-9092-while) explains why that address differs for host clients and containers).
  - per partition: `leader_id`, `replica_nodes`, `isr_nodes` — with this cluster's RF 3 and `min.insync.replicas=2`, an `acks=all` send only needs 2 of those 3 ISR members to acknowledge.
- ***After this, the bootstrap broker drops out*** — the Sender thread opens its own connection to each partition's leader and sends every later `ProduceRequest` straight there ([kafka-core §9](../README.md#9-inspecting-the-cluster-and-the-registry): "clients bootstrap from any broker… and talk to each partition's leader directly").
- ***Metadata goes stale and is refetched*** on `metadata.max.age.ms` (default 5 minutes, not overridden here), and immediately on a `NOT_LEADER_OR_FOLLOWER` or `UNKNOWN_TOPIC_OR_PARTITION` answer from a leader — which is exactly the `TimeoutException: Topic X not present in metadata` row in the errors table below, and why a topic `KafkaAdmin` has just created becomes sendable without restarting the app.
- ***`ProduceResponse.base_offset`*** is the first offset the leader assigned the batch; it is the same number `SendResult.getRecordMetadata().offset()` returns inside `whenComplete()` ([`LibraryEventProducer`](#5-producers)) and that `KeyRoutingProducer` echoes back to the caller.
- ***`FetchResponse` and `OffsetCommitResponse`*** are the consumer side of this same bootstrap-then-leader pattern, answered by the partition leader and the group coordinator respectively — see events-consumer-a/-b [§17](../events-consumer-a/README.md#17-consumer-concepts) (*The poll loop and the fetcher*) and [§4](../events-consumer-a/README.md#4-two-consumers-one-group-consumer-a-and-consumer-b) (the group coordinator).

### <span style="color:hsl(200,80%,58%)">What `send()` does inside the client</span>

```mermaid
flowchart LR
    S["kafkaTemplate.send()"] --> I["ProducerInterceptor.onSend<br/>(optional)"] --> SE["key + value<br/>serializer"] --> PA[partitioner] --> RA["RecordAccumulator<br/>one batch per partition"]
    RA -->|"batch.size full<br/>or linger.ms up"| SN["Sender I/O thread<br/>one ProduceRequest per broker"] --> B[(partition leaders)]
```

- ***Interceptors*** see the record first. This app has none.
- ***Serializers*** run next; a serializer failure stops the record before it reaches the partitioner. Here: `IntegerSerializer` + `KafkaAvroSerializer` for library events, `StringSerializer` for key routing.
- ***Partitioner*** — part of the Kafka client, not Spring. `DefaultPartitioner` was removed in Kafka 4.0; the built-in logic (since 3.3) is:
  - ***keyed*** record → murmur2 hash of the key, so the same key always lands on the same partition (until the partition count changes);
  - ***keyless*** record → ***sticky partitioning*** (KIP-480): records stick to one partition until about `batch.size` bytes went there (KIP-794), then the partitioner picks another at random, weighted away from slow brokers. Library NEW events (null key) use this ([§2](#2-the-library-event-libraryeventavsc)).
  - a ***custom partitioner*** replaces both; an ***explicit partition*** in the record skips the partitioner entirely ([§7](#7-custom-partitioner-and-compression)).
- ***RecordAccumulator*** batches per partition (`batch.size` 16 KB, `linger.ms` — 20 here, `buffer.memory` 32 MB in total).
- ***Sender thread*** keeps one TCP connection per broker and packs every ready batch for that broker into one ProduceRequest.
- ***Where `send()` blocks*** — only while metadata is missing or `buffer.memory` is full, for up to `max.block.ms` (60 s). Everything after that is asynchronous.
- ***Adding partitions moves keys*** — the key → partition mapping depends on the partition count, so records for one key written before and after the change sit on different partitions and can be read out of order. `CoffeeTopicCheck` refuses to start when `coffee-orders` has fewer partitions than `app.coffee.partitions` ([§8](#8-transactional-outbox-for-coffee-orders-debezium)).
- ***Hot keys*** — one key always means one partition, read by one consumer of a group. No number of consumers splits a hot key; only a different key or partitioner does.

### <span style="color:hsl(160,80%,45%)">Serializers</span>

| Kind | Classes | Used here |
|---|---|---|
| Built-in | `StringSerializer`, `IntegerSerializer`, `LongSerializer`, `ByteArraySerializer`, `UUIDSerializer`, … | `IntegerSerializer` (library keys), `StringSerializer` (key routing) |
| JSON (Spring Kafka 4) | `JacksonJsonSerializer` (Jackson 3); `JsonSerializer` is deprecated for removal since 4.0 | no |
| Schema-based | `KafkaAvroSerializer`, Protobuf and JSON Schema serializers backed by Schema Registry | `KafkaAvroSerializer` for library events and the coffee outbox payload ([kafka-core §4](../README.md#4-why-avro--schema-registry-instead-of-json)) |
| Custom | implement `Serializer<T>` — `byte[] serialize(String topic, T data)` | no |

- ***Custom serializer*** — the place to drop or encrypt sensitive fields before bytes leave the app. Return `null` for `null`, or tombstones stop working; throw `SerializationException` on failure.
- ***JSON type headers*** — with `spring.json.add.type.headers=true` (default) the ***serializer*** adds a `__TypeId__` header naming the producer's class; consumers either map it (`spring.json.type.mapping`) or must trust its package. Avro needs none of this: the schema id in the payload tells the consumer what it reads.
- ***Avro without a producer*** — `CoffeeOrderPayloadSerializer` calls `KafkaAvroSerializer.serialize()` directly to fill the outbox `payload`: the same Confluent wire format, written to PostgreSQL instead of Kafka.
- ***Schema Registry at send time*** — the first send of a schema registers or looks it up (subject `<topic>-value`); afterwards the id is cached. A registry outage therefore only hurts a producer that meets a schema it hasn't cached yet. An incompatible schema fails the send with `SerializationException` (registry answer `409`, [kafka-core §5](../README.md#5-schema-evolution-and-compatibility-modes)).

### <span style="color:hsl(280,80%,58%)">Setting up `KafkaTemplate`</span>

- ***Boot auto-configuration*** (used here) builds the `ProducerFactory` and `KafkaTemplate` from `spring.kafka.producer.*`. The alternative is your own `producerConfigs()` map + `DefaultKafkaProducerFactory` + `KafkaTemplate` beans.
- ***First-class Boot keys vs `properties`*** — only `acks`, `retries`, `batch-size`, `buffer-memory`, `compression-type`, `client-id`, `transaction-id-prefix` and the serializers are first-class; anything else (`linger.ms`, `retry.backoff.ms`, `enable.idempotence`, `schema.registry.url`) goes under `spring.kafka.producer.properties`. This app's `application.yml` does exactly that ([§11](#11-configuration)).
- ***A second template*** — Boot backs off its own `KafkaTemplate` as soon as another `KafkaTemplate` bean exists. `KeyRoutingProducer` therefore builds its String/String template from Boot's factory with the `KafkaTemplate(producerFactory, autoFlush, configOverrides)` constructor — which calls `copyWithConfigurationOverride` — instead of declaring a bean ([§5](#5-producers), [§12](#12-gotchas)). Each template owns its own producer: own connections, own batches.
- ***Topics from code*** — `KafkaAdmin` (auto-configured) creates every `NewTopic` bean at startup. `AutoCreateConfig` declares `library-events` and `key-routing` with 3 partitions via `TopicBuilder`, no replica count (the broker default, 3 in compose, applies). Against the compose cluster they already exist, so nothing happens.
- ***Shutdown*** — `DefaultKafkaProducerFactory` closes its producer when the Spring context stops; `close()` still sends what is buffered. A plain `KafkaProducer` needs that `close()` (often in a shutdown hook) or the last batches are lost.

### <span style="color:hsl(10,80%,58%)">`acks`, `min.insync.replicas`, retries</span>

| Setting | Meaning | Default (Kafka 4) | Here |
|---|---|---|---|
| `acks=0` | don't wait for the broker: lowest latency, loss possible | — | — |
| `acks=1` | wait for the leader only: lost if the leader dies before followers copy it | — | — |
| `acks=all` (`-1`) | wait for every in-sync replica | ***`all`*** since Kafka 3.0 (KIP-679) | `all` |
| `min.insync.replicas` | ***broker/topic*** setting: how many replicas must be in sync for an `acks=all` write; ignored for `acks=0/1` | `1` | `2` on every topic (RF 3) |
| `retries` | resend attempts on retriable errors | `2147483647`, bounded by `delivery.timeout.ms` (120 s) | `10` |
| `retry.backoff.ms` / `retry.backoff.max.ms` | backoff between retries; exponential from the first to the second since Kafka 3.7 (KIP-580) | `100` / `1000` ms | `1000` (so a flat 1 s) |

- ***`min.insync.replicas` above the replication factor*** can never be met: every `acks=all` write fails with `NotEnoughReplicasException`.
- ***Tune `delivery.timeout.ms`, not `retries`*** — it is the total time a record may take, retries included.
- ***Can an `acks=all` write still be lost?*** Yes: `acks=all` means "in the page cache of every ISR member", not "fsynced". All ISR replicas losing power together, an ***unclean leader election*** (`unclean.leader.election.enable=true`), or losing both replicas of a 2-member ISR can drop acknowledged records; retention deletes unread ones. More often the write was never acknowledged: a send result nobody checked. `LibraryEventProducer` logs every failure in `whenComplete()`.

### <span style="color:hsl(229,80%,58%)">Duplicates and reordering on retry</span>

- ***Duplicate*** — the broker appends a batch but the ack is lost; the producer retries and the log holds it twice.
- ***Reorder*** — batches A and B are in flight on one connection, A fails, B succeeds, A is retried and lands after B. Needs `max.in.flight.requests.per.connection` > 1 ***and*** retries.
- ***The idempotent producer*** fixes both ([§6](#6-idempotent-producer)): a producer id (PID) plus a sequence number per partition. The broker accepts a batch only if it starts at the last sequence + 1, acknowledges a repeat of one of the ***last 5*** batches without appending it, and rejects a gap with `OutOfOrderSequenceException`. Hence the rules:
  - `max.in.flight.requests.per.connection` ≤ 5 — the broker only remembers 5 batches per producer and partition. Above 5, Kafka 4 fails with `ConfigException` unless idempotence is off.
  - `acks=all` — with `acks=1` an acknowledged batch can vanish with the leader and the new leader's sequence state falls behind.
  - Setting `enable.idempotence=true` ***explicitly*** with a conflicting `acks`/`retries` throws `ConfigException`; left implicit, the client just turns idempotence off. This app sets it explicitly.
- ***Limit*** — the PID lives as long as the producer instance. A restarted producer gets a new PID, so a batch it re-sends is written again. Only a `transactional.id` keeps the PID across restarts (next section).
- ***See it*** — `kafka-dump-log --deep-iteration --print-data-log --files <segment>.log` prints `producerId`, `baseSequence`, `lastSequence` per batch.
- ***Other ways to handle duplicates*** — transactions (Kafka → Kafka only), and consumer-side dedupe by a unique id, which is what the consumers do with `processed_event` ([events-consumer §6](../events-consumer-a/README.md#6-idempotent-consumer)).

### <span style="color:hsl(140,80%,45%)">Ordering between producers</span>

- ***One producer, one partition*** — records keep send order, even across retries, thanks to idempotence.
- ***Two producers, one partition (even the same key)*** — ***arrival order*** at the leader, not send time: batching (`linger.ms`), retries, network paths and GC pauses let a later `send()` win.
- ***Timestamps don't fix it*** — `CreateTime` (default) is the producer's clock and offsets aren't sorted by it; `LogAppendTime` is the broker's arrival time. Clocks of different hosts skew.
- ***If order between writers matters*** — one writer per key, a version per entity that consumers check, or an outbox relayed in commit order. Coffee orders reach Kafka in PostgreSQL WAL order through one Debezium task ([§8](#8-transactional-outbox-for-coffee-orders-debezium)).
- ***In this app*** — library UPDATEs are keyed by `libraryEventId`, so one producer instance keeps them in order per book. NEW events have a null key and no order between them. Several producer instances would only keep arrival order.

### <span style="color:hsl(320,80%,58%)">Transactions and zombie fencing (producer side)</span>

The producer app does ***not*** use Kafka transactions: library events need no atomic multi-record write, and Kafka can't share a transaction with PostgreSQL, so coffee orders use the outbox. The consumers do use them ([events-consumer §5](../events-consumer-a/README.md#5-kafka-transactions)). What a transactional producer does:

```mermaid
sequenceDiagram
    participant P as Producer
    participant TC as Transaction coordinator
    participant L as Partition leaders
    P->>TC: InitProducerId(transactional.id) → PID, epoch + 1, old open txn aborted
    Note over P: beginTransaction() is local
    P->>TC: AddPartitionsToTxn (each new partition)
    P->>L: Produce, tagged with PID + epoch
    P->>TC: EndTxn(commit)
    TC->>TC: PrepareCommit in __transaction_state (the decision)
    TC->>L: COMMIT marker into every involved partition
    TC->>TC: CompleteCommit
```

- ***Turn it on*** — `spring.kafka.producer.transaction-id-prefix`; Boot then makes the template transactional and adds a `KafkaTransactionManager`. Outside a listener use `kafkaTemplate.executeInTransaction(ops -> { ops.send(a).join(); ops.send(b).join(); return null; })` — commit on return, abort on exception; `.join()` makes a failed async send abort it.
- ***Coordinator*** — the broker leading partition `hash(transactional.id) % 50` of `__transaction_state`; it maps the id to PID, epoch, state and partitions, so the same id gets the ***same PID after a restart***.
- ***Zombie fencing*** — a new producer with the same `transactional.id` bumps the epoch; the old one's next send or commit fails with `ProducerFencedException` / `InvalidProducerEpochException` and it must close. Since KIP-447 the consumer group generation, sent with `sendOffsetsToTransaction(offsets, consumer.groupMetadata())`, fences zombie consumers too; Kafka 4.0 removed the `String groupId` overload.
- ***Choosing the prefix*** — unique per running instance (two live instances on one id fence each other forever) and stable across restarts (never `${random.uuid}`): with a fresh id the dead instance's open transaction stays open until `transaction.timeout.ms` (60 s), and every `read_committed` consumer stalls at the last stable offset meanwhile.
- ***Kafka + database*** — no XA. `ChainedKafkaTransactionManager` is deprecated (still `@Deprecated` in spring-kafka 4.1.2). Options: a database transaction with a nested Kafka one (best-effort 1PC, needs an idempotent consumer), or the transactional outbox ([§8](#8-transactional-outbox-for-coffee-orders-debezium)).
- ***Three problems, three fixes*** — duplicate writes → idempotence; reprocessing after a crash → atomic commit of output + consumed offsets; zombies → epoch fencing.

### <span style="color:hsl(60,80%,45%)">Sending: async, sync, headers</span>

- ***Async*** — `KafkaTemplate.send()` returns `CompletableFuture<SendResult<K, V>>` (Spring Kafka 3.0+; `ListenableFuture` is gone). `sendLibraryEventWithHeaders()` handles the result in `whenComplete()`: partition and offset on success, the exception once retries / `delivery.timeout.ms` are exhausted.
- ***Sync*** — `.get(1, TimeUnit.SECONDS)` in `sendLibraryEventSynchronous()` blocks the caller. The timeout only stops ***waiting***: the record can still be delivered afterwards, because the producer keeps retrying until `delivery.timeout.ms`.
- ***`ProducerRecord`*** — topic, partition (optional), timestamp (optional), key, value, headers. Headers are metadata (`RecordHeader` = name + bytes); this app adds `event-source: scanner`. Debezium adds `id`, `event-type` and `correlation-id` to coffee orders.

### <span style="color:hsl(0,80%,58%)">Send errors and what they mean</span>

| Exception | Cause | Fix |
|---|---|---|
| `TimeoutException: Topic X not present in metadata after 60000 ms` | `send()` waited `max.block.ms` for metadata: topic missing (auto-create off), broker unreachable, wrong `advertised.listeners` | create the topic, fix bootstrap / listeners. The record never reached the accumulator, so retries don't apply |
| `TimeoutException: Partition 7 of topic … is not present in metadata` | explicit partition the topic doesn't have | `KeyRoutingProducer` checks `partitionsFor()` first and answers `400` ([§5](#5-producers)) |
| `BufferExhaustedException` | `buffer.memory` full for `max.block.ms` (a `TimeoutException` subclass): producing faster than the brokers drain | backpressure upstream, more `buffer.memory`, faster brokers |
| `NotEnoughReplicasException` (retriable) | ISR below `min.insync.replicas` with `acks=all` | bring brokers back; retried until `delivery.timeout.ms` |
| `RecordTooLargeException` | record over `max.request.size` / `message.max.bytes` | raise limits together, or claim-check (below) |
| `SerializationException` | serializer failed: Schema Registry unreachable for an uncached schema, incompatible schema (`409`), bad payload | fix the schema or registry; nothing was sent |
| `SecurityException: Forbidden com.learnkafka.avro.…` | Avro trusted packages not set ([§12](#12-gotchas)) | set `org.apache.avro.SERIALIZABLE_PACKAGES` |
| `ProducerFencedException` / `InvalidProducerEpochException` | another producer took the `transactional.id` | close this producer |
| `ClusterAuthorizationException: Cluster authorization failed.` | the broker refused an idempotent producer's `InitProducerId`: neither `Write` on any topic nor cluster `IdempotentWrite`. Every time if the permission is missing; now and then if brokers, instances or periods differ | grant it; the running producer then recovers by itself ([§14.9](#14-9-cluster-authorization-failed)) |
| `TopicAuthorizationException: Not authorized to access topics: [...]` | no `Describe` (metadata) or no `Write` on that topic | grant `Describe` and `Write` on the topic, for the exact principal ([§14.11](#14-11-topic-authorization-failed)) |
| `SaslAuthenticationException` | wrong SCRAM user or password ([kafka-core §11](../README.md#11-security-sasl-scram-over-tls)) | fix `KAFKA_USERNAME` / `KAFKA_PASSWORD` |

- ***Retain and recover failed records*** — a failed send is lost unless the app stored it first. Library events only log the failure (the HTTP response has already gone out); coffee orders store the event in the outbox before anything is sent, which is the systematic version of "save failed records, retry later".

### <span style="color:hsl(250,80%,58%)">Large messages</span>

| Side | Setting | Default |
|---|---|---|
| producer | `max.request.size` | 1 MB |
| broker | `message.max.bytes` | ~1 MB |
| topic | `max.message.bytes` | broker value |
| broker replication | `replica.fetch.max.bytes` | 1 MB |
| consumer | `max.partition.fetch.bytes` / `fetch.max.bytes` | 1 MB / 50 MB |

- Raise them together, or the record is rejected at the first one that is too small. Since KIP-74 an oversized batch no longer blocks replication or a consumer, but small limits mean one record per fetch.
- ***Claim-check pattern*** — store a big payload in object storage and publish only a reference. This app's records are about 125 bytes, so it keeps every default.

### <span style="color:hsl(116,80%,58%)">Latency and throughput</span>

- ***Producer latency*** comes from network round trips, broker disk, `linger.ms`/`batch.size` (too small: many tiny requests; too large: buffering delay), `acks=all` waiting for a slow follower, and compression CPU. Here `linger.ms: 20` adds at most 20 ms per record for better batches ([§7](#7-custom-partitioner-and-compression)).
- ***Compression*** — codecs, levels and measured ratios: [§7](#7-custom-partitioner-and-compression).
- ***Delivery semantics*** — at-most-once (`acks=0` or no retries), at-least-once (retries without idempotence can duplicate), exactly-once only Kafka → Kafka (idempotence + transactions + `read_committed` readers). Where this app stands: [§9](#9-delivery-semantics).

---

<a id="11-configuration"></a>
## <span style="color:hsl(250,80%,58%)">11. ⚙️ <a name="h-11-configuration"><img src="images/icons/heading/README/11-configuration.svg" height="36" align="middle" alt="Configuration"></a></span>

***One default configuration, no profiles*** — a single `application.yml`; environment variables with local defaults: `SCHEMA_REGISTRY_URL` (`http://localhost:8085`), `POSTGRES_HOST/PORT/DB/USER/PASSWORD` (the compose PostgreSQL), `KAFKA_USERNAME`, `KAFKA_PASSWORD`, `KAFKA_TRUSTSTORE`.

Kafka producer settings are in [§5](#5-producers) (`acks`, retries, idempotence, `linger.ms`) and [§7](#7-custom-partitioner-and-compression) (compression). The rest:

| Property | Value | Why |
|---|---|---|
| `server.port` | `8080` | REST API |
| `spring.threads.virtual.enabled` | `true` | request threads are virtual threads |
| `spring.kafka.template.default-topic` | `library-events` | `sendDefault()` in `LibraryEventProducer` |
| `spring.datasource.*`, `spring.flyway.schemas` | `library` database, schema `coffee` | the coffee outbox ([§8](#8-transactional-outbox-for-coffee-orders-debezium)) |
| `app.coffee.partitions` | `3` | the VIP rule hashes non-VIP orders over partitions 1..N-1; checked against `coffee-orders` at startup |
| `app.coffee.outbox-slot` / `app.coffee.require-outbox-slot` | `coffee_outbox_slot` / `true` | without that slot (or `wal_level=logical`) orders would be accepted but never published, so the producer refuses to start; `false` only warns (tests) |
| `app.coffee.vip-customers` | `Ada,Grace` | customers whose orders get partition 0 to themselves ([§7](#7-custom-partitioner-and-compression)) |
| `app.key-routing.substring-partitions` | `VIP=0,UK,US` | rules for `KeySubstringPartitioner` ([§7](#7-custom-partitioner-and-compression)) |
| `management.endpoints.web.exposure.include` | `health,info,metrics,prometheus` | Prometheus scrapes `/actuator/prometheus` |

#### <span style="color:hsl(188,80%,45%)">Clients</span>

```yaml
spring:
  kafka:
    security:
      protocol: SASL_SSL
    ssl:
      trust-store-location: file:${KAFKA_TRUSTSTORE:../certs/kafka.truststore.p12}
      trust-store-password: ${KAFKA_TRUSTSTORE_PASSWORD:kafka-dev-secret}
      trust-store-type: PKCS12
    properties:
      sasl.mechanism: SCRAM-SHA-512
      sasl.jaas.config: org.apache.kafka.common.security.scram.ScramLoginModule required username="${KAFKA_USERNAME:events-producer}" password="${KAFKA_PASSWORD:events-producer-secret}";
```

- Producers, consumers, admin clients and Kafka Streams all read `spring.kafka.security`, `spring.kafka.ssl` and `spring.kafka.properties`. The Streams app builds its own configuration bean, so `OrdersStreamsConfiguration` copies them in.
- ***Relative truststore path*** — relative to the module directory (the IDE's and Maven's working directory); `KAFKA_TRUSTSTORE` overrides it.
- ***Tests stay plaintext*** — each module's `src/test/resources/config/application.yml` sets `security.protocol: PLAINTEXT`, and Spring Boot loads it on top of `application.yml`.
- ***Console tools on the host*** need a properties file (`--command-config`) with the same five settings (`security.protocol`, `sasl.mechanism`, `sasl.jaas.config`, `ssl.truststore.location`, `ssl.truststore.password`). Inside docker keep using `kafka-N:29092`.

***Logging*** — Spring Boot logs through ***Logback***; each app has a `logback-spring.xml`:

- ***Console*** — Spring Boot's coloured default pattern.
- ***File*** — `logs/<app-name>.log` (directory from `LOG_DIR`, default `logs/` in the working directory, git-ignored), rolled daily or at 10 MB, gzipped, kept 7 days / 200 MB.
- ***Levels*** — `com.learnkafka` at `DEBUG`; Kafka's `AbstractConfig` and Confluent's serializer config dumps (the long "ConsumerConfig values: ..." blocks printed on every client start) at `WARN`.
- `<springProperty>` reads `spring.application.name`, so each app's file and log lines carry its own name.

---

<a id="12-gotchas"></a>
## <span style="color:hsl(201,80%,58%)">12. 🪤 <a name="h-12-gotchas-avro-1-12-spring-boot-4"><img src="images/icons/heading/README/12-gotchas-avro-1-12-spring-boot-4.svg" height="36" align="middle" alt="Gotchas (Avro 1.12 / Spring Boot 4)"></a></span>

- ***Trusted packages:*** Avro ≥ 1.12.1 ([`ClassSecurityValidator`][ClassSecurityValidator], the fix for the 2025 Avro deserialization CVE) only instantiates [`SpecificRecord`][SpecificRecord] classes from trusted packages. Every app sets `org.apache.avro.SERIALIZABLE_PACKAGES=com.learnkafka.avro,com.learnavro.domain.generated` in `main()`; tests get the same value from Surefire's `systemPropertyVariables` in `kafka-core/pom.xml`. Without it every send fails with `SecurityException: Forbidden com.learnkafka.avro.LibraryEventAvro`.
- ***Renaming an Avro record*** needs `aliases` in the new schema (or Schema Registry rejects it as incompatible), ***and*** consumers need `specific.avro.value.type`, because the specific reader looks up the Java class by the writer's name ([§2](#2-the-library-event-libraryeventavsc), [events-consumer §2](../events-consumer-a/README.md#2-consumers)).
- ***Boot 4 modularity:*** depend on `spring-boot-starter-kafka`, not bare `spring-kafka` — the Kafka auto-configuration ([`KafkaTemplate`][KafkaTemplate], listener container factory) lives in `spring-boot-kafka`.
- ***Don't return Avro records from REST:*** Jackson walks `getSchema()` and fails (`Not an array: {...}`). The coffee endpoint returns a `CoffeeOrderResponse` record; the library endpoints return no body.
- ***Named-type references:*** `"items": "OrderLineItem"` — wrapping a reference as `{"type": "OrderLineItem", "name": ...}` is invalid and Avro 1.12.2 rejects it at build time.
- ***Two keys types, one Boot `KafkaTemplate`*** — build extra templates from the producer factory (`copyWithConfigurationOverride`, or the `KafkaTemplate` constructor that takes config overrides, as `KeyRoutingProducer` does) instead of declaring another `KafkaTemplate` bean, or Boot's auto-configured one backs off ([§5](#5-producers)).

---

<a id="13-tests"></a>
## <span style="color:hsl(120,80%,58%)">13. 🧪 <a name="h-13-tests"><img src="images/icons/heading/README/13-tests.svg" height="36" align="middle" alt="Tests"></a></span>

No Schema Registry container is needed: tests point `schema.registry.url` at ***`mock://...`***, Confluent's in-memory registry shared by every serializer/deserializer in the JVM with the same scope. The library consumers and the producer (coffee outbox) also use a real ***PostgreSQL Testcontainer*** (`TestcontainersConfiguration`, [`@ServiceConnection`][ServiceConnection]), so Flyway runs the production migrations in every test run.

| Module | Tests | What they cover |
|---|---|---|
| `schemas` | 5 | `EventMetadataTest` — Java ↔ Avro round trip, reading metadata from any event, legacy events without it |
| `events-producer` | 55 | `LibraryEventControllerUnitTest` (incl. metadata stamping, `X-Correlation-Id`, `400` for a NEW with an id); `VipPartitionRuleTest` (VIP → P0, others never P0, same key → same partition, same arithmetic as the old partitioner); `CoffeeOutboxIntegrationTest` (real PostgreSQL with `wal_level=logical`: a `test_decoding` replication slot shows exactly what Debezium reads — order INSERT, outbox INSERT, outbox DELETE in one transaction — plus the Avro payload, VIP → partition 0, a NULL correlation id, and the rollback when the outbox write fails); `CoffeeSchemaIntegrationTest` (Flyway creates the `coffee` schema); `CoffeeTopicCheckTest` (partition-count check, an unresolvable Kafka host only warns) and `CoffeeTopicCheckEmbeddedKafkaTest` (a too-small topic refuses to start); `OutboxCaptureCheckTest` / `OutboxCaptureCheckIntegrationTest` (`wal_level` not logical or no slot → refuse to start, slot present → start, not required → warning); `KeySubstringPartitionerTest` (12: pinned and hashed substrings, first match wins, unmatched keys hash exactly like Kafka's built-in partitioner, case-sensitive, keyless records, out-of-range pin, rule parsing and `ConfigException`s); `LibraryEventsControllerIntegrationTest` ([`@EmbeddedKafka`][EmbeddedKafka]) reads the published record back with `KafkaAvroDeserializer` and compares the Avro object; `KeyRoutingIntegrationTest` (VIP → P0, UK → P1, US → P2 through the real producer, and the consumed records sit where the responses said); `CompressionIntegrationTest` (500-event burst: `compression-rate-avg` below 0.5, all read back); controller and producer unit tests; `CoffeeOrdersControllerTest` and `KeyRoutingProducerTest` (201 with the result, 400 on a blank name or key; for an explicit partition, 201 from that partition and 400 for partitions 3 and -1); `ExplicitPartitionIntegrationTest` (a VIP key sent to partition 2 lands on 2, not on the VIP rule's 0; a missing partition is a 400 at once, not a 60 s wait) |

```bash
cd kafka-core && mvn -pl schemas,events-producer clean install
```

---

<a id="14-q-and-a"></a>
## <span style="color:hsl(298,80%,58%)">14. ❓ <a name="h-14-q-a"><img src="images/icons/heading/README/14-q-a.svg" height="36" align="middle" alt="Q&amp;A"></a></span>

<a id="14-1-zombie-fencing"></a>
### <span style="color:hsl(175,80%,45%)">14.1 What is zombie fencing, and why doesn't events-producer need it?</span>

***Zombie fencing stops a producer that was replaced, but is still alive, from writing or committing.*** A zombie is an instance that looked dead (long GC pause, network split), was replaced, then wakes up and carries on. Kafka fences it with the ***epoch*** of its `transactional.id`.

```text
A  initTransactions()   transactional.id = orders-tx-0   → epoch 5
A  long GC pause … a replacement B starts
B  initTransactions()   same transactional.id            → epoch 6; A's open transaction is aborted
A  wakes up: send() / commitTransaction() with epoch 5   → ProducerFencedException → A must close
```

- ***Only transactional producers are fenced.*** An idempotent producer without a `transactional.id` gets a new producer id on every start, so there is nothing to fence and nothing to bump.
- ***events-producer has no `transaction-id-prefix`*** — library events and key routing use the idempotent producer, coffee orders the outbox ([§8](#8-transactional-outbox-for-coffee-orders-debezium)). Two producer instances side by side are simply two producers; a "zombie" request thread can still send, which is harmless because every send is an independent event.
- ***Where fencing matters here*** — in the consumers, whose read → process → write runs in Kafka transactions ([events-consumer §21.1](../events-consumer-a/README.md#21-1-zombie-fencing-in-the-consumers)).
- ***The three problems transactions solve*** — duplicate writes (idempotence), reprocessing after a crash (atomic output + offsets), zombies (epoch fencing): [§10](#10-producer-concepts).

<a id="14-2-201-but-no-event"></a>
### <span style="color:hsl(10,80%,58%)">14.2 🔥 `POST /v1/libraryevent` answered `201`, but the event never reached Kafka. How?</span>

***The controller answers before the send completes.*** `sendLibraryEventWithHeaders()` returns a `CompletableFuture` that nobody waits for; the outcome is only logged in `whenComplete()`.

- ***Ways to lose it after the `201`*** — every broker unreachable or the ISR below `min.insync.replicas` until `delivery.timeout.ms` (120 s) expires; the app stopped with the record still in the accumulator and `close()` didn't get to send it; a serializer failure (registry down for a schema not yet cached).
- ***What you see*** — an `ERROR` from the `whenComplete()` callback with the exception.
- ***Fixes, by cost*** — wait for the result (`sendLibraryEventSynchronous()`, or `.get()` with a timeout) and answer `503` on failure; or store first and publish later, like coffee orders: their `201` means "committed in PostgreSQL", and Debezium publishes even after a Kafka outage ([§8](#8-transactional-outbox-for-coffee-orders-debezium)).

<a id="14-3-why-not-save-the-coffee-order-and-then-call"></a>
### <span style="color:hsl(50,80%,45%)">14.3 🔥 Why not save the coffee order and then call `kafkaTemplate.send()`?</span>

***That is a dual write: two systems, no shared transaction.***

| Order | Crash between the two | Result |
|---|---|---|
| DB commit, then `send()` | after the commit | order stored, event lost forever |
| `send()`, then DB commit | after the send | event published for an order that doesn't exist |
| `send()` inside `@Transactional` | DB rollback after the send | same: the event is already out |

- ***The outbox removes the second write*** — order and event row commit in one PostgreSQL transaction; Debezium turns the committed row into the Kafka record ([§8](#8-transactional-outbox-for-coffee-orders-debezium)).
- ***Cost*** — at-least-once to Kafka (a connector restart can resend), so consumers that change state must dedupe on the event id header.

<a id="14-4-with-acks-all-and-idempotence-on-can-a-library-event"></a>
### <span style="color:hsl(230,80%,58%)">14.4 🔥 With `acks=all` and idempotence on, can a library event still end up on the topic twice?</span>

***Yes — idempotence only removes duplicates the producer's own retries create, within one producer session.***

- ***Client retries the HTTP call*** — each `POST` stamps a new `eventId` ([§3](#3-base-event-common-metadata-for-every-event)), so a timed-out request retried by the caller is a second, different event. The consumers dedupe by `eventId` and by position, so they can't tell. A retried NEW carries the same `bookId`, fails on the `book` primary key and is dead-lettered; a retried UPDATE is applied twice with the same values.
- ***Producer restart*** — a new producer id, so a re-send isn't recognised. This app never re-sends after a restart (nothing is stored), so it doesn't hit this.
- ***Fix for client retries*** — an `Idempotency-Key` header the producer turns into the `eventId`, so a retried request produces the same id and the consumers skip it.

<a id="14-5-a-vip-key-sent-to-post-v1-key-routing-partitions-2"></a>
### <span style="color:hsl(290,80%,58%)">14.5 A VIP key sent to `POST /v1/key-routing/partitions/2` lands on partition 2, not 0. Bug?</span>

***No — an explicit partition skips the partitioner.*** `KafkaTemplate.send(topic, partition, key, value)` builds a record that already carries its partition, so the client never calls `partitioner.class` and `KeySubstringPartitioner` doesn't run ([§7](#7-custom-partitioner-and-compression)).

- The key still travels with the record; the response's `matchedSubstring` is `null`.
- ***Consequence*** — the "every VIP key on partition 0" guarantee only holds as long as every producer uses the partitioner. A consumer relying on it would see VIP keys on other partitions.

<a id="14-6-why-does-zstd-make-key-routing-batches-bigger-but"></a>
### <span style="color:hsl(140,80%,45%)">14.6 Why does zstd make key-routing batches bigger, but library-event batches 4× smaller?</span>

***Compression works per batch; a batch of one record has nothing to share.***

- Key routing sends one record at a time and waits for each ack, so every batch holds one record: zstd's frame header outweighs the savings (`compression-rate-avg` ≈ 1.25).
- 200 concurrent library-event POSTs fill batches of 20–30 records within `linger.ms: 20`; repeated schema ids, event types and source names compress away (≈ 0.26).
- ***Takeaway*** — `linger.ms` and traffic shape decide the ratio more than the codec ([§7](#7-custom-partitioner-and-compression)).

<a id="14-7-schema-registry-is-down-what-still-works-in-events"></a>
### <span style="color:hsl(0,80%,58%)">14.7 🔥 Schema Registry is down. What still works in events-producer?</span>

***Everything whose schema id is already cached; nothing that needs a new lookup.***

| Path | Registry down |
|---|---|
| Library events, schema used since the app started | works — `KafkaAvroSerializer` caches the id |
| Library events, first send after a restart | the send fails with `SerializationException`, logged in `whenComplete()`; the HTTP response was already `201` ([§14.2](#14-2-201-but-no-event)) |
| Coffee orders, schema cached | works |
| Coffee orders, first order after a restart | `CoffeeOrderPayloadSerializer` throws inside `CoffeeOrderService.place`, the transaction rolls back, no order is stored and the caller gets an error |
| Key routing | works — plain Strings, no registry |

- ***Consumers*** have their own cache of writer schemas by id; new ids need the registry ([events-consumer §21](../events-consumer-a/README.md#21-q-and-a)).

<a id="14-8-max-in-flight-5"></a>
### <span style="color:hsl(265,80%,58%)">14.8 🔥 Why must `max.in.flight.requests.per.connection` stay ≤ 5 when the producer sends batches?</span>

***Because the broker remembers only the last 5 batches of each producer per partition, and a retried batch must still be among them to be recognised as a duplicate.***

`max.in.flight.requests.per.connection` is how many ProduceRequests the producer may have sent to one broker without an answer yet (default `5`; events-producer keeps the default, and the consumer apps set `5` explicitly). Each request carries at most ***one batch per partition*** ([§10](#10-producer-concepts), *What `send()` does inside the client*), so 5 requests in flight means at most 5 unacknowledged batches per partition.

***Why more than 1*** — throughput. With `acks=all` each request waits until the followers have the batch. With 1 in flight the connection sits idle for that whole round trip; with 5 the next batches are already on the wire while the first is being replicated.

***Why not more than 5*** — the idempotent producer ([§6](#6-idempotent-producer)) tags every batch with the producer id (PID) and a sequence range per partition. For each PID and partition the broker keeps the sequence ranges of the ***last 5*** batches it wrote, and nothing older:

```text
max.in.flight = 5, partition library-events-0, PID 4001
req 1  batch seq   0-19  ─┐
req 2  batch seq  20-39   │  all written by the leader,
req 3  batch seq  40-59   │  no ack has reached the producer yet
req 4  batch seq  60-79   │
req 5  batch seq  80-99  ─┘
ack for req 1 lost (timeout)  → producer retries seq 0-19
broker: 0-19 is one of the last 5 batches for (4001, p0)
        → DUPLICATE_SEQUENCE: answers with the original offset, appends nothing
```

With 6 in flight, batch `100-119` would already have pushed `0-19` out of the broker's memory. The retried `0-19` then matches nothing it remembers, and it isn't the next expected sequence (`120`) either, so the broker can't tell "already written" from "lost" and rejects it with `OutOfOrderSequenceException` — the guarantee is gone. Hence the client's rule, straight from the Kafka 4.2.2 docs: *"enabling idempotence requires the value of this configuration to be less than or equal to 5, because broker only retains at most 5 batches for each producer."*

- ***Order is kept too*** — if req 2 fails (say `NOT_ENOUGH_REPLICAS`), the leader rejects reqs 3–5 with `OUT_OF_ORDER_SEQUENCE` because it still expects sequence `20`. The producer re-queues the batches in sequence order and sends `20-39` first, so the partition never sees `40-59` before `20-39`.
- ***Without idempotence*** the same retry ***reorders*** (B lands before the retried A) or ***duplicates*** (A written twice). Before Kafka 1.0 (KAFKA-5494) the only safe value was `1`, at the cost of throughput.
- ***Set it above 5*** with `enable.idempotence=true` set explicitly, as this app does, and the producer fails at startup with `ConfigException`. Left implicit, the client quietly turns idempotence off instead ([§10](#10-producer-concepts), *Duplicates and reordering on retry*).
- ***Per connection, so per broker*** — partitions led by other brokers have their own 5. Raising throughput beyond that is a job for `linger.ms` / `batch.size` (bigger batches), not more requests in flight.

<a id="14-9-cluster-authorization-failed"></a>
### <span style="color:hsl(25,80%,55%)">14.9 🔥 Idempotence on, `acks=all`, and sends fail with `ClusterAuthorizationException: Cluster authorization failed.` Why, and how do I fix it?</span>

***The error.*** The app logs these lines now and then, not at startup. One instance, oldest line first, application name changed:

```text
…/PROC/WEB/0]OUT {"ts":"2026-11-25T12:05:24.371+0000","application":"sample-app","loggerName":"org.apache.kafka.clients.producer.internals.TransactionManager","level":"INFO","message":"[Producer clientId=sample-producer-client] Abortable authorization error: Cluster authorization failed.. Transition the producer state to ABORTABLE_ERROR","threadId":63}
…/PROC/WEB/0]OUT {"ts":"2026-11-25T12:05:24.372+0000","application":"sample-app","loggerName":"org.apache.kafka.clients.producer.internals.TransactionManager","level":"INFO","message":"[Producer clientId=sample-producer-client] Transiting to abortable error state due to org.apache.kafka.common.errors.ClusterAuthorizationException: Cluster authorization failed.","threadId":63}
…/PROC/WEB/0]OUT {"ts":"2026-11-25T12:05:24.377+0000","application":"sample-app","loggerName":"org.apache.kafka.clients.producer.internals.TransactionManager","level":"INFO","message":"[Producer clientId=sample-producer-client] Transiting to abortable error state due to org.apache.kafka.common.errors.ClusterAuthorizationException: Cluster authorization failed.","threadId":63}
…/PROC/WEB/0]OUT {"ts":"2026-11-25T12:05:24.382+0000","application":"sample-app","loggerName":"org.apache.kafka.clients.producer.internals.TransactionManager","level":"INFO","message":"[Producer clientId=sample-producer-client] Abortable authorization error: Cluster authorization failed.. Transition the producer state to ABORTABLE_ERROR","threadId":63}
…/PROC/WEB/0]OUT {"ts":"2026-11-25T12:05:24.399+0000","application":"sample-app","loggerName":"org.apache.kafka.clients.producer.internals.TransactionManager","level":"INFO","message":"[Producer clientId=sample-producer-client] Abortable authorization error: Cluster authorization failed.. Transition the producer state to ABORTABLE_ERROR","threadId":63}
```

***Root cause.*** An idempotent producer needs a producer id before it can send. It gets one with an `InitProducerId` request to a broker. The broker refused that request: the app's principal had no permission the broker accepts for it. The producer then asks again and again. Those are the repeated lines.

- ***Broker or client?*** The broker decides, from its ACLs. The client only decides when to ask, and what to do after a refusal.
- `acks=all` plays no part. `enable.idempotence=true` is what makes the producer ask for an id.
- The app uses ***kafka-clients 3.9*** against ***Apache Kafka*** brokers. A broker version is written ***broker X***.

It shows up in two ways:

| | [Case 1 — fails immediately](#14-9-case-1) | [Case 2 — fails intermittently](#14-9-case-2) |
|---|---|---|
| What you see | every send fails, on every instance, after every restart | some instances or some periods fail; the rest work |
| Why | the permission is missing | brokers, instances or time give different answers |
| Fix | grant the permission | grant `IdempotentWrite` on the cluster, then remove the difference |

Neither shows at startup. Spring creates the producer at its first send, so the request and the error come then ([when the producer asks](#14-9-when)).

<a id="14-9-log"></a>
#### <span style="color:hsl(340,70%,50%)">Reading the log lines</span>

| Log line | Meaning |
|---|---|
| `Abortable authorization error: Cluster authorization failed..` | a broker refused this producer's `InitProducerId` |
| `Transiting to abortable error state due to …ClusterAuthorizationException` | the producer will retry: it fails the waiting records and asks again |

What the lines tell us:

- ***The producer id was refused, not a write.*** A refused write says `Not authorized to access topics`.
- ***The producer keeps asking.*** On this error kafka-clients 3.9 fails the waiting sends and asks again, until a broker says yes.
- ***One producer is retrying.*** All lines come from one thread (63) and one client id. A refusal comes every 5–17 ms. That is one network round trip: there is no pause between retries.
- ***Some lines are missing.*** Each refusal logs both lines, in this order. So these five lines mean at least four refusals.

Does it match the lab?

- ***Yes.*** The lab's producers run kafka-clients 3.9.2. Every test where the producer id was refused logged these two lines: same logger, INFO, one pair per refusal ([tests](#14-9-tests)).
- ***One space differs.*** kafka-clients 3.9 writes two spaces after `failed..`, as the lab's lines show. The paste has one. It was probably lost between the log and the paste.
- ***Speed differs.*** The lab ran on one machine, so a stuck producer was refused 22,000–37,000 times a second. Over a real network each retry waits for the round trip: here about 60–200 a second.
- ***Not shown:*** which broker refused, which principal it saw, why the producer asked at 12:05:24, and whether the lines stopped. [Diagnose](#14-9-diagnose) finds them.

Your lines, from the lab ([K5.06](#14-9-tests)). Broker 2 refused 4 times. Then the producer asked broker 1 and got an id:

```text
16:05:51.928 INFO  TransactionManager - [Producer clientId=K5.06] Abortable authorization error: Cluster authorization failed..  Transition the producer state to ABORTABLE_ERROR
16:05:51.928 INFO  TransactionManager - [Producer clientId=K5.06] Transiting to abortable error state due to org.apache.kafka.common.errors.ClusterAuthorizationException: Cluster authorization failed.
16:05:51.933 INFO  TransactionManager - [Producer clientId=K5.06] Abortable authorization error: Cluster authorization failed..  Transition the producer state to ABORTABLE_ERROR
16:05:51.933 INFO  TransactionManager - [Producer clientId=K5.06] Transiting to abortable error state due to org.apache.kafka.common.errors.ClusterAuthorizationException: Cluster authorization failed.
16:05:51.933 INFO  TransactionManager - [Producer clientId=K5.06] Abortable authorization error: Cluster authorization failed..  Transition the producer state to ABORTABLE_ERROR
16:05:51.933 INFO  TransactionManager - [Producer clientId=K5.06] Transiting to abortable error state due to org.apache.kafka.common.errors.ClusterAuthorizationException: Cluster authorization failed.
16:05:51.934 INFO  TransactionManager - [Producer clientId=K5.06] Abortable authorization error: Cluster authorization failed..  Transition the producer state to ABORTABLE_ERROR
16:05:51.934 INFO  TransactionManager - [Producer clientId=K5.06] Transiting to abortable error state due to org.apache.kafka.common.errors.ClusterAuthorizationException: Cluster authorization failed.
16:05:51.934 INFO  TransactionManager - [Producer clientId=K5.06] ProducerId set to 11 with epoch 0
```

***The last line ends the burst.*** `ProducerId set to … with epoch …` (INFO, same logger) means the producer now has its id. Look for it after your lines ([Diagnose](#14-9-diagnose), step 1).

<a id="14-9-acl"></a>
#### <span style="color:hsl(185,70%,38%)">What an ACL is, and how the broker checks it</span>

***An ACL is a rule stored in the cluster: "principal P may do operation O on resource R, from host H".*** Before a broker handles a request, its ***authorizer*** checks the ACLs. Without an authorizer nothing is checked; this repo's compose cluster has none.

An ACL, as `kafka-acls --list` prints it:

```text
Current ACLs for resource `ResourcePattern(resourceType=TOPIC, name=library-events, patternType=LITERAL)`:
        (principal=User:events-producer, host=*, operation=WRITE, permissionType=ALLOW)
```

| Part | Meaning | Example |
|---|---|---|
| resource | what is protected: a `Topic`, a `Group`, the `Cluster`, … The name can be exact, a prefix, or `*` | topic `library-events` |
| principal | who: `User:<name>`. `User:*` means anyone. Must match exactly, including case | `User:events-producer` |
| host | the client's IP address, or `*` for any | `*` |
| operation | `Read`, `Write`, `Describe`, `IdempotentWrite`, …, or `All` | `Write` |
| permission | `ALLOW` or `DENY` | `ALLOW` |

How a request is checked:

1. ***Who is it?*** The broker sets the principal when the client connects. SASL: the login name. mTLS: the certificate's subject ([below](#14-9-acl-cert)). No login: `User:ANONYMOUS`.
2. ***What does the request need?***

   | Request from this producer | Needs |
   |---|---|
   | `Metadata` for `library-events` | `Describe` on the topic |
   | `InitProducerId` (get a producer id) | `IdempotentWrite` on the cluster, ***or*** `Write` on any topic ([details](#14-9-check)) |
   | `Produce` to `library-events` | `Write` on the topic |

3. ***Decide.***

```mermaid
flowchart TD
    Q["Request: principal, host, operation, resource"] --> S{"Super user?"}
    S -- yes --> A["ALLOWED"]
    S -- no --> D{"A matching DENY ACL?"}
    D -- yes --> N["DENIED"]
    D -- no --> W{"A matching ALLOW ACL?"}
    W -- yes --> A2["ALLOWED"]
    W -- no --> N2["DENIED, unless the resource has no ACLs and allow.everyone.if.no.acl.found=true"]
```

- An ALLOW for `Read`, `Write`, `Delete` or `Alter` also allows `Describe`.
- Decisions go to the broker logger `kafka.authorizer.logger`: refusals at INFO, approvals at DEBUG. The two `InitProducerId` checks log only at TRACE, so a refused producer id leaves no line at INFO ([M6, M8](#14-9-tests)).
- An ACL change goes to the controller and reaches each broker shortly after, one broker at a time ([2c](#14-9-case-2c)).

<a id="14-9-acl-cert"></a>
##### <span style="color:hsl(185,60%,32%)">The principal from a client certificate (`kafka-producer.p12`)</span>

With mTLS, the app's keystore (`ssl.keystore.location`, here `kafka-producer.p12`) holds its private key and certificate. The broker uses the certificate twice:

1. ***To trust the client.*** In the TLS handshake the certificate must be signed by a CA in the broker's truststore, and be in date. A failure here gives `SslAuthenticationException`; ACLs are not involved yet.
2. ***To name the client.*** The broker takes the certificate's ***subject***, applies `ssl.principal.mapping.rules`, and adds `User:`. ACLs must match that name.

Nothing else in the file is used for the name: not the alternative names (SAN), the issuer, the alias, the file name or `client.id`.

```mermaid
sequenceDiagram
    participant P as Producer (kafka-producer.p12)
    box rgba(128,128,128,0.12) Kafka broker
        participant B as mTLS listener
        participant Z as Authorizer (ACLs)
    end
    P->>B: TLS handshake, sends its certificate
    B->>B: signed by a trusted CA and in date, so the client is trusted
    B->>B: principal = User: + subject, after ssl.principal.mapping.rules
    P->>B: InitProducerId
    B->>Z: IdempotentWrite on the cluster, for User:events-producer?
    Z-->>B: DENIED, no matching ACL
    B->>Z: Write on any topic, for User:events-producer?
    Z-->>B: ALLOWED, by the ACL User:events-producer Write topic library-events
    B-->>P: producer id
```

Example: a certificate with subject `CN=events-producer, OU=payments, O=Acme, L=London, C=GB`.

| `ssl.principal.mapping.rules` on the broker | Principal |
|---|---|
| `DEFAULT` (the default) | `User:CN=events-producer,OU=payments,O=Acme,L=London,C=GB` |
| `RULE:^CN=([^,]+),.*$/$1/,DEFAULT` (keep the CN) | `User:events-producer` |

The ACL must contain that exact text: CN first, no spaces after the commas. Tools print the subject differently, and only one form is Kafka's:

```text
keytool -list -v                                Owner: CN=events-producer, OU=payments, O=Acme, L=London, C=GB
openssl x509 -noout -subject                    subject=C=GB, L=London, O=Acme, OU=payments, CN=events-producer
openssl x509 -noout -subject -nameopt RFC2253   subject=CN=events-producer,OU=payments,O=Acme,L=London,C=GB    <- Kafka's form
```

Tested on broker 4.2.2 with this certificate, `Write` and `Describe` on `library-events` ([M1–M5](#14-9-tests)):

| ACL principal | Mapping rule | Result |
|---|---|---|
| `User:events-producer` | none | refused; sends fail with `TopicAuthorizationException` |
| `User:CN=events-producer, OU=payments, O=Acme, L=London, C=GB` (keytool's form) | none | refused |
| `User:C=GB, L=London, O=Acme, OU=payments, CN=events-producer` (openssl's form) | none | refused |
| `User:CN=events-producer,OU=payments,O=Acme,L=London,C=GB` | none | OK |
| `User:events-producer` | keep the CN | OK |

The broker log shows the name a certificate became. A refusal, at INFO:

```text
Principal = User:CN=events-producer,OU=payments,O=Acme,L=London,C=GB is Denied operation = DESCRIBE from host = 127.0.0.1 on resource = Topic:LITERAL:library-events for request = Metadata with resourceRefCount = 1 based on rule DefaultDeny
```

An approval, with the ACL that matched, at DEBUG:

```text
Principal = User:events-producer is Allowed operation = WRITE from host = 127.0.0.1 on resource = Topic:LITERAL:library-events for request = Produce with resourceRefCount = 1 based on rule MatchingAcl(acl=StandardAcl[resourceType=TOPIC, resourceName=library-events, patternType=LITERAL, principal=User:events-producer, host=*, operation=WRITE, permissionType=ALLOW])
```

Watch out for:

- ***Different certificates are different principals.*** A renewed certificate with another subject, or one certificate per instance, needs its own ACLs ([2b](#14-9-case-2b)).
- ***Every broker must map the same way.*** A broker with other `ssl.principal.mapping.rules` turns the same certificate into another name ([2a](#14-9-case-2a)).
- ***SASL_SSL works differently.*** There the SASL login is the principal, not the certificate. This repo's events-producer works that way (SCRAM user `events-producer`).

<a id="14-9-check"></a>
#### <span style="color:hsl(160,80%,38%)">What the broker checks for `InitProducerId`</span>

The request passes if the principal has either:

- ***`IdempotentWrite` on the cluster***, or
- ***`Write` on any topic.*** The app needs `Write` on its topics to send anyway, so this one usually covers it.

With `enable.idempotence=false` the app never sends `InitProducerId`; a send only needs `Write` on its topic. So if the app can send that way, the permission exists, and a refusal means some broker, instance or moment answers differently ([case 2](#14-9-case-2)).

Why a cluster permission and not a topic one:

- The request names no topic. The producer sends it before its first record.
- The producer id is valid in the whole cluster, for every partition of every topic.
- `Write` on any topic also counts, because idempotence is the client default ([KIP-679](https://cwiki.apache.org/confluence/display/KAFKA/KIP-679%3A+Producer+will+enable+the+strongest+delivery+guarantee+by+default)).

<a id="14-9-when"></a>
#### <span style="color:hsl(280,65%,55%)">When the producer asks for its id</span>

The broker checks only when the producer asks. kafka-clients asks:

- ***when the producer is created.*** Spring creates it at its first send, not at startup. events-producer has two producers: one for library events, and one created at the first key-routing call.
- ***right after a refusal***, again and again, until a broker says yes.

A running producer does not ask again when a send fails, for example on a timeout or a missing topic `Write`. It keeps its id. So a new chance of this error comes only with a new producer ([why one appears later](#14-9-why-again)).

```mermaid
sequenceDiagram
    participant App
    participant P as Producer
    box rgba(128,128,128,0.12) Kafka broker
        participant B as Request handler
        participant Z as Authorizer (ACLs)
    end
    Note over App: startup, no producer yet
    App->>P: first send(), Spring creates the producer
    P->>B: InitProducerId
    B->>Z: IdempotentWrite on the cluster? Write on any topic?
    Z-->>B: ALLOWED
    B-->>P: producer id 10
    App->>P: more sends
    P->>B: Produce, id 10
    B->>Z: Write on topic library-events?
    Z-->>B: ALLOWED
    Note over P: a failed send keeps id 10, no new InitProducerId
    Note over App: restart, new instance or reset()
    App->>P: first send() of a new producer
    P->>B: InitProducerId
    B->>Z: checked again, with today's ACLs
```

Tested ([K2, K6](#14-9-tests)): neither a timed-out send nor 6 sends refused with `TopicAuthorizationException` made a running producer ask again.

<a id="14-9-why-again"></a>
#### <span style="color:hsl(300,60%,48%)">Why `InitProducerId` is sent again later, when startup already got an id</span>

***Short answer.*** A new producer asked, not the startup one. The only exception is the epoch limit, and the log shows it ([§14.12](#14-12-producer-id-minus-one)).

- ***The id belongs to one producer object, not to the app.*** kafka-clients 3.9 asks only when that object has no id: when it is created, after a refusal, and at the epoch limit.
- ***Errors do not make it ask.*** A failed send, a timeout, or a broker that no longer knows the id (`UNKNOWN_PRODUCER_ID`) only raises the epoch. kafka-clients 3.9 does that locally, with no request. It asks again only after 32,767 raises: then it logs `ProducerId set to -1 with epoch -1` and asks for a new id ([§14.12](#14-12-producer-id-minus-one)). In the lab, 6 refused sends raised the epoch from 0 to 6 and sent no `InitProducerId` ([K6.1](#14-9-tests)).
- ***So a later `InitProducerId` comes from a new producer***, unless `ProducerId set to -1 with epoch -1` was logged just before it. The brokers check it again, with that moment's ACLs. If one says no, that is [case 2](#14-9-case-2).

What makes a new producer after startup, in a Spring Boot app:

| What happened | What the app log shows |
|---|---|
| The instance restarted: crash, deploy, scale-out, or the platform moved it | the app's startup lines; `cf events <app>` lists restarts and crashes |
| A feature with its own `KafkaTemplate` sent for the first time | another client id |
| Spring Kafka closed its producer: `producerFactory.reset()`, a stopped application context, `setMaxAge(…)` passed, or a send failed with `OutOfOrderSequenceException` | `Closing the Kafka producer…`; for the exception also the WARN `Error during some operation; producer removed from cache` |
| `setProducerPerThread(true)`: a new thread sent | one client id per thread |
| The app creates its own producers, per request or per batch | `Instantiated an idempotent producer.` again and again |

Spring creates the replacement at the next send. kafka-clients 3.9 logs each producer's life at INFO:

| Line | Means |
|---|---|
| `[Producer clientId=…] Instantiated an idempotent producer.` | a new producer; it asks for an id next |
| `[Producer clientId=…] ProducerId set to … with epoch 0` | it got its id |
| `[Producer clientId=…] Closing the Kafka producer with timeoutMillis = … ms.` | it was closed |

Each new producer also gets a new client id:

- Spring Kafka 3.3 numbers them: `<client.id>-1`, `-2`, … Without `client.id` it uses `<spring.application.name>-producer-1`, … The lab's Spring producer was `K3.2-1`.
- Without either, kafka-clients names them `producer-1`, `producer-2`, … per JVM.

So a higher number in `clientId` means a newer producer. [Diagnose step 5](#14-9-diagnose) finds the one behind your lines.

<a id="14-9-after-refusal"></a>
#### <span style="color:hsl(215,80%,55%)">After a refusal: the retry loop</span>

kafka-clients 3.9 does not give up. It fails the waiting records and asks again at once, usually the same broker. When a broker says yes, the same producer sends normally, with no restart.

```mermaid
sequenceDiagram
    participant App
    participant P as Producer (kafka-clients 3.9)
    box rgba(128,128,128,0.12) Kafka broker
        participant B as Request handler
        participant Z as Authorizer (ACLs)
    end
    App->>P: send()
    P->>B: InitProducerId
    B->>Z: IdempotentWrite on the cluster? Write on any topic?
    Z-->>B: DENIED
    B-->>P: CLUSTER_AUTHORIZATION_FAILED
    Note over P: logs Abortable authorization error
    P-->>App: send fails with ClusterAuthorizationException
    loop at once, no pause
        P->>B: InitProducerId
        B->>Z: same checks
        Z-->>B: DENIED
        B-->>P: CLUSTER_AUTHORIZATION_FAILED
    end
    Note over Z: the permission is granted
    P->>B: InitProducerId
    B->>Z: same checks
    Z-->>B: ALLOWED
    B-->>P: producer id
    App->>P: send()
    P-->>App: OK, no restart
```

While it loops:

- ***Sends fail*** with `ClusterAuthorizationException`. A `send()` can also throw `KafkaException: Cannot execute transactional method because we are in an error state`. In the lab, granting the permission mid-loop fixed the next send, with a plain producer and with Spring ([K3](#14-9-tests)).
- ***The app log fills*** with the two INFO lines above, once per refusal. Failed sends add `ERROR … Aborting producer batches due to fatal error`; despite the word, it is not fatal here.
- ***The broker gets one request per round trip.*** In the lab, 3 instances made 842,063 refusals in 9 s, and broker CPU went from 0.33 s to 23.1 s ([K4](#14-9-tests)).
- ***The broker log stays empty*** at INFO. Only TRACE shows these refusals ([M8](#14-9-tests)).

<a id="14-9-case-1"></a>
#### <span style="color:hsl(0,75%,55%)">Case 1 — fails immediately: the permission is missing</span>

Every broker refuses, every time. The first send after every start fails, and so does every send after it.

```mermaid
sequenceDiagram
    participant P as Producer
    box rgba(128,128,128,0.12) Any broker
        participant B as Request handler
        participant Z as Authorizer (ACLs)
    end
    P->>B: InitProducerId
    B->>Z: IdempotentWrite on the cluster, for this principal?
    Z-->>B: DENIED
    B->>Z: Write on any topic, for this principal?
    Z-->>B: DENIED
    B-->>P: CLUSTER_AUTHORIZATION_FAILED
    Note over P,Z: the same answer from every broker, every time
```

Common reasons:

- consumer credentials in the producer: only `Read`;
- the ACL names a different principal: other case (`User:Writer` for `writer`), or another form of the certificate subject ([above](#14-9-acl-cert));
- the ACL allows only another host;
- a DENY `Write` on topic `*`.

Tested on two brokers 4.2.2 ([K1](#14-9-tests)):

| The principal has | Result |
|---|---|
| `Read` + `Describe` (consumer credentials) | refused |
| `Write` for `User:Writer`; the app logs in as `writer` | refused: case matters |
| `Write` from host `10.9.9.9` only | refused |
| `Write`, plus DENY `Write` on topic `*` | refused |
| no ACL | refused; sends fail with `TopicAuthorizationException` |
| `Write` on the topic: exact, prefix, `*`, `User:*`, or from the app's host | OK |
| `IdempotentWrite` on the cluster only | id issued, but sends fail with `TopicAuthorizationException` |

***Fix:*** grant `Write` and `Describe` on every topic the app writes to, for the exact principal:

```bash
kafka-acls --bootstrap-server … --command-config admin.properties --add \
  --allow-principal User:events-producer --operation Write --operation Describe \
  --topic library-events --topic key-routing
```

The running app recovers by itself after the grant.

<a id="14-9-case-2"></a>
#### <span style="color:hsl(35,85%,45%)">Case 2 — fails intermittently: the answer differs</span>

It works most of the time. The permission exists only for some brokers, some instances or some periods. A producer finds out when it asks for its id, so failures start after a deploy, a restart, a scale-out or a new producer.

| | Differs by | Example | What you see |
|---|---|---|---|
| [2a](#14-9-case-2a) | broker | one broker has other authorizer settings or mapping rules | random: some new producers get stuck on the refusing broker |
| [2b](#14-9-case-2b) | instance | instances use different certificates, or the ACLs allow only some hosts | the same instances fail every time |
| [2c](#14-9-case-2c) | time | ACLs deleted and created again by automation | producers created in the gap fail, then recover |

***Fix:***

| | Fix |
|---|---|
| 2a | grant `IdempotentWrite` on the cluster: every broker accepts it. Then make the brokers' settings the same |
| 2b | one principal for every instance (the same certificate subject); ACL host `*` |
| 2c | add the new ACL before removing the old one; finish ACL changes before restarting the app |

Producers still looping pick up the fix by themselves.

<a id="14-9-case-2a"></a>
##### <span style="color:hsl(200,70%,45%)">2a — brokers disagree</span>

A new producer asks one broker. If it refuses, the producer asks again at once, usually the same broker. It ends in one of two ways:

- ***It reaches a broker that says yes.*** A short burst of lines, then `ProducerId set to`. Sends work.
- ***It stays on the refusing broker.*** The lines go on, and every send fails until the producer is replaced. The next restart may pick a good broker.

```mermaid
sequenceDiagram
    participant P1 as Producer, instance 1
    participant P2 as Producer, instance 2
    box rgba(128,128,128,0.12) Broker 1
        participant B1 as Request handler
        participant A1 as Authorizer (ACLs)
    end
    box rgba(128,128,128,0.12) Broker 2
        participant B2 as Request handler
        participant A2 as Authorizer (ACLs)
    end
    P1->>B1: InitProducerId
    B1->>A1: Write on any topic?
    A1-->>B1: ALLOWED
    B1-->>P1: producer id
    Note over P1: all sends OK
    P2->>B2: InitProducerId
    B2->>A2: Write on any topic?
    A2-->>B2: DENIED, this broker has other settings
    B2-->>P2: CLUSTER_AUTHORIZATION_FAILED
    loop the same broker again
        P2->>B2: InitProducerId
        B2->>A2: Write on any topic?
        A2-->>B2: DENIED
        B2-->>P2: CLUSTER_AUTHORIZATION_FAILED
    end
    Note over P2: all sends fail until restart
```

Tested with 2 brokers, where broker 2 refuses, and 12 new producers ([K5](#14-9-tests)):

| Producers | Result |
|---|---|
| 6 | asked broker 1 first: OK |
| 4 | refused by broker 2 1 to 4 times, then got an id from broker 1 within 6 ms. No send failed |
| 2 | stuck on broker 2: refused 51,686 and 53,095 times in 1.6 s, every send failed |

Brokers disagree when their settings differ: `authorizer.class.name`, `super.users` or `ssl.principal.mapping.rules`.

<a id="14-9-case-2b"></a>
##### <span style="color:hsl(150,60%,38%)">2b — instances differ</span>

Each instance connects with its own principal and IP address. If the ACLs match only some instances, those always work and the others always fail. Behind a load balancer it looks random.

```mermaid
sequenceDiagram
    participant I1 as Instance 1 (User:events-producer)
    participant I2 as Instance 2 (renewed certificate, User:events-producer-v2)
    box rgba(128,128,128,0.12) Kafka broker
        participant B as Request handler
        participant Z as Authorizer (ACLs)
    end
    I1->>B: InitProducerId
    B->>Z: Write on any topic, for User:events-producer?
    Z-->>B: ALLOWED, ACL for User:events-producer
    B-->>I1: producer id
    I2->>B: InitProducerId
    B->>Z: Write on any topic, for User:events-producer-v2?
    Z-->>B: DENIED, no ACL for this principal
    B-->>I2: CLUSTER_AUTHORIZATION_FAILED
    Note over I2: fails after every restart
```

Typical causes:

- a renewed or different certificate on some instances: new subject, new principal;
- a secret updated on some instances only;
- ACLs with a fixed host (`--allow-host`), while instances move or sit behind NAT.

Tested: [K1](#14-9-tests) for the host, [M1–M5](#14-9-tests) for certificate principals.

<a id="14-9-case-2c"></a>
##### <span style="color:hsl(320,65%,50%)">2c — the permission is gone for a while</span>

The ACL is removed and comes back: automation that deletes and re-creates ACLs, a policy rewrite, or a change still on its way to the brokers. Running producers already have their id, so their sends fail with `TopicAuthorizationException` instead. Only producers created in the gap get this error. A deploy that changes ACLs and restarts the app at the same time is the usual trigger.

```mermaid
sequenceDiagram
    participant Ops as ACL automation
    participant Old as Running producer
    participant New as New producer
    box rgba(128,128,128,0.12) Kafka broker
        participant B as Request handler
        participant Z as Authorizer (ACLs)
    end
    Ops->>Z: delete the Write ACL
    Old->>B: Produce
    B->>Z: Write on topic library-events?
    Z-->>B: DENIED
    B-->>Old: TOPIC_AUTHORIZATION_FAILED
    Note over Old: keeps its id
    New->>B: InitProducerId
    B->>Z: IdempotentWrite on the cluster? Write on any topic?
    Z-->>B: DENIED
    B-->>New: CLUSTER_AUTHORIZATION_FAILED, it retries
    Ops->>Z: create the Write ACL again
    New->>B: InitProducerId
    B->>Z: same checks
    Z-->>B: ALLOWED
    B-->>New: producer id
    Note over Old,New: both OK again
```

Tested: `Write` removed for 3.2 s ([K6](#14-9-tests)):

| Producer | During the gap | After |
|---|---|---|
| running before the gap | 6 sends failed with `TopicAuthorizationException` | OK |
| created 0.6 s into the gap | 6 sends failed with `ClusterAuthorizationException`; 81,872 refusals | OK as soon as the ACL was back |

<a id="14-9-diagnose"></a>
#### <span style="color:hsl(130,60%,38%)">Diagnose</span>

The log lines prove a refused producer id. Now find what they do not show:

1. ***Did the lines stop?*** In the same instance's log, look after 12:05:24.399 for `[Producer clientId=sample-producer-client] ProducerId set to`.
   - Found soon after: the producer got its id, most likely from another broker ([2a](#14-9-case-2a)). In the lab, such producers lost no sends (K5).
   - Not found, and the two lines go on: the producer is stuck. Every send fails until a broker says yes or the app restarts.
2. ***What do the sends fail with?*** `ClusterAuthorizationException`: ACLs match the principal for the topic, but it has no `Write` the broker accepts. `TopicAuthorizationException`: no ACL matches the principal at all, so check its exact text ([§14.11](#14-11-topic-authorization-failed)).
3. ***Which principal?*** For a certificate: `openssl pkcs12 -in kafka-producer.p12 -nokeys -clcerts | openssl x509 -noout -subject -nameopt RFC2253`, then apply the brokers' `ssl.principal.mapping.rules`. Compare with `kafka-acls … --list --principal <principal>`. Check the certificate of every instance.
4. ***Which instances, and for how long?***

   | Pattern in the app logs | Likely case |
   |---|---|
   | the same instance, after every start | 2b |
   | random instances; a failing one stays failed until restart | 2a |
   | several instances at once, all recover together | 2c |

5. ***Why did the producer ask at 12:05:24?*** A new producer was created just before ([why](#14-9-why-again)), or the running one reached its epoch limit ([§14.12](#14-12-producer-id-minus-one)). On `…/PROC/WEB/0` (instance 0, Cloud Foundry style), look at the lines just before the refusal. `Instantiated an idempotent producer.` means a new producer: check what was logged just before it. `ProducerId set to -1 with epoch -1` means the epoch limit. Compare with the instance's start time (`cf app <app>`), its restarts (`cf events <app>`), deploys and ACL changes.
6. ***Which broker?*** In the app, `logging.level.org.apache.kafka.clients.producer.internals.Sender=DEBUG` logs `… InitProducerIdRequestData(…) to node N` (what its `producerId=-1` means: [§14.12](#14-12-producer-id-minus-one)). On the brokers, the metric `kafka.network:type=RequestMetrics,name=ErrorsPerSec,request=InitProducerId,error=CLUSTER_AUTHORIZATION_FAILED` counts refusals. For detail, set `kafka.authorizer.logger` to TRACE on a broker for a short time: it logs each refused check with the principal and host ([M8](#14-9-tests)).

<a id="14-9-tests"></a>
#### <span style="color:hsl(10,70%,50%)">Tests and results</span>

`lab.sh` below reproduces every "tested" above. It starts real Apache Kafka 4.2.2 brokers on this machine, sets ACLs, and runs producers on kafka-clients 3.9.2 (Spring Kafka 3.3.16 for the Spring test) with this app's settings: `enable.idempotence=true`, `acks=all`, `retries=10`, `retry.backoff.ms=1000`, `linger.ms=20`, `zstd`.

- Needs JDK 27, Maven and free ports 49600–49830.
- Run `bash lab.sh`: about 3 minutes once Maven has the jars. One group only: `bash lab.sh kraft` or `bash lab.sh mtls`.
- `lab.FlagAuthorizer` is Kafka's authorizer, except that it says no to "`Write` on any topic?" while a flag file exists. It plays a broker that disagrees.

Every test with a refused producer id logged your two lines, one pair per refusal: K1.1–K1.5, K1.13, K3, K4, K5 (6 of the 12 producers), K6.2, M1–M3, M6 and M8. Tests where the id was granted logged neither line.

<details>
<summary><code>lab.sh</code></summary>

```bash
#!/usr/bin/env bash
# Reproduces the tests in events-producer README §14.9: an idempotent producer on kafka-clients 3.9.2 (Spring Kafka 3.3.16)
# with this app's producer settings, against real Apache Kafka 4.2.2 brokers with ACLs (KRaft; SASL/PLAIN, or mTLS
# with a client certificate).
# Needs JDK 27 (output below recorded on 25), Maven, free localhost ports 49600-49830.
# Run: bash lab.sh [kraft] [mtls]     (no argument: both groups)
# Work dir: $LAB, a new temp dir by default. Broker and client logs stay there; results go to stdout.
set -uo pipefail
LAB=${LAB:-$(mktemp -d "${TMPDIR:-/tmp}/cluster-auth-lab.XXXXXX")}
mkdir -p "$LAB" && cd "$LAB" || exit 1
JAVA=${JAVA:-java}
JAVAC=${JAVAC:-javac}
KEYTOOL=${KEYTOOL:-keytool}
CID=MkU3OEVBNTcwNTJENDM2Qk
JAAS='org.apache.kafka.common.security.plain.PlainLoginModule required user_admin="admin-secret" user_writer="writer-secret";'
declare -A PID=()
echo "work dir: $LAB"

# ---------------------------------------------------------------- jars, one directory per Kafka version
deps() { # deps DIR <dependency> elements: those jars and every runtime dependency into deps/DIR/lib
  [ -d "deps/$1/lib" ] && return
  mkdir -p "deps/$1"
  cat > "deps/$1/pom.xml" <<EOF
<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion>
  <groupId>lab</groupId><artifactId>deps-$1</artifactId><version>1</version><packaging>pom</packaging>
  <dependencies>
    $2
    <dependency><groupId>org.slf4j</groupId><artifactId>slf4j-api</artifactId><version>2.0.20</version></dependency>
    <dependency><groupId>ch.qos.logback</groupId><artifactId>logback-classic</artifactId><version>1.5.38</version></dependency>
  </dependencies>
</project>
EOF
  (cd "deps/$1" && mvn -q ${MVN_OPTS:-} dependency:copy-dependencies -DoutputDirectory=lib -DincludeScope=runtime) || exit 1
}
deps 4.2.2 '<dependency><groupId>org.apache.kafka</groupId><artifactId>kafka_2.13</artifactId><version>4.2.2</version></dependency>'
# the producers: kafka-clients 3.9.2 and Spring Kafka 3.3.16 (its pom asks for 3.8.1; the direct dependency wins)
deps client '<dependency><groupId>org.apache.kafka</groupId><artifactId>kafka-clients</artifactId><version>3.9.2</version></dependency>
    <dependency><groupId>org.springframework.kafka</groupId><artifactId>spring-kafka</artifactId><version>3.3.16</version></dependency>'

cat > logback-broker.xml <<'EOF'
<configuration>
  <appender name="F" class="ch.qos.logback.core.FileAppender">
    <file>${lab.log}</file>
    <encoder><pattern>[%d{HH:mm:ss.SSS}] %-5level %logger - %msg%n</pattern></encoder>
  </appender>
  <root level="WARN"><appender-ref ref="F"/></root>
  <logger name="kafka.authorizer.logger" level="INFO"/>
</configuration>
EOF
cat > logback-client.xml <<'EOF'
<configuration>
  <appender name="F" class="ch.qos.logback.core.FileAppender">
    <file>${lab.log}</file>
    <encoder><pattern>%d{HH:mm:ss.SSS} %-5level %logger{0} - %msg%n</pattern></encoder>
  </appender>
  <root level="WARN"><appender-ref ref="F"/></root>
  <logger name="org.apache.kafka.clients.producer.internals.TransactionManager" level="INFO"/>
  <logger name="org.apache.kafka.clients.producer.internals.Sender" level="DEBUG"/>
</configuration>
EOF
sed '/internals.Sender/d' logback-client.xml > logback-client-info.xml
for l in DEBUG TRACE; do
  sed "s/\"kafka.authorizer.logger\" level=\"INFO\"/\"kafka.authorizer.logger\" level=\"$l\"/" logback-broker.xml > "logback-broker-$l.xml"
done

# ---------------------------------------------------------------- Java: authorizer, ACL tool, producer probe
mkdir -p src/lab classes client-classes logs out
cat > src/lab/FlagAuthorizer.java <<'EOF'
package lab;

import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.resource.ResourceType;
import org.apache.kafka.metadata.authorizer.StandardAuthorizer;
import org.apache.kafka.server.authorizer.AuthorizableRequestContext;
import org.apache.kafka.server.authorizer.AuthorizationResult;

/** Kafka's StandardAuthorizer, except that while the file named by -Dlab.flag exists, "Write on any topic?" is
 *  DENIED: a broker that disagrees with its peers. ACL checks are unchanged. */
public class FlagAuthorizer extends StandardAuthorizer {
    private static final Path FLAG = Path.of(System.getProperty("lab.flag", "/nonexistent"));

    @Override
    public AuthorizationResult authorizeByResourceType(AuthorizableRequestContext ctx, AclOperation op, ResourceType type) {
        return Files.exists(FLAG) ? AuthorizationResult.DENIED : super.authorizeByResourceType(ctx, op, type);
    }
}
EOF
cat > src/lab/Acl.java <<'EOF'
package lab;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourceType;

/** Admin over a PLAINTEXT listener, where the client is User:ANONYMOUS, a super user.
 *  Acl BOOTSTRAP wait N | topics N | set ACL... | add ACL... | del ACL...
 *  ACL = "PERMISSION PRINCIPAL HOST OPERATION TYPE:NAME[:PATTERN]", e.g. "ALLOW User:writer * WRITE TOPIC:library-events" */
public class Acl {
    public static void main(String[] a) throws Exception {
        List<AclBinding> acls = a[1].equals("wait") || a[1].equals("topics") ? List.of()
                : Arrays.stream(a).skip(2).map(Acl::parse).toList();
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", a[0], "default.api.timeout.ms", 60000))) {
            switch (a[1]) {
                case "wait" -> {
                    long end = System.currentTimeMillis() + 120_000;
                    while (!up(admin, Integer.parseInt(a[2]))) {
                        if (System.currentTimeMillis() > end) throw new IllegalStateException("brokers not up");
                        Thread.sleep(500);
                    }
                }
                case "topics" -> { // library-events: partition 0 on broker 1, partition 1 on the last broker
                    int last = Integer.parseInt(a[2]);
                    admin.createTopics(List.of(new NewTopic("library-events", Map.of(0, List.of(1), 1, List.of(last))),
                            new NewTopic("key-routing", Map.of(0, List.of(1))))).all().get();
                }
                case "set" -> {
                    admin.deleteAcls(List.of(AclBindingFilter.ANY)).all().get();
                    if (!acls.isEmpty()) admin.createAcls(acls).all().get();
                }
                case "add" -> admin.createAcls(acls).all().get();
                case "del" -> admin.deleteAcls(acls.stream().map(AclBinding::toFilter).toList()).all().get();
                default -> throw new IllegalArgumentException(a[1]);
            }
        }
        System.out.println("ACL|" + a[1] + "|" + System.currentTimeMillis());
    }

    static boolean up(Admin admin, int brokers) {
        try {
            return admin.describeCluster().nodes().get().size() >= brokers;
        } catch (Exception e) {
            return false;
        }
    }

    static AclBinding parse(String spec) { // the principal is everything between PERMISSION and HOST: a DN may hold spaces
        String[] f = spec.trim().split("\\s+");
        int n = f.length;
        String[] r = f[n - 1].split(":");
        return new AclBinding(new ResourcePattern(ResourceType.valueOf(r[0]), r[1],
                r.length > 2 ? PatternType.valueOf(r[2]) : PatternType.LITERAL),
                new AccessControlEntry(String.join(" ", Arrays.copyOfRange(f, 1, n - 3)), f[n - 3],
                        AclOperation.valueOf(f[n - 2]), AclPermissionType.valueOf(f[0])));
    }
}
EOF
cat > src/lab/Probe.java <<'EOF'
package lab;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;

/** One idempotent producer, sending one record every intervalMs to the topic:partition list in sends=.
 *  spring=true sends through a KafkaTemplate, as events-producer does; resetAt=N calls factory.reset() before send N.
 *  Prints RESULT|name|send no.|topic:partition|OK, FAILED (the future) or THREW (send() itself)|sent at|done at|detail */
public class Probe {
    public static void main(String[] args) throws Exception {
        Map<String, String> a = new HashMap<>(Map.of("intervalMs", "1000", "deliveryTimeoutMs", "6000",
                "holdMs", "300", "spring", "false", "resetAt", "0"));
        for (String s : args) a.put(s.substring(0, s.indexOf('=')), s.substring(s.indexOf('=') + 1));
        String name = a.get("name");
        Map<String, Object> cfg = new HashMap<>();
        cfg.put("bootstrap.servers", a.get("bootstrap"));
        cfg.put("client.id", name);
        if (a.containsKey("keystore")) { // mTLS: the certificate in the keystore is the client's identity
            cfg.put("security.protocol", "SSL");
            cfg.put("ssl.keystore.type", "PKCS12");
            cfg.put("ssl.keystore.location", a.get("keystore"));
            cfg.put("ssl.keystore.password", "lab-secret");
            cfg.put("ssl.truststore.type", "PKCS12");
            cfg.put("ssl.truststore.location", a.get("truststore"));
            cfg.put("ssl.truststore.password", "lab-secret");
        } else { // SASL/PLAIN as user writer
            cfg.put("security.protocol", "SASL_PLAINTEXT");
            cfg.put("sasl.mechanism", "PLAIN");
            cfg.put("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required "
                    + "username=\"writer\" password=\"writer-secret\";");
        }
        // events-producer's application.yml
        cfg.put("enable.idempotence", "true");
        cfg.put("acks", "all");
        cfg.put("retries", "10");
        cfg.put("retry.backoff.ms", "1000");
        cfg.put("linger.ms", "20");
        cfg.put("compression.type", "zstd");
        // shorter than the defaults, to keep the lab fast
        cfg.put("max.block.ms", "5000");
        cfg.put("request.timeout.ms", "3000");
        cfg.put("delivery.timeout.ms", a.get("deliveryTimeoutMs"));
        cfg.put("key.serializer", StringSerializer.class);
        cfg.put("value.serializer", StringSerializer.class);

        boolean spring = Boolean.parseBoolean(a.get("spring"));
        int resetAt = Integer.parseInt(a.get("resetAt"));
        DefaultKafkaProducerFactory<String, String> factory = spring ? new DefaultKafkaProducerFactory<>(cfg) : null;
        KafkaTemplate<String, String> template = spring ? new KafkaTemplate<>(factory) : null;
        KafkaProducer<String, String> producer = spring ? null : new KafkaProducer<>(cfg);
        String[] sends = a.get("sends").split(",");
        long interval = Long.parseLong(a.get("intervalMs"));
        long t0 = System.currentTimeMillis();
        for (int i = 0; i < sends.length; i++) {
            long wait = t0 + i * interval - System.currentTimeMillis();
            if (wait > 0) Thread.sleep(wait);
            int n = i + 1;
            if (spring && n == resetAt) {
                factory.reset();
                System.out.println("RESET|" + name + "|" + n + "|" + System.currentTimeMillis());
            }
            String target = sends[i];
            String topic = target.substring(0, target.lastIndexOf(':'));
            int partition = Integer.parseInt(target.substring(target.lastIndexOf(':') + 1));
            long sentAt = System.currentTimeMillis();
            try {
                if (spring) {
                    template.send(topic, partition, "k" + n, "v" + n).whenComplete((r, ex) -> out(name, n, target,
                            ex == null ? "OK" : "FAILED", sentAt, ex == null ? "offset " + r.getRecordMetadata().offset() : chain(ex)));
                } else {
                    producer.send(new ProducerRecord<>(topic, partition, "k" + n, "v" + n), (md, ex) -> out(name, n, target,
                            ex == null ? "OK" : "FAILED", sentAt, ex == null ? "offset " + md.offset() : chain(ex)));
                }
            } catch (Exception ex) {
                out(name, n, target, "THREW", sentAt, chain(ex));
            }
        }
        try {
            if (spring) template.flush(); else producer.flush();
        } catch (Exception ignored) {
            // a producer in an error state can refuse to flush; the results are already printed
        }
        Thread.sleep(Long.parseLong(a.get("holdMs")));
        if (spring) factory.destroy(); else producer.close(Duration.ofSeconds(2));
    }

    static synchronized void out(String name, int n, String target, String status, long sentAt, String detail) {
        System.out.println("RESULT|" + name + "|" + n + "|" + target + "|" + status + "|" + sentAt + "|"
                + System.currentTimeMillis() + "|" + detail);
    }

    static String chain(Throwable t) {
        StringBuilder sb = new StringBuilder();
        for (Throwable c = t; c != null; c = c.getCause() == c ? null : c.getCause()) {
            sb.append(sb.isEmpty() ? "" : " <- ").append(c.getClass().getSimpleName()).append(": ").append(c.getMessage());
        }
        return sb.toString();
    }
}
EOF
"$JAVA" -version > /dev/null 2>&1 || { echo "no java"; exit 1; }
"$JAVAC" -nowarn -cp "deps/4.2.2/lib/*" -d classes src/lab/FlagAuthorizer.java || exit 1 # loaded by the brokers
"$JAVAC" -nowarn -cp "deps/client/lib/*" -d client-classes src/lab/Acl.java src/lab/Probe.java || exit 1

# ---------------------------------------------------------------- helpers
common_props() {
  printf '%s\n' "sasl.enabled.mechanisms=PLAIN" "listener.name.external.plain.sasl.jaas.config=$JAAS" \
    "super.users=User:ANONYMOUS;User:admin" "inter.broker.listener.name=INTERNAL" \
    "offsets.topic.replication.factor=1" "transaction.state.log.replication.factor=1" "transaction.state.log.min.isr=1" \
    "group.initial.rebalance.delay.ms=0" "auto.create.topics.enable=false"
}
start_broker() { # start_broker NAME VERSION DIR [JVM options...]
  local name=$1 v=$2 dir=$3; shift 3
  nohup "$JAVA" -Xmx512m "$@" -cp "deps/$v/lib/*:classes" -Dlogback.configurationFile="$LAB/${BROKER_LOGCFG:-logback-broker.xml}" \
    -Dlab.log="$LAB/$dir/broker.log" kafka.Kafka "$dir/server.properties" > "$dir/stdout.log" 2>&1 &
  PID[$name]=$!
}
stop_broker() { # stop_broker NAME: SIGTERM, then wait up to 60 s
  local p=${PID[$1]:-}
  [ -n "$p" ] || return 0
  kill "$p" 2>/dev/null
  for _ in $(seq 1 300); do kill -0 "$p" 2>/dev/null || break; sleep 0.2; done
  kill -9 "$p" 2>/dev/null
  unset "PID[$1]"
}
stop_all() {
  for k in "${!PID[@]}"; do stop_broker "$k"; done
}
trap stop_all EXIT
wait_port() { for _ in $(seq 1 480); do (echo > "/dev/tcp/127.0.0.1/$1") 2>/dev/null && return 0; sleep 0.25; done; echo "port $1 never opened"; exit 1; }
acl() { # acl COMMAND [ACL...] against $ADMIN
  "$JAVA" -cp "deps/client/lib/*:client-classes" -Dlogback.configurationFile="$LAB/logback-client.xml" -Dlab.log="$LAB/logs/admin.log" \
    lab.Acl "$ADMIN" "$@" | grep '^ACL|' || { echo "acl $* failed"; exit 1; }
}
acl_set() { acl set "$@" > /dev/null; sleep 1; } # sleep: let every broker apply the change
probe() { # probe NAME key=value...: one producer JVM; results in out/NAME.out, client log in logs/NAME.log
  local n=$1; shift
  "$JAVA" -cp "deps/client/lib/*:client-classes" -Dlogback.configurationFile="$LAB/${LOGCFG:-logback-client.xml}" \
    -Dlab.log="$LAB/logs/$n.log" lab.Probe name="$n" "$@" > "out/$n.out" 2>&1
}
rep() { local r=""; for ((i = 0; i < $1; i++)); do r+="${r:+,}$2"; done; echo "$r"; } # rep 3 x:0 -> x:0,x:0,x:0
count() { grep -c -- "$1" "$2" 2>/dev/null || true; }
denied() { grep -i 'denied operation' || true; } # the authorizer's denial lines (kafka.authorizer.logger), from stdin
report() { # report ID "what was tested" PROBE-NAME
  local id=$1 what=$2 n=$3 log=logs/$3.log res=out/$3.out
  local sends err init nodes refused ids span
  sends=$(awk -F'|' '/^RESULT/ {c[$5]++} END {for (k in c) printf "%s%d %s", (s++ ? ", " : ""), c[k], k}' "$res")
  err=$(awk -F'|' '/^RESULT/ && $5 != "OK" {print $8; exit}' "$res")
  init=$(count 'Sending transactional request InitProducerIdRequestData' "$log")
  nodes=$(grep -o 'InitProducerIdRequestData(.*) to node [^ ]* (id: -\{0,1\}[0-9]*' "$log" | sed 's/.*(id: //' \
    | sort -n | uniq -c | awk '{printf "%s%s×%s", (s++ ? " " : ""), $2, $1}')
  refused=$(count 'Abortable authorization error' "$log")
  ids=$(grep -o 'ProducerId set to -\{0,1\}[0-9]* with epoch -\{0,1\}[0-9]*' "$log" | awk '{printf "%s%s/%s", (s++ ? " " : ""), $4, $7}')
  span=$(grep 'Sending transactional request InitProducerIdRequestData' "$log" | awk 'function ms(t, p) {
    split(t, p, /[:.]/); return ((p[1] * 60 + p[2]) * 60 + p[3]) * 1000 + p[4] } NR == 1 {f = ms($1)} {l = ms($1)}
    END {if (NR > 1) printf " in %.2f s", (l - f) / 1000}')
  printf '%-7s %s\n        sends: %s%s\n        InitProducerId: %s sent (node×times: %s)%s, %s refused; producer id/epoch: %s\n' \
    "$id" "$what" "${sends:-none}" "${err:+; first error: $err}" "$init" "${nodes:--}" "$span" "$refused" "${ids:--}"
}
timeline() { # timeline PROBE-NAME ZERO-MS: every send, with its time relative to ZERO-MS
  grep -E '^(RESULT|RESET)' "out/$1.out" | sort -s -t'|' -k3,3n | awk -F'|' -v z="$2" '
    /^RESULT/ {printf "        send %2d %-16s %-6s at %+5.1f s  %s\n", $3, $4, $5, ($6 - z) / 1000, substr($8, 1, 110)}
    /^RESET/ {printf "        factory.reset() before send %d, at %+5.1f s\n", $3, ($4 - z) / 1000}'
}
cpu() { local t=0 s; for k in "$@"; do read -r -a s < "/proc/${PID[$k]}/stat"; t=$((t + s[13] + s[14])); done; echo "$t"; }

READ=('ALLOW User:writer * READ TOPIC:library-events' 'ALLOW User:writer * DESCRIBE TOPIC:library-events')
WRITE=('ALLOW User:writer * WRITE TOPIC:library-events' 'ALLOW User:writer * DESCRIBE TOPIC:library-events')
IDEMPOTENT='ALLOW User:writer * IDEMPOTENT_WRITE CLUSTER:kafka-cluster'
THREE=$(rep 3 library-events:0)

# ---------------------------------------------------------------- group 1: Apache Kafka 4.2.2, KRaft, 2 brokers
kraft() {
  echo; echo "=== Apache Kafka 4.2.2, KRaft, StandardAuthorizer (as lab.FlagAuthorizer), 2 brokers"
  for n in 1 2; do
    mkdir -p "kraft/node$n"
    {
      if [ "$n" = 1 ]; then
        echo "process.roles=broker,controller"
        echo "listeners=INTERNAL://localhost:49801,EXTERNAL://localhost:49811,CONTROLLER://localhost:49821"
      else
        echo "process.roles=broker"
        echo "listeners=INTERNAL://localhost:49802,EXTERNAL://localhost:49812"
      fi
      echo "node.id=$n"
      echo "controller.quorum.voters=1@localhost:49821"
      echo "controller.listener.names=CONTROLLER"
      echo "advertised.listeners=INTERNAL://localhost:4980$n,EXTERNAL://localhost:4981$n"
      echo "listener.security.protocol.map=INTERNAL:PLAINTEXT,EXTERNAL:SASL_PLAINTEXT,CONTROLLER:PLAINTEXT"
      echo "authorizer.class.name=lab.FlagAuthorizer"
      echo "log.dirs=$LAB/kraft/node$n/data"
      common_props
    } > "kraft/node$n/server.properties"
    "$JAVA" -cp "deps/4.2.2/lib/*" -Dlogback.configurationFile="$LAB/logback-broker.xml" -Dlab.log="$LAB/kraft/node$n/format.log" \
      kafka.tools.StorageTool format -t "$CID" -c "kraft/node$n/server.properties" > /dev/null || exit 1
    start_broker "kraft$n" 4.2.2 "kraft/node$n" -Dlab.flag="$LAB/kraft/flag$n"
  done
  ADMIN=localhost:49801
  acl wait 2 > /dev/null
  acl topics 2 > /dev/null
  local KB=localhost:49811,localhost:49812

  echo; echo "--- K1: which ACLs pass the producer-id check (a new producer, 3 sends to library-events)"
  k1() { local id=$1 what=$2; shift 2; acl_set "$@"; probe "$id" bootstrap=$KB sends="$THREE" intervalMs=700; report "$id" "$what" "$id"; }
  k1 K1.1 "Read + Describe (a consumer's credentials)" "${READ[@]}"
  k1 K1.2 "Write granted to User:Writer; the app logs in as writer" 'ALLOW User:Writer * WRITE TOPIC:library-events' "${WRITE[1]}"
  k1 K1.3 "Write from host 10.9.9.9 only" 'ALLOW User:writer 10.9.9.9 WRITE TOPIC:library-events' "${WRITE[1]}"
  k1 K1.4 "Write + Describe, and DENY Write on topic *" "${WRITE[@]}" 'DENY User:writer * WRITE TOPIC:*'
  k1 K1.5 "no ACL at all"
  k1 K1.6 "Write + Describe on library-events (literal)" "${WRITE[@]}"
  k1 K1.7 "Write + Describe on prefix library-" 'ALLOW User:writer * WRITE TOPIC:library-:PREFIXED' 'ALLOW User:writer * DESCRIBE TOPIC:library-:PREFIXED'
  k1 K1.8 "Write + Describe on topic *" 'ALLOW User:writer * WRITE TOPIC:*' 'ALLOW User:writer * DESCRIBE TOPIC:*'
  k1 K1.9 "Write + Describe for User:*" 'ALLOW User:* * WRITE TOPIC:library-events' 'ALLOW User:* * DESCRIBE TOPIC:library-events'
  k1 K1.10 "Write from host 127.0.0.1, the client's own address" 'ALLOW User:writer 127.0.0.1 WRITE TOPIC:library-events' "${WRITE[1]}"
  k1 K1.11 "Write on key-routing only (+ Describe on library-events)" 'ALLOW User:writer * WRITE TOPIC:key-routing' "${WRITE[1]}"
  k1 K1.12 "IdempotentWrite on the cluster only (+ Describe)" "$IDEMPOTENT" "${WRITE[1]}"
  touch kraft/flag1 kraft/flag2
  k1 K1.13 "Write + Describe; both brokers' authorizer says no to 'Write on any topic?'" "${WRITE[@]}"
  k1 K1.14 "as K1.13, plus IdempotentWrite on the cluster" "${WRITE[@]}" "$IDEMPOTENT"
  rm -f kraft/flag1 kraft/flag2
  echo "        authorizer log, both brokers: $(cat kraft/node*/broker.log | denied | wc -l) denials logged; for InitProducerId: $(cat kraft/node*/broker.log | denied | grep -c InitProducerId)"
  cat kraft/node*/broker.log | denied | grep 'request = Produce' | head -1 | sed 's/^\[[^]]*\] /        e.g. /' | cut -c1-230

  echo; echo "--- K2: a running producer does not ask again (send every 0.5 s, broker 2 frozen 6 s from +4 s)"
  acl_set "${WRITE[@]}"
  probe K2 bootstrap=$KB sends="$(rep 14 library-events:1,library-events:0)" intervalMs=500 deliveryTimeoutMs=5000 &
  local pp=$!
  sleep 4; kill -STOP "${PID[kraft2]}"; local z; z=$(date +%s%3N); sleep 6; kill -CONT "${PID[kraft2]}"; wait $pp
  report K2 "sends to partition 1 (led by broker 2) and 0, broker 2 frozen for 6 s" K2

  echo; echo "--- K3: after a refusal (Read + Describe only; Write granted at +3 s)"
  for mode in false true; do
    local id=K3.1; [ "$mode" = true ] && id=K3.2
    acl_set "${READ[@]}"
    probe "$id" bootstrap=$KB sends="$(rep 8 library-events:0)" intervalMs=1000 spring=$mode &
    pp=$!
    sleep 3; z=$(acl add "${WRITE[0]}" | cut -d'|' -f3); wait $pp
    report "$id" "Write granted at +3 s (spring=$mode)" "$id"; timeline "$id" "$z"
  done

  echo; echo "--- K4: the cost of the loop (3 instances, Read + Describe only, 10 s)"
  acl_set "${READ[@]}"
  local tck; tck=$(getconf CLK_TCK)
  local d0 c0 c1 c2 c3; d0=$(cat kraft/node*/broker.log | denied | wc -l)
  c0=$(cpu kraft1 kraft2); sleep 10; c1=$(cpu kraft1 kraft2)
  local ps=() t0 t1; t0=$(date +%s%3N)
  for i in 1 2 3; do LOGCFG=logback-client-info.xml probe "K4.$i" bootstrap=$KB sends="$(rep 10 library-events:0)" intervalMs=1000 & ps+=($!); done
  wait "${ps[@]}"; t1=$(date +%s%3N); c2=$(cpu kraft1 kraft2)
  local total=0 bytes
  for i in 1 2 3; do
    total=$((total + $(count 'Abortable authorization error' "logs/K4.$i.log")))
    bytes=$(grep ' INFO ' "logs/K4.$i.log" | wc -c)
    echo "        instance $i: $(count 'Abortable authorization error' "logs/K4.$i.log") refusals, $((bytes / 1024 / 1024)) MB of INFO lines, $(count ' ERROR ' "logs/K4.$i.log") ERROR lines"
  done
  echo "        total: $total refusals in $(( (t1 - t0) / 1000 )) s, $(( total * 1000 / (t1 - t0) )) a second"
  echo "        broker CPU (both brokers): $(( (c2 - c1) * 1000 / tck )) ms in $(( (t1 - t0) / 1000 )) s; idle: $(( (c1 - c0) * 1000 / tck )) ms in 10 s"
  echo "        authorizer log lines added: $(( $(cat kraft/node*/broker.log | denied | wc -l) - d0 ))"
  grep -m2 ' INFO ' logs/K4.1.log | sed 's/^/        /' | cut -c1-220
  grep -m1 ' ERROR ' logs/K4.1.log | sed 's/^/        /' | cut -c1-220

  echo; echo "--- K5 (case 2a): broker 2 says no to 'Write on any topic?', broker 1 says yes; 12 new producers"
  acl_set "${WRITE[@]}"
  touch kraft/flag2
  for i in $(seq -w 1 12); do probe "K5.$i" bootstrap=$KB sends="$THREE" intervalMs=700; report "K5.$i" "new producer $i" "K5.$i"; done
  rm -f kraft/flag2

  echo; echo "--- K6 (case 2c): Write deleted for about 3 s; a running producer, and one started in the gap"
  acl_set "${WRITE[@]}"
  probe K6.1 bootstrap=$KB sends="$(rep 16 library-events:0)" intervalMs=500 deliveryTimeoutMs=4000 &
  local pa=$! pb r g
  sleep 2; r=$(acl del "${WRITE[0]}" | cut -d'|' -f3); sleep 0.3
  probe K6.2 bootstrap=$KB sends="$(rep 8 library-events:0)" intervalMs=500 deliveryTimeoutMs=4000 &
  pb=$!
  sleep 2.5; g=$(acl add "${WRITE[0]}" | cut -d'|' -f3); wait $pa $pb
  echo "        Write deleted at 0.0 s, created again at +$(awk -v a="$r" -v b="$g" 'BEGIN {printf "%.1f", (b - a) / 1000}') s"
  report K6.1 "running producer (created before the gap)" K6.1; timeline K6.1 "$r"
  report K6.2 "new producer (created in the gap)" K6.2; timeline K6.2 "$r"

  stop_broker kraft2; stop_broker kraft1
}

# ---------------------------------------------------------------- group 2: mTLS, the principal from a client certificate
mtls() {
  echo; echo "=== Apache Kafka 4.2.2, 1 broker, mTLS (ssl.client.auth=required): the principal comes from the client certificate"
  local P=lab-secret c=mtls/certs
  mkdir -p "$c" mtls/node
  ( cd "$c" || exit 1
    kt() { "$KEYTOOL" "$@" > /dev/null 2>&1 || { echo "keytool $1 failed"; exit 1; }; }
    kt -genkeypair -alias ca -dname "CN=lab CA" -ext bc:c -keyalg RSA -validity 30 -keystore ca.p12 -storetype PKCS12 -storepass $P
    kt -exportcert -alias ca -keystore ca.p12 -storepass $P -rfc -file ca.crt
    for who in broker kafka-producer; do
      dn="CN=localhost"; ext=(-ext SAN=dns:localhost)
      [ $who = kafka-producer ] && dn="CN=events-producer, OU=payments, O=Acme, L=London, C=GB" && ext=()
      kt -genkeypair -alias $who -dname "$dn" -keyalg RSA -validity 30 -keystore $who.p12 -storetype PKCS12 -storepass $P
      kt -certreq -alias $who -keystore $who.p12 -storepass $P -file $who.csr
      kt -gencert -alias ca -keystore ca.p12 -storepass $P -infile $who.csr -outfile $who.crt "${ext[@]}" -validity 30
      kt -importcert -noprompt -alias ca -file ca.crt -keystore $who.p12 -storepass $P
      kt -importcert -alias $who -file $who.crt -keystore $who.p12 -storepass $P
    done
    kt -importcert -noprompt -alias ca -file ca.crt -keystore truststore.p12 -storetype PKCS12 -storepass $P
  ) || exit 1
  echo "        kafka-producer.p12 per keytool -list -v:   $("$KEYTOOL" -list -v -keystore $c/kafka-producer.p12 -storepass $P -alias kafka-producer | grep -m1 '^Owner:')"
  if command -v openssl > /dev/null; then
    echo "        per openssl x509 -subject:               $(openssl pkcs12 -in $c/kafka-producer.p12 -passin pass:$P -nokeys -clcerts 2>/dev/null | openssl x509 -noout -subject)"
    echo "        per openssl x509 -subject -nameopt RFC2253: $(openssl pkcs12 -in $c/kafka-producer.p12 -passin pass:$P -nokeys -clcerts 2>/dev/null | openssl x509 -noout -subject -nameopt RFC2253)"
  fi
  {
    echo "process.roles=broker,controller"
    echo "node.id=1"
    echo "controller.quorum.voters=1@localhost:49721"
    echo "controller.listener.names=CONTROLLER"
    echo "listeners=INTERNAL://localhost:49701,RAW://localhost:49711,MAPPED://localhost:49712,CONTROLLER://localhost:49721"
    echo "advertised.listeners=INTERNAL://localhost:49701,RAW://localhost:49711,MAPPED://localhost:49712"
    echo "listener.security.protocol.map=INTERNAL:PLAINTEXT,RAW:SSL,MAPPED:SSL,CONTROLLER:PLAINTEXT"
    echo "ssl.client.auth=required"
    echo "ssl.keystore.type=PKCS12"
    echo "ssl.keystore.location=$LAB/$c/broker.p12"
    echo "ssl.keystore.password=$P"
    echo "ssl.truststore.type=PKCS12"
    echo "ssl.truststore.location=$LAB/$c/truststore.p12"
    echo "ssl.truststore.password=$P"
    echo 'listener.name.mapped.ssl.principal.mapping.rules=RULE:^CN=([^,]+),.*$/$1/,DEFAULT'
    echo "authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer"
    echo "log.dirs=$LAB/mtls/node/data"
    common_props
  } > mtls/node/server.properties
  "$JAVA" -cp "deps/4.2.2/lib/*" -Dlogback.configurationFile="$LAB/logback-broker.xml" -Dlab.log="$LAB/mtls/node/format.log" \
    kafka.tools.StorageTool format -t "$CID" -c mtls/node/server.properties > /dev/null || exit 1
  BROKER_LOGCFG=logback-broker-DEBUG.xml start_broker mtls 4.2.2 mtls/node
  ADMIN=localhost:49701
  acl wait 1 > /dev/null
  acl topics 1 > /dev/null
  local DN='CN=events-producer,OU=payments,O=Acme,L=London,C=GB' KT OSSL=""
  KT=$("$KEYTOOL" -list -v -keystore $c/kafka-producer.p12 -storepass $P -alias kafka-producer | grep -m1 '^Owner:' | sed 's/^Owner: //')
  command -v openssl > /dev/null && OSSL=$(openssl pkcs12 -in $c/kafka-producer.p12 -passin pass:$P -nokeys -clcerts 2>/dev/null \
    | openssl x509 -noout -subject | sed 's/^subject= *//')
  authz() { # authz FROM-LINE: the producer's authorization decisions logged since FROM-LINE, counted
    tail -n +"$1" mtls/node/broker.log | grep 'kafka.authorizer.logger' | grep -v 'User:ANONYMOUS' \
      | sed 's/^\[[^]]*\] [A-Z]* *kafka.authorizer.logger - //' | sort | uniq -c | sed 's/^ */        /'
  }
  m() { # m ID PORT "what" ACL...: a new producer with kafka-producer.p12, on listener PORT
    local id=$1 port=$2 what=$3 from; shift 3; acl_set "$@"
    from=$(( $(wc -l < mtls/node/broker.log) + 1 ))
    probe "$id" bootstrap=localhost:$port keystore="$LAB/$c/kafka-producer.p12" truststore="$LAB/$c/truststore.p12" sends="$THREE" intervalMs=700
    report "$id" "$what" "$id"
    echo "        authorizer log, this producer's requests (count, decision):"
    authz "$from"
  }
  w() { echo "ALLOW User:$1 * WRITE TOPIC:library-events"; } # w PRINCIPAL-NAME
  d() { echo "ALLOW User:$1 * DESCRIBE TOPIC:library-events"; }
  echo; echo "--- M: listener RAW has no ssl.principal.mapping.rules; listener MAPPED has RULE:^CN=([^,]+),.*\$/\$1/,DEFAULT"
  m M1 49711 "RAW; Write + Describe for User:events-producer (the CN alone)" "$(w events-producer)" "$(d events-producer)"
  m M2 49711 "RAW; Write + Describe for User:$KT (keytool's Owner line)" "$(w "$KT")" "$(d "$KT")"
  [ -n "$OSSL" ] && m M3 49711 "RAW; Write + Describe for User:$OSSL (openssl's -subject line)" "$(w "$OSSL")" "$(d "$OSSL")"
  m M4 49711 "RAW; Write + Describe for User:$DN (the RFC 2253 string)" "$(w "$DN")" "$(d "$DN")"
  m M5 49712 "MAPPED; Write + Describe for User:events-producer" "$(w events-producer)" "$(d events-producer)"
  m M6 49712 "MAPPED; Read + Describe for User:events-producer (no Write)" \
    'ALLOW User:events-producer * READ TOPIC:library-events' "$(d events-producer)"
  m M7 49712 "MAPPED; Write + Describe + IdempotentWrite on the cluster for User:events-producer" \
    "$(w events-producer)" "$(d events-producer)" 'ALLOW User:events-producer * IDEMPOTENT_WRITE CLUSTER:kafka-cluster'
  stop_broker mtls # the same broker again, kafka.authorizer.logger at TRACE
  BROKER_LOGCFG=logback-broker-TRACE.xml start_broker mtls 4.2.2 mtls/node
  acl wait 1 > /dev/null
  m M8 49712 "MAPPED; Read + Describe for User:events-producer, as M6; the broker logs kafka.authorizer.logger at TRACE" \
    'ALLOW User:events-producer * READ TOPIC:library-events' "$(d events-producer)"
  stop_broker mtls
}

groups=("$@"); [ ${#groups[@]} -eq 0 ] && groups=(kraft mtls)
for g in "${groups[@]}"; do "$g"; done
echo; echo "done; logs in $LAB"
```

</details>

Results of one run.

Apache Kafka 4.2.2, 2 brokers, SASL user `writer`, ACLs on `library-events`:

| Test | Setup | Result |
|---|---|---|
| K1.1 | `Read` + `Describe` | refused 36,196 times in 1.6 s; sends fail with `ClusterAuthorizationException` |
| K1.2 | `Write` for `User:Writer` | refused; `ClusterAuthorizationException` |
| K1.3 | `Write` from host `10.9.9.9` only | refused; `ClusterAuthorizationException` |
| K1.4 | `Write`, plus DENY `Write` on topic `*` | refused; `ClusterAuthorizationException` |
| K1.5 | no ACL | refused 69,270 times in 2.3 s; sends fail with `TopicAuthorizationException` |
| K1.6–K1.10 | `Write`: exact name, prefix `library-`, `*`, `User:*`, from `127.0.0.1` | OK |
| K1.11 | `Write` on `key-routing` only | id issued; sends to `library-events` fail with `TopicAuthorizationException` |
| K1.12 | `IdempotentWrite` on the cluster only | id issued; sends fail with `TopicAuthorizationException` |
| K1.13 | `Write`; both brokers say no to "`Write` on any topic?" (`lab.FlagAuthorizer`) | refused; `ClusterAuthorizationException` |
| K1.14 | as K1.13, plus `IdempotentWrite` on the cluster | OK |
| K1 log | broker logs at INFO, all K1 tests | 9 refusals logged: 3 `Describe` for `Metadata` (K1.5), 6 `Write` for `Produce` (K1.11, K1.12); none for `InitProducerId` |
| K2 | `Write`; broker 2 frozen for 6 s | 1 send timed out; the producer kept its id; one `InitProducerId` in total |
| K3.1 | `Read`; `Write` granted after 3 s; plain producer | 4 sends failed, then every send OK, same producer |
| K3.2 | as K3.1, Spring `KafkaTemplate` | the same |
| K4 | `Read`; 3 instances for 10 s | 842,063 refusals (87,852 a second); broker CPU 23.1 s, against 0.33 s idle; 96–103 MB of app log per instance |
| K5 | broker 2 says no to "`Write` on any topic?"; 12 new producers | 6 OK at once; 4 refused 1 to 4 times, then OK; 2 stuck on broker 2 |
| K6.1 | `Write` removed for 3.2 s; a running producer | 6 sends failed with `TopicAuthorizationException`; no new `InitProducerId`; the epoch went from 0 to 6 |
| K6.2 | the same gap; a producer created in it | 6 sends failed with `ClusterAuthorizationException`; 81,872 refusals; then OK |

mTLS, broker 4.2.2, certificate subject `CN=events-producer, OU=payments, O=Acme, L=London, C=GB`, `Write` + `Describe` unless noted:

| Test | Setup | Result |
|---|---|---|
| M1 | no mapping rule; ACL for `User:events-producer` | refused; the log shows the principal `User:CN=events-producer,OU=payments,O=Acme,L=London,C=GB` |
| M2 | no mapping rule; keytool's form | refused |
| M3 | no mapping rule; openssl's form | refused |
| M4 | no mapping rule; `User:CN=events-producer,OU=payments,O=Acme,L=London,C=GB` | OK |
| M5 | keep-the-CN rule; `User:events-producer` | OK |
| M6 | keep-the-CN rule; `Read` only | refused 35,062 times; broker log at DEBUG: nothing about it |
| M7 | keep-the-CN rule; plus `IdempotentWrite` | OK; the log shows `Allowed operation = IDEMPOTENT_WRITE … for request = InitProducerId` |
| M8 | as M6, broker log at TRACE | 18,402 refusals, each logged twice: `IDEMPOTENT_WRITE` on the cluster, and `WRITE` on topic `hardcode`, the name the any-topic check uses internally |

<a id="14-10-does-the-pid-change-on-restart"></a>
### <span style="color:hsl(200,80%,50%)">14.10 🔥 Does the producer id (PID) change when the app restarts, or when a producer dies and a new one is created?</span>

***Yes for an idempotent producer like this app's: every new `KafkaProducer` instance gets a new PID. Only a `transactional.id` gives a new instance the old PID back.***

A PID belongs to a ***producer instance***, not to the application, the host or the `client.id`. Before its first send the instance asks a broker for one (`InitProducerId`); the broker hands out the next number from a block of 1000 the KRaft controller reserved for it. Nothing ties that number to the app, so a new instance can't ask for its old PID back.

| What happens | PID | Epoch | Sequences |
|---|---|---|---|
| events-producer restarts (redeploy, crash, `kill -9`, pod rescheduled) | ***new*** | 0 | start at 0 on every partition |
| A second instance runs next to the first (scale-out) | its own PID | 0 | its own; the two never collide |
| Producer closed and recreated inside the running app (`DefaultKafkaProducerFactory.reset()`, a closed producer) | ***new*** | 0 | start at 0 |
| Same instance, a batch fails and leaves the sequence uncertain (e.g. `delivery.timeout.ms` expires while it's in flight) | ***same*** | +1, bumped by the client itself (KIP-360) | reset to 0 |
| Same instance, that epoch bump would overflow 32767 | ***new*** | 0 | 0 |
| Transactional producer restarts with the ***same*** `transactional.id` | ***same*** — the coordinator looks it up in `__transaction_state` | +1, which fences the old instance ([§14.1](#14-1-zombie-fencing)) | 0 |
| Transactional producer, `transactional.id` unused for `transactional.id.expiration.ms` (7 days) | ***new*** — the mapping expired | 0 | 0 |
| Transactional producer, epoch exhausted (fast with transaction protocol v2, KIP-890, which bumps the epoch at the end of every transaction) | ***new***, handed over by the coordinator | 0 | 0 |

In events-producer every `KafkaTemplate` (library events, key routing) is built from one `DefaultKafkaProducerFactory`, which creates ***one shared producer*** on the first send and keeps it for the life of the app — so ***one PID per app run***. With `factory.setProducerPerThread(true)` it would be one PID per sending thread.

```text
run 1   ProducerId set to 4001 with epoch 0   p0: seq 0 … 119
        app killed; the ack for seq 100-119 never arrived
run 2   ProducerId set to 7002 with epoch 0   p0: seq 0 …
        broker: (7002, p0) is a stranger, seq 0 is a valid first batch → appended
        (4001, p0) state sits unused until producer.id.expiration.ms (24 h), then dropped
```

- ***Consequence*** — idempotence dedupes retries ***within one instance***. A record the old instance had already written but never saw acked, and that the new one sends again, is written twice. This app never re-sends after a restart: a graceful shutdown flushes the accumulator in `close()`, and a crash loses it, so a restart can lose in-flight records but doesn't duplicate them ([§14.2](#14-2-201-but-no-event), [§14.4](#14-4-with-acks-all-and-idempotence-on-can-a-library-event)).
- ***Why not just reuse the PID?*** — the new instance doesn't know the old one's last sequence per partition. It would start at 0, the broker would see a sequence far below the one it expects and reject it with `OutOfOrderSequenceException`. A `transactional.id` solves this by bumping the epoch: a new epoch means "sequences restart at 0", and the old epoch is fenced.
- ***Old PIDs cost broker memory*** — each `(PID, partition)` keeps its last-5-batch state ([§14.8](#14-8-max-in-flight-5)) until `producer.id.expiration.ms` (24 h). An app that recreates producers in a loop (one per request) piles up thousands of dead PIDs; create the producer once and share it, as `KafkaTemplate` does.
- ***If a PID must survive restarts*** — use a transactional producer with a `transactional.id` that is stable across restarts and unique per instance ([§10](#10-producer-concepts), *Transactions and zombie fencing*). Or accept the new PID and dedupe on the consumer side by `eventId`, which the consumers already do ([events-consumer §6](../events-consumer-a/README.md#6-idempotent-consumer)).
- ***See it*** — the client logs `ProducerId set to … with epoch …` at `INFO` on start; restart the app and the number changes. On the broker side, `kafka-transactions describe-producers` lists every live PID that wrote to a partition, so after a restart both the old and the new one are there until the old one expires:

```bash
docker exec kafka-core-kafka-1 kafka-transactions --bootstrap-server kafka-1:29092 \
  describe-producers --topic library-events --partition 0
# ProducerId  ProducerEpoch  LatestCoordinatorEpoch  LastSequence  LastTimestamp  CurrentTransactionStartOffset
# 4001        0              -1                      119           …              None
# 7002        0              -1                      39            …              None
```

<a id="14-11-topic-authorization-failed"></a>
### <span style="color:hsl(330,80%,55%)">14.11 🔥 Sends fail with `TopicAuthorizationException: Not authorized to access topics: [library-events]`. Why, and how do I fix it?</span>

***The error.*** A send fails with:

```text
org.apache.kafka.common.errors.TopicAuthorizationException: Not authorized to access topics: [library-events]
```

***Root cause.*** The broker refused the app's principal on the topic itself. It checks the topic against its [ACLs](#14-9-acl) twice for a send:

- ***`Describe`***, when the producer asks for the topic's partitions and leaders (`Metadata`);
- ***`Write`***, when it sends the records (`Produce`).

Either refusal fails the send with this exception. kafka-clients 3.9 does not retry it.

How it differs from [§14.9](#14-9-cluster-authorization-failed):

| | `TopicAuthorizationException` | `ClusterAuthorizationException` |
|---|---|---|
| Refused request | `Metadata` or `Produce` | `InitProducerId` |
| Missing permission | `Describe` or `Write` on this topic | `Write` on any topic, or `IdempotentWrite` on the cluster |
| Producer id | kept (also refused when no ACL matches the principal) | not issued; the producer keeps asking |
| Broker log at INFO | each refusal, with the principal | nothing |

```mermaid
sequenceDiagram
    participant App
    participant P as Producer (kafka-clients 3.9)
    box rgba(128,128,128,0.12) Kafka broker
        participant B as Request handler
        participant Z as Authorizer (ACLs)
    end
    App->>P: send(record to library-events)
    P->>B: Metadata for library-events
    B->>Z: Describe on topic library-events?
    alt no ACL matches the principal
        Z-->>B: DENIED, logged at INFO
        B-->>P: TOPIC_AUTHORIZATION_FAILED
        P-->>App: send fails at once with TopicAuthorizationException
        Note over P: its InitProducerId is refused too, see 14.9
    else Describe allowed
        Z-->>B: ALLOWED
        B-->>P: partitions and leaders
        Note over P: already has producer id 10
        P->>B: Produce, producer id 10, epoch 0
        B->>Z: Write on topic library-events?
        alt no Write on this topic
            Z-->>B: DENIED, logged at INFO
            B-->>P: TOPIC_AUTHORIZATION_FAILED
            P-->>App: send fails with TopicAuthorizationException, no retry
            Note over P: keeps id 10, raises the epoch to 1
        else Write allowed
            Z-->>B: ALLOWED
            B-->>P: offset
            P-->>App: OK
        end
    end
```

It shows up in three ways:

- ***No ACL matches the principal.*** The ACL names another principal (another form of the certificate subject, another case, another host), or there is none. `Describe` is refused, so every send fails at once. The producer id is refused too, so the [§14.9](#14-9-cluster-authorization-failed) lines appear in the same log. Tested: K1.5, M1–M3.
- ***`Describe`, but no `Write` on this topic.*** For example `Write` only on another topic, or only `IdempotentWrite` on the cluster. The producer gets its id, then every send to this topic is refused. It keeps its id: each failed send only raises the epoch. Tested: K1.11, K1.12.
- ***`Write` removed for a while.*** An ACL is deleted and created again. A running producer's sends fail during the gap, then work again by themselves, with the same id. A producer created in the gap gets `ClusterAuthorizationException` instead ([§14.9 case 2c](#14-9-case-2c)). Tested: K6.

***Fix.*** Grant `Describe` and `Write` on every topic the app writes to, for the exact principal the broker sees ([the principal from a certificate](#14-9-acl-cert)):

```bash
kafka-acls --bootstrap-server … --command-config admin.properties --add \
  --allow-principal User:events-producer --operation Write --operation Describe \
  --topic library-events --topic key-routing
```

No restart is needed. In the lab, a running producer sent again as soon as `Write` was back ([K6.1](#14-9-tests)).

***Diagnose.***

1. ***Which check was refused?*** A refused `Describe` shows in the app as a kafka-clients 3.9 WARN:

   ```text
   WARN  NetworkClient - [Producer clientId=…] The metadata response from the cluster reported a recoverable issue with correlation id 1 : {library-events=TOPIC_AUTHORIZATION_FAILED}
   ```

   A refused `Write` has no kafka-clients line. With `KafkaTemplate`, Spring Kafka 3.3 logs every failed send at ERROR: `LoggingProducerListener - Exception thrown when sending a message with key='…' and payload='…' to topic library-events …`.
2. ***Which principal?*** The broker logs every topic refusal at INFO, with the principal it saw:

   ```text
   INFO  kafka.authorizer.logger - Principal = User:CN=events-producer,OU=payments,O=Acme,L=London,C=GB is Denied operation = DESCRIBE from host = 127.0.0.1 on resource = Topic:LITERAL:library-events for request = Metadata with resourceRefCount = 1 based on rule DefaultDeny
   INFO  kafka.authorizer.logger - Principal = User:writer is Denied operation = WRITE from host = 127.0.0.1 on resource = Topic:LITERAL:library-events for request = Produce with resourceRefCount = 1 based on rule DefaultDeny
   ```

   Compare that principal with `kafka-acls … --list --topic library-events`.

Tested with the [§14.9 lab](#14-9-tests) (broker 4.2.2, kafka-clients 3.9.2):

| Test | The principal has | Result |
|---|---|---|
| K1.5 | no ACL | `Describe` refused; every send fails; the id is refused too |
| M1–M3 | an ACL for another form of the certificate subject | the same; the broker log shows the principal it saw |
| K1.11 | `Describe`, and `Write` only on `key-routing` | id issued; every send to `library-events` refused at `Produce`; the epoch went from 0 to 3 |
| K1.12 | `Describe`, and `IdempotentWrite` on the cluster | the same |
| K6.1 | `Write` removed for 3.2 s | 6 sends failed, then OK by themselves; same id; the epoch went from 0 to 6 |
| broker log | all of the above | one INFO line per refused `Metadata` or `Produce` |

<a id="14-12-producer-id-minus-one"></a>
### <span style="color:hsl(95,70%,40%)">14.12 🔥 What does `producerId=-1` mean?</span>

***Short answer.*** `-1` means "no producer id". It is Kafka's placeholder (`RecordBatch.NO_PRODUCER_ID`), and the epoch uses `-1` the same way. Real ids start at `0`. On its own, `-1` is not an error.

| Where you see it | What it means |
|---|---|
| `InitProducerIdRequestData(… producerId=-1, producerEpoch=-1)`, a kafka-clients DEBUG line | the producer has no id and asks for one |
| `InitProducerIdResponseData(… errorCode=31, producerId=-1, producerEpoch=-1)`, a kafka-clients TRACE line | the broker refused, so it sent no id |
| `ProducerId set to -1 with epoch -1`, a kafka-clients INFO line | the producer used up its epochs and dropped its id; it asks for a new one next |
| `producerId: -1` in `kafka-dump-log` output | the batch was written with idempotence off |

***1. The request.*** kafka-clients 3.9 logs it at DEBUG (`org.apache.kafka.clients.producer.internals.Sender`). The last of K3.1's 94,620 requests, and the answer it got:

```text
DEBUG Sender - [Producer clientId=K3.1] Sending transactional request InitProducerIdRequestData(transactionalId=null, transactionTimeoutMs=2147483647, producerId=-1, producerEpoch=-1) to node localhost:49811 (id: 1 rack: null) with correlation ID 94624
INFO  TransactionManager - [Producer clientId=K3.1] ProducerId set to 6 with epoch 0
```

| Field | Value | Means |
|---|---|---|
| `transactionalId` | `null` | an idempotent producer, not a transactional one |
| `transactionTimeoutMs` | `2147483647` | `Integer.MAX_VALUE`: there is no transaction to time out |
| `producerId`, `producerEpoch` | `-1`, `-1` | "I have no id: give me a new one" |

- ***It is always `-1`.*** An idempotent producer never asks to keep an old id, so it gets a new one each time ([§14.10](#14-10-does-the-pid-change-on-restart)). Only transactional producers fill in the two fields, when they raise their epoch after an error (KIP-360).
- ***A refused producer still has no id.*** So every retry in the [§14.9](#14-9-cluster-authorization-failed) loop sends `-1` again. In the lab, all 915,422 requests carried `producerId=-1, producerEpoch=-1`.

***2. The broker's answer.*** An answer with an error carries `-1` too. kafka-clients 3.9 logs the answers only at TRACE (`org.apache.kafka.clients.producer.internals.TransactionManager`):

```text
TRACE TransactionManager - [Producer clientId=refused] Received transactional response InitProducerIdResponseData(throttleTimeMs=0, errorCode=31, producerId=-1, producerEpoch=-1) for request InitProducerIdRequestData(transactionalId=null, transactionTimeoutMs=2147483647, producerId=-1, producerEpoch=-1)
```

`errorCode=31` is `CLUSTER_AUTHORIZATION_FAILED`, the [§14.9](#14-9-cluster-authorization-failed) refusal. At INFO it shows as the two lines of §14.9, not as `ProducerId set to -1`. On a new cluster, the first answer was `errorCode=14` (`COORDINATOR_LOAD_IN_PROGRESS`), also with `-1`. The producer asked again and got id `0`.

```mermaid
sequenceDiagram
    participant P as Producer (kafka-clients 3.9)
    box rgba(128,128,128,0.12) Kafka broker
        participant B as Request handler
        participant Z as Authorizer (ACLs)
    end
    Note over P: new producer, id -1, epoch -1
    P->>B: InitProducerId, producerId -1, epoch -1
    B->>Z: IdempotentWrite on the cluster? Write on any topic?
    Z-->>B: DENIED
    B-->>P: CLUSTER_AUTHORIZATION_FAILED, producerId -1, epoch -1
    Note over P: still no id, so it asks again with -1
    P->>B: InitProducerId, producerId -1, epoch -1
    B->>Z: the same check
    Z-->>B: ALLOWED
    B-->>P: producer id 6, epoch 0
    Note over P: ProducerId set to 6 with epoch 0
    P->>B: Produce, producer id 6, epoch 0, sequence 0
```

***3. `ProducerId set to -1 with epoch -1`.*** kafka-clients 3.9 logs this at INFO in one case only: the epoch limit. Some failed sends raise the epoch by one, for example each send refused at `Produce` ([§14.11](#14-11-topic-authorization-failed)). The epoch is a `short`, so `32767` is the last one. The next raise drops the id instead, and the same producer asks for a new one:

```text
INFO  TransactionManager - [Producer clientId=limit] ProducerId set to 1 with epoch 32767
INFO  TransactionManager - [Producer clientId=limit] ProducerId set to -1 with epoch -1
INFO  TransactionManager - [Producer clientId=limit] ProducerId set to 2 with epoch 0
```

So this line marks a running producer that asks again. The brokers check that `InitProducerId` like any other, so it can be refused as in §14.9. Without this line, a later `InitProducerId` comes from a new producer ([why](#14-9-why-again)).

***4. In the log segments.*** With `enable.idempotence=false`, kafka-clients 3.9 leaves each batch's producer id, epoch and sequence at `-1`. The broker keeps no producer state for such batches, so it cannot drop a retried duplicate. That is what turning idempotence off gives up. `kafka-dump-log --files <segment>.log` shows the fields. The first batch below came from a producer with idempotence off, the second from an idempotent one:

```text
baseOffset: 0 lastOffset: 0 count: 1 baseSequence: -1 lastSequence: -1 producerId: -1 producerEpoch: -1 partitionLeaderEpoch: 0 isTransactional: false isControl: false …
baseOffset: 3 lastOffset: 3 count: 1 baseSequence: 0 lastSequence: 0 producerId: 0 producerEpoch: 0 partitionLeaderEpoch: 0 isTransactional: false isControl: false …
```

Checked with K3.1 of the [§14.9 lab](#14-9-tests), and on one Apache Kafka 4.2.2 broker (KRaft, `StandardAuthorizer`, SASL/PLAIN) with kafka-clients 3.9.2 producers:

| Check | The principal has | Result |
|---|---|---|
| refused | `Describe` on `library-events` only | 1,835 `InitProducerId` requests in 0.3 s; every request and every answer had `producerId=-1`; no `ProducerId set to` line |
| idempotence off | `Describe` and `Write` on `library-events` | 3 sends OK; their batches have `producerId: -1` |
| idempotent | the same | first answer `errorCode=14` with `-1`, then id `0`; its 3 batches have `producerId: 0`, sequences 0 to 2 |
| epoch limit | `Describe` on `library-events`, `Write` only on `key-routing` | 32,772 sends one after another, all refused at `Produce`, in 2.3 s; id `1` with epochs 0 to 32767, then `-1`, then id `2` with epochs 0 to 4 |

<!-- Library classes mentioned above, linked to their source at the versions this project builds with. -->

[BigDecimal]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/math/BigDecimal.java
[ClassSecurityValidator]: https://github.com/apache/avro/blob/release-1.12.2/lang/java/avro/src/main/java/org/apache/avro/util/ClassSecurityValidator.java
[CompletableFuture]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/util/concurrent/CompletableFuture.java
[EmbeddedKafka]: https://github.com/spring-projects/spring-kafka/blob/v4.1.2/spring-kafka-test/src/main/java/org/springframework/kafka/test/context/EmbeddedKafka.java
[Entity]: https://github.com/jakartaee/persistence/blob/3.2-3.2.0-RELEASE/api/src/main/java/jakarta/persistence/Entity.java
[Instant]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/time/Instant.java
[Integer]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/lang/Integer.java
[IntegerDeserializer]: https://github.com/apache/kafka/blob/4.2.2/clients/src/main/java/org/apache/kafka/common/serialization/IntegerDeserializer.java
[IntegerSerializer]: https://github.com/apache/kafka/blob/4.2.2/clients/src/main/java/org/apache/kafka/common/serialization/IntegerSerializer.java
[KafkaTemplate]: https://github.com/spring-projects/spring-kafka/blob/v4.1.2/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaTemplate.java
[NewTopic]: https://github.com/apache/kafka/blob/4.2.2/clients/src/main/java/org/apache/kafka/clients/admin/NewTopic.java
[ProducerRecord]: https://github.com/apache/kafka/blob/4.2.2/clients/src/main/java/org/apache/kafka/clients/producer/ProducerRecord.java
[ServiceConnection]: https://github.com/spring-projects/spring-boot/blob/v4.1.2/spring-boot-project/spring-boot-testcontainers/src/main/java/org/springframework/boot/testcontainers/service/connection/ServiceConnection.java
[SpecificRecord]: https://github.com/apache/avro/blob/release-1.12.2/lang/java/avro/src/main/java/org/apache/avro/specific/SpecificRecord.java
