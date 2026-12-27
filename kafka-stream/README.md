# <span style="color:hsl(69,80%,50%)">kafka-stream — Orders Count & Revenue Topology</span>

<a id="table-of-contents"></a>
## <span style="color:hsl(139,80%,58%)"><a name="h-00-table-of-contents"><img src="images/icons/heading/README/00-table-of-contents.svg" height="36" align="middle" alt="Table of contents"></a></span>

1. 🧰 [Tech stack](#1-tech-stack)
2. 🏗️ [Modules](#2-modules)
3. 💡 [Why Kafka Streams — stream processing vs. request/reply](#3-why-kafka-streams--stream-processing-vs-requestreply)
4. 🔀 [The topology, end to end](#4-the-topology-end-to-end)
5. 🗃️ [The materialized state stores](#5-the-materialized-state-stores)
6. 🪟 [Windowed aggregations](#6-windowed-aggregations)
7. 🔗 [Joining revenue with the stores table](#7-joining-revenue-with-the-stores-table)
8. ⚠️ [Error handling: three handlers for three failure modes](#8-error-handling-three-handlers-for-three-failure-modes)
9. 🔍 [Interactive queries: `OrderStoreService` + `OrdersController`](#9-interactive-queries-orderstoreservice--orderscontroller)
10. ⚙️ [Configuration](#10-configuration)
11. 🚀 [Running](#11-running)
12. 🧪 [Tests](#12-tests)

This module is a Kafka Streams application (`orders-streams-app`, wired via Spring Kafka's [`@EnableKafkaStreams`][EnableKafkaStreams]) that continuously aggregates order counts and running revenue ***per store, per order type*** — all-time and ***per 30-second window*** — ***joins*** the revenue with each store's details, materializes everything into queryable local state stores, and exposes them over a REST API for interactive queries. It's the "derive live materialized views from an event stream" half of the repo, in contrast to the request/reply style of [`kafka-core`](../kafka-core/README.md).

For the broader repo architecture, see the [root README](../README.md).

---

<a id="1-tech-stack"></a>
## <span style="color:hsl(230,80%,58%)">1. 🧰 <a name="h-01-tech-stack"><img src="images/icons/heading/README/01-tech-stack.svg" height="36" align="middle" alt="Tech stack"></a></span>

<img src="images/tables/README/tech-stack.webp" width="700" alt="Table: Tech stack (Spring Boot, Spring Kafka, Kafka Streams, Kafka broker, Logback, Tests)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Tech stack -->
| Piece | Version (as of 2026) | Used for |
|---|---|---|
| Spring Boot | 4.1.2 | app, REST API, Actuator (single default config, no profiles) |
| Spring Kafka | 4.1.2 | `@EnableKafkaStreams`, `StreamsBuilderFactoryBean`, `JacksonJsonSerde` |
| Kafka Streams | 4.2.x | topology, state stores (RocksDB), interactive queries |
| Kafka broker | the kafka-core cluster (`cp-kafka:8.3.2`, 3 brokers) | `orders`, `stores`, internal repartition/changelog topics |
| Logback | via Spring Boot | console + rolling file (`logback-spring.xml`) |
| Tests | `TopologyTestDriver`, `@EmbeddedKafka`, MockMvc | no Docker needed |

</details>

---

<a id="2-modules"></a>
## <span style="color:hsl(207,80%,58%)">2. 🏗️ <a name="h-02-modules"><img src="images/icons/heading/README/02-modules.svg" height="36" align="middle" alt="Modules"></a></span>

```
kafka-stream/
├── orders-domain/          Shared domain records (Order, Store, TotalRevenue, TotalRevenueWithAddress, DTOs) — plain JAR, no Spring Boot
└── orders-streams-app/     The topology + REST query API (port 8082)
```

`orders-domain` exists so the same `Order`/`Store`/`TotalRevenue` record shapes used by the topology's serdes are available to the test producers (`OrdersMockDataProducer`, `StoresMockDataProducer`) and the topology test without depending on the whole Spring Boot app.

---

<a id="3-why-kafka-streams--stream-processing-vs-requestreply"></a>
## <span style="color:hsl(344,80%,58%)">3. 💡 <a name="h-03-why-kafka-streams-stream-processing-vs-request-reply"><img src="images/icons/heading/README/03-why-kafka-streams-stream-processing-vs-request-reply.svg" height="36" align="middle" alt="Why Kafka Streams — stream processing vs. request/reply"></a></span>

`kafka-core`'s consumers react to one record at a time and write to a database on the side. Kafka Streams instead treats the topic itself as the source of truth and continuously folds it into ***state*** — a [`KTable`][KTable] or an aggregation result — that lives inside the application (backed by RocksDB by default, changelog-replicated to Kafka for fault tolerance) and can be queried directly, with no separate database. The core abstractions this topology uses:

- ***[`KStream<K, V>`][KStream]*** — an unbounded stream of independent records (the `orders` topic: every order is a distinct event).
- ***[`KTable<K, V>`][KTable]*** — a changelog view where a new record for the same key *replaces* the previous value (the `stores` topic: a store's contact/address info is current-state-per-store, not a stream of independent events).
- ***Aggregation*** (`count()`, `aggregate()`) — continuously folds a `KStream`, once `groupByKey`'d, into a running per-key result, materialized as a state store.
- ***Windowing*** (`windowedBy(TimeWindows...)`) — the same aggregation, but per key ***per time bucket***.
- ***Join*** — combines two tables (or a stream and a table) on their key, here revenue per store with the store's details.

---

<a id="4-the-topology-end-to-end"></a>
## <span style="color:hsl(122,80%,58%)">4. 🔀 <a name="h-04-the-topology-end-to-end"><img src="images/icons/heading/README/04-the-topology-end-to-end.svg" height="36" align="middle" alt="The topology, end to end"></a></span>

<p align="center">
  <img src="image/kafka-streams-topology.jpg" alt="Kafka Streams processor topology: source processors read input topics, stream processors transform, sink processors write output topics" width="360"/>
</p>

<p align="center"><sub>A processor topology in general — sources, processors, sinks. Diagram: <a href="https://kafka.apache.org/documentation/streams/architecture">Kafka Streams architecture</a>, Apache-2.0.</sub></p>

<img src="images/diagrams/readme-01-the-topology-end-to-end.jpg" width="1000" alt="The topology, end to end">

Step by step, matching `orderTopology()` / `aggregateOrdersCountAndRevenue()`:

1. ***Consume `orders`*** as a [`KStream<String, Order>`][KStream] keyed by `orderId`, using a custom `OrderTimeStampExtractor` — instead of Kafka's default (the record's producer/broker timestamp), the stream time used for windowing is pulled from `Order.orderedDateTime()` itself (read as UTC). That makes "when did this happen" business time, not "when did it arrive". An order without that field gets the latest order time seen on its partition, or its Kafka timestamp if it is the first one there, and a `WARN` in the log says so.
2. ***`filter(OrdersTopology::isUsable)`*** — skips an order that is `null` or has no `locationId`, `finalAmount` or `orderType`, with a `WARN` in the log. Such an order can't be added to any total. Without the filter, a missing store or amount would stop the whole application ([§8](#8-error-handling-three-handlers-for-three-failure-modes)).
3. ***`selectKey((key, order) -> order.locationId())`*** — re-keys every order by store location. This is a ***repartition***: Kafka Streams writes the re-keyed records to an internal repartition topic and re-reads them, because `groupByKey` and the join require records with the same key on the same partition.
4. ***Consume `stores`*** as a [`KTable<String, Store>`][KTable] — the current-state view of each store — with a debug `peek()` on its stream representation. It feeds the join (§7). Its state store has a fixed name (`STORES_TABLE`): a generated name contains the step's number in the topology, so adding a step would rename the store, and the table would start empty.
5. ***`split(...).branch(...).branch(...).noDefaultBranch()`*** — one `KStream` becomes two named branches, `split-general` and `split-restaurant`, by `order.orderType()`. `noDefaultBranch()` would silently drop an order that fits neither, but the filter has already removed orders without a type.
6. ***`aggregateOrdersCountAndRevenue(...)`*** is called once per branch and builds five stores per order type:
   - `groupByKey()` — required before any aggregation.
   - `.count()` → `<type>_orders_count` — running count per store.
   - `.aggregate(TotalRevenue::new, updateRunningRevenue)` → `<type>_orders_revenue` — folds `order.finalAmount()` into a running `TotalRevenue(locationId, runningOrderCount, runningRevenue)`.
   - `.windowedBy(30 s).count()` / `.aggregate(...)` → `<type>_orders_count_window` / `<type>_orders_revenue_window` (§6).
   - revenue table `.join(storesTable, TotalRevenueWithAddress::new)` → `<type>_orders_revenue_with_address` (§7).

---

<a id="5-the-materialized-state-stores"></a>
## <span style="color:hsl(259,80%,58%)">5. 🗃️ <a name="h-05-the-materialized-state-stores"><img src="images/icons/heading/README/05-the-materialized-state-stores.svg" height="36" align="middle" alt="The materialized state stores"></a></span>

Ten stores — five per order type:

<img src="images/tables/README/ten-stores-five-per-order-type.webp" width="1000" alt="Table: Ten stores — five per order type (general_orders_count / restaurant_orders_count, general_orders_revenue / restaurant_orders_revenue, general_orders_count_window / restaurant_orders_count_window, …)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Ten stores — five per order type -->
| Store name (general / restaurant) | Constant | Type | Value |
|---|---|---|---|
| `general_orders_count` / `restaurant_orders_count` | `*_ORDERS_COUNT` | key-value | [`Long`][Long] — running count |
| `general_orders_revenue` / `restaurant_orders_revenue` | `*_ORDERS_REVENUE` | key-value | `TotalRevenue` — running count + running [`BigDecimal`][BigDecimal] revenue |
| `general_orders_count_window` / `restaurant_orders_count_window` | `*_ORDERS_COUNT_WINDOWS` | ***window*** | `Long` per store per 30 s window |
| `general_orders_revenue_window` / `restaurant_orders_revenue_window` | `*_ORDERS_REVENUE_WINDOWS` | ***window*** | `TotalRevenue` per store per 30 s window |
| `general_orders_revenue_with_address` / `restaurant_orders_revenue_with_address` | `*_ORDERS_REVENUE_WITH_ADDRESS` | key-value | `TotalRevenueWithAddress(totalRevenue, store)` |

</details>

Every store is backed by RocksDB on local disk (`state.dir`) and by a ***changelog topic*** in Kafka (`orders-kafka-streams-<store>-changelog`), so a restarted or moved instance rebuilds its state from Kafka.

---

<a id="6-windowed-aggregations"></a>
## <span style="color:hsl(37,80%,58%)">6. 🪟 <a name="h-06-windowed-aggregations"><img src="images/icons/heading/README/06-windowed-aggregations.svg" height="36" align="middle" alt="Windowed aggregations"></a></span>

```java
var windowed = grouped.windowedBy(TimeWindows.ofSizeAndGrace(WINDOW_SIZE, WINDOW_GRACE));   // 30 s, 10 s
windowed.count(Materialized.as(countWindowsStoreName).withRetention(WINDOW_RETENTION) ...);         // 1 h
windowed.aggregate(TotalRevenue::new, (key, order, agg) -> agg.updateRunningRevenue(key, order),
        Materialized.as(revenueWindowsStoreName).withRetention(WINDOW_RETENTION) ...);
```

- ***Tumbling windows*** — fixed 30 s buckets that don't overlap: `[11:27:00, 11:27:30)`, `[11:27:30, 11:28:00)`, … Each order counts in exactly one window.
- ***Event time*** — the bucket comes from `orderedDateTime` (the timestamp extractor), not from when the order arrived. Replaying old orders fills old windows.
- ***Grace period (10 s)*** — an order that arrives up to 10 s (in stream time) after its window ended still counts; later ones are dropped for that window. Stream time = the highest order time seen so far.
- ***Retention (1 hour)*** — a window store keeps windows only for its retention period, measured in stream time. The default is just ***window size + grace*** (40 s here — Kafka Streams' `WindowStoreMaterializer`), which would leave the endpoints showing the last window or two, so both window stores set `.withRetention(Duration.ofHours(1))`. Retention also bounds the store's changelog topic.
- ***Queried with a time range*** — `fetchAll(from, to)` returns the windows whose ***start*** lies in `[from, to]` (both inclusive); without a range, `all()` returns every retained window.

Real run — three `GENERAL` orders for `store_1234` at `:05`, `:12` and `:40` past the minute:

```
GET /v1/orders/windows/count/general
  orderCount=2  startWindow=2026-10-14T05:47:00  endWindow=2026-10-14T05:47:30
  orderCount=1  startWindow=2026-10-14T05:47:30  endWindow=2026-10-14T05:48:00

GET /v1/orders/windows/revenue/general
  2026-10-14T05:47:00  runningRevenue=20.0
  2026-10-14T05:47:30  runningRevenue=10.0
```

---

<a id="7-joining-revenue-with-the-stores-table"></a>
## <span style="color:hsl(18,80%,58%)">7. 🔗 <a name="h-07-joining-revenue-with-the-stores-table"><img src="images/icons/heading/README/07-joining-revenue-with-the-stores-table.svg" height="36" align="middle" alt="Joining revenue with the stores table"></a></span>

```java
revenueTable.join(storesTable, TotalRevenueWithAddress::new,
        Materialized.as(revenueWithAddressStoreName) ...);
```

- ***KTable–KTable inner join on `locationId`*** — whenever ***either*** side changes (a new order updates the revenue, or a store's details change), the joined row is recomputed. A store with revenue but no `stores` record has ***no*** joined row (inner join).
- ***Co-partitioning*** — both tables are keyed by `locationId` and their topics (the internal repartition topic of `orders`, and `stores`) have the same number of partitions and the same key hashing, so each join happens locally inside one task.
- ***Caching vs. latency*** — Kafka Streams caches KTables and only forwards updates ***downstream*** on commit — by default every ***30 s*** with at-least-once. The join sits downstream of the cached revenue table, so this app commits every ***1 s*** (`commit.interval.ms=1000` in `OrdersStreamsConfiguration`) and joined results appear within about a second. Queries on the aggregate stores themselves read through the cache and are always current.
- Real run: `GET /v1/orders/revenue/general/with-address` → `store_1234 City1 runningRevenue=30.0`.

---

<a id="8-error-handling-three-handlers-for-three-failure-modes"></a>
## <span style="color:hsl(174,80%,58%)">8. ⚠️ <a name="h-08-error-handling-three-handlers-for-three-failure-modes"><img src="images/icons/heading/README/08-error-handling-three-handlers-for-three-failure-modes.svg" height="36" align="middle" alt="Error handling: three handlers for three failure modes"></a></span>

A record can fail in three places: when it is read, while it is processed, and when a result is written. Kafka Streams has a separate handler for each, and `OrdersStreamsConfiguration` registers all three:

<img src="images/tables/README/error-handling-three-handlers-for-three-failure-mo.webp" width="860" alt="Table: Error handling: three handlers for three failure modes (Reading: the bytes on orders or stores are not valid JSON for the Serde, Processing: an exception inside the topology, Writing: a result can't be …)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Error handling: three handlers for three failure modes -->
| What fails | Handler | What happens |
|---|---|---|
| ***Reading***: the bytes on `orders` or `stores` are not valid JSON for the [`Serde`][Serde] | [`RecoveringDeserializationExceptionHandler`][RecoveringDeserializationExceptionHandler] (Spring Kafka) with the `logAndSkipRecoverer` lambda | logs the record and skips it |
| ***Processing***: an exception inside the topology | `StreamsProcessorCustomErrorHandler` ([`StreamsUncaughtExceptionHandler`][StreamsUncaughtExceptionHandler], set through [`StreamsBuilderFactoryBeanConfigurer`][StreamsBuilderFactoryBeanConfigurer]) | shuts the application down (`SHUTDOWN_APPLICATION`). Only a [`StreamsException`][StreamsException] whose cause says exactly `"Transient Error"` replaces the thread instead (`REPLACE_THREAD`) |
| ***Writing***: a result can't be serialized or sent | `StreamsSerializationExceptionHandler` ([`ProductionExceptionHandler`][ProductionExceptionHandler]) | logs it, drops it and carries on (`RESUME`) |

</details>

The second row is the dangerous one. The failing record isn't marked as processed, so after a restart the application reads it again and stops again. That is why the topology filters out orders it can't use before they reach an aggregation ([§4](#4-the-topology-end-to-end), step 2).

There is also `StreamsDeserializationErrorHandler`, a plain Kafka Streams [`DeserializationExceptionHandler`][DeserializationExceptionHandler] that is ***not registered***. It shows another policy for reading errors: skip the first 10 bad records, then stop, because a flood of them means something is really wrong. To try it, set it as `DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG`.

Note what this module does ***not*** do: unlike `events-consumer-a` / `-b` in `kafka-core` (which route unrecoverable records to `library-events.DLT`), no handler here publishes failed records to a dead-letter topic — every failure path is ***log-and-skip*** (or, for uncaught processing exceptions, possibly an application shutdown). For replay-able failed records, a [`DeadLetterPublishingRecoverer`][DeadLetterPublishingRecoverer]-equivalent for the Streams handlers would be the natural extension — see [`kafka-core/README.md`](../kafka-core/README.md) for the consumer-side version.

---

<a id="9-interactive-queries-orderstoreservice--orderscontroller"></a>
## <span style="color:hsl(312,80%,58%)">9. 🔍 <a name="h-09-interactive-queries-orderstoreservice-orderscontroller"><img src="images/icons/heading/README/09-interactive-queries-orderstoreservice-orderscontroller.svg" height="36" align="middle" alt="Interactive queries: OrderStoreService + OrdersController"></a></span>

Spring's [`StreamsBuilderFactoryBean`][StreamsBuilderFactoryBean] exposes the running [`KafkaStreams`][KafkaStreams] instance, and `OrderStoreService` uses `KafkaStreams.store(StoreQueryParameters...)` to read a named store ***directly*** from the local RocksDB — no round-trip through Kafka, no separate database.

<img src="images/tables/README/interactive-queries-orderstoreservice-orderscontro.webp" width="782" alt="Table: Interactive queries: OrderStoreService + OrdersController (GET /v1/orders/count/{orderType}, GET /v1/orders/count/{orderType}/location/{locationId}, GET /v1/orders/count/all, GET …)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Interactive queries: OrderStoreService + OrdersController -->
| Endpoint | Backing store | Behavior |
|---|---|---|
| `GET /v1/orders/count/{orderType}` | `<type>_orders_count` | All stores' counts for that order type |
| `GET /v1/orders/count/{orderType}/location/{locationId}` | same | One store, `404` if absent |
| `GET /v1/orders/count/all` | both count stores | Every type, each row tagged with its type |
| `GET /v1/orders/revenue/{orderType}` | `<type>_orders_revenue` | All stores' running revenue |
| `GET /v1/orders/revenue/{orderType}/location/{locationId}` | same | One store, `404` if absent |
| `GET /v1/orders/revenue/{orderType}/with-address` | `<type>_orders_revenue_with_address` | Revenue joined with the store's address and contact (§7) |
| `GET /v1/orders/windows/count/{orderType}` | `<type>_orders_count_window` | Counts per store per 30 s window (§6) |
| `GET /v1/orders/windows/count` | both window count stores | Every type |
| `GET /v1/orders/windows/revenue/{orderType}` | `<type>_orders_revenue_window` | Revenue per store per window |

</details>

`{orderType}` is `general` or `restaurant` (case-insensitive). The window endpoints take optional `from_time` / `to_time` (ISO local date-time, UTC), e.g. `?from_time=2026-10-14T05:47:00&to_time=2026-10-14T05:48:00`.

***Errors*** (RFC 9457 problem details, `OrdersExceptionHandler`):

<img src="images/tables/README/errors-rfc-9457-problem-details-ordersexceptionhan.webp" width="700" alt="Table: Errors (RFC 9457 problem details, OrdersExceptionHandler) (Unknown orderType, from_time after to_time, from_time / to_time not a date-time, Store not queryable yet — Kafka Streams starting or rebalancing …)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Errors (RFC 9457 problem details, OrdersExceptionHandler) -->
| Situation | Status |
|---|---|
| Unknown `orderType`, `from_time` after `to_time` | `400` (`IllegalArgumentException`) |
| `from_time` / `to_time` not a date-time | `400` (type mismatch) |
| Store not queryable yet — Kafka Streams starting or rebalancing (`InvalidStateStoreException`) | ***`503`*** with `retryAfterSeconds: 5` — it is a `StreamsException`, not an `IllegalStateException`, so it needs its own handler |
| `KafkaStreams` not created | `503` |

</details>

- ***Every store iterator is closed.*** `store.all()` / `fetchAll()` return a `KeyValueIterator` over native RocksDB memory; `OrderStoreService.collect()` drains it inside try-with-resources. (An earlier version wrapped it in a Java `Stream` with `onClose()` and never closed the stream, leaking one RocksDB iterator per request.)
- ***One place knows the store names*** — `storeName(type, generalStore, restaurantStore)` picks the physical store from the `orderType`, so `OrdersController` never knows store names.
- ***Local state only.*** With more than one instance of `orders-streams-app`, each owns a subset of the partitions, and a query for a `locationId` owned by another instance finds nothing here. A full interactive-query deployment adds `application.server` plus `KafkaStreams.queryMetadataForKey()` to find the owning instance and forward the request (the `HostInfoDTO` record in `orders-domain` is a placeholder for that); it isn't implemented.

---

<a id="10-configuration"></a>
## <span style="color:hsl(89,80%,58%)">10. ⚙️ <a name="h-10-configuration"><img src="images/icons/heading/README/10-configuration.svg" height="36" align="middle" alt="Configuration"></a></span>

One default `application.yml`, no profiles:

<img src="images/tables/README/one-default-application-yml-no-profiles.webp" width="860" alt="Table: One default application.yml, no profiles (spring.kafka.bootstrap-servers, spring.kafka.security.protocol, spring.kafka.ssl.trust-store-, spring.kafka.properties.sasl., spring.kafka.streams.application-id, …)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: One default application.yml, no profiles -->
| Property | Value | Notes |
|---|---|---|
| `spring.kafka.bootstrap-servers` | `${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}` | any broker of the kafka-core cluster; `spring.kafka.streams.bootstrap-servers` points to the same value, so the topology and the admin client that creates the topics can't end up on different clusters |
| `spring.kafka.security.protocol`, `spring.kafka.ssl.trust-store-*`, `spring.kafka.properties.sasl.*` | `SASL_SSL`, `../../kafka-core/certs/kafka.truststore.p12`, `SCRAM-SHA-512` as `orders-streams` | the kafka-core host listener ([kafka-core §11](../kafka-core/README.md#11-security-sasl-scram-over-tls)); `OrdersStreamsConfiguration` copies them into its Streams config. Env `KAFKA_USERNAME`, `KAFKA_PASSWORD`, `KAFKA_TRUSTSTORE` |
| `spring.kafka.streams.application-id` | `orders-kafka-streams` | consumer group + prefix of internal topics |
| `spring.kafka.streams.state-dir` | unset (→ `<tmp>/kafka-streams`) | where RocksDB keeps the stores |
| `server.port` | `8082` | REST API + Actuator |

</details>

- ***`OrdersStreamsConfiguration` owns the Streams config.*** Its `KafkaStreamsConfiguration` bean replaces Boot's, so `spring.kafka.streams.properties.*` never reaches Kafka Streams — serdes (`String` defaults; records use `JacksonJsonSerde`), the exception handlers, `commit.interval.ms=1000` (§7), producer compression and `state.dir` are all set in that bean.
- ***zstd compression*** — `producer.compression.type=zstd` (`StreamsConfig.producerPrefix`) compresses everything Streams writes: repartition, changelog and output topics. Each batch is compressed in the producer, before it is sent; Streams' producer already lingers 100 ms, so batches fill. Checked with `kafka-dump-log`: new `general_orders_count` changelog and repartition batches are `compresscodec: zstd` (older ones `none`). How batch compression works: [events-producer §7](../kafka-core/events-producer/README.md#7-custom-partitioner-and-compression).
- ***Topics*** — `orders` and `stores` are declared as `NewTopic` beans with 2 partitions and the ***broker's default replication factor*** (3 on the kafka-core cluster). Internal repartition and changelog topics are created by Kafka Streams.
- ***Logging*** — `logback-spring.xml`: console + `logs/orders-kafka-streams.log` as JSON, for Splunk (daily/10 MB rolling, 7 days); `com.learnkafkastreams` at `DEBUG`, Kafka's config dumps at `WARN`.

---

<a id="11-running"></a>
## <span style="color:hsl(227,80%,58%)">11. 🚀 <a name="h-11-running"><img src="images/icons/heading/README/11-running.svg" height="36" align="middle" alt="Running"></a></span>

```bash
docker compose up -d                                              # from repo root: the kafka-core cluster (+ Prometheus, Grafana)
mvn spring-boot:run -pl kafka-stream/orders-streams-app            # port 8082
```

Feed it sample data with the two mock producers under `src/test/java`: run the `main()` of `StoresMockDataProducer`, then of `OrdersMockDataProducer`, with `orders-streams-app` as the working directory. They log in to the cluster with the same settings and environment variables as the app. Or produce manually — the `stores` key and the order's `locationId` must match:

```bash
docker exec -i kafka-core-kafka-1 kafka-console-producer --bootstrap-server kafka-1:29092 --topic stores \
  --reader-property parse.key=true --reader-property key.separator=:
# store_1234:{"locationId":"store_1234","address":{"addressLine1":"1234 Street 1","addressLine2":"","city":"City1","state":"State1","zip":"12345"},"contactNum":"1234567890"}

docker exec -i kafka-core-kafka-1 kafka-console-producer --bootstrap-server kafka-1:29092 --topic orders \
  --reader-property parse.key=true --reader-property key.separator=:
# 12345:{"orderId":12345,"locationId":"store_1234","finalAmount":27.00,"orderType":"GENERAL","orderLineItems":[{"item":"Bananas","count":2,"amount":2.00}],"orderedDateTime":"2026-10-14T05:47:05"}
```

Then query:

```bash
curl localhost:8082/v1/orders/count/general
curl localhost:8082/v1/orders/revenue/general/location/store_1234
curl localhost:8082/v1/orders/revenue/general/with-address
curl localhost:8082/v1/orders/windows/count/general
curl 'localhost:8082/v1/orders/windows/count?from_time=2026-10-14T05:47:00&to_time=2026-10-14T05:48:00'
curl localhost:8082/v1/orders/count/all
```

This module's [`insomnia-collection.json`](insomnia-collection.json) has all of these in its *Kafka Streams* folder. Example responses for each endpoint are in `orders-streams-app/src/main/resources/data/` (`01-orders-count.json` … `06-orders-revenue-windows.json`).

---

<a id="12-tests"></a>
## <span style="color:hsl(165,80%,58%)">12. 🧪 <a name="h-12-tests"><img src="images/icons/heading/README/12-tests.svg" height="36" align="middle" alt="Tests"></a></span>

```bash
mvn test -pl kafka-stream/orders-streams-app        # 25 tests, no Docker
```

- ***`OrdersTopologyTest`*** (11) — [`TopologyTestDriver`][TopologyTestDriver], no broker, no Spring: counts and revenue per type and store; accumulation across orders for the same store (`count()`/`aggregate()`, not last-value-wins); ***windowed count*** (orders at `:01` and `:29` share a window, `:31` starts the next); ***windowed revenue***; ***window retention*** (a window is still there after 30 minutes of stream time — the 40 s default would have dropped it); ***the join*** (a store with a `stores` record gets a joined row with its city, one without gets none); an unusable order is skipped and the next one still counts; an order without a time counts too, even as the first record.
- ***`OrdersControllerTest`*** (7) — MockMvc against a mocked `OrderStoreService`: routing, `404` for an unknown store, `400` problem detail for an unknown type, ***`503`*** for `InvalidStateStoreException`, `from_time`/`to_time` binding, `400` for a bad date-time.
- ***`OrdersTopologyIntegrationTest`*** (2) — [`@EmbeddedKafka`][EmbeddedKafka] and the real Spring-managed [`StreamsBuilderFactoryBean`][StreamsBuilderFactoryBean]: counts and revenue, and ***windows and the join queried through `OrderStoreService`***. Each test context gets its own `state.dir`, because every context (`@DirtiesContext`) also gets a new embedded broker.
- ***`OrdersStreamsConfigurationTest`*** (5) — the exception handlers are registered; the TLS and login settings reach Kafka Streams; the Streams producer resolves `compression.type=zstd`; a serialization failure is skipped, not fatal.

<!-- Library classes mentioned above, linked to their source at the versions this project builds with. -->

[BigDecimal]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/math/BigDecimal.java
[DeadLetterPublishingRecoverer]: https://github.com/spring-projects/spring-kafka/blob/v4.1.2/spring-kafka/src/main/java/org/springframework/kafka/listener/DeadLetterPublishingRecoverer.java
[DeserializationExceptionHandler]: https://github.com/apache/kafka/blob/4.2.2/streams/src/main/java/org/apache/kafka/streams/errors/DeserializationExceptionHandler.java
[EmbeddedKafka]: https://github.com/spring-projects/spring-kafka/blob/v4.1.2/spring-kafka-test/src/main/java/org/springframework/kafka/test/context/EmbeddedKafka.java
[EnableKafkaStreams]: https://github.com/spring-projects/spring-kafka/blob/v4.1.2/spring-kafka/src/main/java/org/springframework/kafka/annotation/EnableKafkaStreams.java
[KafkaStreams]: https://github.com/apache/kafka/blob/4.2.2/streams/src/main/java/org/apache/kafka/streams/KafkaStreams.java
[KStream]: https://github.com/apache/kafka/blob/4.2.2/streams/src/main/java/org/apache/kafka/streams/kstream/KStream.java
[KTable]: https://github.com/apache/kafka/blob/4.2.2/streams/src/main/java/org/apache/kafka/streams/kstream/KTable.java
[Long]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/lang/Long.java
[ProductionExceptionHandler]: https://github.com/apache/kafka/blob/4.2.2/streams/src/main/java/org/apache/kafka/streams/errors/ProductionExceptionHandler.java
[RecoveringDeserializationExceptionHandler]: https://github.com/spring-projects/spring-kafka/blob/v4.1.2/spring-kafka/src/main/java/org/springframework/kafka/streams/RecoveringDeserializationExceptionHandler.java
[Serde]: https://github.com/apache/kafka/blob/4.2.2/clients/src/main/java/org/apache/kafka/common/serialization/Serde.java
[StreamsBuilderFactoryBean]: https://github.com/spring-projects/spring-kafka/blob/v4.1.2/spring-kafka/src/main/java/org/springframework/kafka/config/StreamsBuilderFactoryBean.java
[StreamsBuilderFactoryBeanConfigurer]: https://github.com/spring-projects/spring-kafka/blob/v4.1.2/spring-kafka/src/main/java/org/springframework/kafka/config/StreamsBuilderFactoryBeanConfigurer.java
[StreamsException]: https://github.com/apache/kafka/blob/4.2.2/streams/src/main/java/org/apache/kafka/streams/errors/StreamsException.java
[StreamsUncaughtExceptionHandler]: https://github.com/apache/kafka/blob/4.2.2/streams/src/main/java/org/apache/kafka/streams/errors/StreamsUncaughtExceptionHandler.java
[TopologyTestDriver]: https://github.com/apache/kafka/blob/4.2.2/streams/test-utils/src/main/java/org/apache/kafka/streams/TopologyTestDriver.java
