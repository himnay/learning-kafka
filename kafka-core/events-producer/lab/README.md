# <span style="color:hsl(10,70%,50%)">Lab: a producer against brokers that check permissions</span>

This lab produces the errors explained in [When the broker refuses a producer](../authorization-errors.md). It starts real Apache Kafka 4.2.2 brokers with ACLs on your machine, runs producers with this app's settings against them, and prints what each one saw.

<a id="table-of-contents"></a>
## <span style="color:hsl(139,80%,58%)"><a name="h-00-table-of-contents"><img src="images/icons/heading/README/00-table-of-contents.svg" height="36" align="middle" alt="Table of contents"></a></span>

1. ▶️ [Run it](#1-run-it)
2. 📊 [Results with a login name (SASL)](#2-results-sasl)
3. 📜 [Results with a client certificate (mTLS)](#3-results-mtls)
4. 🔢 [Results for producer ID -1](#4-results-minus-one)
5. 🧾 [The original log lines, compared with the lab](#5-original-log-lines)

---

<a id="1-run-it"></a>
## <span style="color:hsl(112,60%,42%)">1. ▶️ <a name="h-01-run-it"><img src="images/icons/heading/README/01-run-it.svg" height="36" align="middle" alt="Run it"></a></span>

You need JDK 27, Maven, `openssl` and the free local ports 49600–49830. No Docker.

```bash
bash lab.sh          # both groups, about 3 minutes once Maven has the jars
bash lab.sh kraft    # only the SASL tests (K1-K6)
bash lab.sh mtls     # only the certificate tests (M1-M8)

KAFKA_CLIENTS=4.2.2 SPRING_KAFKA=4.1.2 bash lab.sh    # producers on the versions this repo uses
```

The producers run on kafka-clients 3.9.2 and Spring Kafka 3.3.16 unless you say otherwise, because the error was first seen in an app on kafka-clients 3.9. Results go to the terminal; broker and client logs stay in the temporary directory printed first. `MVN_OPTS=-o` makes Maven work offline.

The producer settings are the ones of events-producer: `enable.idempotence=true`, `acks=all`, `retries=10`, `retry.backoff.ms=1000`, `linger.ms=20`, `zstd`. One class in the script is a trick: `lab.FlagAuthorizer` is Kafka's own authorizer, except that it answers no to "`Write` on any topic?" while a flag file exists. It plays the broker that disagrees with the others.

---

<a id="2-results-sasl"></a>
## <span style="color:hsl(200,70%,45%)">2. 📊 <a name="h-02-results-with-a-login-name-sasl"><img src="images/icons/heading/README/02-results-with-a-login-name-sasl.svg" height="36" align="middle" alt="Results with a login name (SASL)"></a></span>

Two brokers, user `writer`, sends to `library-events`. "Refused" means the broker refused to give a producer ID. The outcome was the same with both client versions; the counts are one run each and depend on the machine.

**Which ACLs are enough (K1)**

<img src="images/tables/README/results-with-a-login-name-sasl.webp" width="860" alt="Table: Results with a login name (SASL) (K1.1, K1.2, K1.3, K1.4, K1.5, K1.6–K1.10, K1.11, K1.12, K1.13, K1.14)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Results with a login name (SASL) -->
| Test | The user has | Producer ID | Sends |
|---|---|---|---|
| K1.1 | `Read` + `Describe`, like a consumer | refused | `ClusterAuthorizationException` |
| K1.2 | `Write` for `User:Writer` (capital W) | refused | `ClusterAuthorizationException` |
| K1.3 | `Write`, from host `10.9.9.9` only | refused | `ClusterAuthorizationException` |
| K1.4 | `Write`, plus `DENY` `Write` on topic `*` | refused | `ClusterAuthorizationException` |
| K1.5 | no ACL | refused | `TopicAuthorizationException` |
| K1.6–K1.10 | `Write` on the exact name, on prefix `library-`, on `*`, for `User:*`, or from `127.0.0.1` | issued | OK |
| K1.11 | `Describe`, and `Write` on `key-routing` only | issued | `TopicAuthorizationException`; epoch 0 → 3 |
| K1.12 | `Describe`, and `IdempotentWrite` on the cluster | issued | `TopicAuthorizationException`; epoch 0 → 3 |
| K1.13 | `Write`, but both brokers say no to "`Write` on any topic?" | refused | `ClusterAuthorizationException` |
| K1.14 | as K1.13, plus `IdempotentWrite` on the cluster | issued | OK |

</details>

During all of K1 the brokers logged 9 refusals at INFO: 3 `Describe` (K1.5) and 6 `Write` (K1.11, K1.12). None was for `InitProducerId`.

**What a producer does over time (K2–K6)**

<img src="images/tables/README/test-setup-kafka-clients-3-9-2-kafka-clients-4-2-2.webp" width="860" alt="Table: Test, Setup, kafka-clients 3.9.2, kafka-clients 4.2.2 (K2, K3.1, K3.2, K4, K5, K6.1, K6.2)">

<details><summary>Table as text (to search, copy and use the links)</summary>

| Test | Setup | kafka-clients 3.9.2 | kafka-clients 4.2.2 |
|---|---|---|---|
| K2 | one broker frozen for 6 s | 1 send timed out, ID kept, one `InitProducerId` in total | the same |
| K3.1 | `Write` granted after 3 s, plain producer | 4 sends failed, then every send OK with the same producer | the same |
| K3.2 | as K3.1, with `KafkaTemplate` | the same | the same |
| K4 | 3 instances without `Write` for about 10 s | 842,063 refusals (87,852 a second) | 670,653 refusals (68,447 a second) |
| | broker CPU, both brokers together | 23.1 s; idle 0.33 s | 23.1 s; idle 0.27 s |
| | log written per instance | 96–103 MB | 77–84 MB |
| K5 | one of two brokers refuses; 12 new producers | 6 OK at once; 4 refused 1 to 4 times, then OK; 2 stuck | 4 OK at once; 4 refused once, then OK; 4 stuck |
| K6.1 | `Write` removed for about 3 s, running producer | 6 sends failed with `TopicAuthorizationException`; same ID, epoch 0 → 6 | the same |
| K6.2 | the same gap, producer created in it | 6 sends failed with `ClusterAuthorizationException`; 81,872 refusals; then OK | 6 sends failed; 61,307 refusals; then OK |

</details>

---

<a id="3-results-mtls"></a>
## <span style="color:hsl(160,80%,38%)">3. 📜 <a name="h-03-results-with-a-client-certificate-mtls"><img src="images/icons/heading/README/03-results-with-a-client-certificate-mtls.svg" height="36" align="middle" alt="Results with a client certificate (mTLS)"></a></span>

One broker, certificate subject `CN=events-producer, OU=payments, O=Acme, L=London, C=GB`. The user has `Write` + `Describe` unless noted. Both client versions gave the same outcome.

<img src="images/tables/README/results-with-a-client-certificate-mtls.webp" width="860" alt="Table: Results with a client certificate (mTLS) (M1, M2, M3, M4, M5, M6, M7, M8)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Results with a client certificate (mTLS) -->
| Test | Mapping rule on the broker | ACL for | Result |
|---|---|---|---|
| M1 | none | `User:events-producer` | refused |
| M2 | none | the subject as `keytool` prints it | refused |
| M3 | none | the subject as `openssl x509 -subject` prints it | refused |
| M4 | none | `User:CN=events-producer,OU=payments,O=Acme,L=London,C=GB` | OK |
| M5 | keep the CN | `User:events-producer` | OK |
| M6 | keep the CN | `User:events-producer`, only `Read` + `Describe` | refused; the broker log at `DEBUG` shows nothing about it |
| M7 | keep the CN | as M5, plus `IdempotentWrite` on the cluster | OK; the log shows `Allowed operation = IDEMPOTENT_WRITE … for request = InitProducerId` |
| M8 | keep the CN | as M6, broker log at `TRACE` | refused; each refusal logs two lines: `IDEMPOTENT_WRITE` on the cluster, and `WRITE` on topic `hardcode` |

</details>

In M1–M3 the sends fail with `TopicAuthorizationException`, because no ACL matches the user. The broker log shows the name it saw:

```text
Principal = User:CN=events-producer,OU=payments,O=Acme,L=London,C=GB is Denied operation = DESCRIBE from host = 127.0.0.1 on resource = Topic:LITERAL:library-events for request = Metadata with resourceRefCount = 1 based on rule DefaultDeny
```

---

<a id="4-results-minus-one"></a>
## <span style="color:hsl(95,70%,40%)">4. 🔢 <a name="h-04-results-for-producer-id-1"><img src="images/icons/heading/README/04-results-for-producer-id-1.svg" height="36" align="middle" alt="Results for producer ID -1"></a></span>

These checks belong to [README §14.12](../README.md#14-12-producer-id-minus-one). They were run by hand on one 4.2.2 broker with kafka-clients 3.9.2 and are not part of `lab.sh`.

<img src="images/tables/README/results-for-producer-id-1.webp" width="700" alt="Table: Results for producer ID -1 (refused, idempotence off, idempotence on, epoch limit)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Results for producer ID -1 -->
| Check | The user has | Result |
|---|---|---|
| refused | `Describe` on `library-events` | 1,835 requests in 0.3 s; every request and every answer carried `producerId=-1` |
| idempotence off | `Describe` + `Write` | 3 sends OK; their batches have `producerId: -1` |
| idempotence on | the same | first answer `errorCode=14` (the broker was still starting) with `-1`, then ID `0`; batches have `producerId: 0`, sequences 0 to 2 |
| epoch limit | `Describe` on `library-events`, `Write` on `key-routing` | 32,772 refused sends in 2.3 s: ID `1` with epochs 0 to 32767, then `-1`, then ID `2` with epochs 0 to 4 |

</details>

The epoch limit in the log:

```text
INFO  TransactionManager - [Producer clientId=limit] ProducerId set to 1 with epoch 32767
INFO  TransactionManager - [Producer clientId=limit] ProducerId set to -1 with epoch -1
INFO  TransactionManager - [Producer clientId=limit] ProducerId set to 2 with epoch 0
```

The request at `DEBUG` (logger `Sender`) and a refused answer at `TRACE` (logger `TransactionManager`). `errorCode=31` is `CLUSTER_AUTHORIZATION_FAILED`:

```text
Sending transactional request InitProducerIdRequestData(transactionalId=null, transactionTimeoutMs=2147483647, producerId=-1, producerEpoch=-1) to node localhost:49811 (id: 1 rack: null) with correlation ID 94624
Received transactional response InitProducerIdResponseData(throttleTimeMs=0, errorCode=31, producerId=-1, producerEpoch=-1) for request InitProducerIdRequestData(transactionalId=null, transactionTimeoutMs=2147483647, producerId=-1, producerEpoch=-1)
```

`transactionalId=null` marks an idempotent producer, and `2147483647` means there is no transaction that could time out. kafka-clients 4.2.2 sends the same request with two more fields, `enable2Pc=false, keepPreparedTxn=false`.

Two batches from `kafka-dump-log`, the first written with idempotence off, the second with it on:

```text
baseOffset: 0 lastOffset: 0 count: 1 baseSequence: -1 lastSequence: -1 producerId: -1 producerEpoch: -1 partitionLeaderEpoch: 0 isTransactional: false isControl: false …
baseOffset: 3 lastOffset: 3 count: 1 baseSequence: 0 lastSequence: 0 producerId: 0 producerEpoch: 0 partitionLeaderEpoch: 0 isTransactional: false isControl: false …
```

---

<a id="5-original-log-lines"></a>
## <span style="color:hsl(340,70%,50%)">5. 🧾 <a name="h-05-the-original-log-lines-compared-with-the-lab"><img src="images/icons/heading/README/05-the-original-log-lines-compared-with-the-lab.svg" height="36" align="middle" alt="The original log lines, compared with the lab"></a></span>

The question started with these lines from another app, on kafka-clients 3.9 (shortened to time and message; all from thread 63 of one producer):

```text
12:05:24.371  Abortable authorization error: Cluster authorization failed.. Transition the producer state to ABORTABLE_ERROR
12:05:24.372  Transiting to abortable error state due to …ClusterAuthorizationException: Cluster authorization failed.
12:05:24.377  Transiting to abortable error state due to …ClusterAuthorizationException: Cluster authorization failed.
12:05:24.382  Abortable authorization error: Cluster authorization failed.. Transition the producer state to ABORTABLE_ERROR
12:05:24.399  Abortable authorization error: Cluster authorization failed.. Transition the producer state to ABORTABLE_ERROR
```

- One producer is asking again and again: same thread, same client, one refusal every 5–17 ms, which is one network round trip. In the lab, without a network between them, a stuck producer was refused more than 10,000 times a second.
- Some lines are missing. Every refusal logs both lines in this order, so these five stand for at least four refusals.
- They don't show which broker refused, which user it saw, or whether the refusals stopped. Those are the first questions in [Find the cause](../authorization-errors.md#7-find-the-cause).

The lab logged the same pair in every test where the ID was refused, and never when it was granted. In K5 (3.9.2 run) a producer was refused four times within 6 ms and then reached the other broker. The last line is the one to look for:

```text
16:05:51.934 INFO  TransactionManager - [Producer clientId=K5.06] Transiting to abortable error state due to org.apache.kafka.common.errors.ClusterAuthorizationException: Cluster authorization failed.
16:05:51.934 INFO  TransactionManager - [Producer clientId=K5.06] ProducerId set to 11 with epoch 0
```
