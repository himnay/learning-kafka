# <span style="color:hsl(25,80%,55%)">When the broker refuses a producer: `ClusterAuthorizationException` and `TopicAuthorizationException`</span>

<a id="table-of-contents"></a>
## <span style="color:hsl(139,80%,58%)"><a name="h-00-table-of-contents"><img src="images/icons/heading/authorization-errors/00-table-of-contents.svg" height="36" align="middle" alt="Table of contents"></a></span>

1. 🔐 [How a broker decides who may do what](#1-how-a-broker-decides)
2. 🚦 [The three permission checks before a record is stored](#2-three-permission-checks)
3. 🪪 [The producer ID is refused: `ClusterAuthorizationException`](#3-producer-id-refused)
4. 📨 [The topic is refused: `TopicAuthorizationException`](#4-topic-refused)
5. 🧭 [Does it fail always, or only sometimes?](#5-always-or-sometimes)
6. 📜 [The user name from a client certificate](#6-user-name-from-a-certificate)
7. 🔎 [Find the cause, step by step](#7-find-the-cause)
8. 🔧 [Fix it](#8-fix-it)
9. 🧪 [What was tested](#9-what-was-tested)

---

A producer that worked yesterday stops sending, and the log says `Cluster authorization failed` or `Not authorized to access topics`. Both messages mean the same kind of thing: the broker knows who the producer is, and says no to something it asked for. They differ in **what** it asked for, and that tells you what to fix.

This page explains the check first, then each error, then how to find and fix the cause. The local cluster in this repo has no permissions switched on, so you won't meet these errors there; the [lab](lab/README.md) starts brokers that do.

---

<a id="1-how-a-broker-decides"></a>
## <span style="color:hsl(185,70%,38%)">1. 🔐 <a name="h-01-how-a-broker-decides-who-may-do-what"><img src="images/icons/heading/authorization-errors/01-how-a-broker-decides-who-may-do-what.svg" height="36" align="middle" alt="How a broker decides who may do what"></a></span>

A permission in Kafka is a rule called an **ACL** (access control list entry): *this user may do this operation on this resource, from this address*. `kafka-acls --list` prints one like this:

```text
Current ACLs for resource `ResourcePattern(resourceType=TOPIC, name=library-events, patternType=LITERAL)`:
        (principal=User:events-producer, host=*, operation=WRITE, permissionType=ALLOW)
```

<img src="images/tables/authorization-errors/how-a-broker-decides-who-may-do-what.webp" width="700" alt="Table: How a broker decides who may do what (resource, principal, host, operation, permission type)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: How a broker decides who may do what -->
| Part | Meaning |
|---|---|
| resource | what is protected: a topic, a consumer group, the cluster. The name can be exact, a prefix, or `*` |
| principal | who: `User:<name>`, or `User:*` for everyone. It must match exactly, including upper and lower case |
| host | the client's IP address, or `*` for any |
| operation | `Read`, `Write`, `Describe`, `IdempotentWrite`, … or `All` |
| permission type | `ALLOW` or `DENY` |

</details>

The user name is fixed when the client connects. With SASL it is the login name, so this repo's producer is `User:events-producer`. A client that doesn't log in is `User:ANONYMOUS`. With client certificates (mTLS) it comes from the certificate, which has [its own section](#6-user-name-from-a-certificate) because it goes wrong so often.

For every request, a part of the broker called the **authorizer** then decides, in this order:

1. A super user may do everything.
2. A matching `DENY` refuses, whatever else is allowed.
3. A matching `ALLOW` allows. `Read`, `Write`, `Delete` and `Alter` also allow `Describe`.
4. No matching rule means refused. The one exception is a resource without any ACLs on a broker with `allow.everyone.if.no.acl.found=true`.

---

<a id="2-three-permission-checks"></a>
## <span style="color:hsl(200,70%,45%)">2. 🚦 <a name="h-02-the-three-permission-checks-before-a-record-is-stored"><img src="images/icons/heading/authorization-errors/02-the-three-permission-checks-before-a-record-is-stored.svg" height="36" align="middle" alt="The three permission checks before a record is stored"></a></span>

An idempotent producer (the default) sends three kinds of request, and the broker checks each one:

<img src="images/diagrams/authorization-errors-01-the-three-permission-checks-before-a-record-is.jpg" width="716" alt="The three permission checks before a record is stored">

The refused request decides which exception you see:

<img src="images/tables/authorization-errors/the-refused-request-decides-which-exception-you-se.webp" width="700" alt="Table: The refused request decides which exception you see (Metadata or Produce, InitProducerId)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: The refused request decides which exception you see -->
| Refused request | Exception | What the producer does next |
|---|---|---|
| `Metadata` or `Produce` | `TopicAuthorizationException` | fails that send and carries on |
| `InitProducerId` | `ClusterAuthorizationException` | fails the waiting sends and asks for an ID again, without a pause |

</details>

If no ACL matches the user at all, both the metadata and the ID are refused. The sends then fail with `TopicAuthorizationException`, while the log also fills with `Cluster authorization failed`.

---

<a id="3-producer-id-refused"></a>
## <span style="color:hsl(0,75%,55%)">3. 🪪 <a name="h-03-the-producer-id-is-refused-clusterauthorizationexception"><img src="images/icons/heading/authorization-errors/03-the-producer-id-is-refused-clusterauthorizationexception.svg" height="36" align="middle" alt="The producer ID is refused: ClusterAuthorizationException"></a></span>

With `enable.idempotence=true` the broker recognises a retried batch and doesn't store it twice. For that it must know who sent the batch, so every producer carries a **producer ID** ([README §6](README.md#6-idempotent-producer)). It has to get one before it can send its first record. This error means the broker refused.

`acks=all` has nothing to do with it. Only idempotence makes a producer ask for an ID.

### <span style="color:hsl(0,65%,50%)">Why a cluster error, when the fix is a topic permission?</span>

The `InitProducerId` request names no topic, and the ID is valid for every topic in the cluster. So the broker reports a refusal as a cluster error. Originally the request needed a cluster permission too, `IdempotentWrite`. When idempotence became the default for all producers, `Write` on **any** topic became enough ([KIP-679](https://cwiki.apache.org/confluence/display/KAFKA/KIP-679%3A+Producer+will+enable+the+strongest+delivery+guarantee+by+default)). An app that sends records needs `Write` on its topic anyway, so normally nothing extra has to be granted.

### <span style="color:hsl(215,80%,55%)">The producer keeps asking until a broker says yes</span>

<img src="images/diagrams/authorization-errors-02-the-producer-keeps-asking-until-a-broker-says.jpg" width="1000" alt="The producer keeps asking until a broker says yes">

Each refusal logs this pair of lines at INFO (`TransactionManager`):

```text
Abortable authorization error: Cluster authorization failed..  Transition the producer state to ABORTABLE_ERROR
Transiting to abortable error state due to org.apache.kafka.common.errors.ClusterAuthorizationException: Cluster authorization failed.
```

The loop is over when the same client logs `ProducerId set to 6 with epoch 0`. No restart is needed: the same producer sends normally from then on.

Three things to know while it loops:

- A `send()` can also throw `KafkaException: Cannot execute transactional method because we are in an error state`. It is the same problem, although no transaction is involved. The line `Aborting producer batches due to fatal error` isn't fatal here either.
- There is no pause between two attempts, only the network round trip. In the lab, three stuck producers sent about 68,000 requests a second, used more than two CPU cores on the brokers and wrote about 80 MB of log each in 10 seconds. Don't leave it running.
- The broker's own log shows nothing at its normal level. It doesn't record refused ID requests below `TRACE`.

### <span style="color:hsl(280,65%,55%)">Why the error can appear long after startup</span>

The broker checks this permission only when a producer asks for an ID. The ID belongs to one producer object, which keeps it for as long as it lives, even when a send fails or times out. So a late error almost always means that **a new producer was created**, and each new producer is a new chance to be refused.

What creates a producer in a Spring Boot app, and what the log shows:

<img src="images/tables/authorization-errors/what-creates-a-producer-in-a-spring-boot-app-and-w.webp" width="700" alt="Table: What creates a producer in a Spring Boot app, and what the log shows (The first send() after the app started. Spring creates the producer then, not at startup, so the app starts cleanly, The instance …)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: What creates a producer in a Spring Boot app, and what the log shows -->
| What happened | In the log |
|---|---|
| The first `send()` after the app started. Spring creates the producer then, not at startup, so the app starts cleanly | `Instantiated an idempotent producer.` |
| The instance restarted, or another one was added | the app's startup lines |
| A second `KafkaTemplate` with its own settings was used for the first time. This app has two producers: one for library events, one for key routing | another `clientId` |
| Spring closed the old producer: `producerFactory.reset()`, `setMaxAge(…)` passed, or a send failed with `OutOfOrderSequenceException` | `Closing the Kafka producer…`, and for the exception `producer removed from cache` |
| `setProducerPerThread(true)` and a new thread sent | one `clientId` per thread |

</details>

Spring numbers its client IDs (`events-producer-producer-1`, `-2`, …), so a higher number is a newer producer.

One rare case involves no new producer. Some failed sends raise a counter next to the ID, the **epoch**. After 32,767 raises the producer drops its ID, logs `ProducerId set to -1 with epoch -1`, and asks for a new one ([README §14.12](README.md#14-12-producer-id-minus-one)).

---

<a id="4-topic-refused"></a>
## <span style="color:hsl(330,80%,55%)">4. 📨 <a name="h-04-the-topic-is-refused-topicauthorizationexception"><img src="images/icons/heading/authorization-errors/04-the-topic-is-refused-topicauthorizationexception.svg" height="36" align="middle" alt="The topic is refused: TopicAuthorizationException"></a></span>

```text
org.apache.kafka.common.errors.TopicAuthorizationException: Not authorized to access topics: [library-events]
```

Here the user may not look up the topic (`Describe`) or not write to it (`Write`). The client doesn't retry the send. Unlike the ID refusal, the broker logs each of these at INFO, with the user name it saw:

```text
Principal = User:writer is Denied operation = WRITE from host = 127.0.0.1 on resource = Topic:LITERAL:library-events for request = Produce with resourceRefCount = 1 based on rule DefaultDeny
```

<img src="images/tables/authorization-errors/the-topic-is-refused-topicauthorizationexception.webp" width="700" alt="Table: The topic is refused: TopicAuthorizationException (Describe: no ACL matches this user, Write on this topic only, for example it is granted on another topic)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: The topic is refused: TopicAuthorizationException -->
| What is missing | What you see |
|---|---|
| `Describe`: no ACL matches this user | Every send fails before a record leaves the app. The client warns `The metadata response from the cluster reported a recoverable issue … {library-events=TOPIC_AUTHORIZATION_FAILED}`, and the producer ID is refused too |
| `Write` on this topic only, for example it is granted on another topic | The producer gets its ID, then the broker refuses every record. Each failed send raises the epoch by one; the ID stays. The client itself logs nothing about it, but `KafkaTemplate` logs `Exception thrown when sending a message with key=…` at ERROR |

</details>

A producer that is already running recovers by itself once the permission is back.

---

<a id="5-always-or-sometimes"></a>
## <span style="color:hsl(35,85%,45%)">5. 🧭 <a name="h-05-does-it-fail-always-or-only-sometimes"><img src="images/icons/heading/authorization-errors/05-does-it-fail-always-or-only-sometimes.svg" height="36" align="middle" alt="Does it fail always, or only sometimes?"></a></span>

This question narrows down the cause faster than any other, for both errors.

**It always fails: the permission is missing.** Every broker refuses, after every restart. The usual reasons:

- The app logs in with a user that may only read, such as the consumers' user.
- The ACL is for a slightly different name. `User:Writer` is not `User:writer`, and a certificate's subject has to match character by character.
- The ACL allows only another host, or a `DENY` rule wins over it.

**It sometimes fails: the permission exists, but not everywhere or not all the time.** Look at which instances fail:

<img src="images/tables/authorization-errors/does-it-fail-always-or-only-sometimes.webp" width="700" alt="Table: Does it fail always, or only sometimes? (The same instance fails after every start, Random instances fail and stay failed until they restart, Several instances fail together, then all recover)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Does it fail always, or only sometimes? -->
| What you see | What differs | Typical reason |
|---|---|---|
| The same instance fails after every start | the **instance** | it uses another certificate or password, or its IP address isn't allowed |
| Random instances fail and stay failed until they restart | the **broker** | one broker has other values for `authorizer.class.name`, `super.users` or `ssl.principal.mapping.rules` |
| Several instances fail together, then all recover | the **time** | an ACL was deleted and created again, often during a deploy |

</details>

Why does one different broker look random? A new producer asks whichever broker it picks first. If that one refuses, it asks again at once, and often gets the same broker. In the lab, 12 producers started against two brokers of which one refused: 4 got their ID at the first attempt, 4 were refused once and then reached the other broker without losing a send, and 4 stayed on the refusing broker and lost every send.

When an ACL disappears for a while, the two errors appear side by side. Running producers already have an ID, so they get `TopicAuthorizationException` on each send. Producers created in the gap have none, so they get `ClusterAuthorizationException`.

---

<a id="6-user-name-from-a-certificate"></a>
## <span style="color:hsl(160,80%,38%)">6. 📜 <a name="h-06-the-user-name-from-a-client-certificate"><img src="images/icons/heading/authorization-errors/06-the-user-name-from-a-client-certificate.svg" height="36" align="middle" alt="The user name from a client certificate"></a></span>

This section is for clusters where apps log in with a certificate (mTLS). This repo's cluster uses a login name and password over TLS, so there the certificate plays no part in the user name.

With mTLS the broker uses the client's certificate twice. First it checks that a trusted authority signed it and that it is in date; a failure here is an `SslAuthenticationException`, and ACLs aren't involved yet. Then it turns the certificate's **subject** into the user name. Nothing else counts for the name: not the alternative names, the alias, the file name or `client.id`.

The broker setting `ssl.principal.mapping.rules` can shorten the subject:

<img src="images/tables/authorization-errors/the-broker-setting-ssl-principal-mapping-rules-can.webp" width="700" alt="Table: The broker setting ssl.principal.mapping.rules can shorten the subject (none (DEFAULT), RULE:^CN=([^,]+),.*$/$1/,DEFAULT)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: The broker setting ssl.principal.mapping.rules can shorten the subject -->
| Rule on the broker | User name for subject `CN=events-producer, OU=payments, O=Acme, L=London, C=GB` |
|---|---|
| none (`DEFAULT`) | `User:CN=events-producer,OU=payments,O=Acme,L=London,C=GB` |
| `RULE:^CN=([^,]+),.*$/$1/,DEFAULT` | `User:events-producer` |

</details>

Without a rule, the ACL must contain exactly that first text: CN first, no space after the commas. The trap is that the usual tools print the same subject in other forms, and an ACL copied from them never matches:

```text
keytool -list -v                                Owner: CN=events-producer, OU=payments, O=Acme, L=London, C=GB
openssl x509 -noout -subject                    subject=C=GB, L=London, O=Acme, OU=payments, CN=events-producer
openssl x509 -noout -subject -nameopt RFC2253   subject=CN=events-producer,OU=payments,O=Acme,L=London,C=GB    <- Kafka's form
```

Two more ways this goes wrong: a renewed certificate with a different subject is a different user and needs its own ACLs, and a broker with other mapping rules gives the same certificate another name.

---

<a id="7-find-the-cause"></a>
## <span style="color:hsl(130,60%,38%)">7. 🔎 <a name="h-07-find-the-cause-step-by-step"><img src="images/icons/heading/authorization-errors/07-find-the-cause-step-by-step.svg" height="36" align="middle" alt="Find the cause, step by step"></a></span>

1. **Is it still going on?** Look after the error for `ProducerId set to … with epoch 0` from the same `clientId`. If it is there, the producer got its ID and works again. If the pair of refusal lines goes on, it is stuck.
2. **Which exception do the sends fail with?** `ClusterAuthorizationException` means the broker matched the user for the topic, but found no usable `Write`: it is missing, or a `DENY` wins over it. `TopicAuthorizationException` together with refused IDs means no ACL matched the user at all, so check the exact name.
3. **Which user does the broker see?** For a topic refusal the broker log names it. For a certificate, print the name yourself, apply the mapping rules, and compare with the ACLs:

   ```bash
   openssl pkcs12 -in kafka-producer.p12 -nokeys -clcerts | openssl x509 -noout -subject -nameopt RFC2253
   kafka-acls --bootstrap-server … --command-config admin.properties --list --principal 'User:…'
   ```

4. **Which instances fail, and for how long?** Match the pattern with the [table in section 5](#5-always-or-sometimes).
5. **Why did the producer ask just then?** Look at the lines before the first refusal for a new producer ([section 3](#3-producer-id-refused)), and compare the time with restarts (on Cloud Foundry, `cf events <app>` lists them), deploys and ACL changes.
6. **Which broker refused?** In the app, set `org.apache.kafka.clients.producer.internals.Sender` to `DEBUG`: it logs `Sending transactional request InitProducerIdRequestData(…) to node …` for every attempt. On the brokers, the metric `kafka.network:type=RequestMetrics,name=ErrorsPerSec,request=InitProducerId,error=CLUSTER_AUTHORIZATION_FAILED` counts refusals.

If that isn't enough, set the broker logger `kafka.authorizer.logger` to `TRACE` on one broker for a short time. Every refused ID request then logs two lines with user and host: `IDEMPOTENT_WRITE` on the cluster, and `WRITE` on a topic called `hardcode`, which is only a placeholder for "any topic".

---

<a id="8-fix-it"></a>
## <span style="color:hsl(112,60%,42%)">8. 🔧 <a name="h-08-fix-it"><img src="images/icons/heading/authorization-errors/08-fix-it.svg" height="36" align="middle" alt="Fix it"></a></span>

Give the user `Write` and `Describe` on every topic the app sends to. `Write` already includes `Describe`; naming both only makes the intent visible. That one grant fixes both errors:

```bash
kafka-acls --bootstrap-server … --command-config admin.properties --add \
  --allow-principal User:events-producer --operation Write --operation Describe \
  --topic library-events --topic key-routing
```

Running producers pick it up on their own, including those stuck asking for an ID.

If it fails only sometimes, also remove the difference:

- **Instance:** use the same user on every instance, and don't tie the ACL to an IP address.
- **Broker:** make the security settings the same on every broker. `IdempotentWrite` on the cluster helps until then if a broker wrongly refuses "`Write` on any topic", because it is checked separately.
- **Time:** add the new ACL before removing the old one, and finish ACL changes before restarting the app.

Don't grant only `IdempotentWrite`. The producer then gets its ID, and every send still fails with `TopicAuthorizationException`.

---

<a id="9-what-was-tested"></a>
## <span style="color:hsl(10,70%,50%)">9. 🧪 <a name="h-09-what-was-tested"><img src="images/icons/heading/authorization-errors/09-what-was-tested.svg" height="36" align="middle" alt="What was tested"></a></span>

Every behaviour described here was run against Kafka 4.2.2 brokers with ACLs, twice (as of 2026): with kafka-clients 3.9.2, and with kafka-clients 4.2.2 and Spring Kafka 4.1.2, the versions this app uses. Both clients behaved the same. The numbers above are from the 4.2.2 run.

Two statements come from reading the kafka-clients 4.2.2 and Spring Kafka 4.1.2 source and not from a 4.2.2 run: the epoch limit (observed with 3.9.2) and the list of what creates a new producer.

The script, all results and the original log lines are in the [lab](lab/README.md).
