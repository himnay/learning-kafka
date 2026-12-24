#!/usr/bin/env bash
# Reproduces the tests behind ../authorization-errors.md: an idempotent producer with this app's producer settings,
# against real Apache Kafka 4.2.2 brokers with ACLs (KRaft; SASL/PLAIN, or mTLS with a client certificate).
# Results: README.md. The producer runs on kafka-clients 3.9.2 and Spring Kafka 3.3.16; for this repo's versions:
#   KAFKA_CLIENTS=4.2.2 SPRING_KAFKA=4.1.2 bash lab.sh
# Needs JDK 27, Maven, free localhost ports 49600-49830.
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
# the producers' versions (Spring Kafka 3.3.16 asks for kafka-clients 3.8.1; the direct dependency wins)
KAFKA_CLIENTS=${KAFKA_CLIENTS:-3.9.2}
SPRING_KAFKA=${SPRING_KAFKA:-3.3.16}
deps client "<dependency><groupId>org.apache.kafka</groupId><artifactId>kafka-clients</artifactId><version>$KAFKA_CLIENTS</version></dependency>
    <dependency><groupId>org.springframework.kafka</groupId><artifactId>spring-kafka</artifactId><version>$SPRING_KAFKA</version></dependency>"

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
