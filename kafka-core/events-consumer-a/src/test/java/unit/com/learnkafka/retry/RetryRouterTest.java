package com.learnkafka.retry;

import com.learnkafka.retry.RetryRouter.Route;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.hibernate.exception.JDBCConnectionException;
import org.springframework.core.log.LogAccessor;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.transaction.CannotCreateTransactionException;

import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.support.KafkaUtils;
import org.springframework.kafka.support.SendResult;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.SerializationUtils;

import java.io.IOException;
import java.net.ServerSocket;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.stream.StreamSupport;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@DisplayName("RetryRouter: retry topic or DLT, decided by the retry-attempt header")
class RetryRouterTest {

    private static final String MAIN = "library-events";
    private static final String RETRY = "library-events.retry";
    private static final String DLT = "library-events.DLT";

    @Mock
    KafkaOperations<Object, Object> template;

    RetryRouter router;

    @BeforeEach
    void setUp() {
        var properties = new RetryProperties(RETRY, "library-events-retry-group", Duration.ofSeconds(30), 3, Duration.ofMinutes(1), Duration.ofSeconds(30));
        router = new RetryRouter(template, properties, DLT);
    }

    @Test
    @DisplayName("First recoverable failure on the main topic: retry topic, same partition, retry-attempt 1")
    void firstRecoverableFailure_goesToRetryTopicWithAttemptOne() {
        stubSend();

        router.accept(record(MAIN, null), null, new RecoverableDataAccessException("db down"));

        var sent = sent();
        assertThat(sent.topic()).isEqualTo(RETRY);
        assertThat(sent.partition()).isEqualTo(2);
        assertThat(attemptValues(sent)).containsExactly("1");
    }

    @Test
    @DisplayName("Each hop replaces retry-attempt instead of adding a second value")
    void attemptHeaderIsReplacedNotAppended() {
        stubSend();

        router.accept(record(RETRY, "2"), null, new RecoverableDataAccessException("db down"));

        var sent = sent();
        assertThat(sent.topic()).isEqualTo(RETRY);
        assertThat(attemptValues(sent)).containsExactly("3");
    }

    @Test
    @DisplayName("A record that has used all its attempts goes to the DLT and keeps its final count")
    void exhaustedAttempts_goToDlt() {
        stubSend();

        router.accept(record(RETRY, "3"), null, new RecoverableDataAccessException("db down"));

        var sent = sent();
        assertThat(sent.topic()).isEqualTo(DLT);
        assertThat(sent.partition()).isEqualTo(2);
        assertThat(attemptValues(sent)).containsExactly("3");
    }

    @Test
    @DisplayName("A non-recoverable failure goes to the DLT at once, without a retry-attempt header")
    void nonRecoverable_goesToDltAtOnce() {
        stubSend();

        router.accept(record(MAIN, null), null,
                new ListenerExecutionFailedException("listener failed", new IllegalArgumentException("bad")));

        var sent = sent();
        assertThat(sent.topic()).isEqualTo(DLT);
        assertThat(attemptValues(sent)).isEmpty();
    }

    @Test
    @DisplayName("RecoverableDataAccessException counts wherever it sits in the cause chain")
    void recoverableIsFoundAnywhereInTheCauseChain() {
        var wrapped = new ListenerExecutionFailedException("listener failed",
                new RuntimeException(new RecoverableDataAccessException("db down")));

        assertThat(router.route(record(MAIN, null), wrapped)).isEqualTo(Route.RETRY);
    }

    @Test
    @DisplayName("PostgreSQL down while the JPA transaction starts (Hikari times out) is recoverable")
    void databaseDownWhenTheTransactionStarts_isRecoverable() {
        var outage = new CannotCreateTransactionException("Could not open JPA EntityManager for transaction",
                new JDBCConnectionException("Unable to acquire JDBC Connection",
                        new SQLTransientConnectionException("HikariPool-1 - Connection is not available, request timed out after 2000ms")));

        assertThat(router.route(record(MAIN, null), outage)).isEqualTo(Route.RETRY);
    }

    @Test
    @DisplayName("No connection from the pool for a plain JDBC call is recoverable")
    void noConnectionFromThePool_isRecoverable() {
        var outage = new CannotGetJdbcConnectionException("Failed to obtain JDBC Connection",
                new SQLTransientConnectionException("HikariPool-1 - Connection is not available"));

        assertThat(router.route(record(MAIN, null), outage)).isEqualTo(Route.RETRY);
    }

    @Test
    @DisplayName("A transient data access failure (e.g. a query timeout) is recoverable")
    void transientDataAccessFailure_isRecoverable() {
        assertThat(router.route(record(MAIN, null), new QueryTimeoutException("statement timeout"))).isEqualTo(Route.RETRY);
    }

    @Test
    @DisplayName("A constraint violation is not recoverable: retrying can never succeed")
    void constraintViolation_isNotRecoverable() {
        assertThat(router.route(record(MAIN, null), new DataIntegrityViolationException("duplicate key")))
                .isEqualTo(Route.DLT);
    }

    @Test
    @DisplayName("A retry-attempt value that is not a number counts as no attempt yet")
    void malformedHeader_countsAsFirstHop() {
        stubSend();
        var record = record(RETRY, "abc");

        router.accept(record, null, new RecoverableDataAccessException("db down"));

        assertThat(RetryRouter.attemptOf(record)).isZero();
        assertThat(attemptValues(sent())).containsExactly("1");
    }

    @Test
    @DisplayName("A negative retry-attempt counts as no attempt yet, not as extra attempts")
    void negativeHeader_countsAsNoAttempt() {
        stubSend();

        router.accept(record(RETRY, "-5"), null, new RecoverableDataAccessException("db down"));

        assertThat(attemptValues(sent())).containsExactly("1");
    }

    @Test
    @DisplayName("A huge retry-attempt can't overflow into more retries: it goes to the DLT")
    void hugeHeader_goesToDlt() {
        stubSend();

        router.accept(record(RETRY, String.valueOf(Integer.MAX_VALUE)), null, new RecoverableDataAccessException("db down"));

        assertThat(sent().topic()).isEqualTo(DLT);
    }

    @Test
    @DisplayName("A main-topic record that still carries retry-attempt (re-driven from the DLT) starts again at 1")
    void mainTopicRecordWithStaleHeader_startsAgainAtOne() {
        stubSend();

        router.accept(record(MAIN, "3"), null, new RecoverableDataAccessException("db down"));

        var sent = sent();
        assertThat(sent.topic()).isEqualTo(RETRY);
        assertThat(attemptValues(sent)).containsExactly("1");
    }

    @Test
    @DisplayName("Schema Registry down: a good record goes to the retry topic with its original bytes, not to the DLT")
    void registryUnreachable_goesToRetryTopicWithOriginalBytes() throws Exception {
        stubSend();
        byte[] goodRecord = {0, 0, 0, 0, 1, 2, 3};   // magic byte, schema id 1, payload
        var record = recordReadWith("http://localhost:" + closedPort(), goodRecord);

        router.accept(record, null, deserializationFailureOf(record));

        var sent = sent();
        assertThat(sent.topic()).isEqualTo(RETRY);
        assertThat(sent.value()).isEqualTo(goodRecord);
        assertThat(attemptValues(sent)).containsExactly("1");
    }

    @Test
    @DisplayName("Schema Registry answering 5xx is an outage too; an unknown schema id (404) is a bad record")
    void registryAnswers_5xxIsAnOutage_404IsNot() {
        assertThat(router.route(record(MAIN, null), new SerializationException("Error retrieving Avro value schema for id 1",
                new RestClientException("Internal error", 500, 50001)))).isEqualTo(Route.RETRY);
        assertThat(router.route(record(MAIN, null), new SerializationException("Error retrieving Avro value schema for id 1",
                new RestClientException("Schema not found", 404, 40403)))).isEqualTo(Route.DLT);
    }

    @Test
    @DisplayName("Bytes that are not Avro, and a truncated Avro payload (an EOFException), are bad records: DLT")
    void badBytes_goToDlt() throws Exception {
        String registryUrl = "mock://retry-router-test";
        byte[] valid;
        try (var serializer = new KafkaAvroSerializer()) {
            serializer.configure(Map.of("schema.registry.url", registryUrl), false);
            valid = serializer.serialize(MAIN, "a string long enough to cut in half");
        }
        byte[] truncated = Arrays.copyOf(valid, valid.length / 2);

        for (byte[] bad : List.of("not avro".getBytes(UTF_8), truncated)) {
            var failure = deserializationFailureOf(recordReadWith(registryUrl, bad));
            assertThat(router.route(record(MAIN, null), failure)).isEqualTo(Route.DLT);
        }
    }

    /** What the consumer hands to the listener container when the value can't be deserialized. */
    private static ConsumerRecord<Object, Object> recordReadWith(String registryUrl, byte[] value) {
        var headers = new RecordHeaders();
        try (var deserializer = new ErrorHandlingDeserializer<>(new KafkaAvroDeserializer())) {
            deserializer.configure(Map.of("schema.registry.url", registryUrl), false);
            assertThat(deserializer.deserialize(MAIN, headers, value)).isNull();
        }
        return new ConsumerRecord<>(MAIN, 2, 42L, ConsumerRecord.NO_TIMESTAMP, TimestampType.NO_TIMESTAMP_TYPE,
                ConsumerRecord.NULL_SIZE, ConsumerRecord.NULL_SIZE, 7, null, headers, Optional.empty());
    }

    private static DeserializationException deserializationFailureOf(ConsumerRecord<?, ?> record) {
        return SerializationUtils.getExceptionFromHeader(record, KafkaUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER,
                new LogAccessor(RetryRouterTest.class));
    }

    private static int closedPort() throws IOException {
        try (var socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private void stubSend() {
        when(template.send(any(ProducerRecord.class))).thenAnswer(invocation -> {
            ProducerRecord<Object, Object> out = invocation.getArgument(0);
            var metadata = new RecordMetadata(new TopicPartition(out.topic(), out.partition()), 0, 0, 0L, 0, 0);
            return CompletableFuture.completedFuture(new SendResult<>(out, metadata));
        });
    }

    @SuppressWarnings("unchecked")
    private ProducerRecord<Object, Object> sent() {
        ArgumentCaptor<ProducerRecord<Object, Object>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(template).send(captor.capture());
        return captor.getValue();
    }

    private static ConsumerRecord<Object, Object> record(String topic, String attempt) {
        var headers = new RecordHeaders();
        if (attempt != null) {
            headers.add(RetryRouter.ATTEMPT_HEADER, attempt.getBytes(UTF_8));
        }
        return new ConsumerRecord<>(topic, 2, 42L, ConsumerRecord.NO_TIMESTAMP, TimestampType.NO_TIMESTAMP_TYPE,
                ConsumerRecord.NULL_SIZE, ConsumerRecord.NULL_SIZE, 7, "payload", headers, Optional.empty());
    }

    private static List<String> attemptValues(ProducerRecord<?, ?> record) {
        return StreamSupport.stream(record.headers().headers(RetryRouter.ATTEMPT_HEADER).spliterator(), false)
                .map(header -> new String(header.value(), UTF_8))
                .toList();
    }
}
