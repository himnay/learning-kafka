package com.learnkafka.producer;

import com.learnkafka.avro.LibraryEventAvro;
import com.learnkafka.domain.LibraryEvent;
import com.learnkafka.mapper.LibraryEventAvroMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Publishes library events as Avro (KafkaAvroSerializer + Confluent Schema Registry).
 * The REST layer works with the validated domain records; the mapper turns them into the
 * generated Avro classes just before sending.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class LibraryEventProducer {

    public static final String TOPIC = "library-events";

    private final KafkaTemplate<Integer, LibraryEventAvro> kafkaTemplate;

    /**
     * Async send to the template's default topic; the result is only logged. No endpoint uses it:
     * it is here to compare with the two sends below.
     */
    public CompletableFuture<SendResult<Integer, LibraryEventAvro>> sendLibraryEvent(LibraryEvent libraryEvent) {
        var key   = libraryEvent.libraryEventId();
        var value = LibraryEventAvroMapper.toAvro(libraryEvent);
        return kafkaTemplate.sendDefault(key, value)
                .whenComplete((result, ex) -> logOutcome(key, value, result, ex));
    }

    /**
     * Async send of an explicit ProducerRecord, which can carry headers. The REST endpoints use this one.
     */
    public CompletableFuture<SendResult<Integer, LibraryEventAvro>> sendLibraryEventWithHeaders(LibraryEvent libraryEvent) {
        var key            = libraryEvent.libraryEventId();
        var value          = LibraryEventAvroMapper.toAvro(libraryEvent);
        var producerRecord = buildProducerRecord(key, value);
        return kafkaTemplate.send(producerRecord)
                .whenComplete((result, ex) -> logOutcome(key, value, result, ex));
    }

    /**
     * Synchronous send: blocks until the broker acknowledges, for at most 1 second. For callers that must
     * know the outcome before they answer. No endpoint uses it.
     */
    public SendResult<Integer, LibraryEventAvro> sendLibraryEventSynchronous(LibraryEvent libraryEvent)
            throws ExecutionException, InterruptedException, TimeoutException {
        var key   = libraryEvent.libraryEventId();
        var value = LibraryEventAvroMapper.toAvro(libraryEvent);
        return kafkaTemplate.sendDefault(key, value).get(1, TimeUnit.SECONDS);
    }

    private ProducerRecord<Integer, LibraryEventAvro> buildProducerRecord(Integer key, LibraryEventAvro value) {
        List<Header> headers = List.of(new RecordHeader("event-source", "scanner".getBytes(StandardCharsets.UTF_8)));
        return new ProducerRecord<>(TOPIC, null, key, value, headers);
    }

    private static void logOutcome(Integer key, LibraryEventAvro value,
                                   SendResult<Integer, LibraryEventAvro> result, Throwable ex) {
        if (ex != null) {
            log.error("Failed to send message [key={}] : {}", key, ex.getMessage(), ex);
        } else {
            log.info("Sent [key={}, partition={}] value={}", key, result.getRecordMetadata().partition(), value);
        }
    }
}
