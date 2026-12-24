package com.learnkafkastreams.util;

import com.learnkafkastreams.domain.Order;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

import java.time.Instant;
import java.time.ZoneOffset;

/**
 * Event time: windows are built from the time the order was placed, not from when Kafka received it.
 * An order without that time gets the partition's current stream time, or, when it is the partition's
 * first record (partitionTime is -1), its Kafka timestamp. Kafka Streams drops records whose
 * timestamp is negative.
 */
@Slf4j
public class OrderTimeStampExtractor implements TimestampExtractor {

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        var orderRecord = (Order) record.value();
        if (orderRecord != null && orderRecord.orderedDateTime() != null) {
            var timestamp = orderRecord.orderedDateTime();
            var epochMilli = timestamp.toInstant(ZoneOffset.UTC).toEpochMilli();
            log.debug("Extracted timestamp={} epochMilli={}", timestamp, epochMilli);
            return epochMilli;
        }
        long fallback = partitionTime >= 0 ? partitionTime : record.timestamp();
        if (orderRecord != null) {   // a null order is logged and skipped by the topology
            log.warn("Order without orderedDateTime, using {} instead: partition={} offset={} key={}",
                    Instant.ofEpochMilli(fallback), record.partition(), record.offset(), record.key());
        }
        return fallback;
    }
}
