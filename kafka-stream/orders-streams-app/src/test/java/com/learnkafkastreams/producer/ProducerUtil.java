package com.learnkafkastreams.producer;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.security.scram.ScramLoginModule;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Map;
import java.util.concurrent.ExecutionException;

/**
 * Synchronous sender behind the two seeding mains. Uses the same connection settings and environment
 * variables as the application: SASL_SSL with SCRAM-SHA-512 and the dev truststore. Run the mains from
 * the module directory, or set KAFKA_TRUSTSTORE.
 */
@Slf4j
public class ProducerUtil {

    private static final KafkaProducer<String, String> PRODUCER = new KafkaProducer<>(Map.of(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL",
            SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG,
                    env("KAFKA_TRUSTSTORE", "../../kafka-core/certs/kafka.truststore.p12"),
            SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, env("KAFKA_TRUSTSTORE_PASSWORD", "kafka-dev-secret"),
            SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, "PKCS12",
            SaslConfigs.SASL_MECHANISM, "SCRAM-SHA-512",
            SaslConfigs.SASL_JAAS_CONFIG, ScramLoginModule.class.getName()
                    + " required username=\"" + env("KAFKA_USERNAME", "orders-streams")
                    + "\" password=\"" + env("KAFKA_PASSWORD", "orders-streams-secret") + "\";",
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName(),
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName(),
            ProducerConfig.COMPRESSION_TYPE_CONFIG, "zstd"
    ));

    static {
        Runtime.getRuntime().addShutdownHook(new Thread(PRODUCER::close, "kafka-producer-shutdown"));
    }

    /** Sends one record and waits for the acknowledgement; throws if the broker did not accept it. */
    public static RecordMetadata publishMessageSync(String topicName, String key, String message)
            throws ExecutionException, InterruptedException {
        var producerRecord = new ProducerRecord<>(topicName, key, message);
        log.info("Publishing: {}", producerRecord);
        return PRODUCER.send(producerRecord).get();
    }

    private static String env(String name, String defaultValue) {
        return System.getenv().getOrDefault(name, defaultValue);
    }

    private ProducerUtil() {
    }
}
