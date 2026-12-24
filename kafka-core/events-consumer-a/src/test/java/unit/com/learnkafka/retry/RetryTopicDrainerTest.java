package com.learnkafka.retry;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("RetryTopicDrainer: its own consumer settings")
class RetryTopicDrainerTest {

    @Test
    @DisplayName("the drain consumer never auto-commits and reads committed records only, whatever the shared config says")
    void drainConsumer_pinsCommitAndIsolationSettings() {
        assertThat(RetryTopicDrainer.readerProperties())
                .containsEntry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
                .containsEntry(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed")
                .containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "50");
    }
}
