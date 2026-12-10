package dev.kafkademo.dlq.service;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class DeadLetterReplayerTest {

    @Test
    void dropsFailureAndRetryBookkeepingButKeepsBusinessHeaders() {
        assertThat(DeadLetterReplayer.isKept("kafka_exception-message")).isFalse();
        assertThat(DeadLetterReplayer.isKept("kafka_original-topic")).isFalse();
        assertThat(DeadLetterReplayer.isKept("retry_topic-attempts")).isFalse();
        assertThat(DeadLetterReplayer.isKept("traceparent")).isTrue();
    }
}
