package dev.kafkademo.dlq.service;

import dev.kafkademo.dlq.dto.DeadLetterResponse;
import dev.kafkademo.dlq.dto.DeadLetterStatus;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Optional;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

/** Reads the headers Spring Kafka writes on a dead letter. Plain Java, no side effects. */
@Component
public class DeadLetterMapper {

    private final PayloadDecoder decoder;

    public DeadLetterMapper(PayloadDecoder decoder) {
        this.decoder = decoder;
    }

    public DeadLetterResponse toResponse(
            ConsumerRecord<String, byte[]> record, DeadLetterStatus status) {
        Headers headers = record.headers();
        String originalTopic = text(headers, KafkaHeaders.ORIGINAL_TOPIC);
        Optional<String> payload =
                decoder.toJson(
                        originalTopic == null ? record.topic() : originalTopic,
                        headers,
                        record.value());
        String exception = text(headers, KafkaHeaders.EXCEPTION_CAUSE_FQCN);
        return new DeadLetterResponse(
                record.partition(),
                record.offset(),
                record.key(),
                Instant.ofEpochMilli(record.timestamp()),
                originalTopic,
                Optional.ofNullable(bytes(headers, KafkaHeaders.ORIGINAL_PARTITION))
                        .filter(b -> b.length == Integer.BYTES)
                        .map(b -> ByteBuffer.wrap(b).getInt())
                        .orElse(null),
                Optional.ofNullable(bytes(headers, KafkaHeaders.ORIGINAL_OFFSET))
                        .filter(b -> b.length == Long.BYTES)
                        .map(b -> ByteBuffer.wrap(b).getLong())
                        .orElse(null),
                exception == null ? text(headers, KafkaHeaders.EXCEPTION_FQCN) : exception,
                text(headers, KafkaHeaders.EXCEPTION_MESSAGE),
                payload.isPresent(),
                payload.orElse(null),
                status);
    }

    static String text(Headers headers, String name) {
        byte[] value = bytes(headers, name);
        return value == null ? null : new String(value, StandardCharsets.UTF_8);
    }

    private static byte[] bytes(Headers headers, String name) {
        Header header = headers.lastHeader(name);
        return header == null ? null : header.value();
    }
}
