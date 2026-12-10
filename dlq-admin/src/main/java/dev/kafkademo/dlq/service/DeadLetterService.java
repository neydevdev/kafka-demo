package dev.kafkademo.dlq.service;

import dev.kafkademo.dlq.dto.DeadLetterActionResponse;
import dev.kafkademo.dlq.dto.DeadLetterResponse;
import dev.kafkademo.dlq.dto.DeadLetterStatus;
import dev.kafkademo.dlq.dto.DeadLettersResponse;
import dev.kafkademo.dlq.exception.DeadLetterAlreadyHandledException;
import dev.kafkademo.dlq.exception.DeadLetterNotFoundException;
import dev.kafkademo.dlq.exception.UndecodablePayloadException;
import dev.kafkademo.dlq.repository.DeadLetterActionRepository;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * The operator's view of the dead-letter topic. Kafka records cannot be changed or removed one by
 * one, so "replayed" and "discarded" live in Postgres next to the partition and offset they refer
 * to, and each record can be acted on once.
 */
@Service
public class DeadLetterService {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterService.class);

    private final DeadLetterReader reader;
    private final DeadLetterMapper mapper;
    private final DeadLetterReplayer replayer;
    private final DeadLetterActionRepository actions;

    public DeadLetterService(
            DeadLetterReader reader,
            DeadLetterMapper mapper,
            DeadLetterReplayer replayer,
            DeadLetterActionRepository actions) {
        this.reader = reader;
        this.mapper = mapper;
        this.replayer = replayer;
        this.actions = actions;
    }

    @Transactional(readOnly = true)
    public DeadLettersResponse list(DeadLetterStatus status) {
        Map<String, DeadLetterStatus> handled = actions.statuses();
        List<DeadLetterResponse> deadLetters =
                reader.readAll().stream()
                        .map(
                                record ->
                                        mapper.toResponse(
                                                record,
                                                handled.getOrDefault(
                                                        DeadLetterActionRepository.key(
                                                                record.partition(),
                                                                record.offset()),
                                                        DeadLetterStatus.PENDING)))
                        .filter(deadLetter -> status == null || deadLetter.status() == status)
                        .toList();
        return new DeadLettersResponse(reader.topic(), deadLetters.size(), deadLetters);
    }

    @Transactional(readOnly = true)
    public DeadLetterResponse get(int partition, long offset) {
        ConsumerRecord<String, byte[]> record = find(partition, offset);
        return mapper.toResponse(
                record, actions.status(partition, offset).orElse(DeadLetterStatus.PENDING));
    }

    /**
     * Publishes the original bytes back to the topic the event came from. The claim row and the
     * publish share one transaction: if Kafka does not acknowledge, the claim rolls back and the
     * replay can be tried again.
     */
    @Transactional
    public DeadLetterActionResponse replay(int partition, long offset) {
        ConsumerRecord<String, byte[]> record = find(partition, offset);
        DeadLetterResponse deadLetter = mapper.toResponse(record, DeadLetterStatus.PENDING);
        if (!deadLetter.decodable()) {
            throw new UndecodablePayloadException(partition, offset);
        }
        claim(partition, offset, DeadLetterStatus.REPLAYED);
        RecordMetadata sent = replayer.replay(record, deadLetter.originalTopic());
        actions.recordTarget(partition, offset, sent.topic(), sent.partition(), sent.offset());
        log.info(
                "REPLAYED dlt={}@{} to={} partition={} offset={}",
                partition,
                offset,
                sent.topic(),
                sent.partition(),
                sent.offset());
        return new DeadLetterActionResponse(
                partition,
                offset,
                DeadLetterStatus.REPLAYED,
                sent.topic(),
                sent.partition(),
                sent.offset());
    }

    @Transactional
    public DeadLetterActionResponse discard(int partition, long offset) {
        find(partition, offset);
        claim(partition, offset, DeadLetterStatus.DISCARDED);
        log.info("DISCARDED dlt={}@{}", partition, offset);
        return new DeadLetterActionResponse(
                partition, offset, DeadLetterStatus.DISCARDED, null, null, null);
    }

    private ConsumerRecord<String, byte[]> find(int partition, long offset) {
        return reader.read(partition, offset)
                .orElseThrow(() -> new DeadLetterNotFoundException(partition, offset));
    }

    private void claim(int partition, long offset, DeadLetterStatus action) {
        if (!actions.claim(partition, offset, action)) {
            DeadLetterStatus existing =
                    actions.status(partition, offset).orElse(DeadLetterStatus.PENDING);
            throw new DeadLetterAlreadyHandledException(
                    partition, offset, existing.name().toLowerCase(Locale.ROOT));
        }
    }
}
