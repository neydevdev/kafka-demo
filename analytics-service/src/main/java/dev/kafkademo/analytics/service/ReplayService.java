package dev.kafkademo.analytics.service;

import dev.kafkademo.analytics.dto.ReplayFrom;
import dev.kafkademo.analytics.dto.ReplayRequest;
import dev.kafkademo.analytics.dto.ReplayResponse;
import dev.kafkademo.analytics.exception.InvalidReplayRequestException;
import dev.kafkademo.analytics.exception.ReplayFailedException;
import dev.kafkademo.analytics.listener.OrderPlacedListener;
import dev.kafkademo.analytics.repository.OrderFactRepository;
import dev.kafkademo.events.Topics;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupNotEmptyException;
import org.apache.kafka.common.errors.UnknownMemberIdException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Rebuilds the read model from the log. Kafka still has the events after they were consumed, so
 * replay is: stop the listener, delete the rows the replay will write again, rewind the group's
 * committed offsets, start the listener.
 */
@Service
public class ReplayService {

    private static final Logger log = LoggerFactory.getLogger(ReplayService.class);
    private static final Duration ADMIN_TIMEOUT = Duration.ofSeconds(15);
    private static final int OFFSET_RESET_ATTEMPTS = 30;
    private static final Duration OFFSET_RESET_PAUSE = Duration.ofMillis(500);

    private final KafkaListenerEndpointRegistry registry;
    private final Admin admin;
    private final OrderFactRepository repository;
    private final String groupId;

    public ReplayService(
            KafkaListenerEndpointRegistry registry,
            Admin admin,
            OrderFactRepository repository,
            @Value("${spring.kafka.consumer.group-id}") String groupId) {
        this.registry = registry;
        this.admin = admin;
        this.repository = repository;
        this.groupId = groupId;
    }

    @Transactional
    public ReplayResponse replay(ReplayRequest request) {
        if (request.from() == ReplayFrom.TIMESTAMP && request.timestamp() == null) {
            throw new InvalidReplayRequestException("timestamp is required when from=TIMESTAMP");
        }
        MessageListenerContainer container = listenerContainer();
        container.stop();
        try {
            Map<TopicPartition, Long> restartAt = restartOffsets(request);
            long deleted =
                    request.from() == ReplayFrom.BEGINNING
                            ? repository.deleteAll()
                            : repository.deleteFromOffsets(byPartitionNumber(restartAt));
            resetGroupOffsets(restartAt);
            log.info(
                    "REPLAY from={} timestamp={} rowsDeleted={} restartAt={}",
                    request.from(),
                    request.timestamp(),
                    deleted,
                    restartAt);
            return new ReplayResponse(
                    groupId, request.from(), deleted, byPartitionNumber(restartAt));
        } finally {
            container.start();
        }
    }

    private MessageListenerContainer listenerContainer() {
        MessageListenerContainer container =
                registry.getListenerContainer(OrderPlacedListener.LISTENER_ID);
        if (container == null) {
            throw new IllegalStateException(
                    "No listener container " + OrderPlacedListener.LISTENER_ID);
        }
        return container;
    }

    private Map<TopicPartition, Long> restartOffsets(ReplayRequest request) {
        List<TopicPartition> partitions = partitions();
        Map<TopicPartition, Long> earliest = listOffsets(partitions, OffsetSpec.earliest());
        if (request.from() == ReplayFrom.BEGINNING) {
            return earliest;
        }
        Map<TopicPartition, Long> latest = listOffsets(partitions, OffsetSpec.latest());
        Map<TopicPartition, Long> atTime =
                listOffsets(
                        partitions, OffsetSpec.forTimestamp(request.timestamp().toEpochMilli()));
        Map<TopicPartition, Long> restartAt = new HashMap<>();
        for (TopicPartition partition : partitions) {
            long offset = atTime.get(partition);
            // -1: no record at or after the timestamp in this partition, nothing to replay there.
            restartAt.put(partition, offset < 0 ? latest.get(partition) : offset);
        }
        return restartAt;
    }

    private List<TopicPartition> partitions() {
        return await(
                        admin.describeTopics(List.of(Topics.ORDERS_PLACED)).allTopicNames(),
                        "describe " + Topics.ORDERS_PLACED,
                        ADMIN_TIMEOUT)
                .get(Topics.ORDERS_PLACED)
                .partitions()
                .stream()
                .map(info -> new TopicPartition(Topics.ORDERS_PLACED, info.partition()))
                .toList();
    }

    private Map<TopicPartition, Long> listOffsets(
            List<TopicPartition> partitions, OffsetSpec spec) {
        Map<TopicPartition, OffsetSpec> query = new HashMap<>();
        partitions.forEach(partition -> query.put(partition, spec));
        Map<TopicPartition, ListOffsetsResultInfo> result =
                await(admin.listOffsets(query).all(), "list offsets", ADMIN_TIMEOUT);
        Map<TopicPartition, Long> offsets = new HashMap<>();
        result.forEach((partition, info) -> offsets.put(partition, info.offset()));
        return offsets;
    }

    /**
     * Commits the restart offsets for the group. The broker only allows this once the group has no
     * active members, which can take a moment after the listener stops.
     */
    private void resetGroupOffsets(Map<TopicPartition, Long> restartAt) {
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        restartAt.forEach(
                (partition, offset) -> offsets.put(partition, new OffsetAndMetadata(offset)));
        for (int attempt = 1; ; attempt++) {
            try {
                await(
                        admin.alterConsumerGroupOffsets(groupId, offsets).all(),
                        "reset offsets of " + groupId,
                        ADMIN_TIMEOUT);
                return;
            } catch (ReplayFailedException e) {
                if (!groupStillActive(e.getCause()) || attempt == OFFSET_RESET_ATTEMPTS) {
                    throw e;
                }
                pause(OFFSET_RESET_PAUSE);
            }
        }
    }

    /** True for the errors the broker returns while stopped members are still leaving. */
    static boolean groupStillActive(Throwable cause) {
        return cause instanceof GroupNotEmptyException || cause instanceof UnknownMemberIdException;
    }

    /** Waits for an admin call; every failure becomes a ReplayFailedException with the cause. */
    static <T> T await(KafkaFuture<T> future, String action, Duration timeout) {
        try {
            return future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            throw new ReplayFailedException("Could not " + action, e.getCause());
        } catch (TimeoutException e) {
            throw new ReplayFailedException("Timed out trying to " + action, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ReplayFailedException("Interrupted while trying to " + action, e);
        }
    }

    static void pause(Duration duration) {
        try {
            Thread.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ReplayFailedException("Interrupted while waiting for the group to empty", e);
        }
    }

    private static TreeMap<Integer, Long> byPartitionNumber(Map<TopicPartition, Long> offsets) {
        TreeMap<Integer, Long> result = new TreeMap<>();
        offsets.forEach((partition, offset) -> result.put(partition.partition(), offset));
        return result;
    }
}
