package dev.kafkademo.kafka;

import java.util.Collection;
import java.util.List;
import java.util.function.Predicate;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;

/**
 * Logs every rebalance and keeps {@link ConsumptionStats} in step with the partitions this instance
 * owns. Watching these lines while instances join or leave is the consumer group demo.
 */
public final class RebalanceTracker implements ConsumerAwareRebalanceListener {

    private static final Logger log = LoggerFactory.getLogger(RebalanceTracker.class);

    private final ConsumptionStats stats;
    private final Predicate<String> trackedTopic;

    /** Tracks the partitions of every topic the instance consumes. */
    public RebalanceTracker(ConsumptionStats stats) {
        this(stats, topic -> true);
    }

    /**
     * Tracks only topics that match, so helper topics such as retry topics do not show up as
     * partitions this instance owns.
     */
    public RebalanceTracker(ConsumptionStats stats, Predicate<String> trackedTopic) {
        this.stats = stats;
        this.trackedTopic = trackedTopic;
    }

    @Override
    public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> assigned) {
        List<TopicPartition> partitions = tracked(assigned);
        if (partitions.isEmpty()) {
            return;
        }
        stats.partitionsAssigned(partitions);
        log.info(
                "REBALANCE assigned={} nowOwns={}",
                partitions,
                stats.snapshot().assignedPartitions());
    }

    @Override
    public void onPartitionsRevokedAfterCommit(
            Consumer<?, ?> consumer, Collection<TopicPartition> revoked) {
        List<TopicPartition> partitions = tracked(revoked);
        if (partitions.isEmpty()) {
            return;
        }
        stats.partitionsRevoked(partitions);
        log.info(
                "REBALANCE revoked={} nowOwns={}",
                partitions,
                stats.snapshot().assignedPartitions());
    }

    @Override
    public void onPartitionsLost(Consumer<?, ?> consumer, Collection<TopicPartition> lost) {
        List<TopicPartition> partitions = tracked(lost);
        if (partitions.isEmpty()) {
            return;
        }
        stats.partitionsRevoked(partitions);
        log.warn("REBALANCE lost={} nowOwns={}", partitions, stats.snapshot().assignedPartitions());
    }

    private List<TopicPartition> tracked(Collection<TopicPartition> partitions) {
        return partitions.stream().filter(tp -> trackedTopic.test(tp.topic())).toList();
    }
}
