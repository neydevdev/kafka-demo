package dev.kafkademo.kafka;

import java.util.Collection;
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

    public RebalanceTracker(ConsumptionStats stats) {
        this.stats = stats;
    }

    @Override
    public void onPartitionsAssigned(
            Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        stats.partitionsAssigned(partitions);
        log.info(
                "REBALANCE assigned={} nowOwns={}",
                partitions,
                stats.snapshot().assignedPartitions());
    }

    @Override
    public void onPartitionsRevokedAfterCommit(
            Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        stats.partitionsRevoked(partitions);
        log.info(
                "REBALANCE revoked={} nowOwns={}",
                partitions,
                stats.snapshot().assignedPartitions());
    }

    @Override
    public void onPartitionsLost(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        stats.partitionsRevoked(partitions);
        log.warn("REBALANCE lost={} nowOwns={}", partitions, stats.snapshot().assignedPartitions());
    }
}
