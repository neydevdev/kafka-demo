package dev.kafkademo.kafka;

import java.time.Instant;
import java.util.Collection;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.LongAdder;
import org.apache.kafka.common.TopicPartition;

/**
 * Thread-safe counters for one consumer instance: which partitions the group coordinator gave it,
 * how many records it processed from each, and how many events arrived out of order for their key.
 * Listener threads write; the stats endpoint reads.
 *
 * <p>Kafka keeps order within a partition, and one key always maps to one partition, so per-key
 * order holds even with many consumers. {@code outOfOrderEvents} stays at 0 to prove it.
 */
public final class ConsumptionStats {

    private final String instanceId;
    private final String groupId;
    private final Set<TopicPartition> assigned = ConcurrentHashMap.newKeySet();
    private final ConcurrentMap<TopicPartition, LongAdder> processed = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Instant> lastSeenByKey = new ConcurrentHashMap<>();
    private final LongAdder outOfOrder = new LongAdder();

    public ConsumptionStats(String instanceId, String groupId) {
        this.instanceId = instanceId;
        this.groupId = groupId;
    }

    public void recordProcessed(String topic, int partition) {
        processed
                .computeIfAbsent(new TopicPartition(topic, partition), key -> new LongAdder())
                .increment();
    }

    /**
     * Records a processed event and checks it is not older than the latest event already seen by
     * this instance for the same key.
     */
    public void recordProcessed(String topic, int partition, String key, Instant occurredAt) {
        recordProcessed(topic, partition);
        Instant latest =
                lastSeenByKey.merge(
                        key, occurredAt, (last, current) -> current.isAfter(last) ? current : last);
        if (latest.isAfter(occurredAt)) {
            outOfOrder.increment();
        }
    }

    public void partitionsAssigned(Collection<TopicPartition> partitions) {
        assigned.addAll(partitions);
    }

    public void partitionsRevoked(Collection<TopicPartition> partitions) {
        assigned.removeAll(partitions);
    }

    public ConsumptionSnapshot snapshot() {
        TreeMap<String, Long> byPartition = new TreeMap<>();
        long total = 0;
        for (Map.Entry<TopicPartition, LongAdder> entry : processed.entrySet()) {
            long count = entry.getValue().sum();
            byPartition.put(entry.getKey().toString(), count);
            total += count;
        }
        return new ConsumptionSnapshot(
                instanceId,
                groupId,
                assigned.stream().map(TopicPartition::toString).sorted().toList(),
                total,
                byPartition,
                outOfOrder.sum());
    }
}
