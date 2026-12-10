package dev.kafkademo.kafka;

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
 * and how many records it processed from each. Listener threads write; the stats endpoint reads.
 */
public final class ConsumptionStats {

    private final String instanceId;
    private final String groupId;
    private final Set<TopicPartition> assigned = ConcurrentHashMap.newKeySet();
    private final ConcurrentMap<TopicPartition, LongAdder> processed = new ConcurrentHashMap<>();

    public ConsumptionStats(String instanceId, String groupId) {
        this.instanceId = instanceId;
        this.groupId = groupId;
    }

    public void recordProcessed(String topic, int partition) {
        processed
                .computeIfAbsent(new TopicPartition(topic, partition), key -> new LongAdder())
                .increment();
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
                byPartition);
    }
}
