package dev.kafkademo.compare.service;

import static org.assertj.core.api.Assertions.assertThat;

import dev.kafkademo.compare.broker.KeyedValue;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

class OrderingExperimentTest {

    @Test
    void messagesComeKeyByKeyInSequence() {
        List<KeyedValue> messages = OrderingExperiment.messages(2, 3);

        assertThat(messages)
                .containsExactly(
                        new KeyedValue("customer-0", "0"),
                        new KeyedValue("customer-0", "1"),
                        new KeyedValue("customer-0", "2"),
                        new KeyedValue("customer-1", "0"),
                        new KeyedValue("customer-1", "1"),
                        new KeyedValue("customer-1", "2"));
    }

    @Test
    void eachPartitionGoesToExactlyOneConsumerAndExtrasGetNone() {
        Map<TopicPartition, Long> partitions = new HashMap<>();
        for (int p = 0; p < 4; p++) {
            partitions.put(new TopicPartition("t", p), 10L * p);
        }

        List<Map<TopicPartition, Long>> assignments = OrderingExperiment.assign(partitions, 6);

        assertThat(assignments).hasSize(6);
        assertThat(assignments.subList(0, 4)).allSatisfy(a -> assertThat(a).hasSize(1));
        assertThat(assignments.subList(4, 6)).allSatisfy(a -> assertThat(a).isEmpty());
        assertThat(assignments.get(2)).containsEntry(new TopicPartition("t", 2), 20L);
    }
}
