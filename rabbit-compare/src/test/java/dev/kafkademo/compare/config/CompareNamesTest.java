package dev.kafkademo.compare.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class CompareNamesTest {

    private static final Path TOPICS_CSV = Path.of("..", "docker", "kafka", "topics.csv");

    /** The ordering experiment's numbers (4 active Kafka consumers) depend on 4 partitions. */
    @Test
    void topicInitCreatesTheCompareTopicsWithTheirPartitionCounts() throws IOException {
        Map<String, String> partitionsByTopic =
                Files.readAllLines(TOPICS_CSV).stream()
                        .map(String::strip)
                        .filter(line -> !line.isEmpty() && !line.startsWith("#"))
                        .map(line -> line.split(",", -1))
                        .collect(Collectors.toMap(fields -> fields[0], fields -> fields[1]));

        assertThat(partitionsByTopic)
                .containsEntry(CompareNames.KAFKA_PUBSUB_TOPIC, "3")
                .containsEntry(CompareNames.KAFKA_ORDERING_TOPIC, "4")
                .containsEntry(CompareNames.KAFKA_REPLAY_TOPIC, "3");
    }

    @Test
    void subscriberQueuesAreNumberedFromOne() {
        assertThat(CompareNames.pubsubQueue(1)).isEqualTo("compare.pubsub.subscriber-1");
    }
}
