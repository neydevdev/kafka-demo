package dev.kafkademo.events;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

class TopicsTest {

    private static final Path TOPICS_CSV = Path.of("..", "docker", "kafka", "topics.csv");

    @Test
    void everyTopicConstantIsCreatedByTopicInit() throws IOException {
        List<String> csvTopicNames =
                Files.readAllLines(TOPICS_CSV).stream()
                        .map(String::strip)
                        .filter(line -> !line.isEmpty() && !line.startsWith("#"))
                        .map(line -> line.split(",", -1)[0])
                        .toList();

        assertThat(csvTopicNames).containsAll(topicConstants());
    }

    @Test
    void topicConstantsAreUnique() {
        List<String> constants = topicConstants();

        assertThat(constants).doesNotHaveDuplicates();
    }

    private static List<String> topicConstants() {
        return Arrays.stream(Topics.class.getDeclaredFields())
                .filter(field -> Modifier.isStatic(field.getModifiers()))
                .filter(field -> field.getType() == String.class)
                .map(TopicsTest::readConstant)
                .toList();
    }

    private static String readConstant(Field field) {
        try {
            return (String) field.get(null);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException("Cannot read " + field.getName(), e);
        }
    }
}
