package dev.kafkademo.testsupport;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;

/**
 * One Kafka broker and one Apicurio Registry per test JVM, started on first use and shared by every
 * integration test in the module. Same images and versions as docker-compose.yml.
 */
public final class KafkaTestInfrastructure {

    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");

    private static final GenericContainer<?> REGISTRY =
            new GenericContainer<>("apicurio/apicurio-registry:3.4.0")
                    .withExposedPorts(8080)
                    .waitingFor(
                            Wait.forHttp("/apis/registry/v3/system/info")
                                    .withStartupTimeout(Duration.ofMinutes(2)));

    static {
        KAFKA.start();
        REGISTRY.start();
    }

    private KafkaTestInfrastructure() {}

    public static String bootstrapServers() {
        return KAFKA.getBootstrapServers();
    }

    public static String registryUrl() {
        return "http://"
                + REGISTRY.getHost()
                + ":"
                + REGISTRY.getMappedPort(8080)
                + "/apis/registry/v3";
    }

    /**
     * Points a Spring Boot test at the containers. Services read these two variables in
     * application.yml, exactly as they do in Docker Compose.
     */
    public static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("KAFKA_BOOTSTRAP_SERVERS", KafkaTestInfrastructure::bootstrapServers);
        registry.add("SCHEMA_REGISTRY_URL", KafkaTestInfrastructure::registryUrl);
    }

    /** Creates a topic unless it already exists. */
    public static void createTopic(String name, int partitions) {
        try (Admin admin =
                Admin.create(
                        Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers()))) {
            Set<String> existing = admin.listTopics().names().get(30, TimeUnit.SECONDS);
            if (!existing.contains(name)) {
                admin.createTopics(List.of(new NewTopic(name, partitions, (short) 1)))
                        .all()
                        .get(30, TimeUnit.SECONDS);
            }
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Could not create topic " + name, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while creating topic " + name, e);
        }
    }
}
