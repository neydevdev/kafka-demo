package dev.kafkademo.testsupport;

import org.springframework.test.context.DynamicPropertyRegistry;
import org.testcontainers.rabbitmq.RabbitMQContainer;

/** One RabbitMQ broker per test JVM, started on first use. Same image as docker-compose.yml. */
public final class RabbitTestInfrastructure {

    private static final RabbitMQContainer RABBIT =
            new RabbitMQContainer("rabbitmq:4.2-management");

    static {
        RABBIT.start();
    }

    private RabbitTestInfrastructure() {}

    /** Points a Spring Boot test at the container through the variables application.yml reads. */
    public static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("RABBITMQ_HOST", RABBIT::getHost);
        registry.add("RABBITMQ_PORT", RABBIT::getAmqpPort);
        registry.add("RABBITMQ_USERNAME", RABBIT::getAdminUsername);
        registry.add("RABBITMQ_PASSWORD", RABBIT::getAdminPassword);
    }
}
