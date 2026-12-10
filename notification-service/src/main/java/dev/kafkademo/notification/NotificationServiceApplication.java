package dev.kafkademo.notification;

import dev.kafkademo.events.AvroTrustedPackages;
import dev.kafkademo.kafka.ConsumerStatsController;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;

@SpringBootApplication
@Import(ConsumerStatsController.class)
public class NotificationServiceApplication {

    public static void main(String[] args) {
        AvroTrustedPackages.register();
        SpringApplication.run(NotificationServiceApplication.class, args);
    }
}
