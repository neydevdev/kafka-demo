package dev.kafkademo.order;

import dev.kafkademo.events.AvroTrustedPackages;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class OrderServiceApplication {

    public static void main(String[] args) {
        AvroTrustedPackages.register();
        SpringApplication.run(OrderServiceApplication.class, args);
    }
}
