package dev.kafkademo.compare;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class RabbitCompareApplication {

    public static void main(String[] args) {
        SpringApplication.run(RabbitCompareApplication.class, args);
    }
}
