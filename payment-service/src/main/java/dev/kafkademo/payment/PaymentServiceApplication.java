package dev.kafkademo.payment;

import dev.kafkademo.events.AvroTrustedPackages;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class PaymentServiceApplication {

    public static void main(String[] args) {
        AvroTrustedPackages.register();
        SpringApplication.run(PaymentServiceApplication.class, args);
    }
}
