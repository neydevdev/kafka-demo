package dev.kafkademo.dlq;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class DlqAdminApplication {

    public static void main(String[] args) {
        SpringApplication.run(DlqAdminApplication.class, args);
    }
}
