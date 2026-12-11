package dev.kafkademo.streams;

import dev.kafkademo.events.AvroTrustedPackages;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class StreamsApplication {

    public static void main(String[] args) {
        AvroTrustedPackages.register();
        SpringApplication.run(StreamsApplication.class, args);
    }
}
