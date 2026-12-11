package dev.kafkademo.compare.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** Timing knobs shared by every experiment. Bound from app.compare.* in application.yml. */
@ConfigurationProperties("app.compare")
public record CompareProperties(
        Duration receiveTimeout,
        Duration quietPeriod,
        Duration maxProcessingJitter,
        Duration retryDelay) {}
