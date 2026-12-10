package dev.kafkademo.kafka;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * {@code GET /api/v1/consumer/stats}: partitions owned and records processed by this instance.
 * Consuming services register it explicitly with {@code @Import(ConsumerStatsController.class)}.
 */
@RestController
@RequestMapping("/api/v1/consumer")
public class ConsumerStatsController {

    private final ConsumptionStats stats;

    public ConsumerStatsController(ConsumptionStats stats) {
        this.stats = stats;
    }

    @GetMapping("/stats")
    public ConsumptionSnapshot stats() {
        return stats.snapshot();
    }
}
