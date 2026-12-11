package dev.kafkademo.compare.controller;

import dev.kafkademo.compare.dto.OrderingComparison;
import dev.kafkademo.compare.dto.OrderingRequest;
import dev.kafkademo.compare.dto.PubSubComparison;
import dev.kafkademo.compare.dto.PubSubRequest;
import dev.kafkademo.compare.dto.ReplayComparison;
import dev.kafkademo.compare.dto.ReplayRequest;
import dev.kafkademo.compare.dto.RetryComparison;
import dev.kafkademo.compare.dto.RetryRequest;
import dev.kafkademo.compare.service.OrderingExperiment;
import dev.kafkademo.compare.service.PubSubExperiment;
import dev.kafkademo.compare.service.ReplayExperiment;
import dev.kafkademo.compare.service.RetryExperiment;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Each endpoint runs one experiment on both brokers and returns when both sides are done. They are
 * POST because each run publishes new messages.
 */
@RestController
@RequestMapping("/api/v1/compare")
public class CompareController {

    private final PubSubExperiment pubSub;
    private final OrderingExperiment ordering;
    private final ReplayExperiment replay;
    private final RetryExperiment retry;

    public CompareController(
            PubSubExperiment pubSub,
            OrderingExperiment ordering,
            ReplayExperiment replay,
            RetryExperiment retry) {
        this.pubSub = pubSub;
        this.ordering = ordering;
        this.replay = replay;
        this.retry = retry;
    }

    @PostMapping("/pubsub")
    public PubSubComparison pubSub(@Valid @RequestBody PubSubRequest request) {
        return pubSub.run(request);
    }

    @PostMapping("/ordering")
    public OrderingComparison ordering(@Valid @RequestBody OrderingRequest request) {
        return ordering.run(request);
    }

    @PostMapping("/replay")
    public ReplayComparison replay(@Valid @RequestBody ReplayRequest request) {
        return replay.run(request);
    }

    @PostMapping("/retry")
    public RetryComparison retry(@Valid @RequestBody RetryRequest request) {
        return retry.run(request);
    }
}
