package dev.kafkademo.dlq.controller;

import dev.kafkademo.dlq.dto.DeadLetterActionResponse;
import dev.kafkademo.dlq.dto.DeadLetterResponse;
import dev.kafkademo.dlq.dto.DeadLetterStatus;
import dev.kafkademo.dlq.dto.DeadLettersResponse;
import dev.kafkademo.dlq.service.DeadLetterService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** A dead letter is identified by where it sits in the dead-letter topic: partition and offset. */
@RestController
@RequestMapping("/api/v1/dead-letters")
public class DeadLetterController {

    private final DeadLetterService service;

    public DeadLetterController(DeadLetterService service) {
        this.service = service;
    }

    @GetMapping
    public DeadLettersResponse list(@RequestParam(required = false) DeadLetterStatus status) {
        return service.list(status);
    }

    @GetMapping("/{partition}/{offset}")
    public DeadLetterResponse get(@PathVariable int partition, @PathVariable long offset) {
        return service.get(partition, offset);
    }

    @PostMapping("/{partition}/{offset}/replay")
    public DeadLetterActionResponse replay(@PathVariable int partition, @PathVariable long offset) {
        return service.replay(partition, offset);
    }

    @PostMapping("/{partition}/{offset}/discard")
    public DeadLetterActionResponse discard(
            @PathVariable int partition, @PathVariable long offset) {
        return service.discard(partition, offset);
    }
}
