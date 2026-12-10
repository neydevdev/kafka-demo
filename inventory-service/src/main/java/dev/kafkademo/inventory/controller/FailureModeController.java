package dev.kafkademo.inventory.controller;

import dev.kafkademo.inventory.dto.FailureModeRequest;
import dev.kafkademo.inventory.dto.FailureModeResponse;
import dev.kafkademo.inventory.failure.FailureSimulator;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Demo-only switch for failure injection. */
@RestController
@RequestMapping("/api/v1/demo/failure-mode")
public class FailureModeController {

    private final FailureSimulator failureSimulator;

    public FailureModeController(FailureSimulator failureSimulator) {
        this.failureSimulator = failureSimulator;
    }

    @GetMapping
    public FailureModeResponse current() {
        return new FailureModeResponse(failureSimulator.mode());
    }

    @PutMapping
    public FailureModeResponse change(@Valid @RequestBody FailureModeRequest request) {
        failureSimulator.setMode(request.mode());
        return new FailureModeResponse(failureSimulator.mode());
    }
}
