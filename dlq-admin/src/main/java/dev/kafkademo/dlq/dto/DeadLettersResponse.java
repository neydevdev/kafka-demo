package dev.kafkademo.dlq.dto;

import java.util.List;

public record DeadLettersResponse(String topic, int count, List<DeadLetterResponse> deadLetters) {

    public DeadLettersResponse {
        deadLetters = List.copyOf(deadLetters);
    }
}
