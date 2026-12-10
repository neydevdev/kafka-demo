package dev.kafkademo.dlq.exception;

public class DeadLetterNotFoundException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public DeadLetterNotFoundException(int partition, long offset) {
        super("No dead letter at partition " + partition + ", offset " + offset);
    }
}
