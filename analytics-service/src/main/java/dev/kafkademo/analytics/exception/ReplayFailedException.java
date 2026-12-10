package dev.kafkademo.analytics.exception;

/** Kafka refused or timed out while the replay looked up or reset offsets. */
public class ReplayFailedException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public ReplayFailedException(String message, Throwable cause) {
        super(message, cause);
    }
}
