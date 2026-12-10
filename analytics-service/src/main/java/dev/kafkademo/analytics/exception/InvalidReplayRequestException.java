package dev.kafkademo.analytics.exception;

public class InvalidReplayRequestException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public InvalidReplayRequestException(String message) {
        super(message);
    }
}
