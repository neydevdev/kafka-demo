package dev.kafkademo.dlq.exception;

public class ReplayFailedException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public ReplayFailedException(String message, Throwable cause) {
        super(message, cause);
    }
}
