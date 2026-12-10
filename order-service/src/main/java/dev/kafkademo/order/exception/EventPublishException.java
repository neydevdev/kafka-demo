package dev.kafkademo.order.exception;

/** The broker did not acknowledge an event in time, or rejected it. */
public class EventPublishException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public EventPublishException(String message, Throwable cause) {
        super(message, cause);
    }
}
