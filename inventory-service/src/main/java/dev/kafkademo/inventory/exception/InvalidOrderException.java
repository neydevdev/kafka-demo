package dev.kafkademo.inventory.exception;

/**
 * The event itself is wrong; retrying cannot fix it, so it goes straight to the dead-letter topic.
 */
public class InvalidOrderException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public InvalidOrderException(String message) {
        super(message);
    }
}
