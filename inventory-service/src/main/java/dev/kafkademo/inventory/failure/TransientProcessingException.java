package dev.kafkademo.inventory.failure;

/** A failure worth retrying, such as a downstream service timing out. */
public class TransientProcessingException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public TransientProcessingException(String message) {
        super(message);
    }
}
