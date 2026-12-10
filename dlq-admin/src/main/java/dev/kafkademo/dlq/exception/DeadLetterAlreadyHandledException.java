package dev.kafkademo.dlq.exception;

public class DeadLetterAlreadyHandledException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public DeadLetterAlreadyHandledException(int partition, long offset, String status) {
        super(
                "Dead letter at partition "
                        + partition
                        + ", offset "
                        + offset
                        + " was already "
                        + status);
    }
}
