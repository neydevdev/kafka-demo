package dev.kafkademo.dlq.exception;

/** Replaying bytes no consumer can read would only send them back to the dead-letter topic. */
public class UndecodablePayloadException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public UndecodablePayloadException(int partition, long offset) {
        super(
                "Dead letter at partition "
                        + partition
                        + ", offset "
                        + offset
                        + " is not valid Avro and would fail again; discard it instead");
    }
}
