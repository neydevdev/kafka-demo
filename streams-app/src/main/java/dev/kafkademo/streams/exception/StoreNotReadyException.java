package dev.kafkademo.streams.exception;

/** The state store is not queryable yet, for example while the app restores it or rebalances. */
public class StoreNotReadyException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public StoreNotReadyException(String state) {
        super("Kafka Streams is " + state + "; the state store can be queried once it is RUNNING");
    }
}
