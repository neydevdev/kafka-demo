package dev.kafkademo.compare.exception;

import java.time.Duration;

/**
 * One side of an experiment did not receive what it expected within app.compare.receive-timeout.
 */
public class ExperimentTimeoutException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public ExperimentTimeoutException(String what, int received, int expected, Duration timeout) {
        super(
                what
                        + ": received "
                        + received
                        + " of "
                        + expected
                        + " messages within "
                        + timeout.toSeconds()
                        + " s");
    }
}
