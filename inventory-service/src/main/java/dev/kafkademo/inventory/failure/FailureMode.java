package dev.kafkademo.inventory.failure;

/** Switch for the reliability scenario: how processing should fail, if at all. */
public enum FailureMode {
    /** Process normally. */
    OFF,
    /** Fail the first two attempts of every event, then succeed: retry topics recover it. */
    TRANSIENT,
    /** Fail every attempt: the event exhausts its retries and lands in the dead-letter topic. */
    ALWAYS_FAIL
}
