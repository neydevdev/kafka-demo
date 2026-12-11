package dev.kafkademo.inventory.failure;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.stereotype.Component;

/** Injects failures on demand so retries and dead letters can be watched without code changes. */
@Component
public class FailureSimulator {

    /** TRANSIENT mode fails this many attempts per event before letting it through. */
    static final int TRANSIENT_FAILURES_PER_EVENT = 2;

    private final AtomicReference<FailureMode> mode = new AtomicReference<>(FailureMode.OFF);
    private final ConcurrentMap<String, Integer> attemptsByEvent = new ConcurrentHashMap<>();

    public FailureMode mode() {
        return mode.get();
    }

    public void setMode(FailureMode newMode) {
        attemptsByEvent.clear();
        mode.set(newMode);
    }

    /**
     * Throws {@link TransientProcessingException} when the current mode says this attempt fails.
     */
    public void beforeProcessing(String eventId) {
        FailureMode current = mode.get();
        if (current == FailureMode.OFF) {
            return;
        }
        int attempt = attemptsByEvent.merge(eventId, 1, Integer::sum);
        switch (current) {
            case OFF -> {}
            case TRANSIENT -> {
                if (attempt <= TRANSIENT_FAILURES_PER_EVENT) {
                    throw new TransientProcessingException(
                            "Simulated timeout, attempt " + attempt + " for event " + eventId);
                }
            }
            case ALWAYS_FAIL ->
                    throw new TransientProcessingException(
                            "Simulated outage, attempt " + attempt + " for event " + eventId);
        }
    }
}
