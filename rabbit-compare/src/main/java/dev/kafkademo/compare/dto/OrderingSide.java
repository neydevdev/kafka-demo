package dev.kafkademo.compare.dto;

/**
 * One way of consuming the same keyed messages. outOfOrder counts messages processed after a later
 * message with the same key; activeConsumers counts consumers that processed at least one.
 */
public record OrderingSide(
        String model,
        int messages,
        int consumers,
        int activeConsumers,
        int outOfOrder,
        int keysAffected,
        long elapsedMs) {}
