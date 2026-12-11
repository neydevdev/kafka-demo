package dev.kafkademo.compare.dto;

import java.util.List;

/**
 * What each subscriber received, plus what a subscriber that joined after publishing could still
 * read.
 */
public record PubSubSide(
        String model,
        int published,
        List<Integer> receivedPerSubscriber,
        int lateSubscriberReceived,
        long elapsedMs) {

    public PubSubSide {
        receivedPerSubscriber = List.copyOf(receivedPerSubscriber);
    }
}
