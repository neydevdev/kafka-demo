package dev.kafkademo.order.service;

/** Broker acknowledgement for one event. */
public record PublishedEvent(String topic, int partition, long offset) {}
