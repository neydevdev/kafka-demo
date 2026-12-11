package dev.kafkademo.compare.broker;

/** One message of an experiment: the same key and value go to both brokers. */
public record KeyedValue(String key, String value) {}
