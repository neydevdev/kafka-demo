package dev.kafkademo.streams.dto;

/** Kafka Streams' own description of the processors, stores and topics it created. */
public record TopologyResponse(String state, String description) {}
