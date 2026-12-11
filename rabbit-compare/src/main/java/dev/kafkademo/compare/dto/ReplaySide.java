package dev.kafkademo.compare.dto;

/** Messages published once, then read twice by readers that start from the same position. */
public record ReplaySide(String model, int published, int firstRead, int secondRead) {}
