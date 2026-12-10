package dev.kafkademo.analytics.dto;

/** Where a replay starts. */
public enum ReplayFrom {
    /** Offset 0 of every partition (or the oldest offset retention has kept). */
    BEGINNING,
    /** The first offset in each partition whose record timestamp is at or after a given time. */
    TIMESTAMP
}
