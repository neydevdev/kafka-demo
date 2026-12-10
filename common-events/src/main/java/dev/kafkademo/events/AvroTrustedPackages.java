package dev.kafkademo.events;

/**
 * Avro 1.12 refuses to instantiate classes outside a list of trusted packages when it deserializes.
 * Services call {@link #register()} first thing in {@code main}, before any Avro class is loaded,
 * so the generated event classes in {@value #EVENTS_PACKAGE} are trusted.
 */
public final class AvroTrustedPackages {

    /** The system property Avro reads its trusted package list from. */
    public static final String PROPERTY = "org.apache.avro.SERIALIZABLE_PACKAGES";

    /** Package of the classes generated from {@code src/main/avro}. */
    public static final String EVENTS_PACKAGE = "dev.kafkademo.events.avro";

    private AvroTrustedPackages() {}

    /** Adds {@value #EVENTS_PACKAGE} to the trusted list, keeping any packages already there. */
    public static void register() {
        String current = System.getProperty(PROPERTY, "");
        System.setProperty(PROPERTY, withEventsPackage(current));
    }

    static String withEventsPackage(String current) {
        if (current.isBlank()) {
            return EVENTS_PACKAGE;
        }
        for (String trusted : current.split(",")) {
            if (trusted.strip().equals(EVENTS_PACKAGE)) {
                return current;
            }
        }
        return current + "," + EVENTS_PACKAGE;
    }
}
