package dev.kafkademo.events;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class AvroTrustedPackagesTest {

    @Test
    void emptyListBecomesEventsPackage() {
        assertThat(AvroTrustedPackages.withEventsPackage(" "))
                .isEqualTo("dev.kafkademo.events.avro");
    }

    @Test
    void existingPackagesAreKept() {
        assertThat(AvroTrustedPackages.withEventsPackage("com.acme"))
                .isEqualTo("com.acme,dev.kafkademo.events.avro");
    }

    @Test
    void eventsPackageIsNotAddedTwice() {
        String current = "com.acme, dev.kafkademo.events.avro";

        assertThat(AvroTrustedPackages.withEventsPackage(current)).isEqualTo(current);
    }

    @Test
    void registerSetsTheSystemProperty() {
        AvroTrustedPackages.register();

        assertThat(System.getProperty(AvroTrustedPackages.PROPERTY))
                .contains("dev.kafkademo.events.avro");
    }
}
