package dev.kafkademo.events;

import static org.assertj.core.api.Assertions.assertThat;

import dev.kafkademo.events.avro.OrderItem;
import dev.kafkademo.events.avro.OrderPlaced;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.List;
import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.apache.avro.SchemaCompatibility.SchemaCompatibilityType;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificDatumWriter;
import org.junit.jupiter.api.Test;

class OrderPlacedSchemaTest {

    @Test
    void orderPlacedSurvivesBinaryRoundTrip() throws IOException {
        OrderPlaced original = sampleOrder();

        OrderPlaced decoded = decode(encode(original));

        assertThat(decoded).isEqualTo(original);
        assertThat(decoded.getTraceId()).isNull();
        assertThat(decoded.getCurrency()).isEqualTo("USD");
    }

    /**
     * Schema evolution: a v2 consumer that adds an optional field with a default can still read
     * events written with the current schema (backward compatible), so producers and consumers can
     * be deployed independently.
     */
    @Test
    void addingAnOptionalFieldIsBackwardCompatible() {
        Schema current = OrderPlaced.getClassSchema();
        Schema withCouponCode =
                withExtraField(
                        current,
                        "{\"name\":\"couponCode\","
                                + "\"type\":[\"null\",\"string\"],\"default\":null}");

        SchemaCompatibilityType result =
                SchemaCompatibility.checkReaderWriterCompatibility(withCouponCode, current)
                        .getType();

        assertThat(result).isEqualTo(SchemaCompatibilityType.COMPATIBLE);
    }

    /** Adding a required field with no default breaks consumers reading old events. */
    @Test
    void addingARequiredFieldIsNotBackwardCompatible() {
        Schema current = OrderPlaced.getClassSchema();
        Schema withRequiredChannel =
                withExtraField(current, "{\"name\":\"salesChannel\",\"type\":\"string\"}");

        SchemaCompatibilityType result =
                SchemaCompatibility.checkReaderWriterCompatibility(withRequiredChannel, current)
                        .getType();

        assertThat(result).isEqualTo(SchemaCompatibilityType.INCOMPATIBLE);
    }

    private static OrderPlaced sampleOrder() {
        return OrderPlaced.newBuilder()
                .setEventId("evt-0001")
                .setOccurredAt(Instant.parse("2026-12-10T12:00:00Z"))
                .setOrderId("ord-0001")
                .setCustomerId("cust-42")
                .setItems(
                        List.of(
                                OrderItem.newBuilder()
                                        .setSku("SKU-1")
                                        .setQuantity(2)
                                        .setUnitPriceCents(1250)
                                        .build()))
                .setTotalCents(2500)
                .build();
    }

    private static byte[] encode(OrderPlaced order) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
        new SpecificDatumWriter<>(OrderPlaced.class).write(order, encoder);
        encoder.flush();
        return out.toByteArray();
    }

    private static OrderPlaced decode(byte[] bytes) throws IOException {
        return new SpecificDatumReader<>(OrderPlaced.class)
                .read(null, DecoderFactory.get().binaryDecoder(bytes, null));
    }

    private static Schema withExtraField(Schema schema, String fieldJson) {
        String json = schema.toString();
        String evolved = json.substring(0, json.lastIndexOf(']')) + "," + fieldJson + "]}";
        return new Schema.Parser().parse(evolved);
    }
}
