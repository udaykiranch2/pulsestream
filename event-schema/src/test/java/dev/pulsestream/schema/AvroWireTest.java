package dev.pulsestream.schema;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import java.util.UUID;
import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.junit.jupiter.api.Test;

class AvroWireTest {
    @Test
    void roundTripsBothWritersWithTheNewestReader() {
        for (int version : new int[]{1, 2}) {
            var event = event(version);
            byte[] frame = AvroWire.encode(event, version);
            assertEquals(event, AvroWire.decode(frame, Registry.CONTRACTS::get));
        }
    }

    @Test
    void detectsMalformedAndMislabeledFrames() {
        byte[] frame = AvroWire.encode(event(1), 1);
        byte[] badPrefix = frame.clone();
        badPrefix[0] = 2;
        assertThrows(Registry.InvalidWireEvent.class, () -> AvroWire.decode(badPrefix, Registry.CONTRACTS::get));
        assertThrows(Registry.InvalidWireEvent.class,
                () -> AvroWire.decode(Arrays.copyOf(frame, frame.length + 1), Registry.CONTRACTS::get));
        assertThrows(Registry.InvalidWireEvent.class, () -> AvroWire.decode(frame, ignored -> Registry.CONTRACTS.get(2)));
        assertThrows(IllegalStateException.class, () -> AvroWire.decode(frame, ignored -> {
            throw new IllegalStateException("Registry unavailable");
        }));
    }

    @Test
    void requiresDefaultsForAddedFields() {
        Schema v1 = Registry.CONTRACTS.get(1);
        Schema v2 = Registry.CONTRACTS.get(2);
        assertEquals(SchemaCompatibility.SchemaCompatibilityType.COMPATIBLE,
                SchemaCompatibility.checkReaderWriterCompatibility(v2, v1).getType());
        String incompatible = v1.toString().replace("\"fields\":[",
                "\"fields\":[{\"name\":\"requiredNew\",\"type\":\"string\"},");
        assertEquals(SchemaCompatibility.SchemaCompatibilityType.INCOMPATIBLE,
                SchemaCompatibility.checkReaderWriterCompatibility(new Schema.Parser().parse(incompatible), v1).getType());
    }

    private static TelemetryEvent event(int version) {
        var time = Instant.parse("2026-11-29T05:00:00.042Z");
        return new TelemetryEvent(UUID.fromString("a248038e-126b-4e9e-ad44-72e6956d58d0"),
                "demo-tenant", "checkout", "http.request", time, time.plusSeconds(2),
                version, Map.of("latencyMs", 42.0),
                version == 2 ? Map.of("deployment", "canary") : Map.of());
    }
}
