package dev.pulsestream.intake;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.core.JsonProcessingException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;

class EventInputTest {
    private static final Instant NOW = Instant.parse("2026-01-01T00:01:00.123456Z");
    private static final String VALID = """
            {"eventId":"3fb330fa-2c14-423b-bcb1-47dacb7a4e53","tenantId":"demo-tenant","sourceId":"order-api",
             "eventType":"http.request","eventTime":"2026-01-01T00:00:00Z","ingestTime":"2025-01-01T00:00:00Z",
             "schemaVersion":2,"metrics":{"latencyMs":42},"attributes":{"deployment":"canary"}}
            """;

    @Test
    void usesServerIngestTimeAndPreservesSchemaVersion() throws Exception {
        var event = parse(VALID);
        assertEquals(Instant.ofEpochMilli(NOW.toEpochMilli()), event.ingestTime());
        assertEquals(2, event.schemaVersion());
        assertEquals(Map.of("latencyMs", 42.0), event.metrics());
        assertEquals(Map.of("deployment", "canary"), event.attributes());
    }

    @Test
    void rejectsBadShapeTimeIdentifiersAndMetrics() {
        assertThrows(JsonProcessingException.class, () -> parse(VALID.replace(":42", ":\"42\"")));
        assertThrows(JsonProcessingException.class, () -> parse(VALID + "{}"));
        assertThrows(IllegalArgumentException.class, () -> parse(VALID.replace("2026-01-01T00:00:00Z", "2025-01-01T00:00:00Z")));
        assertThrows(IllegalArgumentException.class, () -> parse(VALID.replace("2026-01-01T00:00:00Z", "2026-01-01T00:06:01Z")));
        assertThrows(IllegalArgumentException.class, () -> parse(VALID.replace("\"2026-01-01T00:00:00Z\"", "1767225600")));
        assertThrows(IllegalArgumentException.class, () -> parse(VALID.replace("order-api", "order/api")));
        assertThrows(IllegalArgumentException.class, () -> parse(VALID.replace("latencyMs", "unrecognized")));
        assertThrows(IllegalArgumentException.class, () -> parse(VALID.replace("\"schemaVersion\":2", "\"schemaVersion\":9")));
    }

    private static dev.pulsestream.schema.TelemetryEvent parse(String json) throws Exception {
        return EventInput.parse(json.getBytes(StandardCharsets.UTF_8), NOW, Duration.ofDays(7));
    }
}
