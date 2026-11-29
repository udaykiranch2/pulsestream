package dev.pulsestream.intake;

import com.fasterxml.jackson.databind.JsonNode;
import dev.pulsestream.common.Json;
import dev.pulsestream.schema.TelemetryEvent;
import dev.pulsestream.schema.TelemetryRules;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Map;
import java.util.UUID;

record EventInput(UUID eventId, String tenantId, String sourceId, String eventType, JsonNode eventTime,
                  JsonNode ingestTime, int schemaVersion, Map<String, Double> metrics, Map<String, String> attributes) {
    static TelemetryEvent parse(byte[] body, Instant now, Duration maxAge) throws IOException {
        var input = Json.MAPPER.readValue(body, EventInput.class);
        if (input == null || input.eventId() == null || input.eventTime() == null || input.metrics() == null) {
            throw new IllegalArgumentException("eventId, eventTime and metrics are required");
        }
        Instant eventTime = parseTime(input.eventTime());
        TelemetryRules.validateIntakeTime(eventTime, now, maxAge);
        var event = new TelemetryEvent(input.eventId(), input.tenantId(), input.sourceId(), input.eventType(),
                Instant.ofEpochMilli(eventTime.toEpochMilli()), Instant.ofEpochMilli(now.toEpochMilli()),
                input.schemaVersion(), input.metrics(), input.attributes() == null ? Map.of() : input.attributes());
        TelemetryRules.validate(event);
        return event;
    }

    private static Instant parseTime(JsonNode field) {
        if (!field.isTextual()) {
            throw new IllegalArgumentException("eventTime must be an ISO-8601 instant");
        }
        try {
            return Instant.parse(field.textValue());
        } catch (DateTimeParseException failure) {
            throw new IllegalArgumentException("eventTime must be an ISO-8601 instant", failure);
        }
    }
}
