package dev.pulsestream.schema;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

public record TelemetryEvent(
        UUID eventId,
        String tenantId,
        String sourceId,
        String eventType,
        Instant eventTime,
        Instant ingestTime,
        int schemaVersion,
        Map<String, Double> metrics,
        Map<String, String> attributes
) {
    public TelemetryEvent {
        Objects.requireNonNull(eventId, "eventId");
        requireText(tenantId, "tenantId");
        requireText(sourceId, "sourceId");
        requireText(eventType, "eventType");
        Objects.requireNonNull(eventTime, "eventTime");
        Objects.requireNonNull(ingestTime, "ingestTime");
        if (schemaVersion < 1) {
            throw new IllegalArgumentException("Schema version must be positive");
        }

        metrics = Map.copyOf(metrics);
        for (double value : metrics.values()) {
            if (!Double.isFinite(value)) {
                throw new IllegalArgumentException("Metric values must be finite");
            }
        }
        attributes = Map.copyOf(attributes);
    }

    private static void requireText(String value, String field) {
        if (Objects.requireNonNull(value, field).isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
    }
}
