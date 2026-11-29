package dev.pulsestream.schema;

import java.time.Duration;
import java.time.Instant;
import java.util.Set;
import java.util.regex.Pattern;

public final class TelemetryRules {
    public static final int MAX_BYTES = 16_384;
    public static final Set<String> METRICS = Set.of("latencyMs", "statusCode", "bytes", "cpuPercent");
    private static final Pattern LABEL = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,63}");
    private static final Instant EARLIEST = Instant.parse("2000-01-01T00:00:00Z");
    private static final Instant LATEST = Instant.parse("2200-01-01T00:00:00Z");

    private TelemetryRules() {}

    public static String label(String value) {
        if (value == null || !LABEL.matcher(value).matches()) {
            throw new IllegalArgumentException("Identifiers must have 1 to 64 letters, digits, dots, dashes or underscores");
        }
        return value;
    }

    public static void validate(TelemetryEvent event) {
        label(event.tenantId());
        label(event.sourceId());
        label(event.eventType());
        if (event.schemaVersion() != 1 && event.schemaVersion() != 2) {
            throw new IllegalArgumentException("Unsupported schemaVersion");
        }
        if (event.eventTime().isBefore(EARLIEST) || !event.eventTime().isBefore(LATEST)
                || event.ingestTime().isBefore(EARLIEST) || !event.ingestTime().isBefore(LATEST)) {
            throw new IllegalArgumentException("Timestamps are outside the supported calendar range");
        }
        if (event.metrics().isEmpty() || !METRICS.containsAll(event.metrics().keySet())
                || event.metrics().values().stream().anyMatch(value -> Math.abs(value) > 1e12)) {
            throw new IllegalArgumentException("Provide supported metrics with finite values within +/-1e12");
        }
        if (event.attributes().size() > 16
                || event.attributes().values().stream().anyMatch(value -> value.length() > 256)) {
            throw new IllegalArgumentException("Provide at most 16 attributes with values up to 256 characters");
        }
        event.attributes().keySet().forEach(TelemetryRules::label);
    }

    public static void validateIntakeTime(Instant eventTime, Instant now, Duration maxAge) {
        if (eventTime.isBefore(now.minus(maxAge)) || eventTime.isAfter(now.plusSeconds(300))) {
            throw new IllegalArgumentException("eventTime exceeds the ingestion age or future-skew limit");
        }
    }
}
