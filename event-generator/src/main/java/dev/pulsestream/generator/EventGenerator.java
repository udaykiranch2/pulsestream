package dev.pulsestream.generator;

import dev.pulsestream.schema.TelemetryEvent;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.Random;
import java.util.UUID;

public final class EventGenerator {
    static final Instant START = Instant.parse("2025-01-01T00:00:00Z");

    private final long seed;
    private final Random random;
    private final Instant start;
    private long sequence;

    public EventGenerator(long seed) {
        this(seed, START);
    }

    public EventGenerator(long seed, Instant start) {
        this.seed = seed;
        this.random = new Random(seed);
        this.start = java.util.Objects.requireNonNull(start, "start");
    }

    public TelemetryEvent nextEvent() {
        long index = sequence++;
        String identity = "pulsestream:" + seed + ":" + (start.equals(START) ? "" : start + ":") + index;
        UUID eventId = UUID.nameUUIDFromBytes(identity.getBytes(StandardCharsets.UTF_8));
        Instant eventTime = start.plusMillis(index * 100);
        Instant ingestTime = eventTime.plusMillis(random.nextInt(0, 500));
        double latency = random.nextInt(5, 500);
        double status = random.nextInt(10) == 0 ? 500.0 : 200.0;

        return new TelemetryEvent(
                eventId,
                "demo-tenant",
                "service-" + random.nextInt(1, 5),
                "http.request",
                eventTime,
                ingestTime,
                1,
                Map.of("latencyMs", latency, "statusCode", status),
                Map.of("environment", "synthetic")
        );
    }
}
