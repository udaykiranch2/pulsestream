package dev.pulsestream.generator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashSet;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class EventGeneratorTest {
    @Test
    void producesRepeatableEventsWithUniqueIdsAndValidTimestamps() {
        var first = new EventGenerator(42);
        var second = new EventGenerator(42);
        var ids = new HashSet<UUID>();

        for (int index = 0; index < 100; index++) {
            var event = first.nextEvent();
            assertEquals(event, second.nextEvent());
            assertFalse(event.ingestTime().isBefore(event.eventTime()));
            ids.add(event.eventId());
        }

        assertEquals(100, ids.size());
    }

    @Test
    void writesReproducibleJsonLines() throws Exception {
        var buffer = new ByteArrayOutputStream();
        var output = new PrintStream(buffer, true, StandardCharsets.UTF_8);
        EventGeneratorMain.writeEvents(3, 42, output);
        String json = buffer.toString(StandardCharsets.UTF_8);
        buffer.reset();
        EventGeneratorMain.writeEvents(3, 42, output);

        assertEquals(json, buffer.toString(StandardCharsets.UTF_8));
        var lines = json.lines().toList();
        assertEquals(3, lines.size());

        var mapper = new ObjectMapper();
        var event = mapper.readTree(lines.getFirst());
        assertEquals(1, event.get("schemaVersion").asInt());
        assertEquals("synthetic", event.get("attributes").get("environment").asText());
        assertEquals(Instant.parse("2025-01-01T00:00:00Z"), Instant.parse(event.get("eventTime").asText()));
    }
}
