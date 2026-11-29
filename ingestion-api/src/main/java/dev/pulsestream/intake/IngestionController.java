package dev.pulsestream.intake;

import com.fasterxml.jackson.core.JsonProcessingException;
import dev.pulsestream.common.Json;
import dev.pulsestream.common.Settings;
import dev.pulsestream.schema.AvroWire;
import dev.pulsestream.schema.Registry;
import dev.pulsestream.schema.TelemetryEvent;
import dev.pulsestream.schema.TelemetryRules;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
final class IngestionController {
    private static final Logger LOG = LoggerFactory.getLogger(IngestionController.class);
    private final KafkaProducer<String, byte[]> kafka;
    private final Map<Integer, Integer> schemaIds;
    private final Duration maxAge = Duration.ofDays(Settings.integer("PULSE_MAX_AGE_DAYS", 7, 1, 3650));
    private final Counter accepted;
    private final Counter rejected;
    private final Counter failed;

    IngestionController(KafkaProducer<String, byte[]> kafka, MeterRegistry meters) {
        this.kafka = kafka;
        schemaIds = new Registry(Settings.registry()).register(Settings.RAW + "-value");
        accepted = meters.counter("pulse.intake.events", "outcome", "accepted");
        rejected = meters.counter("pulse.intake.events", "outcome", "invalid");
        failed = meters.counter("pulse.intake.events", "outcome", "kafka_failure");
    }

    @PostMapping(path = "/events", consumes = "application/json", produces = "application/json")
    ResponseEntity<?> ingest(HttpServletRequest request) throws IOException {
        byte[] body = request.getInputStream().readNBytes(TelemetryRules.MAX_BYTES + 1);
        if (body.length > TelemetryRules.MAX_BYTES) {
            return invalid(413, "Request exceeds 16384 bytes");
        }

        TelemetryEvent event;
        try {
            event = EventInput.parse(body, Instant.now(), maxAge);
        } catch (JsonProcessingException failure) {
            return invalid(400, "Malformed event JSON or invalid field types");
        } catch (IllegalArgumentException | NullPointerException failure) {
            return invalid(400, failure.getMessage());
        }

        byte[] encoded = AvroWire.encode(event, schemaIds.get(event.schemaVersion()));
        var message = new ProducerRecord<>(Settings.RAW, Settings.sourceKey(event.tenantId(), event.sourceId()), encoded);
        try {
            var metadata = kafka.send(message).get(18, TimeUnit.SECONDS);
            accepted.increment();
            return ResponseEntity.accepted().body(Map.of("eventId", event.eventId(), "ingestTime", event.ingestTime(),
                    "partition", metadata.partition(), "offset", metadata.offset()));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return unavailable();
        } catch (KafkaException | ExecutionException | TimeoutException failure) {
            LOG.warn("Kafka acknowledgement failed for event {}", event.eventId(), failure);
            return unavailable();
        }
    }

    private ResponseEntity<?> invalid(int status, String message) {
        rejected.increment();
        String id = UUID.randomUUID().toString();
        String reason = message == null ? "Invalid event field" : message;
        byte[] diagnostic = Json.write(Map.of("id", id, "reason", reason, "origin", "http",
                "time", Instant.now())).getBytes(StandardCharsets.UTF_8);
        try {
            kafka.send(new ProducerRecord<>(Settings.INVALID, id, diagnostic), (metadata, failure) -> {
                if (failure != null) {
                    LOG.warn("Could not publish validation diagnostic {}", id, failure);
                }
            });
        } catch (KafkaException failure) {
            LOG.warn("Could not enqueue validation diagnostic {}", id, failure);
        }
        return ResponseEntity.status(status).body(Map.of("id", id, "error", reason));
    }

    private ResponseEntity<?> unavailable() {
        failed.increment();
        return ResponseEntity.status(503).body(Map.of("error", "Kafka acknowledgement unavailable. Retry with the same eventId."));
    }

}
