package dev.pulsestream.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.pulsestream.common.Json;
import dev.pulsestream.generator.EventGenerator;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

@EnabledIfEnvironmentVariable(named = "PULSE_RUN_INTEGRATION", matches = "true")
class ApiContractTest {
    @Test
    void acceptedEventReportsKafkaPositionAndQueryRejectsInvalidDataset() throws Exception {
        try (var client = HttpClient.newHttpClient()) {
            var sample = new EventGenerator(11).nextEvent();
            var body = new LinkedHashMap<String, Object>();
            body.put("eventId", UUID.randomUUID());
            body.put("tenantId", "api-contract");
            body.put("sourceId", sample.sourceId());
            body.put("eventType", sample.eventType());
            body.put("eventTime", Instant.now().minusSeconds(120));
            body.put("schemaVersion", 2);
            body.put("metrics", sample.metrics());
            var post = HttpRequest.newBuilder(URI.create("http://127.0.0.1:8091/events"))
                    .timeout(Duration.ofSeconds(25)).header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(Json.write(body))).build();
            var accepted = client.send(post, HttpResponse.BodyHandlers.ofString());
            assertEquals(202, accepted.statusCode());
            var response = Json.MAPPER.readTree(accepted.body());
            assertEquals(body.get("eventId").toString(), response.path("eventId").asText());
            assertTrue(response.path("offset").isIntegralNumber());
            assertTrue(response.path("partition").isIntegralNumber());

            var query = HttpRequest.newBuilder(URI.create("http://127.0.0.1:8092/metrics?dataset=invalid%2Fdataset"))
                    .timeout(Duration.ofSeconds(10)).GET().build();
            assertEquals(400, client.send(query, HttpResponse.BodyHandlers.discarding()).statusCode());
        }
    }
}
