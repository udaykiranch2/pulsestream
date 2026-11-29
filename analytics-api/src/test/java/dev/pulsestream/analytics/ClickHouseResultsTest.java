package dev.pulsestream.analytics;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import dev.pulsestream.common.ClickHouse;
import dev.pulsestream.common.Json;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

@EnabledIfEnvironmentVariable(named = "PULSE_RUN_TESTCONTAINERS", matches = "true")
class ClickHouseResultsTest {
    private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    void collapsesRetryRowsAndKeepsReplayDatasetsIndependent() throws Exception {
        Path schema = Path.of("..", "infrastructure", "clickhouse.sql");
        if (!Files.exists(schema)) {
            schema = Path.of("infrastructure", "clickhouse.sql");
        }
        String password = UUID.randomUUID().toString();
        try (var container = new GenericContainer<>(DockerImageName.parse("clickhouse/clickhouse-server:25.8.5.17"))
                .withEnv("CLICKHOUSE_USER", "pulse").withEnv("CLICKHOUSE_PASSWORD", password)
                .withEnv("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1").withExposedPorts(8123)
                .withCopyFileToContainer(MountableFile.forHostPath(schema.toAbsolutePath()), "/docker-entrypoint-initdb.d/01-pulse.sql")) {
            container.start();
            var storage = new ClickHouse("http://" + container.getHost() + ":" + container.getMappedPort(8123), "pulse", password);
            awaitSchema(storage);
            String live = row("live", 1, 2, 300);
            String corrected = row("live", 2, 2, 250);
            storage.insert("aggregate_rows", List.of(live, corrected, corrected, row("backfill", 1, 3, 400)));
            var api = new AnalyticsController(storage);

            JsonNode liveRows = result(api, "live");
            assertEquals(1, liveRows.size());
            assertEquals(2, liveRows.get(0).path("sampleCount").asLong());
            assertEquals(250.0, liveRows.get(0).path("metricSum").asDouble());
            assertTrue(liveRows.get(0).path("firstVisibleMs").asLong() > 0);

            JsonNode replayRows = result(api, "backfill");
            assertEquals(1, replayRows.size());
            assertEquals(3, replayRows.get(0).path("sampleCount").asLong());

            String diagnostic = Json.write(Map.ofEntries(
                    Map.entry("dataset", "live"), Map.entry("tenant", "demo-tenant"), Map.entry("source", "checkout"),
                    Map.entry("windowType", "tumbling"), Map.entry("windowStartMs", START.toEpochMilli()),
                    Map.entry("windowEndMs", START.plusSeconds(30).toEpochMilli()), Map.entry("errorCount", 1),
                    Map.entry("capturedCount", 1), Map.entry("examplesJson", "[{\"requestId\":\"req-42\"}]")));
            storage.insert("window_diagnostics", List.of(diagnostic, diagnostic));
            JsonNode details = diagnosticResult(api, "live");
            assertEquals(1, details.path("examples").size());
            assertEquals("req-42", details.path("examples").get(0).path("requestId").asText());
            assertEquals(0, diagnosticResult(api, "backfill").path("examples").size());
        }
    }

    private static JsonNode result(AnalyticsController api, String dataset) throws Exception {
        return Json.MAPPER.valueToTree(api.metrics("demo-tenant", "checkout", dataset,
                "tumbling", "latencyMs", START.toString(), START.plusSeconds(30).toString(), 10)).path("rows");
    }

    private static JsonNode diagnosticResult(AnalyticsController api, String dataset) throws Exception {
        return Json.MAPPER.valueToTree(api.diagnostics("demo-tenant", "checkout", dataset, "tumbling",
                START.toString(), START.plusSeconds(30).toString()));
    }

    private static String row(String dataset, int revision, long count, double sum) {
        return Json.write(Map.ofEntries(
                Map.entry("dataset", dataset), Map.entry("tenant", "demo-tenant"), Map.entry("source", "checkout"),
                Map.entry("windowType", "tumbling"), Map.entry("metric", "latencyMs"),
                Map.entry("windowStartMs", START.toEpochMilli()), Map.entry("windowEndMs", START.plusSeconds(30).toEpochMilli()),
                Map.entry("sampleCount", count), Map.entry("metricSum", sum), Map.entry("errorCount", 1),
                Map.entry("lastIngestMs", START.plusSeconds(30).toEpochMilli()), Map.entry("revision", revision)));
    }

    private static void awaitSchema(ClickHouse storage) throws Exception {
        IOException lastFailure = null;
        for (int attempt = 0; attempt < 10; attempt++) {
            try {
                storage.execute("SELECT 1 FROM pulse.aggregate_rows LIMIT 0", Map.of());
                return;
            } catch (IOException unavailable) {
                lastFailure = unavailable;
                Thread.sleep(500);
            }
        }
        throw new IOException("ClickHouse did not initialize the PulseStream schema", lastFailure);
    }
}
