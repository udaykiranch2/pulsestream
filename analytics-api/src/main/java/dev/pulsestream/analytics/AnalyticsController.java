package dev.pulsestream.analytics;

import dev.pulsestream.common.ClickHouse;
import dev.pulsestream.common.Json;
import dev.pulsestream.common.Settings;
import dev.pulsestream.common.WindowSpec;
import dev.pulsestream.schema.TelemetryRules;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
final class AnalyticsController {
    private static final Logger LOG = LoggerFactory.getLogger(AnalyticsController.class);
    private static final String METRICS = """
            SELECT tenant, source, windowType, metric, windowStartMs, windowEndMs,
                   tupleElement(sample, 1) AS sampleCount, tupleElement(sample, 2) AS metricSum,
                   tupleElement(sample, 3) AS errorCount, tupleElement(sample, 4) AS lastIngestMs,
                   tupleElement(sample, 5) AS firstVisibleMs
            FROM (
                SELECT tenant, source, windowType, metric, windowStartMs, windowEndMs,
                       argMax(tuple(sampleCount, metricSum, errorCount, lastIngestMs, firstVisibleMs),
                              tuple(revision, sampleCount, errorCount, metricSum, lastIngestMs, -firstVisibleMs)) AS sample
                FROM pulse.aggregate_rows
                WHERE dataset = {dataset:String} AND tenant = {tenant:String} AND windowType = {window:String}
                  AND windowStartMs >= {from:Int64} AND windowStartMs < {to:Int64}
                  AND ({source:String} = '' OR source = {source:String})
                  AND ({metric:String} = '' OR metric = {metric:String})
                GROUP BY tenant, source, windowType, metric, windowStartMs, windowEndMs
            )
            ORDER BY windowStartMs DESC, source, metric
            LIMIT {limit:UInt32}
            """;
    private static final String ALERTS = """
            SELECT alertId, tenant, source, rule, windowEndMs, windowEndMs - {windowSize:Int64} AS windowStartMs,
                   tupleElement(sample, 1) AS sampleCount,
                   tupleElement(sample, 2) AS errorCount, tupleElement(sample, 3) AS errorRate
            FROM (
                SELECT alertId, tenant, source, rule, windowEndMs,
                       max(tuple(sampleCount, errorCount, errorRate)) AS sample
                FROM pulse.alert_rows
                WHERE tenant = {tenant:String} AND ({source:String} = '' OR source = {source:String})
                  AND windowEndMs >= {from:Int64} AND windowEndMs < {to:Int64}
                GROUP BY alertId, tenant, source, rule, windowEndMs
            )
            ORDER BY windowEndMs DESC, source, alertId
            LIMIT 201
            """;
    private static final String DIAGNOSTICS = """
            SELECT errorCount, examplesJson
            FROM pulse.window_diagnostics
            WHERE dataset = {dataset:String} AND tenant = {tenant:String} AND source = {source:String}
              AND windowType = {window:String} AND windowStartMs = {from:Int64} AND windowEndMs = {to:Int64}
            ORDER BY errorCount DESC, capturedCount DESC, examplesJson DESC
            LIMIT 1
            """;
    private final ClickHouse database;

    AnalyticsController(ClickHouse database) {
        this.database = database;
    }

    @GetMapping("/metrics")
    Map<String, ?> metrics(@RequestParam(name = "tenant", defaultValue = "demo-tenant") String tenant,
                           @RequestParam(name = "source", defaultValue = "") String source,
                           @RequestParam(name = "dataset", defaultValue = "live") String dataset,
                           @RequestParam(name = "window", defaultValue = "tumbling") String window,
                           @RequestParam(name = "metric", defaultValue = "") String metric,
                           @RequestParam(name = "from", required = false) String from,
                           @RequestParam(name = "to", required = false) String to,
                           @RequestParam(name = "limit", defaultValue = "1000") int limit) throws Exception {
        var params = filters(tenant, source, from, to);
        if (!dataset.equals("live")) {
            Settings.replayTopic(dataset);
        }
        if (!List.of("tumbling", "sliding").contains(window)) {
            throw new IllegalArgumentException("window must be tumbling or sliding");
        }
        if (!metric.isBlank() && !TelemetryRules.METRICS.contains(metric)) {
            throw new IllegalArgumentException("Unsupported metric");
        }
        if (limit < 1 || limit > 5000) {
            throw new IllegalArgumentException("limit must be between 1 and 5000");
        }
        params.putAll(Map.of("dataset", dataset, "window", window, "metric", metric, "limit", Integer.toString(limit + 1)));
        var rows = database.query(METRICS, params);
        return Map.of("dataset", dataset, "rows", rows.subList(0, Math.min(limit, rows.size())), "truncated", rows.size() > limit);
    }

    @GetMapping("/alerts")
    Map<String, ?> alerts(@RequestParam(name = "tenant", defaultValue = "demo-tenant") String tenant,
                          @RequestParam(name = "source", defaultValue = "") String source,
                          @RequestParam(name = "from", required = false) String from,
                          @RequestParam(name = "to", required = false) String to) throws Exception {
        var params = filters(tenant, source, from, to);
        params.put("windowSize", Long.toString(WindowSpec.TUMBLING.size()));
        var rows = database.query(ALERTS, params);
        return Map.of("alerts", rows.subList(0, Math.min(200, rows.size())), "truncated", rows.size() > 200);
    }

    @GetMapping("/window-diagnostics")
    Map<String, ?> diagnostics(@RequestParam(name = "tenant") String tenant,
                               @RequestParam(name = "source") String source,
                               @RequestParam(name = "dataset", defaultValue = "live") String dataset,
                               @RequestParam(name = "window", defaultValue = "tumbling") String window,
                               @RequestParam(name = "from") String from,
                               @RequestParam(name = "to") String to) throws Exception {
        var rows = database.query(DIAGNOSTICS, diagnosticFilters(tenant, source, dataset, window, from, to));
        if (rows.isEmpty()) {
            return Map.of("examples", List.of());
        }
        var row = rows.getFirst();
        return Map.of("examples", Json.MAPPER.readTree(row.path("examplesJson").asText()), "errorCount", row.path("errorCount"));
    }

    static Map<String, String> diagnosticFilters(String tenant, String source, String dataset, String window,
                                                  String from, String to) {
        TelemetryRules.label(source);
        if (!dataset.equals("live")) {
            Settings.replayTopic(dataset);
        }
        WindowSpec spec = WindowSpec.ALL.stream().filter(candidate -> candidate.name().equals(window)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("window must be tumbling or sliding"));
        var params = filters(tenant, source, from, to);
        long start = Long.parseLong(params.get("from"));
        long end = Long.parseLong(params.get("to"));
        if (start % spec.step() != 0 || end - start != spec.size()) {
            throw new IllegalArgumentException("Specify the exact start and end of a finalized window");
        }
        params.putAll(Map.of("dataset", dataset, "window", window));
        return params;
    }

    static Map<String, String> filters(String tenant, String source, String from, String to) {
        TelemetryRules.label(tenant);
        if (!source.isEmpty()) {
            TelemetryRules.label(source);
        }
        Instant upper = to == null ? Instant.now().plusSeconds(300) : Instant.parse(to);
        Instant lower = from == null ? upper.minus(Duration.ofHours(1)) : Instant.parse(from);
        if (!upper.isAfter(lower) || Duration.between(lower, upper).compareTo(Duration.ofDays(7)) > 0
                || lower.isBefore(Instant.parse("2000-01-01T00:00:00Z"))
                || upper.isAfter(Instant.parse("2200-01-01T00:00:00Z"))) {
            throw new IllegalArgumentException("Specify a positive UTC range up to 7 days");
        }
        return new HashMap<>(Map.of("tenant", tenant, "source", source, "from", Long.toString(lower.toEpochMilli()),
                "to", Long.toString(upper.toEpochMilli())));
    }

    @ExceptionHandler({IllegalArgumentException.class, DateTimeParseException.class})
    ResponseEntity<Map<String, String>> invalid(RuntimeException failure) {
        return ResponseEntity.badRequest().body(Map.of("error", failure.getMessage()));
    }

    @ExceptionHandler({IOException.class, InterruptedException.class})
    ResponseEntity<Map<String, String>> unavailable(Exception failure) {
        if (failure instanceof InterruptedException) {
            Thread.currentThread().interrupt();
        }
        LOG.warn("Analytics query did not complete", failure);
        return ResponseEntity.status(503).body(Map.of("error", "Analytics storage is temporarily unavailable"));
    }
}
