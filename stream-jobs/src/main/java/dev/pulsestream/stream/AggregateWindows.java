package dev.pulsestream.stream;

import dev.pulsestream.common.AnomalyRule;
import dev.pulsestream.common.Json;
import dev.pulsestream.common.WindowSpec;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

final class AggregateWindows extends KeyedProcessFunction<String, Inbound, String> {
    private static final int MAX_ERROR_EXAMPLES = 10;
    private final String dataset;
    private final boolean replay;
    private final int dedupMinutes;
    private final AnomalyRule anomaly;
    private transient MapState<String, Boolean> seen;
    private transient MapState<Long, Bucket> tumbling;
    private transient MapState<Long, Bucket> sliding;
    private transient MapState<String, List<String>> errorExamples;
    private transient ValueState<Long> lastAlert;
    private transient Counter duplicates;
    private transient Counter late;
    private transient Counter finalized;
    private transient Counter alerts;

    AggregateWindows(String dataset, boolean replay, int dedupMinutes, AnomalyRule anomaly) {
        this.dataset = dataset;
        this.replay = replay;
        this.dedupMinutes = dedupMinutes;
        this.anomaly = anomaly;
    }

    @Override
    public void open(OpenContext ignored) throws Exception {
        var ids = new MapStateDescriptor<>("event-ids", Types.STRING, Types.BOOLEAN);
        if (!replay) {
            ids.enableTimeToLive(StateTtlConfig.newBuilder(Duration.ofMinutes(dedupMinutes))
                    .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                    .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                    .cleanupIncrementally(32, false).build());
        }
        seen = getRuntimeContext().getMapState(ids);
        tumbling = getRuntimeContext().getMapState(new MapStateDescriptor<>("tumbling", Types.LONG, Types.POJO(Bucket.class)));
        sliding = getRuntimeContext().getMapState(new MapStateDescriptor<>("sliding", Types.LONG, Types.POJO(Bucket.class)));
        errorExamples = getRuntimeContext().getMapState(new MapStateDescriptor<>("window-error-examples",
                Types.STRING, Types.LIST(Types.STRING)));
        lastAlert = getRuntimeContext().getState(new ValueStateDescriptor<>("last-alert-end", Types.LONG));
        var metrics = getRuntimeContext().getMetricGroup();
        duplicates = metrics.counter("pulse_duplicates");
        late = metrics.counter("pulse_late_events");
        finalized = metrics.counter("pulse_finalized_windows");
        alerts = metrics.counter("pulse_alerts");
    }

    @Override
    public void processElement(Inbound input, Context context, Collector<String> output) throws Exception {
        if (seen.contains(input.eventId)) {
            duplicates.inc();
            return;
        }
        seen.put(input.eventId, true);
        long watermark = context.timerService().currentWatermark();
        double status = input.metrics.getOrDefault("statusCode", 0.0);
        String example = status >= 500 ? Json.write(new ErrorExample(input.eventId, input.eventTime, input.eventType,
                status, input.metrics.get("latencyMs"), input.requestId, input.traceId, input.deployment)) : null;
        int skipped = add(WindowSpec.TUMBLING, tumbling, input, watermark, context, example)
                + add(WindowSpec.SLIDING, sliding, input, watermark, context, example);
        if (skipped > 0 && !replay) {
            late.inc();
            context.output(PulseJob.LATE, Json.write(Map.of("eventId", input.eventId, "tenant", input.tenant,
                    "source", input.source, "eventTimeMs", input.eventTime, "watermarkMs", watermark,
                    "skippedWindows", skipped, "partition", input.partition, "offset", input.offset)));
        }
    }

    private int add(WindowSpec spec, MapState<Long, Bucket> state, Inbound input, long watermark, Context context,
                    String example) throws Exception {
        var ends = spec.ends(input.eventTime, watermark);
        for (long end : ends) {
            Bucket bucket = state.get(end);
            if (bucket == null) {
                bucket = new Bucket();
                context.timerService().registerEventTimeTimer(end - 1);
            }
            bucket.add(input, example != null);
            state.put(end, bucket);
            if (example != null) {
                String key = spec.name() + "/" + end;
                List<String> samples = errorExamples.get(key);
                if (samples == null) {
                    samples = new ArrayList<>();
                }
                if (samples.size() < MAX_ERROR_EXAMPLES) {
                    samples.add(example);
                    errorExamples.put(key, samples);
                }
            }
        }
        return spec.membersPerEvent() - ends.size();
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext context, Collector<String> output) throws Exception {
        long end = timestamp + 1;
        emit(WindowSpec.TUMBLING, tumbling, end, context, output);
        emit(WindowSpec.SLIDING, sliding, end, context, output);
    }

    private void emit(WindowSpec spec, MapState<Long, Bucket> state, long end, OnTimerContext context,
                      Collector<String> output) throws Exception {
        Bucket bucket = state.get(end);
        if (bucket == null) {
            return;
        }
        String[] key = context.getCurrentKey().split("/", 2);
        for (var entry : bucket.counts.entrySet()) {
            String metric = entry.getKey();
            output.collect(Json.write(new MetricRow(dataset, key[0], key[1], spec.name(), metric,
                    end - spec.size(), end, entry.getValue(), bucket.sums.get(metric),
                    bucket.metricErrors.getOrDefault(metric, 0L), bucket.lastIngestMs, 1)));
        }
        String sampleKey = spec.name() + "/" + end;
        List<String> samples = errorExamples.get(sampleKey);
        if (samples != null) {
            String examplesJson = "[" + String.join(",", samples) + "]";
            context.output(PulseJob.DIAGNOSTICS, Json.write(new DiagnosticRow(dataset, key[0], key[1], spec.name(),
                    end - spec.size(), end, bucket.errors, samples.size(), examplesJson)));
            errorExamples.remove(sampleKey);
        }
        if (!replay && spec == WindowSpec.TUMBLING && anomaly.trips(end, bucket.samples, bucket.errors, lastAlert.value())) {
            context.output(PulseJob.ALERT, Json.write(new AlertRow(AnomalyRule.id(key[0], key[1], end), key[0], key[1],
                    "error-rate", end, bucket.samples, bucket.errors, (double) bucket.errors / bucket.samples)));
            lastAlert.update(end);
            alerts.inc();
        }
        state.remove(end);
        finalized.inc();
    }

    public static class Bucket {
        public long samples;
        public long errors;
        public long lastIngestMs;
        public Map<String, Long> counts = new HashMap<>();
        public Map<String, Double> sums = new HashMap<>();
        public Map<String, Long> metricErrors = new HashMap<>();

        public Bucket() {}

        void add(Inbound input, boolean error) {
            samples++;
            if (error) {
                errors++;
            }
            lastIngestMs = Math.max(input.ingestTime, lastIngestMs);
            input.metrics.forEach((metric, value) -> {
                counts.merge(metric, 1L, Long::sum);
                sums.merge(metric, value, Double::sum);
                if (error) {
                    metricErrors.merge(metric, 1L, Long::sum);
                }
            });
        }
    }

    record MetricRow(String dataset, String tenant, String source, String windowType, String metric, long windowStartMs,
                     long windowEndMs, long sampleCount, double metricSum, long errorCount, long lastIngestMs, int revision) {}

    record AlertRow(String alertId, String tenant, String source, String rule, long windowEndMs, long sampleCount,
                    long errorCount, double errorRate) {}

    record DiagnosticRow(String dataset, String tenant, String source, String windowType, long windowStartMs,
                         long windowEndMs, long errorCount, int capturedCount, String examplesJson) {}

    record ErrorExample(String eventId, long eventTimeMs, String eventType, double statusCode, Double latencyMs,
                        String requestId, String traceId, String deployment) {}
}
