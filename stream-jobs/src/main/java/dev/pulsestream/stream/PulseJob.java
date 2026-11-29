package dev.pulsestream.stream;

import dev.pulsestream.common.AnomalyRule;
import dev.pulsestream.common.Json;
import dev.pulsestream.common.Settings;
import java.time.Duration;
import java.util.Map;
import org.apache.flink.api.common.eventtime.BoundedOutOfOrdernessWatermarks;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

public final class PulseJob {
    static final OutputTag<String> INVALID = new OutputTag<String>("invalid-events") {};
    static final OutputTag<String> LATE = new OutputTag<String>("late-events") {};
    static final OutputTag<String> ALERT = new OutputTag<String>("alerts") {};
    static final OutputTag<String> DIAGNOSTICS = new OutputTag<String>("window-diagnostics") {};

    private PulseJob() {}

    public static void main(String[] args) throws Exception {
        if (args.length > 1) {
            throw new IllegalArgumentException("Specify one replay dataset or omit it to run live");
        }
        boolean replay = args.length == 1;
        String dataset = replay ? args[0] : "live";
        String topic = replay ? Settings.replayTopic(dataset) : Settings.RAW;

        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(Settings.integer("PULSE_PARALLELISM", 2, 1, 32));
        env.enableCheckpointing(5000);
        var checkpoints = env.getCheckpointConfig();
        checkpoints.setCheckpointStorage(Settings.get("PULSE_CHECKPOINTS", "file:///state/checkpoints") + "/" + dataset);
        checkpoints.setExternalizedCheckpointCleanup(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        checkpoints.setMinPauseBetweenCheckpoints(1000);
        checkpoints.setCheckpointTimeout(60_000);

        var builder = KafkaSource.<Inbound>builder().setBootstrapServers(Settings.kafka()).setTopics(topic)
                .setStartingOffsets(OffsetsInitializer.earliest()).setGroupId("pulse-flink-" + dataset)
                .setDeserializer(new Inbound.Decoder());
        if (replay) {
            builder.setBounded(OffsetsInitializer.latest());
        }

        var decoded = env.fromSource(builder.build(), watermarks(replay), "Kafka telemetry").uid("telemetry-source")
                .process(new ProcessFunction<Inbound, Inbound>() {
                    @Override
                    public void processElement(Inbound event, Context context, Collector<Inbound> output) {
                        if (event.invalid == null) {
                            output.collect(event);
                        } else {
                            context.output(INVALID, Json.write(Map.of("origin", "raw", "reason", event.invalid,
                                    "topic", event.topic, "partition", event.partition, "offset", event.offset)));
                        }
                    }
                }).name("Route invalid records").uid("validate-wire");
        var rule = new AnomalyRule(Settings.integer("PULSE_ALERT_MIN_SAMPLES", 5, 1, 100000),
                Settings.integer("PULSE_ALERT_ERROR_PERCENT", 30, 1, 100) / 100.0, 60_000);
        var aggregates = decoded.keyBy(Inbound::key)
                .process(new AggregateWindows(dataset, replay, Settings.integer("PULSE_DEDUP_MINUTES", 10, 1, 1440), rule))
                .name("Event-time windows and alerts").uid("event-time-windows");
        aggregates.addSink(new AggregateSink("aggregate_rows")).name("ClickHouse aggregates").uid("aggregate-sink");
        aggregates.getSideOutput(DIAGNOSTICS).addSink(new AggregateSink("window_diagnostics"))
                .name("ClickHouse window diagnostics").uid("window-diagnostics-sink");
        if (!replay) {
            decoded.getSideOutput(INVALID).sinkTo(sink(Settings.INVALID)).name("Invalid events").uid("invalid-sink");
            aggregates.getSideOutput(LATE).sinkTo(sink(Settings.LATE)).name("Late events").uid("late-sink");
            aggregates.getSideOutput(ALERT).sinkTo(sink(Settings.ALERTS)).name("Threshold alerts").uid("alert-sink");
        }
        env.execute("PulseStream " + dataset);
    }

    private static WatermarkStrategy<Inbound> watermarks(boolean replay) {
        if (replay) {
            // The bounded Kafka source emits the terminal watermark; all archived events get a chance to enter windows.
            return WatermarkStrategy.<Inbound>noWatermarks().withTimestampAssigner((event, timestamp) -> event.eventTime);
        }
        Duration delay = Duration.ofSeconds(Settings.integer("PULSE_WATERMARK_SECONDS", 5, 0, 600));
        WatermarkStrategy<Inbound> strategy = ignored -> new WatermarkGenerator<>() {
            private final BoundedOutOfOrdernessWatermarks<Inbound> valid = new BoundedOutOfOrdernessWatermarks<>(delay);

            @Override
            public void onEvent(Inbound event, long timestamp, WatermarkOutput output) {
                if (event.invalid == null) {
                    valid.onEvent(event, timestamp, output);
                }
            }

            @Override
            public void onPeriodicEmit(WatermarkOutput output) {
                valid.onPeriodicEmit(output);
            }
        };
        return strategy.withTimestampAssigner((event, timestamp) -> event.eventTime)
                .withIdleness(Duration.ofSeconds(Settings.integer("PULSE_IDLE_SECONDS", 4, 1, 600)));
    }

    private static KafkaSink<String> sink(String topic) {
        return KafkaSink.<String>builder().setBootstrapServers(Settings.kafka())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder().setTopic(topic)
                        .setValueSerializationSchema(new SimpleStringSchema()).build())
                .build();
    }
}
