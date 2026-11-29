package dev.pulsestream.stream;

import dev.pulsestream.common.Settings;
import dev.pulsestream.schema.AvroWire;
import dev.pulsestream.schema.Registry;
import java.io.IOException;
import java.util.Map;
import java.util.regex.Pattern;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

public class Inbound {
    private static final Pattern LOG_VALUE = Pattern.compile("[A-Za-z0-9._:-]{1,128}");

    public String eventId;
    public String tenant;
    public String source;
    public long eventTime;
    public long ingestTime;
    public Map<String, Double> metrics;
    public String eventType;
    public String requestId;
    public String traceId;
    public String deployment;
    public int partition;
    public long offset;
    public String topic;
    public String invalid;

    public Inbound() {}

    String key() {
        return Settings.sourceKey(tenant, source);
    }

    private static String logValue(String value) {
        return value != null && LOG_VALUE.matcher(value).matches() ? value : null;
    }

    public static class Decoder implements KafkaRecordDeserializationSchema<Inbound> {
        private transient Registry registry;

        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Inbound> output) throws IOException {
            if (registry == null) {
                registry = new Registry(Settings.registry());
            }
            var inbound = new Inbound();
            inbound.partition = record.partition();
            inbound.offset = record.offset();
            inbound.topic = record.topic();
            try {
                var event = AvroWire.decode(record.value(), registry);
                inbound.eventId = event.eventId().toString();
                inbound.tenant = event.tenantId();
                inbound.source = event.sourceId();
                inbound.eventTime = event.eventTime().toEpochMilli();
                inbound.ingestTime = event.ingestTime().toEpochMilli();
                inbound.metrics = new java.util.HashMap<>(event.metrics());
                inbound.eventType = event.eventType();
                inbound.requestId = logValue(event.attributes().get("requestId"));
                inbound.traceId = logValue(event.attributes().get("traceId"));
                inbound.deployment = logValue(event.attributes().get("deployment"));
            } catch (Registry.InvalidWireEvent failure) {
                inbound.invalid = failure.getMessage();
            }
            output.collect(inbound);
        }

        @Override
        public TypeInformation<Inbound> getProducedType() {
            return TypeInformation.of(Inbound.class);
        }
    }
}
