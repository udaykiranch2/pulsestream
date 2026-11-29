package dev.pulsestream.schema;

import static dev.pulsestream.schema.Registry.InvalidWireEvent;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.function.IntFunction;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;

public final class AvroWire {
    private static final int PREFIX_BYTES = 5;

    private AvroWire() {}

    public static byte[] encode(TelemetryEvent event, int schemaId) {
        TelemetryRules.validate(event);
        Schema writer = Registry.CONTRACTS.get(event.schemaVersion());
        var record = new GenericData.Record(writer);
        record.put("eventId", event.eventId().toString());
        record.put("tenantId", event.tenantId());
        record.put("sourceId", event.sourceId());
        record.put("eventType", event.eventType());
        record.put("eventTime", event.eventTime().toEpochMilli());
        record.put("ingestTime", event.ingestTime().toEpochMilli());
        record.put("schemaVersion", event.schemaVersion());
        record.put("metrics", event.metrics());
        var attributes = new HashMap<>(event.attributes());
        if (event.schemaVersion() == 2) {
            record.put("deployment", attributes.remove("deployment"));
        }
        record.put("attributes", attributes);
        try {
            var bytes = new ByteArrayOutputStream();
            bytes.write(ByteBuffer.allocate(PREFIX_BYTES).put((byte) 0).putInt(schemaId).array());
            var encoder = EncoderFactory.get().directBinaryEncoder(bytes, null);
            new GenericDatumWriter<GenericRecord>(writer).write(record, encoder);
            encoder.flush();
            return bytes.toByteArray();
        } catch (IOException failure) {
            throw new IllegalStateException("Could not encode in-memory Avro record", failure);
        }
    }

    public static TelemetryEvent decode(byte[] bytes, Registry registry) {
        return decode(bytes, registry::schema);
    }

    static TelemetryEvent decode(byte[] bytes, IntFunction<Schema> schemas) {
        if (bytes == null || bytes.length <= PREFIX_BYTES || bytes.length > TelemetryRules.MAX_BYTES || bytes[0] != 0) {
            throw new InvalidWireEvent("Invalid Avro envelope");
        }
        int id = ByteBuffer.wrap(bytes, 1, 4).getInt();
        if (id <= 0) {
            throw new InvalidWireEvent("Invalid schema ID");
        }
        // A registry outage must fail the input task so Kafka can retry from its checkpoint.
        Schema writer = schemas.apply(id);
        try {
            var decoder = DecoderFactory.get().binaryDecoder(bytes, PREFIX_BYTES, bytes.length - PREFIX_BYTES, null);
            var record = new GenericDatumReader<GenericRecord>(writer, Registry.CONTRACTS.get(2)).read(null, decoder);
            if (!decoder.isEnd()) {
                throw new InvalidWireEvent("Trailing bytes in Avro record");
            }
            int version = (Integer) record.get("schemaVersion");
            if (!writer.equals(Registry.CONTRACTS.get(version))) {
                throw new InvalidWireEvent("Version does not match writer schema");
            }
            Map<String, Double> metrics = new HashMap<>();
            ((Map<?, ?>) record.get("metrics")).forEach((name, value) -> metrics.put(name.toString(), (Double) value));
            Map<String, String> attributes = new HashMap<>();
            ((Map<?, ?>) record.get("attributes")).forEach((name, value) -> attributes.put(name.toString(), value.toString()));
            if (record.get("deployment") != null) {
                attributes.put("deployment", record.get("deployment").toString());
            }
            var event = new TelemetryEvent(UUID.fromString(record.get("eventId").toString()),
                    record.get("tenantId").toString(), record.get("sourceId").toString(), record.get("eventType").toString(),
                    Instant.ofEpochMilli((Long) record.get("eventTime")), Instant.ofEpochMilli((Long) record.get("ingestTime")),
                    version, metrics, attributes);
            TelemetryRules.validate(event);
            return event;
        } catch (IOException | RuntimeException failure) {
            throw new InvalidWireEvent("Invalid Avro telemetry", failure);
        }
    }
}
