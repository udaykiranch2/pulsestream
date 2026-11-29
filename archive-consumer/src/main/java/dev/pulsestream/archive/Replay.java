package dev.pulsestream.archive;

import dev.pulsestream.common.KafkaIO;
import dev.pulsestream.common.Settings;
import dev.pulsestream.schema.AvroWire;
import dev.pulsestream.schema.Registry;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

final class Replay {
    private final ObjectArchive archive;
    private final Registry registry = new Registry(Settings.registry());
    private final int maxEvents = Settings.integer("PULSE_REPLAY_MAX_EVENTS", 1_000_000, 1, 5_000_000);
    private final ArrayDeque<Future<RecordMetadata>> pending = new ArrayDeque<>();
    private long published;
    private long invalid;

    Replay(ObjectArchive archive) {
        this.archive = archive;
    }

    Map<String, Object> publish(String dataset, Instant from, Instant to) throws Exception {
        String topic = Settings.replayTopic(dataset);
        try (var admin = Admin.create(Map.of("bootstrap.servers", Settings.kafka(), "request.timeout.ms", "10000"));
             var producer = KafkaIO.producer()) {
            var cutoff = admin.listConsumerGroupOffsets(ArchiveMain.GROUP).partitionsToOffsetAndMetadata()
                    .get(15, TimeUnit.SECONDS);
            if (cutoff.keySet().stream().noneMatch(partition -> partition.topic().equals(Settings.RAW))) {
                throw new IllegalStateException("No committed archive offsets. Wait for the archiver before replaying.");
            }

            var replay = new NewTopic(topic, 3, (short) 1).configs(Map.of("retention.ms", "86400000"));
            admin.createTopics(List.of(replay)).all().get(15, TimeUnit.SECONDS);
            for (var entry : cutoff.entrySet()) {
                if (!entry.getKey().topic().equals(Settings.RAW)) {
                    continue;
                }
                int partition = entry.getKey().partition();
                long exclusiveEnd = entry.getValue().offset();
                long[] previous = {-1};
                for (String key : archive.manifests(partition)) {
                    var manifest = archive.readManifest(key);
                    if (manifest.partition() != partition || manifest.version() != 1) {
                        throw new IllegalStateException("Invalid archive manifest " + key);
                    }
                    if (manifest.firstOffset() >= exclusiveEnd) {
                        break;
                    }
                    if (manifest.lastOffset() <= previous[0]) {
                        continue;
                    }
                    archive.readRecords(manifest, record -> {
                        if (record.offset() > previous[0] && record.offset() < exclusiveEnd) {
                            previous[0] = record.offset();
                            publishRecord(record, from, to, producer, topic);
                        }
                    });
                }
            }
            while (!pending.isEmpty()) {
                pending.removeFirst().get(18, TimeUnit.SECONDS);
            }
        }
        return Map.of("dataset", dataset, "topic", topic, "published", published, "invalidSkipped", invalid);
    }

    private void publishRecord(ObjectArchive.ArchivedRecord record, Instant from, Instant to,
                               org.apache.kafka.clients.producer.KafkaProducer<String, byte[]> producer, String topic)
            throws Exception {
        try {
            var event = AvroWire.decode(record.value(), registry);
            if (event.eventTime().isBefore(from) || !event.eventTime().isBefore(to)) {
                return;
            }
            if (published >= maxEvents) {
                throw new IllegalStateException("Replay event limit reached. Use a shorter range and a fresh dataset.");
            }
            pending.addLast(producer.send(new ProducerRecord<>(topic,
                    Settings.sourceKey(event.tenantId(), event.sourceId()), record.value())));
            if (pending.size() >= 256) {
                pending.removeFirst().get(18, TimeUnit.SECONDS);
            }
            published++;
        } catch (Registry.InvalidWireEvent invalidRecord) {
            invalid++;
        }
    }
}
