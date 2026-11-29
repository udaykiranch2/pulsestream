package dev.pulsestream.common;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

public final class KafkaIO {
    private KafkaIO() {}

    public static KafkaProducer<String, byte[]> producer() {
        var properties = new Properties();
        properties.putAll(Map.of(
                "bootstrap.servers", Settings.kafka(),
                "acks", "all",
                "enable.idempotence", "true",
                "compression.type", "lz4",
                "linger.ms", "8",
                "max.block.ms", "5000",
                "request.timeout.ms", "10000",
                "delivery.timeout.ms", "15000"));
        return new KafkaProducer<>(properties, new StringSerializer(), new ByteArraySerializer());
    }

    public static KafkaConsumer<String, byte[]> consumer(String group) {
        var properties = new Properties();
        properties.putAll(Map.of(
                "bootstrap.servers", Settings.kafka(),
                "group.id", group,
                "enable.auto.commit", "false",
                "auto.offset.reset", "earliest",
                "max.poll.records", "1000",
                "max.poll.interval.ms", "300000"));
        return new KafkaConsumer<>(properties, new StringDeserializer(), new ByteArrayDeserializer());
    }

    public static void run(String topic, String group, Batch handler) throws Exception {
        try (var consumer = consumer(group)) {
            Thread shutdown = new Thread(consumer::wakeup, group + "-shutdown");
            Runtime.getRuntime().addShutdownHook(shutdown);
            try {
                consumer.subscribe(List.of(topic));
                while (!Thread.currentThread().isInterrupted()) {
                    var records = consumer.poll(Duration.ofSeconds(1));
                    if (!records.isEmpty()) {
                        handler.write(records);
                        consumer.commitSync();
                    }
                }
            } catch (WakeupException shutdownSignal) {
                // Poll or commit was interrupted. Any uncommitted records will be read again.
            } finally {
                try {
                    Runtime.getRuntime().removeShutdownHook(shutdown);
                } catch (IllegalStateException shutdownInProgress) {
                    // The JVM is already shutting down.
                }
            }
        }
    }

    @FunctionalInterface
    public interface Batch {
        void write(ConsumerRecords<String, byte[]> records) throws Exception;
    }
}
