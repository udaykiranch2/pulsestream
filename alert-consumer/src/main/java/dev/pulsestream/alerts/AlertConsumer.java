package dev.pulsestream.alerts;

import dev.pulsestream.common.ClickHouse;
import dev.pulsestream.common.Json;
import dev.pulsestream.common.KafkaIO;
import dev.pulsestream.common.Settings;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class AlertConsumer {
    private static final Logger LOG = LoggerFactory.getLogger(AlertConsumer.class);

    private AlertConsumer() {}

    public static void main(String[] args) throws Exception {
        var clickHouse = new ClickHouse();
        KafkaIO.run(Settings.ALERTS, "pulse-alert-store", batch -> {
            var rows = new ArrayList<String>(batch.count());
            for (var record : batch) {
                try {
                    var row = Json.MAPPER.readTree(record.value());
                    if (row == null || !row.path("alertId").isTextual() || !row.path("windowEndMs").isIntegralNumber()) {
                        throw new IOException("Invalid alert identity");
                    }
                    rows.add(new String(record.value(), StandardCharsets.UTF_8));
                } catch (IOException | IllegalArgumentException failure) {
                    LOG.warn("Ignoring malformed alert at partition {} offset {}", record.partition(), record.offset());
                }
            }
            clickHouse.insert("alert_rows", rows);
            LOG.info("Persisted {} alert rows", rows.size());
        });
    }
}
