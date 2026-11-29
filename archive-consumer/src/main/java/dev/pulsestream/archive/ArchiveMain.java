package dev.pulsestream.archive;

import dev.pulsestream.common.KafkaIO;
import dev.pulsestream.common.Settings;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class ArchiveMain {
    static final String GROUP = Settings.get("PULSE_ARCHIVE_GROUP", "pulse-archive");
    private static final Logger LOG = LoggerFactory.getLogger(ArchiveMain.class);

    private ArchiveMain() {}

    public static void main(String[] args) throws Exception {
        try (var archive = new ObjectArchive()) {
            if (args.length == 0) {
                LOG.info("Archiving topic {} in consumer group {}", Settings.RAW, GROUP);
                KafkaIO.run(Settings.RAW, GROUP, batch -> {
                    for (var partition : batch.partitions()) {
                        archive.write(partition.partition(), batch.records(partition));
                    }
                });
                return;
            }

            if (args.length != 4 || !args[0].equals("replay")) {
                throw new IllegalArgumentException("Usage: archive [replay <dataset> <from> <to>]");
            }
            Instant from = Instant.parse(args[2]);
            Instant to = Instant.parse(args[3]);
            if (!to.isAfter(from) || Duration.between(from, to).compareTo(Duration.ofDays(7)) > 0) {
                throw new IllegalArgumentException("Specify a positive replay range of up to 7 days");
            }
            Map<String, Object> result = new Replay(archive).publish(args[1], from, to);
            System.out.println(dev.pulsestream.common.Json.write(result));
        }
    }
}
