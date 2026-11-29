package dev.pulsestream.common;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

public record AnomalyRule(int minimumSamples, double errorThreshold, long cooldownMillis) implements Serializable {
    public boolean trips(long windowEnd, long samples, long errors, Long lastAlertEnd) {
        return samples >= minimumSamples
                && (double) errors / samples >= errorThreshold
                && (lastAlertEnd == null || windowEnd - lastAlertEnd >= cooldownMillis);
    }

    public static String id(String tenant, String source, long end) {
        return UUID.nameUUIDFromBytes(("error-rate-v1/" + Settings.sourceKey(tenant, source) + "/" + end)
                .getBytes(StandardCharsets.UTF_8)).toString();
    }
}
