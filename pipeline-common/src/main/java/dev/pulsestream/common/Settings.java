package dev.pulsestream.common;

public final class Settings {
    public static final String RAW = "telemetry.raw";
    public static final String LATE = "telemetry.late";
    public static final String INVALID = "telemetry.invalid";
    public static final String ALERTS = "telemetry.alerts";

    private Settings() {}

    public static String get(String key, String fallback) {
        String value = System.getenv(key);
        return value == null || value.isBlank() ? fallback : value;
    }

    public static int integer(String key, int fallback, int min, int max) {
        int value = Integer.parseInt(get(key, Integer.toString(fallback)));
        if (value < min || value > max) {
            throw new IllegalArgumentException(key + " must be between " + min + " and " + max);
        }
        return value;
    }

    public static String kafka() {
        return get("PULSE_KAFKA", "localhost:19092");
    }

    public static String registry() {
        return get("PULSE_REGISTRY", "http://localhost:8086");
    }

    public static String sourceKey(String tenant, String source) {
        return tenant + "/" + source;
    }

    public static String replayTopic(String dataset) {
        if (!dataset.matches("[a-z0-9][a-z0-9-]{0,39}") || dataset.equals("live")) {
            throw new IllegalArgumentException("Use a new replay dataset of at most 40 lowercase letters, digits or dashes");
        }
        return "telemetry.replay." + dataset;
    }
}
