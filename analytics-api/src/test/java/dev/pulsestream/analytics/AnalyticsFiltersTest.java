package dev.pulsestream.analytics;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Instant;
import org.junit.jupiter.api.Test;

class AnalyticsFiltersTest {
    @Test
    void bindsUtcRangeAndIdentifiers() {
        String start = "2026-01-01T00:00:00Z";
        String end = "2026-01-02T00:00:00Z";
        var filters = AnalyticsController.filters("demo-tenant", "checkout", start, end);
        assertEquals("checkout", filters.get("source"));
        assertEquals(Instant.parse(start).toEpochMilli(), Long.parseLong(filters.get("from")));
        assertEquals(Instant.parse(end).toEpochMilli(), Long.parseLong(filters.get("to")));
    }

    @Test
    void rejectsReversedLongAndInvalidRanges() {
        assertThrows(IllegalArgumentException.class,
                () -> AnalyticsController.filters("demo", "", "2026-01-03T00:00:00Z", "2026-01-01T00:00:00Z"));
        assertThrows(IllegalArgumentException.class,
                () -> AnalyticsController.filters("demo", "", "2026-01-01T00:00:00Z", "2026-01-09T00:00:00Z"));
        assertThrows(IllegalArgumentException.class, () -> AnalyticsController.filters("broken/tenant", "", null, null));
    }

    @Test
    void diagnosticsRequiresOneExactWindowAndNamedSource() {
        String start = "2026-01-01T00:00:15Z";
        String end = "2026-01-01T00:01:15Z";
        var filters = AnalyticsController.diagnosticFilters("demo", "checkout", "backfill-1", "sliding", start, end);
        assertEquals("backfill-1", filters.get("dataset"));
        assertEquals("sliding", filters.get("window"));
        assertThrows(IllegalArgumentException.class,
                () -> AnalyticsController.diagnosticFilters("demo", "checkout", "live", "tumbling", start, end));
        assertThrows(IllegalArgumentException.class,
                () -> AnalyticsController.diagnosticFilters("demo", "", "live", "sliding", start, end));
        assertThrows(IllegalArgumentException.class,
                () -> AnalyticsController.diagnosticFilters("demo", "checkout", "live", "sliding",
                        "2026-01-01T00:00:16Z", "2026-01-01T00:01:16Z"));
    }
}
