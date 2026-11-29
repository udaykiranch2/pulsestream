package dev.pulsestream.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

class ProcessingRulesTest {
    @Test
    void tumblingWindowClosesAtEndMinusOneAndKeepsOtherWindowsOpen() {
        assertEquals(List.of(60_000L), WindowSpec.TUMBLING.ends(30_000, 29_999));
        assertEquals(List.of(30_000L), WindowSpec.TUMBLING.ends(29_999, 29_998));
        assertEquals(List.of(), WindowSpec.TUMBLING.ends(29_999, 29_999));
        assertEquals(List.of(75_000L, 60_000L, 45_000L, 30_000L), WindowSpec.SLIDING.ends(17_000, 0));
        assertEquals(List.of(75_000L, 60_000L), WindowSpec.SLIDING.ends(17_000, 44_999));
    }

    @Test
    void alertsRequireMinimumSamplesAndRespectCooldown() {
        var rule = new AnomalyRule(5, 0.3, 60_000);
        assertFalse(rule.trips(30_000, 4, 4, null));
        assertFalse(rule.trips(30_000, 5, 1, null));
        assertTrue(rule.trips(30_000, 10, 3, null));
        assertFalse(rule.trips(60_000, 10, 4, 30_000L));
        assertTrue(rule.trips(90_000, 10, 4, 30_000L));
        assertEquals(AnomalyRule.id("tenant", "billing", 30_000), AnomalyRule.id("tenant", "billing", 30_000));
        assertNotEquals(AnomalyRule.id("tenant", "billing", 30_000), AnomalyRule.id("tenant", "checkout", 30_000));
    }
}
