package dev.pulsestream.common;

import java.util.ArrayList;
import java.util.List;

public record WindowSpec(String name, long size, long step) implements java.io.Serializable {
    public static final WindowSpec TUMBLING = new WindowSpec("tumbling", 30_000, 30_000);
    public static final WindowSpec SLIDING = new WindowSpec("sliding", 60_000, 15_000);
    public static final List<WindowSpec> ALL = List.of(TUMBLING, SLIDING);

    public List<Long> ends(long time, long watermark) {
        List<Long> open = new ArrayList<>();
        long latestStart = Math.floorDiv(time, step) * step;
        for (long start = latestStart; time < start + size; start -= step) {
            long end = start + size;
            if (end - 1 > watermark) {
                open.add(end);
            }
        }
        return open;
    }

    public int membersPerEvent() {
        return Math.toIntExact(size / step);
    }
}
