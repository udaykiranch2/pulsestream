package dev.pulsestream.stream;

import dev.pulsestream.common.ClickHouse;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;

final class AggregateSink extends RichSinkFunction<String> implements CheckpointedFunction {
    private final String table;
    private transient List<String> pending;
    private transient ClickHouse clickHouse;

    AggregateSink(String table) {
        this.table = table;
    }

    @Override
    public void open(OpenContext ignored) {
        clickHouse = new ClickHouse();
        pending = new ArrayList<>(500);
    }

    @Override
    public void invoke(String row, Context context) throws Exception {
        pending.add(row);
        if (pending.size() >= 500) {
            flush();
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        // Fail this checkpoint on a write failure. Source offsets must advance only after the sink flush.
        flush();
    }

    @Override
    public void initializeState(FunctionInitializationContext context) {
        // ClickHouse is an at-least-once sink; flushed rows can be retried after recovery.
    }

    @Override
    public void finish() throws Exception {
        flush();
    }

    private void flush() throws Exception {
        clickHouse.insert(table, pending);
        pending.clear();
    }
}
