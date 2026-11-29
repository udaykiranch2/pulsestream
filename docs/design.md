# PulseStream design

## Kafka and schema contracts

The HTTP API validates bounded JSON before publishing an Avro message keyed by `tenantId/sourceId`. Kafka preserves arrival order within a partition and can redeliver records during retries. The demo broker uses one replica. A Kafka acknowledgement is the intake boundary. Processing and visibility follow asynchronously.

The Schema Registry maintains two versions of the Avro contract with backward-transitive compatibility. Adding a field with a default keeps the new reader compatible with both writers. Flink routes malformed frames and unknown schema IDs to the invalid topic. A Registry transport failure causes a processing failure so the input can be retried. [Schema Registry API](https://docs.confluent.io/platform/current/schema-registry/develop/api.html)

## Windowing and deduplication

Flink computes watermarks per Kafka partition using maximum observed event time minus the configured out-of-order delay. The live defaults are a 5-second delay and a 4-second idle-partition timeout. Idle partitions stop holding back the merged watermark. An entirely idle stream keeps its last watermark, so an open tail window may wait for another event. Stored wall time cannot by itself close a window. [Flink Kafka connector](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/)

State keys are `tenant/source`. Each event enters one 30-second tumbling window and four 60-second sliding windows with 15-second steps. Intervals are `[start,end)`. A timer finalizes each nonempty window when the watermark reaches `end - 1 ms`. An event can still contribute to open windows while being too late for others. A record on `telemetry.late` includes the input identity, watermark and number of skipped windows. Empty windows produce no rows.

Seen event IDs expire ten minutes after insertion by default. The TTL uses processing time, including downtime. A repeated ID within that horizon is discarded before windowing. The same ID after expiry can be processed again if its event time still belongs to an open window. Keys with large numbers of events within the horizon require corresponding state capacity. The bounded replay keeps seen IDs for its lifetime.

Threshold alerts use finalized tumbling windows across all events for each source. An alert requires five samples and a 30% server-error rate by default. The 60-second event-time cooldown is per tenant and source. The rule, key, and window end determine a stable alert ID. Kafka can redeliver alert records. The consumer commits offsets after ClickHouse acknowledges the insert and analytics groups by alert identity.

## Recoverability and ClickHouse reads

The live job checkpoints source offsets, keyed window and deduplication state, timers, and alert cooldown state every five seconds. Local Compose mounts the Flink state directory into both managers. A TaskManager restart restores the job through the JobManager. After a full Compose restart, the submit service selects the latest completed live checkpoint from the named volume. A restart begins with the recovered offsets and rebuilds watermarks from subsequent input. The checkpoint volume is a local deployment choice. [Flink checkpoints](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/checkpoints/)

The ClickHouse aggregate sink buffers up to 500 rows and also flushes at checkpoint barriers and bounded job completion. A failed flush fails the enclosing operation and preserves retryability. A write may succeed before a checkpoint completes, so recovery can write the same snapshot again. The analytics query groups by dataset, tenant, source, metric, window type and bounds before applying `argMax`. It selects the highest revision with deterministic tie-breakers and preserves the earliest visible timestamp for identical results. Live snapshots currently write revision 1. If live retry timing produces divergent equal-revision snapshots, the query orders by count, errors, sum and ingest time. Use a named backfill for an authoritative historical result. External records and live late diagnostics are delivered at least once. [ClickHouse argMax](https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/argmax)

## Archive and replay

The archive consumer groups each Kafka poll by partition, then writes an offset-ranged gzip JSON Lines object and a manifest with its record count and SHA-256. It commits Kafka offsets after both objects are present. Retrying identical ranges overwrites the same keys. A rebalance or interrupted poll can leave overlapping ranges. Replay traverses sorted manifests and emits each committed Kafka coordinate at most once.

The replay command snapshots archive consumer offsets, validates manifests and checksums, reads eligible raw events, and publishes to a new topic. A bounded Flink job captures that topic's end offsets. It holds watermarks until the source emits its terminal watermark, allowing it to include archived events that would have arrived too late online. Replay shares the same window code and writes distinct ClickHouse dataset rows. It emits zero live alerts and uses its own checkpoint path. A replay accepts at most seven days and one million published records by default.

## Trade-offs

| Choice | Trade-off |
|---|---|
| Event-time finalization with no correction writes | Predictable reads and alerts at the cost of a separate backfill for old events |
| Query-time grouping for ClickHouse retries | Immediate deduplication at an extra query cost |
| Partition-ranged gzip objects | Fewer object-store writes, with potentially overlapping manifests after recovery |
| Bounded replay and separate dataset | Reproducible, isolated results with a larger state footprint until the job's terminal watermark |
| Local filesystem checkpoints | Easy to inspect during a demo, tied to the host volume |


Performance figures belong with the matching [benchmark report](../benchmarks/README.md). Running the fixture alone verifies functional behavior and provides no throughput claim.
