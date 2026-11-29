# PulseStream — Engineering Deep Dive

A local, event-time streaming analytics platform for synthetic application telemetry.

**Scope:** implementation inspected from [PulseStream](https://github.com/udaykiranch2/pulsestream), main branch, 29 November 2026. Repository tree observed at `2e77be2f85f9ddcc249ea116802b7fd9bed92655`; individual files read from main. Static review only; no tests or benchmarks executed for this document.

## 1. Problem and use case

Imagine a checkout service generating request latency, HTTP status, CPU and byte-count telemetry. Operations teams need rolling metrics, error-rate alerts and the ability to investigate failed requests. Writing every event directly into a database and repeatedly scanning it for rolling statistics couples intake to analytics and makes late data difficult to handle. PulseStream separates durable intake, stateful processing, query serving and historical reprocessing. It is an educational observability data pipeline, not a replacement for a complete observability product or a production SLA-backed service.

## 2. Architecture and ownership

```mermaid
flowchart LR
  G[Generator or client] --> I[Spring Boot intake]
  I --> R[Schema Registry]
  I --> K[Kafka raw]
  I --> X[Invalid topic]
  K --> F[Flink keyed windows]
  K --> A[Archive consumer]
  A --> S[(SeaweedFS S3)]
  F --> C[(ClickHouse)]
  F --> L[Late topic]
  F --> X
  F --> T[Alert topic]
  T --> AC[Alert consumer]
  AC --> C
  C --> Q[Analytics API]
  Q --> U[React dashboard]
  S --> P[Replay publisher]
  P --> B[Replay topic]
  B --> F
```

The replay arrow represents a separate bounded Flink job using shared window code, not the live job consuming another topic.

| Module | Responsibility | Key entry points |
|---|---|---|
| `event-schema` | Contract and binary encoding | `AvroWire`, `Registry`, `TelemetryRules` |
| `event-generator` | Seeded synthetic fixtures | `EventGenerator`, `EventGeneratorMain` |
| `ingestion-api` | Validate, stamp, acknowledge | `IngestionController`, `EventInput` |
| `pipeline-common` | Shared rules and clients | `KafkaIO`, `WindowSpec`, `AnomalyRule`, `ClickHouse`, `Settings` |
| `stream-jobs` | Decode, key, window, checkpoint | `PulseJob`, `Inbound`, `AggregateWindows`, `AggregateSink` |
| `archive-consumer` | Raw archive and replay | `ArchiveMain`, `ObjectArchive`, `Replay` |
| `alert-consumer` | Persist alert records | `AlertConsumer` |
| `analytics-api` | Filter and collapse snapshots | `AnalyticsController` |
| `dashboard` | Visualization and investigation | `main.tsx`, `Chart.tsx`, `InvestigationDialog.tsx` |
| `infrastructure` | Compose setup, SQL, demo, monitoring | `clickhouse.sql`, `create-topics.sh`, `demo.ps1` |

Services build with Java 21; Flink 1.20 runs on Java 17. Spring Boot serves HTTP, Kafka provides the log, Avro and Schema Registry manage the wire contract, Flink owns computation, ClickHouse serves analytical reads, SeaweedFS supplies S3-compatible storage, and React renders the dashboard. Prometheus and Grafana are optional observability services. The local broker has three partitions per raw/late/invalid/alerts topic and one replica.

## 3. Ingestion and acknowledgement

`POST /events` reads at most 16,385 bytes to detect a body over the 16,384-byte limit. `EventInput.parse` validates the request and server-stamps ingest time. Event IDs are UUIDs; labels are bounded; metrics are finite and restricted to latencyMs, statusCode, bytes and cpuPercent; at most 16 attributes of 256 characters each. Default age limit is seven days and future skew five minutes. `AvroWire.encode` serializes the event and the controller produces to `telemetry.raw` using `tenantId/sourceId` as key. `KafkaIO.producer` sets `acks=all`, idempotence, LZ4, 8 ms linger, 15-second delivery timeout and 5-second max block time. The controller waits on the send future for up to 18 seconds.

- 202: broker acknowledged; response includes event ID, ingest time, partition and offset. This is not a guarantee that a dashboard row already exists.
- 400: invalid input; 413: oversized body. Invalid diagnostics are best effort and omit the original body.
- 503: acknowledgement unavailable; retry using the same event ID. A timeout does not establish that the broker rejected the write.

Kafka producer idempotence suppresses certain producer retry duplicates, not separate HTTP requests or arbitrary replays. Application deduplication is separate. `acks=all` waits for in-sync replicas; with replication factor one it cannot protect against losing the only broker disk.

```mermaid
sequenceDiagram
  participant C as Client
  participant I as Intake
  participant K as Kafka
  participant F as Flink
  participant D as ClickHouse
  C->>I: POST /events
  I->>I: Validate, stamp, Avro encode
  I->>K: Produce keyed record
  K-->>I: Partition and offset
  I-->>C: 202 Accepted
  K->>F: Consume asynchronously
  F->>F: Update state; wait for watermark
  F->>D: Finalized snapshot / checkpoint flush
```

## 4. Schema evolution and decoding

The five-byte Confluent envelope is a zero magic byte followed by a four-byte schema ID (big endian), then Avro binary payload. `AvroWire` selects the writer contract by schemaVersion, and version 2 moves the deployment attribute into an optional field with null default. `Registry` registers both under `telemetry.raw-value` with BACKWARD_TRANSITIVE compatibility. A new reader must read all previously registered writer versions; this does not automatically imply forward compatibility. The decoder resolves the writer by ID and reads with local v2 schema, validates writer/version agreement and rejects trailing bytes. `Inbound.Decoder` turns an invalid wire event into a diagnostic carrying topic, partition and offset. A registry transport outage is allowed to fail processing rather than incorrectly classifying valid data as malformed. Preserve historical schema IDs as part of an archive migration strategy.

## 5. Kafka partitioning and Flink execution

Kafka is an append-only partitioned log with independent consumer groups. The Flink group (`pulse-flink-live`) and archiver can each consume the same raw events independently; the alert store uses `pulse-alert-store`. Keying by tenant/source gives same-key partition affinity while the partition count and partitioner remain stable. Kafka ordering is arrival order within a partition, not event-time order and not global ordering. The Flink `keyBy(Inbound::key)` redistributes records so a logical key's window state belongs to one keyed operator instance. Default job parallelism is two, configurable 1–32; three Kafka partitions bound independent source work to three active readers. A hot source remains a hot key even if downstream parallelism increases.

`PulseJob` constructs the Kafka source, assigns watermarks, routes invalid frames, applies keyed `AggregateWindows`, writes aggregate and diagnostic rows via two `AggregateSink` instances, and emits live invalid/late/alert side outputs with Kafka AT_LEAST_ONCE delivery. Stable operator UIDs aid checkpoint restoration across compatible topology changes. A replay selects a different topic, group, checkpoint path and dataset.

## 6. Event time, windows and watermarks

Event time is when a request happened; ingest time is when intake stamped it; processing time is the runtime clock. Window membership uses event time, not arrival or server time. Live watermarks use max valid event timestamp minus five seconds (Flink bounded-out-of-orderness implementation also subtracts 1 ms). Merged progress is the minimum active input watermark. A partition idle for four seconds is excluded; if all inputs are idle, no new event-time progress is manufactured. This is why a tail window can remain unfinalized until later telemetry arrives.

`WindowSpec.ends(time, watermark)` aligns the latest start to floor(time / step) * step and walks backward by step while the event belongs to `[start,end)`. It accepts a candidate only when `end - 1 > watermark`. Tumbling size/step is 30/30 seconds; sliding size/step is 60/15 seconds. Every event belongs to one tumbling and four sliding windows before lateness checks.

Example, seconds relative to a minute boundary: event at 42 belongs to tumbling [30,60) and sliding [-15,45), [0,60), [15,75), [30,90). If the watermark is 50 seconds, only the sliding window ending at 45 is closed. The event still updates the other four candidates and produces a late diagnostic with skippedWindows=1. It is not necessarily discarded wholesale. An event at exactly 60 belongs to [60,90), not [30,60).

The custom `KeyedProcessFunction` uses event-time timers at end-1 ms, emitting a snapshot only for a nonempty bucket. One timer can finalize both window types sharing an end. There are no live correction writes or periodic partial snapshots. An upstream timestamp far in the future (even within permitted skew) can advance a partition watermark and make normal events late; tighter clock validation or per-source policies are possible improvements.

## 7. Keyed state, complexity and alerts

`AggregateWindows` maintains `MapState<String,Boolean>` seen IDs, two `MapState<Long,Bucket>` window stores keyed by end, `MapState<String,List<String>>` error examples keyed by window type/end, and `ValueState<Long>` last alert end. A new ID is marked seen before checking window eligibility. A duplicate returns immediately. The live seen state uses processing-time TTL of ten minutes, OnCreateAndWrite, NeverReturnExpired and incremental cleanup. Duplicates do not refresh TTL; logical expiry is not necessarily immediate physical deletion. Dedup scope is tenant/source and event ID, not global. After TTL expiration a duplicate can count again if its window remains open; downtime counts toward TTL. Replay disables TTL for its lifetime.

Each bucket tracks total events/errors, per-metric count/sum/error count and max ingest time. A missing metric is not counted as zero; mean is sum/count for that metric. Error examples are capped at ten per window; request/trace/deployment identifiers are sanitized by `Inbound`. A metric-specific error count is not the same as the all-event error count used by alerts. Floating-point sums are not mathematically exact or order-independent.

For M supplied metrics and W=5 window memberships, per-event aggregation is O(W*M), excluding state serialization/backend overhead. Finalization is O(M) plus bounded examples. Seen-state capacity grows with unique input rate times TTL, e.g. 1,000 unique IDs/s for 600 seconds implies about 600,000 logical IDs across keys, before overhead. Sliding windows multiply work; replay retains IDs and buckets until terminal watermark, so its memory profile differs from live processing.

Threshold alerts are emitted only for live finalized tumbling windows: minimum five samples, server-error rate >=30%, 60-second event-time cooldown per key. A stable alert ID is derived from rule, tenant/source and window end. Five samples with two errors yield 40%, eligible unless cooldown suppresses it. This is deterministic thresholding, not machine learning. Replay emits no live alerts.

## 8. Checkpointing and failure semantics

`PulseJob` enables checkpoints every 5 seconds, minimum pause 1 second, timeout 60 seconds, externalized retention on cancellation and a dataset-specific filesystem path. Flink coordinates source offsets, keyed state, timers and cooldown state into a completed checkpoint. Source offsets restored from checkpoint state matter more than externally committed consumer offsets for recovery. After restart watermarks are rebuilt from input; they are not a substitute for persisted state. A TaskManager restart uses JobManager recovery; the local submit script can pick the last completed live checkpoint after a full Compose restart, per repository design notes.

`AggregateSink` buffers 500 JSON rows and flushes on capacity, snapshotState, and bounded completion. It clears pending only after successful insertion. The sink is not a two-phase commit sink; a ClickHouse write can succeed before the checkpoint is durable, or succeed despite an ambiguous response. Recovery can re-emit it. This is at-least-once external delivery with query-time logical deduplication, not end-to-end exactly-once. Aggregate and diagnostic tables have independent sinks; do not claim atomic cross-table visibility.

| Failure | Expected behavior / boundary |
|---|---|
| HTTP response lost after Kafka append | Retry same event ID; Flink TTL may collapse duplicates. |
| Broker down | Intake returns 503 on failed acknowledgement; archive/replay may wait or fail. |
| Unknown schema ID or malformed frame | Invalid side output; registry transport outage instead fails input. |
| Flink dies before checkpoint | Restore last completed state and re-read later records. |
| ClickHouse unavailable | Sink flush throws; checkpoint fails, with retry/recovery subject to job configuration. |
| ClickHouse succeeds before checkpoint fails | Physical duplicate possible; query picks a logical snapshot. |
| Archive write succeeds before consumer commit | Same or overlapping offset range may be rewritten. |
| Alert consumer fails after insert | Redelivery; read grouping by alert identity. |
| Entire stream idle | Final open windows wait; use later input or bounded replay. |
| Local host volume lost | No distributed recovery guarantee. |

## 9. ClickHouse storage and query semantics

`infrastructure/clickhouse.sql` defines three MergeTree tables: `pulse.aggregate_rows`, `pulse.alert_rows`, `pulse.window_diagnostics`. Aggregate sorting key is dataset, tenant, window type, start, source, metric. MergeTree is a column-oriented sorted-part engine, not a unique constraint or automatic deduplication mechanism. LowCardinality strings reduce storage for repeated labels. Batch inserts avoid a part per event; checkpoint-driven flushes trade freshness for recovery alignment.

`AnalyticsController.METRICS` filters dataset and tenant and groups by tenant/source/windowType/metric/window bounds. It uses `argMax` over a tuple containing counts, sum, errors and timestamps, ordered by `(revision, sampleCount, errorCount, metricSum, lastIngestMs, -firstVisibleMs)`. This prevents summing duplicate snapshots and prefers earliest visible timestamp for otherwise identical snapshots. Live revisions are always 1. If equal-revision snapshots diverge, deterministic preference is not proof of correct event membership. A separate authoritative backfill is the intended remedy. Physical duplicates can increase disk and query cost. Alerts group by alert ID and other identity dimensions using maximum tuple; diagnostics choose one row ordered by errors, captured count and examples JSON. None is a transaction across tables.

Queries use typed ClickHouse parameters rather than concatenating raw user filters. `GET /metrics` supports tenant, source, dataset, window, metric, from, to and limit; default 1,000, max 5,000; fetch limit+1 for truncation. `GET /alerts` filters window end and returns up to 200 rows. `GET /window-diagnostics` requires exact aligned window bounds and named source. Metric time filters use window start; all ranges are [from,to), up to seven days. Tenants are filters, not authenticated security boundaries.

## 10. Archive durability and replay

`KafkaIO.run` uses manual commit after `handler.write` succeeds. `ObjectArchive.write` creates a gzip NDJSON object containing raw Kafka offset, key and value (byte array serialized by Jackson), then a JSON manifest with partition, first/last offsets, count, path, SHA-256 and version. Keys include zero-padded partition and offset range, e.g. `raw/partition=00000/<first>-<last>.ndjson.gz`. Data before manifest before Kafka commit is the durability boundary. Retry of identical ranges uses identical paths; overlapping ranges can result from a different poll grouping. Checksum protects against corruption, not malicious tampering; object versioning and immutable storage are future improvements.

`Replay.publish` snapshots archive group committed offsets (exclusive upper bounds), creates a fresh three-partition topic with one-day retention, traverses manifests per partition, skips already emitted coordinates, verifies checksums, monotonic offsets and counts, decodes events and filters event time [from,to). It preserves raw Avro bytes, publishes keyed messages and waits on a queue of up to 256 outstanding futures. Default max published events is one million; documented interval limit is seven days. Invalid wire records are skipped; transport failures are not treated as invalid. A publication failure may leave a partial topic; use a fresh dataset ID.

```mermaid
sequenceDiagram
  participant K as Kafka raw
  participant A as Archive
  participant S as Object storage
  participant R as Replay publisher
  participant F as Bounded Flink
  K->>A: Poll records
  A->>S: Write gzip data
  A->>S: Write checksum manifest
  A->>K: Commit next offsets
  R->>K: Snapshot archive committed offsets
  R->>S: Read and verify eligible manifests
  R->>K: Publish to fresh replay topic
  K->>F: Read bounded topic
  F->>F: Terminal watermark finalizes windows
```

Replay begins from earliest offsets of the new topic and captures its latest offsets as bounded end. It uses no intermediate watermarks; the terminal watermark finalizes all windows. Same aggregation code, independent dataset and checkpoint path, no live alerts. The demo's replay includes data too late for live processing. If the selected interval cuts through a window, output is a partial historical window; include neighboring input for full sliding windows. Replay is reproducible only given equivalent archive cutoffs, schemas, selection, code and numeric behavior. The current range scan assumes ordered manifest listing and does not explicitly prove every eligible Kafka coordinate is archived; gap detection and recorded cutoff manifests would strengthen auditability.

## 11. Local operations and verification

Windows (PowerShell), from repository root:

```powershell
docker info --format '{{.OSType}}'
powershell -ExecutionPolicy Bypass -File .\infrastructure\start-local.ps1
powershell -ExecutionPolicy Bypass -File .\infrastructure\demo.ps1 -Replay
```

Linux: `bash infrastructure/start-local.sh` then `bash infrastructure/demo.sh --replay`. Enable optional observability via `-Observability` or `--observability`. Dashboard localhost:8092; ingestion localhost:8091; Flink UI localhost:8087; Prometheus localhost:9095; Grafana localhost:3005; S3 localhost:9004. Use Linux containers and allow about 8 GB Docker memory. Local startup creates credentials; do not commit `.env`.

The repository demo specifies a live result of six samples, latency sum 1,132 ms and 50% error rate; replay seven samples and 1,909 ms after late arrival inclusion. These are fixture expectations, not performance measurements. Use `-Recovery -SinkOutage` (Linux `--recovery --sink-outage`) only against a dedicated stack. Watch checkpoint restoration, duplicate and late counters, then compare query output. `docker compose logs --tail=100 flink-taskmanager` helps investigate failures. `docker compose down` keeps named volumes; avoid `down -v` unless deliberately deleting data.

`mvn -B verify` and `npm ci && npm run build` (inside dashboard) are documented build checks. Unit test filenames include `AvroWireTest`, `EventInputTest`, `ProcessingRulesTest`, `AnalyticsFiltersTest`, `EventGeneratorTest`; `ClickHouseResultsTest` uses optional Testcontainers (`PULSE_RUN_TESTCONTAINERS=true`); `ApiContractTest` uses `PULSE_RUN_INTEGRATION=true` with stack running. README describes CI Compose replay and failure injection; no CI execution status verified here.

## 12. Benchmark methodology and scaling

`python benchmarks/run.py --count 10000 --workers 16 --seed 42` on a fresh job measures accepted events/s, HTTP p50/p95/p99 acknowledgement latency, window visibility latency, lag, checkpoint statistics and compares window counts/sums/errors with a reference. Visibility is firstVisibleMs minus lastIngestMs for a window, not per-event processing latency. It includes watermark pacing and batching. Measure hardware, CPU/memory limits, partition count, workload size, skew, error mix, duration, warmup and repeat runs. The 10-million-event command is a target, not measured capacity. No full-stack benchmark result is documented.

Illustrative capacity planning (not observed): 10k events/s at 500 bytes/event means 5 MB/s or about 432 GB/day before compression, replication and overhead. A 30-second tumbling window receives 300k events across all keys at this rate. Ten-minute dedup holds up to six million unique identities. Scale Kafka partitions and brokers, Flink source/processing parallelism and state storage, then ClickHouse shards/replicas and archive workers. Avoid hot keys using two-stage partial aggregation where mergeable statistics permit it; exact per-key dedup and alert cooldown complicate this. Use lag, checkpoint duration, backpressure and p99 to locate the actual bottleneck rather than scaling everything blindly.

## 13. Trade-offs and production roadmap

| Decision | Benefit | Cost / alternative |
|---|---|---|
| Kafka before computation | Buffered independent consumers and replay | Operational complexity; direct DB simpler at low scale |
| Avro with registry | Explicit schema evolution | Dependency and ID migration risk; JSON easier to debug |
| Flink keyed state and event time | Late-event control and checkpointed timers | More state and complexity than basic Kafka consumer; Kafka Streams is a reasonable alternative |
| Final-only windows | Stable snapshots and alert semantics | Delayed freshness; corrections need versioning |
| ClickHouse MergeTree plus grouping | Fast OLAP and logical dedup on query | Physical duplicates and query cost; ReplacingMergeTree still needs careful reads |
| Gzip raw archive | Cheap, compact, faithful input | Range scans and schema dependency; Parquet useful for analytical archive |
| Bounded isolated replay | No mutation of live results or alert storms | Larger state and need to select dataset explicitly |

Priorities: (1) authenticated tenant context, authorization and quotas; (2) replicated Kafka with suitable min.insync.replicas, distributed checkpoint storage and replicated ClickHouse/object storage; (3) schema backups, archive gap audit and lifecycle policy; (4) explicit idempotency/conflict contract, versioned corrections and independent consistency checks; (5) load testing and SLOs, lag alarms, retry/restart policy and bounded state; (6) deployment automation, TLS, secrets manager and network controls. The local loopback deployment is not multi-tenant security or high availability. A threshold alert is not an anomaly detection model; the dashboard links to investigation context rather than storing arbitrary application logs.

## 14. Source navigation

- [README and demo contract](https://github.com/udaykiranch2/pulsestream/blob/main/README.md)
- [Design and recovery notes](https://github.com/udaykiranch2/pulsestream/blob/main/docs/design.md)
- [HTTP and replay contract](https://github.com/udaykiranch2/pulsestream/blob/main/docs/api.md)
- [Stream implementation](https://github.com/udaykiranch2/pulsestream/tree/main/stream-jobs/src/main/java/dev/pulsestream/stream)
- [Ingestion implementation](https://github.com/udaykiranch2/pulsestream/tree/main/ingestion-api/src/main/java/dev/pulsestream/intake)
- [Archive implementation](https://github.com/udaykiranch2/pulsestream/tree/main/archive-consumer/src/main/java/dev/pulsestream/archive)
- [Analytics controller](https://github.com/udaykiranch2/pulsestream/blob/main/analytics-api/src/main/java/dev/pulsestream/analytics/AnalyticsController.java)
- [Benchmark instructions](https://github.com/udaykiranch2/pulsestream/blob/main/benchmarks/README.md)
