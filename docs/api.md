# PulseStream API and replay

## Ingestion

`POST http://localhost:8091/events` accepts one JSON event with a body limit of 16,384 bytes. Use a recent UTC event time when posting to the running stack.

```json
{
  "eventId": "491158e9-01db-4f50-afd4-dcf69b310c41",
  "tenantId": "demo-tenant",
  "sourceId": "checkout",
  "eventType": "http.request",
  "eventTime": "2026-11-29T00:00:00Z",
  "schemaVersion": 2,
  "metrics": {"latencyMs": 84, "statusCode": 200},
  "attributes": {"environment": "synthetic", "deployment": "canary"}
}
```

Each reply with HTTP `202` includes `eventId`, the server-assigned `ingestTime`, and the Kafka `partition` and `offset`. Kafka must acknowledge the record with `acks=all` before the API returns success. Validation failures return `400` and oversized requests return `413`. If the broker cannot confirm a request, the API returns `503`. Retry with the same event ID because a timed-out produce request may have reached Kafka.

Tenant, source, type, and attribute keys use 1–64 letters, digits, dashes, dots and underscores. Supported metric keys are `latencyMs`, `statusCode`, `bytes` and `cpuPercent`. Metric values must be finite within ±1e12. Events can contain up to 16 attributes of 256 characters each. A client `ingestTime` is accepted for compatibility with generated fixtures. The service stamps its own value. The default age limit is seven days and future skew is limited to five minutes. Request validation failures emit a best-effort diagnostic without the original body.

Both Avro versions are registered under `telemetry.raw-value`. Version 2 adds the optional `deployment` field with a null default, exposed as `attributes.deployment` in JSON. Kafka carries the Confluent wire prefix with a schema ID followed by the Avro payload. Consumers resolve a writer by ID and read both versions against the latest local contract. Registry compatibility is set to `BACKWARD_TRANSITIVE`.

## Queries

The dashboard and query API share [port 8092](http://localhost:8092/).

| Endpoint | Filters | Result |
|---|---|---|
| `GET /metrics` | `tenant`, `source`, `dataset`, `window`, `metric`, `from`, `to`, `limit` | `dataset`, `rows`, `truncated` |
| `GET /alerts` | `tenant`, `source`, `from`, `to` | `alerts` with exact window start and end, `truncated` |
| `GET /window-diagnostics` | `tenant`, `source`, `dataset`, `window`, `from`, `to` | `examples`, `errorCount` when diagnostics exist |

Time filters use ISO-8601 instants and include `from`, excluding `to`. Metrics filter by window start and alerts filter by window end. Ranges up to seven days are supported. By default the API queries `demo-tenant`, all sources, `live`, `tumbling`, all metrics, and a one-hour interval ending five minutes ahead of the query time. Specify `window=sliding` to switch windows. The metric query defaults to 1,000 rows and accepts up to 5,000. Alerts return up to 200 rows.

```text
http://localhost:8092/metrics?source=checkout&window=sliding&metric=latencyMs
http://localhost:8092/alerts?source=checkout
```

A metric row includes `tenant`, `source`, `windowType`, `metric`, `windowStartMs`, `windowEndMs`, `sampleCount`, `metricSum`, `errorCount`, `lastIngestMs` and `firstVisibleMs`. For a metric's mean, divide its sum by its sample count. The error count includes samples for that metric whose event has `statusCode >= 500`. Time fields ending in `Ms` are Unix epoch milliseconds.

For log investigation, use the selected window's exact `from` and `to` and a named `source`. The diagnostics response includes up to ten server-error examples from all requests in the window. Each example has an event ID, event time, event type, status, and latency when present. Producers can supply `attributes.requestId`, `attributes.traceId`, and `attributes.deployment` for correlation. Use the same request and trace IDs in your application logs. The dashboard displays identifier values of up to 128 letters, digits, dots, underscores, colons, or dashes. Older windows may return an empty examples array. Replaying archived events produces examples for the replay dataset.

## Historical replay

Pick a fresh lowercase dataset ID and an interval that contains archived events. Confirm the archive group has committed through the relevant raw offset. The publisher snapshots committed offsets before enumerating manifests. An example with `backfill-1` and a UTC range follows.

```bash
docker compose run --rm -T --no-deps archive /app/archive.jar replay backfill-1 2026-11-29T00:00:00Z 2026-11-29T01:00:00Z
docker compose exec -T flink-jobmanager /opt/flink/bin/flink run -d -m flink-jobmanager:8081 /app/stream.jar backfill-1
```

Wait for the Flink job `PulseStream backfill-1` to finish, then query with `dataset=backfill-1` and the appropriate time range. Replays include the input range `[from,to)`. If the selected interval cuts through a window, that window represents only the archived events selected by the range. Include neighboring events if you need a full sliding window. Every replay uses an independent topic and result namespace. The replay topic expires after one day. Use a fresh ID if publication fails partway through.

## Generator

```bash
mvn -pl event-generator -am package
java -jar event-generator/target/event-generator-0.1.0-SNAPSHOT.jar 100 42 2026-11-29T00:00:00Z
```

The generator writes reproducible JSON Lines for the same count, seed and start instant. Supply a current UTC starting instant when using its events against live ingestion. The optional starting instant defaults to a fixed timestamp for offline fixtures.
