# PulseStream

PulseStream is a local streaming analytics platform for synthetic application telemetry. It ingests versioned events, computes event-time metrics in Apache Flink, serves finalized results from ClickHouse, and archives the raw input so historical windows can be replayed independently.

## Run locally

Use Docker Desktop with **Linux containers** on Windows, or Docker Engine on Linux. Both need the Docker Compose plugin with `up --wait` support and network access for the first image build. Allow about 8 GB for the Docker engine on a development machine. Linux startup also uses Bash and OpenSSL. The demo and benchmark use Python 3.9+.

**Windows PowerShell**

```powershell
cd C:\personal\pulsestream
docker info --format '{{.OSType}}'
powershell -ExecutionPolicy Bypass -File .\infrastructure\start-local.ps1
powershell -ExecutionPolicy Bypass -File .\infrastructure\demo.ps1 -Replay
```

**Linux**

```bash
cd pulsestream
bash infrastructure/start-local.sh
bash infrastructure/demo.sh --replay
```

Open [the PulseStream dashboard](http://localhost:8092/). The demo prints its tenant and source for the dashboard filters. [Flink's job UI](http://localhost:8087/) shows the live and replay jobs. [Ingestion health](http://localhost:8091/actuator/health) and [analytics health](http://localhost:8092/actuator/health) are available separately.

The startup script creates `.env` if it is missing. It reuses settings from an existing `.local/compose.env` or generates local passwords for a fresh installation. Use `.env.example` as a reference for optional settings. The host Java installation is used for Maven development. Docker builds use Java 21 for the services and run Flink 1.20 on Java 17.

## Demo

The script submits six events to a checkout source, changes their arrival order, repeats an event ID, and advances event time. The live window should have **6 samples, 1,132 ms total latency and a 50% error-rate alert**. A later arrival for the sealed window appears in the late topic. The optional replay reconstructs a named dataset from the S3 archive with **7 samples and 1,909 ms total latency**.

Select **Investigate logs** on an alert or **Investigate** on a window. Copy the source and exact UTC interval into your application log search. New windows and replays can show up to ten failed-request examples, with request and trace IDs when the producer included them. The demo generates example request IDs.

The failure demo can kill the Flink TaskManager after an unfinished window has been checkpointed, then verify that the window and its deduplication state recover. It can also stop ClickHouse long enough to fail a sink checkpoint and check that the result appears once storage returns. Run these flags against a dedicated local stack.

```powershell
powershell -ExecutionPolicy Bypass -File .\infrastructure\demo.ps1 -Replay -Recovery -SinkOutage
```

```bash
bash infrastructure/demo.sh --replay --recovery --sink-outage
```

## Architecture

```mermaid
flowchart LR
    GEN[Synthetic generator] --> POST[Spring Boot ingestion]
    POST --> REG[Avro Schema Registry]
    POST --> RAW[Kafka raw topic]
    POST --> DIAG[Kafka invalid topic]
    RAW --> FLINK[Flink event-time windows]
    RAW --> ARC[Archive consumer]
    ARC --> S3[(SeaweedFS S3 archive and manifests)]
    FLINK --> CK[(ClickHouse)]
    FLINK --> LATE[Kafka late topic]
    FLINK --> DIAG
    FLINK --> ALERT[Kafka alert topic]
    ALERT --> CON[Alert consumer]
    CON --> CK
    CK --> API[Spring Boot analytics API]
    API --> UI[React dashboard]
    S3 --> REPLAY[Replay publisher]
    REPLAY --> TOPIC[Isolated Kafka replay topic]
    TOPIC --> FLINK
```

The live job uses 30-second tumbling windows and 60-second sliding windows that advance every 15 seconds. It closes windows when Kafka partition watermarks advance, deduplicates event IDs for ten minutes, and sends skipped-window details to `telemetry.late`. ClickHouse queries collapse repeated writes by result key. Replay uses a separate dataset and includes archived events that arrived too late for the live windows.

| Component | Location |
|---|---|
| Event schema and generator | [event-schema](event-schema), [event-generator](event-generator) |
| Intake, processing and archive | [ingestion-api](ingestion-api), [stream-jobs](stream-jobs), [archive-consumer](archive-consumer) |
| Queries, alert storage and UI | [analytics-api](analytics-api), [alert-consumer](alert-consumer), [dashboard](dashboard) |
| Local stack and verification | [infrastructure](infrastructure), [integration-tests](integration-tests), [benchmarks](benchmarks) |

## Development

Use Java 21+ and Maven 3.9+. The shared Windows VS Code workspace can use Liberica JDK 25 to build Java 21 and Java 17 targets.

```bash
mvn -B verify
cd dashboard
npm ci
npm run build
```

With the stack running, set `PULSE_RUN_INTEGRATION=true` and run `mvn -B -pl integration-tests -am test` to exercise the HTTP and Kafka acknowledgement contract. CI also starts an isolated ClickHouse container for its query tests and runs the Compose demo with replay and failure injection. Enable just the isolated storage test locally with `PULSE_RUN_TESTCONTAINERS=true` and `mvn -B -pl analytics-api -am test`. The [benchmark instructions](benchmarks/README.md) describe how to check offline correctness and collect throughput, latency, lag, and checkpoint data.

Start with `-Observability` on Windows or `--observability` on Linux to enable [Prometheus](http://localhost:9095/) and [Grafana](http://localhost:3005/). Grafana uses username `admin` with the generated password in `.env`.

```bash
docker compose ps
docker compose logs --tail=100 flink-taskmanager
docker compose down
```

Named volumes preserve raw Kafka events, archived objects, ClickHouse rows and Flink state across `down` and the next startup.

The local S3 archive runs on SeaweedFS and creates the `pulsestream` bucket at startup. Its S3 endpoint is available at `http://localhost:9004`. When upgrading from the earlier MinIO setup, stop that stack first. SeaweedFS uses a separate volume and the archiver reprocesses events still retained in Kafka. Keep the old archive volume for older data.

## Scope and roadmap

The Compose deployment is a single-node development stack with loopback-only ports and synthetic data. It uses one Kafka replica and local-volume Flink checkpoints. Query tenants are filters. Production authentication and authorization, replicated infrastructure, secrets management, and distributed checkpoint storage are future work. Fully idle streams need another event or a bounded replay to close their tail windows. High-volume results should be measured on a stated workload and machine.

See the [HTTP API and replay guide](docs/api.md) and [design and recovery notes](docs/design.md).
