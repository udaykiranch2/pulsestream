# PulseStream benchmark

Run the benchmark with a fresh live job and dedicated stack so prior traffic cannot advance the event-time watermark past the workload. The default run submits 10,000 synthetic events over 10 virtual tumbling windows. The seed fixes event attributes and the window schedule. Use Python 3.9+.

```bash
python benchmarks/run.py --count 10000 --workers 16 --seed 42
```

For the 10-million-event target, size the workload and Docker memory for the run. The HTTP benchmark submits one event per request and can take hours. Start with the small run and increase the event count before attempting this target.

```bash
python benchmarks/run.py --count 10000000 --events-per-window 10000 --workers 48 --seed 42 --output .local/benchmark-10m.json
```

The JSON report stores the scenario, host details, accepted events per second, p50/p95/p99 acknowledgement latency, and p50/p95/p99 from the latest ingest in a window to its first visible record. Deliberate event-time pacing and checkpoint flush latency contribute to visibility. The report includes raw samples, Kafka consumer-group lag, Flink checkpoint statistics, and reference comparisons for every expected window. An incorrect sample count, metric sum or error count exits with failure. Take Prometheus snapshots for peak lag, duplicate and late counters, and use the recovery demo for a separate fault run. Record Docker CPU and memory limits alongside any published figures.

A measured full-stack benchmark is pending. The scripts contain no assumed throughput or latency figures.
