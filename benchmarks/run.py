"""Submit a reproducible synthetic workload and verify visible tumbling windows."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import importlib.util
import json
import math
from pathlib import Path
import platform
import random
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("pulse_smoke", ROOT / "integration-tests" / "smoke.py")
pulse = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pulse)


def percentile(values, fraction):
    if not values:
        return None
    ordered = sorted(values)
    return round(ordered[max(0, math.ceil(len(ordered) * fraction) - 1)], 3)


def summarize(values):
    return {"p50": percentile(values, 0.50), "p95": percentile(values, 0.95), "p99": percentile(values, 0.99)}


def produce(executor, tenant, source, base, count, per_window, seed):
    rng = random.Random(seed)
    ack_latencies = []
    expected = {}
    start = time.monotonic()

    def post_timed(message):
        sending = time.perf_counter()
        pulse.post(message)
        return (time.perf_counter() - sending) * 1000

    for window in range(math.ceil(count / per_window)):
        start_time = base + window * 30
        samples = min(per_window, count - window * per_window)
        metric_sum = 0
        errors = 0
        for batch in range(0, samples, 256):
            messages = []
            for offset in range(batch, min(samples, batch + 256)):
                latency = rng.randint(5, 250)
                status = 503 if rng.randrange(10) == 0 else 200
                metric_sum += latency
                errors += status == 503
                index = window * per_window + offset
                messages.append(pulse.event(tenant, source, str(index), start_time + 1, latency, status, 1 + index % 2))
            ack_latencies.extend(executor.map(post_timed, messages))
        expected[start_time * 1000] = (samples, metric_sum, errors)
    return expected, ack_latencies, time.monotonic() - start


def sample_runtime():
    job = pulse.job_named("live", "RUNNING")
    checkpoints = pulse.request(f"{pulse.FLINK}/jobs/{job['jid']}/checkpoints") if job else {}
    groups = {}
    for group in ["pulse-flink-live", pulse.archive_group(), "pulse-alert-store"]:
        result = pulse.compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server",
                               "kafka:9092", "--describe", "--group", group, check=False)
        groups[group] = result.stdout.strip()
    return {"flinkCheckpoints": checkpoints, "kafkaConsumerGroups": groups}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=10_000)
    parser.add_argument("--workers", type=int, default=16)
    parser.add_argument("--events-per-window", type=int, default=1000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", type=Path, default=ROOT / ".local" / "benchmark.json")
    args = parser.parse_args()
    if args.count < 1 or args.events_per_window < 1 or not 1 <= args.workers <= 256:
        parser.error("Use positive count and events-per-window, and 1 to 256 workers")
    windows = math.ceil(args.count / args.events_per_window)
    if windows > 4999:
        parser.error("Choose enough events per window to keep at most 4999 windows")
    if not pulse.ENV_FILE.is_file():
        parser.error("Start the Compose stack first")
    tenant = f"bench-{uuid.uuid4().hex[:10]}"
    source = "http-load"
    end = (int(time.time()) // 30) * 30 - 30
    base = end - windows * 30

    # Drain one event-time bucket before sending another. This controls watermark behavior
    # under concurrent HTTP requests, while ClickHouse correctness is checked independently.
    with ThreadPoolExecutor(max_workers=args.workers) as executor:
        expected, acknowledgements, seconds = produce(executor, tenant, source, base, args.count,
                                                       args.events_per_window, args.seed)
    pulse.post(pulse.event(tenant, source, "watermark", end + 15, 1, 200))
    try:
        rows = pulse.wait_for("all benchmark windows", lambda: (
            result if len(result := pulse.metrics(tenant, source, base, end)) == len(expected) else None
        ), timeout=180)
    except AssertionError:
        rows = pulse.metrics(tenant, source, base, end)
    actual = {row["windowStartMs"]: (row["sampleCount"], row["metricSum"], row["errorCount"]) for row in rows}
    mismatched = [window for window, summary in expected.items() if actual.get(window) != summary]
    visibility = [row["firstVisibleMs"] - row["lastIngestMs"] for row in rows if row["firstVisibleMs"] > 0]
    report = {
        "recordedAt": datetime.now(timezone.utc).isoformat(),
        "host": {"platform": platform.platform(), "processor": platform.processor()},
        "workload": {"events": args.count, "workers": args.workers, "eventsPerWindow": args.events_per_window,
                     "seed": args.seed, "tenant": tenant, "from": pulse.iso(base), "to": pulse.iso(end)},
        "snapshot": sample_runtime(),
        "results": {"acceptedEventsPerSecond": round(args.count / seconds, 2), "submitSeconds": round(seconds, 3),
                    "acknowledgementMs": summarize(acknowledgements), "windowVisibilityMs": summarize(visibility),
                    "expectedWindows": len(expected), "observedWindows": len(rows),
                    "expectedSamples": args.count, "observedSamples": sum(row["sampleCount"] for row in rows),
                    "mismatchedWindowStartsMs": mismatched},
        "raw": {"acknowledgementMs": acknowledgements, "windowVisibilityMs": visibility},
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report["results"], indent=2))
    print(f"Raw report  {args.output}")
    if mismatched:
        raise SystemExit("ClickHouse results diverged from the independent reference")


if __name__ == "__main__":
    main()
