"""Black-box check for the Compose stack. Uses only Python's standard library."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import time
from datetime import datetime, timezone
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
import uuid

ROOT = Path(__file__).resolve().parents[1]
ENV_FILE = ROOT / ".env"
COMPOSE = ["docker", "compose", "--env-file", str(ENV_FILE)]
INGESTION = "http://127.0.0.1:8091"
ANALYTICS = "http://127.0.0.1:8092"
FLINK = "http://127.0.0.1:8087"
REGISTRY = "http://127.0.0.1:8086"


def iso(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def request(url, data=None, expected=200):
    body = None if data is None else json.dumps(data).encode()
    outgoing = Request(url, data=body, headers={"Content-Type": "application/json"})
    try:
        with urlopen(outgoing, timeout=24) as response:
            status, contents = response.status, response.read()
    except HTTPError as failure:
        status, contents = failure.code, failure.read()
    if status != expected:
        raise AssertionError(f"{url} returned HTTP {status}, expected {expected}: {contents[:500]!r}")
    return json.loads(contents) if contents else {}


def wait_for(description, predicate, timeout=110):
    deadline = time.monotonic() + timeout
    detail = ""
    while time.monotonic() < deadline:
        try:
            result = predicate()
            if result:
                return result
        except (OSError, AssertionError, subprocess.SubprocessError) as failure:
            detail = str(failure)
        time.sleep(2)
    raise AssertionError(f"Timed out waiting for {description}. {detail}")


def compose(*command, check=True, timeout=110):
    return subprocess.run(COMPOSE + list(command), cwd=ROOT, capture_output=True, text=True,
                          encoding="utf-8", errors="replace", check=check, timeout=timeout)


def archive_group():
    return compose("exec", "-T", "archive", "printenv", "PULSE_ARCHIVE_GROUP").stdout.strip()


def event(tenant, source, name, timestamp, latency, status, version=1):
    unique = uuid.uuid5(uuid.NAMESPACE_URL, f"pulsestream/{tenant}/{source}/{name}")
    return {
        "eventId": str(unique), "tenantId": tenant, "sourceId": source, "eventType": "http.request",
        "eventTime": iso(timestamp), "schemaVersion": version, "metrics": {"latencyMs": latency, "statusCode": status},
        "attributes": {"environment": "synthetic", **({"deployment": "demo-v2"} if version == 2 else {})},
    }


def post(message):
    return request(INGESTION + "/events", message, expected=202)


def metrics(tenant, source, start, end, dataset="live", window="tumbling"):
    params = urlencode({"from": iso(start), "to": iso(end), "tenant": tenant, "source": source, "dataset": dataset,
                        "metric": "latencyMs", "window": window, "limit": 5000})
    return request(ANALYTICS + "/metrics?" + params)["rows"]


def alerts(tenant, source, start, end):
    return request(ANALYTICS + "/alerts?" + urlencode(
        {"from": iso(start), "to": iso(end), "tenant": tenant, "source": source}
    ))["alerts"]


def diagnostics(tenant, source, base, dataset="live"):
    return request(ANALYTICS + "/window-diagnostics?" + urlencode({
        "tenant": tenant, "source": source, "dataset": dataset, "window": "tumbling",
        "from": iso(base), "to": iso(base + 30),
    }))["examples"]


def one_window(tenant, source, base, samples, total, errors, dataset="live"):
    rows = metrics(tenant, source, base, base + 30, dataset)
    if len(rows) != 1:
        return False
    row = rows[0]
    return (row["windowStartMs"], row["sampleCount"], row["metricSum"], row["errorCount"]) == (
        base * 1000, samples, total, errors
    )


def committed(group, ack):
    result = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "kafka:9092",
                     "--describe", "--group", group, check=False, timeout=20)
    for line in result.stdout.splitlines():
        parts = line.split()
        if len(parts) > 3 and parts[:3] == [group, "telemetry.raw", str(ack["partition"])]:
            return parts[3].isdigit() and int(parts[3]) > ack["offset"]
    return False


def kafka_diagnostic(topic, identity):
    result = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh",
                     "--bootstrap-server", "kafka:9092", "--topic", topic, "--from-beginning",
                     "--timeout-ms", "6000", check=False, timeout=25)
    return identity in result.stdout


def job_named(name, state):
    return next((job for job in request(FLINK + "/jobs/overview")["jobs"]
                 if job["name"] == f"PulseStream {name}" and job["state"] == state), None)


def compatible_schemas():
    subject = "/subjects/telemetry.raw-value/versions"
    assert request(REGISTRY + subject) == [1, 2], "Registry must contain the two Avro schemas"
    schema = json.loads(request(REGISTRY + subject + "/latest")["schema"])
    schema["fields"].append({"name": "newRequired", "type": "string"})
    result = request(REGISTRY + "/compatibility" + subject + "/latest", {"schema": json.dumps(schema)})
    assert result["is_compatible"] is False, "Registry accepted an incompatible schema"


def restore_taskmanager(tenant, base):
    source = "recovery-check"
    initial = event(tenant, source, "before-crash", base + 5, 100, 200)
    ack = post(initial)
    wait_for("completed checkpoint with the unfinished window", lambda: committed("pulse-flink-live", ack))
    compose("kill", "-s", "SIGKILL", "flink-taskmanager")
    try:
        compose("up", "-d", "--no-deps", "--no-build", "flink-taskmanager")
        wait_for("Flink task recovery", lambda: job_named("live", "RUNNING"))
        post(initial)
        post(event(tenant, source, "after-crash", base + 14, 110, 200))
        post(event(tenant, source, "recovery-watermark", base + 81, 10, 200))
        wait_for("restored window and deduplication state", lambda: one_window(tenant, source, base, 2, 210, 0))
    finally:
        compose("up", "-d", "--no-deps", "--no-build", "flink-taskmanager")
    print("PASS  TaskManager crash restored an unfinished window and its deduplication state.")


def recover_sink(tenant, base):
    source = "sink-outage-check"
    job = wait_for("live job before storage outage", lambda: job_named("live", "RUNNING"))
    checkpoints = f"{FLINK}/jobs/{job['jid']}/checkpoints"
    failures_before = request(checkpoints)["counts"]["failed"]
    compose("stop", "clickhouse")
    try:
        post(event(tenant, source, "during-outage", base + 5, 130, 200))
        post(event(tenant, source, "outage-watermark", base + 80, 10, 200))
        def storage_unavailable():
            try:
                return request(ANALYTICS + "/actuator/health", expected=503).get("status") == "DOWN"
            except TimeoutError:
                return True
        wait_for("analytics reporting the sink outage", storage_unavailable, timeout=45)
        wait_for("a Flink checkpoint failing to flush its aggregate", lambda: (
            request(checkpoints)["counts"]["failed"] > failures_before
        ), timeout=85)
    finally:
        compose("up", "-d", "--no-deps", "clickhouse")
    wait_for("window persisted after the sink returned", lambda: one_window(tenant, source, base, 1, 130, 0))
    print("PASS  Flink wrote the pending result after ClickHouse returned.")


def run_demo(args):
    # Keep consecutive demo base windows above the watermark from the previous demo.
    marker = ROOT / ".local" / "demo-watermark"
    previous = int(marker.read_text()) if marker.exists() else 0
    base = max((int(time.time()) // 30) * 30 - 150, previous)
    latest = base + (380 if args.sink_outage else 231 if args.recovery else 96)
    if latest > time.time() + 270:
        raise SystemExit("The next demo would exceed the ingestion timestamp limit. Retry after the live watermark catches up.")
    marker.parent.mkdir(parents=True, exist_ok=True)
    marker.write_text(str(((latest // 30) + 1) * 30), encoding="ascii")
    tenant = args.tenant
    stamp = hashlib.sha256(str(base).encode()).hexdigest()[:7]
    source = f"checkout-{stamp}"
    offsets = [1, 12, 6, 20, 15, 24]
    latencies = [40, 300, 320, 60, 360, 52]
    statuses = [200, 503, 503, 200, 503, 200]
    fixtures = [
        event(tenant, source, str(index), base + offset, latency, status, 1 + index % 2)
        for index, (offset, latency, status) in enumerate(zip(offsets, latencies, statuses))
    ]
    compatible_schemas()
    for index, fixture in enumerate(fixtures):
        fixture["attributes"]["requestId"] = f"{source}-{index}"
        post(fixture)
    post(fixtures[-1])
    invalid = {**fixtures[0], "schemaVersion": 9}
    diagnostic = request(INGESTION + "/events", invalid, expected=400)
    post(event(tenant, source, "watermark", base + 96, 10, 200))
    expected_sum = sum(latencies)
    wait_for("tumbling aggregate", lambda: one_window(tenant, source, base, 6, expected_sum, 3))
    wait_for("sliding window at the newest start",
             lambda: any(row["sampleCount"] == 3 and row["metricSum"] == 472
                         for row in metrics(tenant, source, base + 15, base + 16, window="sliding")))
    expected_alerts = wait_for("one deterministic live alert", lambda: (
        result if len(result := alerts(tenant, source, base, base + 60)) == 1 else None
    ))
    assert expected_alerts[0]["sampleCount"] == 6 and expected_alerts[0]["errorRate"] == 0.5
    assert expected_alerts[0]["windowStartMs"] == base * 1000
    expected_ids = {fixture["attributes"]["requestId"] for fixture in fixtures if fixture["metrics"]["statusCode"] >= 500}
    wait_for("failed-request examples", lambda: {row["requestId"] for row in diagnostics(tenant, source, base)} == expected_ids)
    print(f"PASS  {source} produced 6 samples, a sum of {expected_sum} ms, and one 50% error-rate alert.")

    old = event(tenant, source, "too-late", base + 3, 777, 500)
    old["attributes"]["requestId"] = f"{source}-too-late"
    late_ack = post(old)
    wait_for("late event topic", lambda: kafka_diagnostic("telemetry.late", old["eventId"]))
    wait_for("invalid event topic", lambda: kafka_diagnostic("telemetry.invalid", diagnostic["id"]))
    assert one_window(tenant, source, base, 6, expected_sum, 3)
    print("PASS  Out-of-order data was included, the duplicate was ignored, and the sealed window stayed unchanged.")

    if args.replay:
        group = archive_group()
        wait_for("archive committed offset", lambda: committed(group, late_ack))
        dataset = f"backfill-{stamp}"
        result = compose("run", "--rm", "-T", "--no-deps", "archive", "/app/archive.jar", "replay",
                         dataset, iso(base), iso(base + 30))
        print(result.stdout.strip())
        compose("exec", "-T", "flink-jobmanager", "/opt/flink/bin/flink", "run", "-d", "-m",
                "flink-jobmanager:8081", "/app/stream.jar", dataset)
        wait_for("bounded replay job completion", lambda: job_named(dataset, "FINISHED"))
        wait_for("isolated backfill including the late event",
                 lambda: one_window(tenant, source, base, 7, expected_sum + 777, 4, dataset))
        assert {row["requestId"] for row in diagnostics(tenant, source, base, dataset)} == expected_ids | {old["attributes"]["requestId"]}
        assert expected_alerts == alerts(tenant, source, base, base + 60)
        assert one_window(tenant, source, base, 6, expected_sum, 3)
        print(f"PASS  Replay dataset {dataset} includes the late event and left live metrics and alerts unchanged.")

    if args.recovery:
        restore_taskmanager(tenant, base + 150)
    if args.sink_outage:
        recover_sink(tenant, base + 300)
    print(f"Dashboard  {ANALYTICS}/     Tenant {tenant}     Source {source}     Start {iso(base)}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tenant", default="demo-tenant")
    parser.add_argument("--replay", action="store_true")
    parser.add_argument("--recovery", action="store_true")
    parser.add_argument("--sink-outage", action="store_true")
    args = parser.parse_args()
    if not ENV_FILE.is_file():
        parser.error("Start PulseStream with one of the start-local scripts first.")
    run_demo(args)


if __name__ == "__main__":
    main()
