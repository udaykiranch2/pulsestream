CREATE DATABASE IF NOT EXISTS pulse;

CREATE TABLE IF NOT EXISTS pulse.aggregate_rows
(
    dataset LowCardinality(String),
    tenant LowCardinality(String),
    source LowCardinality(String),
    windowType LowCardinality(String),
    metric LowCardinality(String),
    windowStartMs Int64,
    windowEndMs Int64,
    sampleCount UInt64,
    metricSum Float64,
    errorCount UInt64,
    lastIngestMs Int64,
    revision UInt32,
    firstVisibleMs Int64 DEFAULT toUnixTimestamp64Milli(now64(3))
)
ENGINE = MergeTree
ORDER BY (dataset, tenant, windowType, windowStartMs, source, metric);

CREATE TABLE IF NOT EXISTS pulse.alert_rows
(
    alertId UUID,
    tenant LowCardinality(String),
    source LowCardinality(String),
    rule LowCardinality(String),
    windowEndMs Int64,
    sampleCount UInt64,
    errorCount UInt64,
    errorRate Float64
)
ENGINE = MergeTree
ORDER BY (tenant, windowEndMs, source, alertId);

CREATE TABLE IF NOT EXISTS pulse.window_diagnostics
(
    dataset LowCardinality(String),
    tenant LowCardinality(String),
    source LowCardinality(String),
    windowType LowCardinality(String),
    windowStartMs Int64,
    windowEndMs Int64,
    errorCount UInt64,
    capturedCount UInt8,
    examplesJson String
)
ENGINE = MergeTree
ORDER BY (dataset, tenant, windowType, windowStartMs, source, windowEndMs);
