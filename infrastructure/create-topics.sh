#!/usr/bin/env bash
set -euo pipefail
for topic in raw late invalid alerts; do
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists \
        --topic "telemetry.$topic" --partitions 3 --replication-factor 1
done
