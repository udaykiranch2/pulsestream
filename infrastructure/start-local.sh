#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
profile=()
if [[ "${1:-}" == --observability ]]; then profile=(--profile observability); shift; fi
if (( $# )); then echo 'Usage: bash infrastructure/start-local.sh [--observability]' >&2; exit 2; fi
if [[ "$(docker info --format '{{.OSType}}')" != linux ]]; then
    echo 'Start Docker with the Linux engine, then run this script again.' >&2
    exit 1
fi
docker compose version
umask 077
if [[ ! -f .env ]]; then
    if [[ -f .local/compose.env ]]; then
        cp .local/compose.env .env
    else
        mkdir -p .local
        clickhouse_secret=$(openssl rand -hex 24)
        archive_secret=$(openssl rand -hex 24)
        grafana_secret=$(openssl rand -hex 24)
        {
            printf 'PULSE_CLICKHOUSE_PASSWORD=%s\n' "$clickhouse_secret"
            printf 'PULSE_S3_SECRET_KEY=%s\n' "$archive_secret"
            printf 'PULSE_GRAFANA_PASSWORD=%s\n' "$grafana_secret"
        } > .local/compose.env.tmp
        mv .local/compose.env.tmp .env
    fi
fi
compose=(docker compose --env-file .env "${profile[@]}")
"${compose[@]}" build ingestion flink-jobmanager
"${compose[@]}" up --no-build --detach --wait --wait-timeout 420
printf '\nDashboard  http://localhost:8092\nIngestion  http://localhost:8091/events\nFlink      http://localhost:8087\n'
