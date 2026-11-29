#!/usr/bin/env bash
set -euo pipefail
endpoint=http://flink-jobmanager:8081
cli=(/opt/flink/bin/flink run -d -m flink-jobmanager:8081)
overview=$(curl -fsS "$endpoint/jobs/overview")
if ! jq -e 'any(.jobs[]; .name == "PulseStream live" and (.state | test("^(RUNNING|CREATED|RESTARTING|INITIALIZING|FAILING|RECONCILING)$")))' \
    <<< "$overview" > /dev/null; then
    # Replay checkpoints use separate directories. Only live state is eligible here.
    mkdir -p /state/checkpoints/live
    checkpoint=$(
        find /state/checkpoints/live -name _metadata -type f -printf '%T@ %p\n' |
            sort -n | tail -n 1 | cut -d ' ' -f 2-
    )
    if [ -n "$checkpoint" ]; then
        echo "Restoring live PulseStream from ${checkpoint%/_metadata}"
        cli+=(-s "file://${checkpoint%/_metadata}")
    fi
    "${cli[@]}" /app/stream.jar
fi

for (( attempt=1; attempt<=90; attempt++ )); do
    overview=$(curl -fsS "$endpoint/jobs/overview")
    if jq -e 'any(.jobs[]; .name == "PulseStream live" and .state == "RUNNING")' <<< "$overview" > /dev/null; then
        echo 'PulseStream live job is running.'
        exit 0
    fi
    sleep 2
done
echo 'PulseStream live job did not reach RUNNING.' >&2
exit 1
