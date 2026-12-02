#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose up -d --build --wait
docker compose run --rm --no-deps tests
token="restart-$(date +%s%N)"
docker compose run --rm --no-deps tests python -m tests.restart seed "$token"
trap 'docker compose start consumer >/dev/null' EXIT
docker compose stop consumer
docker compose run --rm --no-deps tests python -m tests.restart queue "$token"
docker compose restart cassandra
ready=false
for attempt in {1..60}; do
    if docker compose exec -T cassandra cqlsh -e 'SELECT release_version FROM system.local' >/dev/null 2>&1; then
        ready=true
        break
    fi
    sleep 2
done
"$ready"
docker compose start consumer
docker compose run --rm --no-deps tests python -m tests.restart verify "$token"
trap - EXIT
