#!/usr/bin/env bash
# Reproduce every benchmark in the README against the docker compose stack.
#   bash loadtest/run_all.sh
# Uses the FAKE provider, so it costs nothing. Takes about 4 minutes.
set -euo pipefail
cd "$(dirname "$0")/.."
PY=${PY:-python}

run() {  # run <label> <workers> <jobs> <concurrency> [ENV=VALUE ...]
  local label=$1 workers=$2 jobs=$3 conc=$4; shift 4
  echo; echo "=== $label ==="
  env "$@" docker compose up -d --build --scale worker="$workers" >/dev/null 2>&1
  docker compose exec -T redis redis-cli FLUSHALL >/dev/null
  env "$@" docker compose restart api worker >/dev/null 2>&1
  sleep 10
  $PY loadtest/bench.py --jobs "$jobs" --concurrency "$conc" --label "$label"
}

CLEAN=(FAKE_RATE_LIMIT_RATE=0 FAKE_ERROR_RATE=0 MAX_QUEUE_DEPTH=1000)
CHAOS=(FAKE_RATE_LIMIT_RATE=0.10 FAKE_ERROR_RATE=0.05 FAKE_RETRY_AFTER_S=3
       FALLBACK_MODELS=claude-sonnet-5-5 ATTEMPTS_PER_MODEL=2 MAX_QUEUE_DEPTH=1000)

run "A1 scaling - 1 worker"            1 300 60  "${CLEAN[@]}"
run "A2 scaling - 3 workers"           3 300 60  "${CLEAN[@]}"
run "B chaos - 10pct 429, 5pct 5xx"    3 300 60  "${CHAOS[@]}"
run "C backpressure - queue cap 30"    1 400 150 FAKE_RATE_LIMIT_RATE=0 FAKE_ERROR_RATE=0 MAX_QUEUE_DEPTH=30

# Leave the stack in its default configuration.
docker compose up -d --scale worker=3 >/dev/null 2>&1
