#!/usr/bin/env bash
# E2 latency: REPEATS sweeps, each on a fresh stack (make reset up), with the compose default
# of 1 TaskManager. After each sweep, export per-second latency and a 5 ms histogram into the
# run directory, because the next reset wipes ClickHouse. Then run harness/e2_summary.py.
set -euo pipefail
cd "$(dirname "$0")/.."
RATES=${RATES:-250,500,1000,1500,2000,2500,3000}
STEP=${STEP:-120}
REPEATS=${REPEATS:-3}
ch() { docker compose exec -T clickhouse sh -c "clickhouse-client --password \"\$CLICKHOUSE_PASSWORD\" -q \"$1\""; }
# The stack is shared: a second make up/reset/sweep mid-run recreates Kafka under the sweep.
others() { pgrep -fl "sweep.py|make (up|reset|smoke|sweep|replay|gateway)|compose (up|run|down)" || true; }
runs=()
for i in $(seq 1 "$REPEATS"); do
  busy=$(others)
  if [ -n "$busy" ]; then
    echo "repeat $i: stack busy, stopping:" >&2
    echo "$busy" >&2
    exit 1
  fi
  echo "repeat $i: reset + up" >&2
  make reset >/dev/null
  make up >/dev/null
  run_dir=$(make sweep LABEL="e2-r$i" RATES="$RATES" STEP="$STEP" | tail -1)
  test -d "$run_dir"
  ch "SELECT toStartOfSecond(decided_at) AS ts, count() AS n, quantiles(0.5, 0.95, 0.99)(latency_ms) AS q FROM fraud.decision_latency GROUP BY ts ORDER BY ts FORMAT CSVWithNames" >"$run_dir/decision_latency_per_s.csv"
  ch "SELECT intDiv(latency_ms, 5) * 5 AS bucket_ms, count() AS n FROM fraud.decision_latency GROUP BY bucket_ms ORDER BY bucket_ms FORMAT CSVWithNames" >"$run_dir/decision_latency_hist.csv"
  runs+=("$run_dir")
done
poetry run python harness/e2_summary.py "${runs[@]}"
