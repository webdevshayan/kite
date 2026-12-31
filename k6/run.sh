#!/usr/bin/env bash
# Run the Kite benchmark suite and write raw results to k6/results/.
#
#   ./k6/run.sh [ci|local]
#
# Requires: running Postgres+Redis (DATABASE_URL, REDIS_URL env), cargo, k6.
# Hardware metadata is recorded in the results header; numbers are reported
# as measured on the executing machine, never projected.
set -euo pipefail
MODE="${1:-local}"
cd "$(dirname "$0")/.."
mkdir -p k6/results

: "${DATABASE_URL:?DATABASE_URL required}"
case "$DATABASE_URL" in
  postgres*) ;;
  *) echo "DATABASE_URL must be a postgres:// URL (got a non-postgres value from the environment)"; exit 1 ;;
esac
: "${REDIS_URL:-}"

export PATH="$HOME/.cargo/bin:$HOME/.local/bin:$PATH"
BASE=http://127.0.0.1:8081
KEY=kite_bench_key
RSS_LOG=k6/results/rss-$(date +%s).csv
: > "$RSS_LOG"
TS=$(date -u +%Y%m%dT%H%M%SZ)

echo "== build release (if needed) =="
SQLX_OFFLINE=true cargo build --release --locked

echo "== seed + start server =="
# The seed does a 200k-row DELETE+COPY; retry on transient pool contention.
for attempt in 1 2 3; do
  SQLX_OFFLINE=true ./target/release/kite bench-seed 200000 bmm && break
  echo "seed attempt $attempt failed; retrying in 3s"
  sleep 3
done
SQLX_OFFLINE=true ./target/release/kite bootstrap-key bench > /tmp/kite-bench-key.txt
KEY=$(grep -o "kite_[a-f0-9]*" /tmp/kite-bench-key.txt | head -1)
export KITE_BIND=127.0.0.1:8081
export KITE_RATE_CAPACITY=2000000
export KITE_RATE_REFILL_PER_S=1000000
export KITE_CACHE_TTL_S=3600
export RUST_LOG=warn
./target/release/kite serve > /tmp/kite-bench-server.log 2>&1 &
SPID=$!
trap 'kill -TERM $SPID 2>/dev/null || true; sleep 1; kill -0 $SPID 2>/dev/null && kill -9 $SPID || true' EXIT

for i in $(seq 1 50); do curl -sf "$BASE/health" >/dev/null 2>&1 && break; sleep 0.3; done

# Create + warm the cache-hit code. Unique per run → no conflicts.
CODE=$( (curl -s -X POST "$BASE/links" -H "x-api-key: $KEY" -H 'content-type: application/json' \
  -d "{\"target\":\"https://example.com/bench-hit\",\"code\":\"bmhit$TS\"}") \
  | grep -oE '"code":"[^"]+"' | head -1 | cut -d'"' -f4 || true)
if [ -z "$CODE" ]; then echo "link creation failed"; exit 1; fi
curl -s -o /dev/null "$BASE/$CODE"

# RSS sampler (1s) while the benchmarks run.
(
  while kill -0 "$SPID" 2>/dev/null; do
    RSS_KB=$(awk '/VmRSS:/{print $2}' /proc/$SPID/status 2>/dev/null || echo 0)
    echo "$(date +%s),$RSS_KB" >> "$RSS_LOG"
    sleep 1
  done
) &
SAMPLER=$!

HW="mode=$MODE vcpus=$(nproc) ram_mb=$(awk '/MemTotal/{print int($2/1024)}' /proc/meminfo) kernel=$(uname -r)"
echo "$HW" | tee k6/results/hardware.txt
echo "server pid $SPID, bench key seeded, hit code: $CODE"

echo "== 1. redirect, cache HIT (10k/s target, 30s) =="
RATE=10000 DURATION=30s BASE=$BASE CODE=$CODE API_KEY=$KEY \
  k6 run --summary-export "k6/results/redirect-hit-$TS.json" k6/redirect-hit.js > "k6/results/redirect-hit-$TS.txt" || true

echo "== 2. redirect, cache MISS (2k/s target, 30s) =="
RATE=2000 DURATION=30s BASE=$BASE CODE_PREFIX=bmm CODE_SPACE=200000 \
  k6 run --summary-export "k6/results/redirect-miss-$TS.json" k6/redirect-miss.js > "k6/results/redirect-miss-$TS.txt" || true

echo "== 3. POST /links (500/s target, 30s) =="
RATE=500 DURATION=30s BASE=$BASE API_KEY=$KEY \
  k6 run --summary-export "k6/results/create-links-$TS.json" k6/create-links.js > "k6/results/create-links-$TS.txt" || true

echo "== 4. live WS smoke =="
BASE=$BASE CODE=$CODE API_KEY=$KEY DURATION=5s \
  k6 run --summary-export "k6/results/live-ws-$TS.json" k6/live-ws.js > "k6/results/live-ws-$TS.txt" || true

kill "$SAMPLER" 2>/dev/null || true
PEAK_KB=$(sort -t, -k2 -n "$RSS_LOG" | tail -1 | cut -d, -f2)
echo "peak_rss_kb,$PEAK_KB" >> "$RSS_LOG"
echo "peak RSS: $((PEAK_KB / 1024)) MB  (log: $RSS_LOG)"

echo "== summaries =="
for f in k6/results/*-$TS.txt; do
  echo "--- $f"
  grep -E '^  (http_req_duration|http_req_failed|checks|data_received)' "$f" | head -12 || true
done
echo "== benchmark suite complete ($TS) =="
