#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
if [[ "${RELEASE_GATE_VERIFY_ONLY:-0}" != 1 ]]; then
  : "${GRAPHDB_TEST_BACKUP_S3_ENDPOINT:?Set a disposable S3 test endpoint}"
  : "${GRAPHDB_TEST_BACKUP_S3_BUCKET:?Create a dedicated test bucket}"
  : "${GRAPHDB_TEST_BACKUP_S3_ACCESS_KEY_ID:?Set test credentials}"
  : "${GRAPHDB_TEST_BACKUP_S3_SECRET_ACCESS_KEY:?Set test credentials}"
fi
if [[ "${RELEASE_GATE_SKIP_STATIC:-0}" != 1 ]]; then
  scripts/check_workspace_hygiene.sh
  scripts/check_release_freeze.sh
  go mod verify
  go build -mod=readonly ./...
  go vet -mod=readonly ./...
  go test -mod=readonly -count=1 -timeout 45m ./...
  go test -mod=readonly -count=1 -race -timeout 45m ./...
  node --test internal/adminui/console_test.mjs
  python3 -m unittest discover -s scripts -p '*_test.py'
  python3 -m unittest discover -s sdk/python/tests -p 'test_*.py'
fi
[[ "${RELEASE_GATE_VERIFY_ONLY:-0}" == 1 ]] && exit 0
RUN_DIR="${GRAPHDB_GATE_OUTPUT:-$(mktemp -d "${TMPDIR:-/tmp}/graphdb-s3-gate.XXXXXX")}"
mkdir -p "$RUN_DIR"
PORT="${GRAPHDB_PORT:-38080}"
BASE="http://127.0.0.1:$PORT"
SERVER_PID=""
SOAK_WATCH_PID=""
cleanup() {
  if [[ -n "$SOAK_WATCH_PID" ]]; then
    kill "$SOAK_WATCH_PID" 2>/dev/null || true
    wait "$SOAK_WATCH_PID" 2>/dev/null || true
    SOAK_WATCH_PID=""
  fi
  if [[ -n "$SERVER_PID" ]]; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT

export GRAPHDB_S3_ENDPOINT="$GRAPHDB_TEST_BACKUP_S3_ENDPOINT"
export GRAPHDB_S3_BUCKET="$GRAPHDB_TEST_BACKUP_S3_BUCKET"
export GRAPHDB_S3_ACCESS_KEY_ID="$GRAPHDB_TEST_BACKUP_S3_ACCESS_KEY_ID"
export GRAPHDB_S3_SECRET_ACCESS_KEY="$GRAPHDB_TEST_BACKUP_S3_SECRET_ACCESS_KEY"
export GRAPHDB_S3_PATH_STYLE=true
export GRAPHDB_COORD_MODE=s3cas
gate_prefix="release-gate-$(date +%s)-$$"
binary="${GRAPHDB_GATE_BINARY:-$RUN_DIR/graphdb}"
if [[ -z "${GRAPHDB_GATE_BINARY:-}" ]]; then
  go build -mod=readonly -o "$binary" ./cmd/graphdb
fi
if [[ -n "${GRAPHDB_GATE_UPGRADE_282:-}" ]]; then
  python3 scripts/upgrade_282_e2e.py --source-bin "$GRAPHDB_GATE_UPGRADE_282" \
    --target-bin "$binary" | tee "$RUN_DIR/upgrade-2.8.2.log"
fi
upgrade_args=()
if [[ -n "${GRAPHDB_GATE_UPGRADE_FROM:-}" ]]; then
  upgrade_args=(--upgrade-from "$GRAPHDB_GATE_UPGRADE_FROM")
fi
python3 scripts/v3_s3_e2e.py "$binary" "${upgrade_args[@]}" | tee "$RUN_DIR/failover.log"
start_server() {
  GRAPHDB_ADDR="127.0.0.1:$PORT" GRAPHDB_PREFIX="$gate_prefix-$1" \
    GRAPHDB_STORAGE=s3 GRAPHDB_MODE=all \
    GRAPHDB_INSTANCE_ID=release-gate GRAPHDB_INGEST_MODE="$1" \
    GRAPHDB_READER_CACHE_MAX_BYTES="${GRAPHDB_GATE_READER_CACHE_BYTES:-1}" \
    GRAPHDB_INGEST_FLUSH_INTERVAL=100ms GRAPHDB_INGEST_WAL_DURABILITY=sync \
    "$binary" serve >>"$RUN_DIR/server.log" 2>&1 &
  SERVER_PID="$!"
  for _ in $(seq 1 120); do
    if curl -fsS --max-time 2 "$BASE/v1/readiness" >"$RUN_DIR/readiness.json" 2>/dev/null; then return; fi
    kill -0 "$SERVER_PID" || { cat "$RUN_DIR/server.log" >&2; exit 1; }
    sleep 0.25
  done
  cat "$RUN_DIR/server.log" >&2
  exit 1
}
for mode in direct wal; do
  echo "Checking $mode writes, reads and restart recovery"
  start_server "$mode"
  if [[ "$mode" == direct ]]; then
    GRAPHDB_TEST_BASE_URL="$BASE" GRAPHDB_TEST_TENANT=python-s3-gate \
      python3 -m unittest discover -s sdk/python/tests -p 'test_*.py' >"$RUN_DIR/python-sdk.log" 2>&1
  fi
  go run -mod=readonly ./tools/e2echeck -writer "$BASE" -reader "$BASE" -timeout 5m >"$RUN_DIR/e2e-$mode.log"
  go run -mod=readonly ./tools/loadtest -base "$BASE" -reader-base "$BASE" \
    -tenant "s3-gate-$mode" -writers 4 -readers 16 -batches 10 -batch-size 20 \
    -timeout 5m -report-json "$RUN_DIR/load-$mode.json" >"$RUN_DIR/load-$mode.log"
  curl -fsS "$BASE/v1/export/snapshot" -H "X-Tenant-ID: s3-gate-$mode" >"$RUN_DIR/before-$mode.json"
  cleanup
  SERVER_PID=""
  start_server "$mode"
  curl -fsS "$BASE/v1/export/snapshot" -H "X-Tenant-ID: s3-gate-$mode" >"$RUN_DIR/after-$mode.json"
  python3 - "$RUN_DIR/before-$mode.json" "$RUN_DIR/after-$mode.json" <<'PY'
import json,sys
before,after=(json.load(open(p)) for p in sys.argv[1:])
assert before == after, "snapshot changed after restart"
PY
  if [[ "$mode" == wal && "${GRAPHDB_GATE_SOAK:-0}" == 1 ]]; then
    cleanup
    SERVER_PID=""
    GRAPHDB_GATE_READER_CACHE_BYTES=2147483648
    export GRAPHDB_WRITE_CACHE_MAX_BYTES=2147483648
    SOAK_ADMIN="$BASE"
    if [[ "${GRAPHDB_GATE_SOAK_DIAGNOSTICS:-0}" == 1 ]]; then
      SOAK_ADMIN="http://127.0.0.1:$((PORT+1))"
      GRAPHDB_ADMIN_ADDR="127.0.0.1:$((PORT+1))" GRAPHDB_PPROF_ENABLED=true start_server wal
    else
      start_server wal
    fi
    if [[ "${GRAPHDB_GATE_SOAK_DIAGNOSTICS:-0}" == 1 ]]; then
      (
        while kill -0 "$SERVER_PID" 2>/dev/null; do
          if [[ -f "$RUN_DIR/soak.ndjson" ]] && grep -q '"event":"query_error"' "$RUN_DIR/soak.ndjson"; then
            curl -fsS --max-time 15 "$SOAK_ADMIN/debug/pprof/goroutine?debug=2" >"$RUN_DIR/timeout-goroutines.txt" || true
            curl -fsS --max-time 15 "$SOAK_ADMIN/debug/pprof/profile?seconds=10" >"$RUN_DIR/timeout-cpu.pprof" || true
            break
          fi
          sleep 1
        done
      ) &
      SOAK_WATCH_PID="$!"
    fi
    go run -mod=readonly ./tools/soaktest -writer "$BASE" -reader "$BASE" -admin "$SOAK_ADMIN" \
      -tenant s3-soak -duration 30m -writers 4 -readers 16 -batch-size 20 -write-interval 5s \
      -http-timeout 120s \
      -maintenance-timeout 10m \
      -compact-interval 5m -gc-interval 10m -index-rebuild-interval 10m \
      -out "$RUN_DIR/soak.ndjson"
    go run -mod=readonly ./tools/soakreport -in "$RUN_DIR/soak.ndjson" \
      -min-duration 30m -warmup 1m >"$RUN_DIR/soak-report.txt"
  fi
  cleanup
  SERVER_PID=""
done
printf 'Object storage gate passed. Evidence: %s\n' "$RUN_DIR"
