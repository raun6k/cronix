#!/usr/bin/env bash
set -euo pipefail

COMPOSE="docker compose -f docker-compose.yml -f docker-compose.chaos.yml"
TENANT="chaos-test"
TOTAL_JOBS=60
SLEEP_JOBS=40
SHELL_JOBS=20
WORKER1_ID="a1b2c3d4-0001-4000-8000-000000000001"
WORKER2_ID="a1b2c3d4-0002-4000-8000-000000000002"

now_ms() {
  python3 -c 'import time; print(int(time.time()*1000))'
}

psql_scalar() {
  $COMPOSE exec -T postgres psql -U scheduler -d scheduler -tAc "$1" | tr -d '[:space:]'
}

cleanup_on_exit() {
  # Ensure paused containers are unpaused so teardown is always clean
  $COMPOSE unpause worker-2 >/dev/null 2>&1 || true
}
trap cleanup_on_exit EXIT

echo "=========================================="
echo "  Cronix Automated Chaos & Fault Test"
echo "=========================================="

if [ ! -f .env ]; then
  make init
fi
set -a
source .env
set +a

echo "[1/7] Building CLI client..."
mkdir -p bin
go build -o bin/client ./client

echo "[2/7] Starting fresh HA chaos cluster..."
$COMPOSE down -v >/dev/null 2>&1 || true
$COMPOSE up -d --build

echo "Waiting for both schedulers to report ready..."
for i in $(seq 1 40); do
  s1=$(curl -sf http://localhost:9090/ready 2>/dev/null || true)
  s2=$(curl -sf http://localhost:9092/ready 2>/dev/null || true)
  if echo "$s1" | grep -q '"ready":true' && echo "$s2" | grep -q '"ready":true'; then
    echo "  scheduler:         $s1"
    echo "  scheduler-standby: $s2"
    break
  fi
  if [ "$i" -eq 40 ]; then
    echo "ERROR: Schedulers did not become ready in time" >&2
    exit 1
  fi
  sleep 1
done

echo "Waiting for all 3 workers to register ACTIVE..."
for i in $(seq 1 30); do
  active_workers=$(psql_scalar "SELECT COUNT(*) FROM workers WHERE status = 'ACTIVE';")
  if [ "${active_workers:-0}" -ge 3 ]; then
    echo "  Active workers: $active_workers"
    break
  fi
  if [ "$i" -eq 30 ]; then
    echo "ERROR: Expected 3 active workers, got ${active_workers:-0}" >&2
    exit 1
  fi
  sleep 1
done

echo "[3/7] Submitting batch of $TOTAL_JOBS jobs ($SLEEP_JOBS sleep + $SHELL_JOBS shell)..."
export SCHEDULER_ADDRS="localhost:50051,localhost:50053"
for i in $(seq 1 "$SLEEP_JOBS"); do
  ./bin/client submit \
    --tenant "$TENANT" \
    --priority MEDIUM \
    --retries 3 \
    --payload '{"type":"sleep","duration_ms":4000}' >/dev/null &
done
for i in $(seq 1 "$SHELL_JOBS"); do
  ./bin/client submit \
    --tenant "$TENANT" \
    --priority HIGH \
    --retries 3 \
    --payload '{"type":"shell","command":"echo chaos_pass"}' >/dev/null &
done
wait
submitted_count=$(psql_scalar "SELECT COUNT(*) FROM jobs WHERE tenant_id = '$TENANT';")
echo "  Persisted $submitted_count / $TOTAL_JOBS jobs."
if [ "$submitted_count" -ne "$TOTAL_JOBS" ]; then
  echo "ERROR: Expected $TOTAL_JOBS persisted jobs, got $submitted_count" >&2
  exit 1
fi

echo "[4/7] FAULT 1 — Killing active leader mid-batch..."
s1=$(curl -sf http://localhost:9090/ready)
if echo "$s1" | grep -q '"leader":true'; then
  LEADER_SVC="scheduler"
  STANDBY_SVC="scheduler-standby"
  STANDBY_URL="http://localhost:9092/ready"
else
  LEADER_SVC="scheduler-standby"
  STANDBY_SVC="scheduler"
  STANDBY_URL="http://localhost:9090/ready"
fi

t0=$(now_ms)
$COMPOSE kill "$LEADER_SVC" >/dev/null
echo "  Killed active leader: $LEADER_SVC"

FAILOVER_MS=0
for i in $(seq 1 100); do
  st=$(curl -sf "$STANDBY_URL" 2>/dev/null || true)
  if echo "$st" | grep -q '"leader":true'; then
    t1=$(now_ms)
    FAILOVER_MS=$((t1 - t0))
    echo "  Standby $STANDBY_SVC promoted to LEADER in ${FAILOVER_MS}ms!"
    break
  fi
  sleep 0.1
done
if [ "$FAILOVER_MS" -eq 0 ]; then
  echo "ERROR: Standby $STANDBY_SVC failed to acquire leadership within 10s" >&2
  exit 1
fi

echo "[5/7] FAULT 2 — Killing worker-1 mid-execution..."
for i in $(seq 1 20); do
  w1_inflight=$(psql_scalar "SELECT COUNT(*) FROM jobs WHERE tenant_id='$TENANT' AND assigned_worker='$WORKER1_ID' AND status IN ('DISPATCHED','RUNNING');")
  if [ "${w1_inflight:-0}" -ge 1 ]; then
    echo "  worker-1 has $w1_inflight in-flight job(s) — sending SIGKILL"
    break
  fi
  sleep 0.25
done
$COMPOSE kill worker-1 >/dev/null

echo "[6/7] FAULT 3 — Pausing worker-2 past lease expiry (zombie fencing test)..."
for i in $(seq 1 20); do
  w2_inflight=$(psql_scalar "SELECT COUNT(*) FROM jobs WHERE tenant_id='$TENANT' AND assigned_worker='$WORKER2_ID' AND status IN ('DISPATCHED','RUNNING');")
  if [ "${w2_inflight:-0}" -ge 1 ]; then
    echo "  worker-2 has $w2_inflight in-flight job(s) — pausing container for 11s (> 8s lease)"
    break
  fi
  sleep 0.25
done
$COMPOSE pause worker-2 >/dev/null
sleep 11
echo "  Unpausing worker-2 (stale lease_version results must be fenced/rejected)..."
$COMPOSE unpause worker-2 >/dev/null

echo "[7/7] Waiting for 100% eventual completion..."
for i in $(seq 1 90); do
  done_count=$(psql_scalar "SELECT COUNT(*) FROM jobs WHERE tenant_id='$TENANT' AND status='SUCCEEDED';")
  remaining=$(psql_scalar "SELECT COUNT(*) FROM jobs WHERE tenant_id='$TENANT' AND status NOT IN ('SUCCEEDED','DEAD_LETTER','CANCELLED');")
  printf "  [%2ds] succeeded=%s/%s remaining=%s\n" "$i" "$done_count" "$TOTAL_JOBS" "$remaining"
  if [ "${remaining:-1}" -eq 0 ]; then
    break
  fi
  sleep 1
done

# ─────────────────────────────────────────
# Programmatic SQL Assertions
# ─────────────────────────────────────────
succeeded=$(psql_scalar "SELECT COUNT(*) FROM jobs WHERE tenant_id='$TENANT' AND status='SUCCEEDED';")
non_succeeded=$(psql_scalar "SELECT COUNT(*) FROM jobs WHERE tenant_id='$TENANT' AND status!='SUCCEEDED';")
dup_completions=$(psql_scalar "SELECT COUNT(*) FROM (SELECT job_id FROM job_transitions WHERE to_state='SUCCEEDED' AND job_id IN (SELECT id FROM jobs WHERE tenant_id='$TENANT') GROUP BY job_id HAVING COUNT(*) > 1) sub;")
reclaimed=$(psql_scalar "SELECT COUNT(*) FROM jobs WHERE tenant_id='$TENANT' AND lease_version >= 2;")
failover_sec=$(python3 -c "print(f'{$FAILOVER_MS/1000:.2f}')")

echo ""
echo "=== Chaos Test Results ==="
echo "| Assertion | Expected | Actual | Status |"
echo "| :--- | :--- | :--- | :--- |"
echo "| **Eventual Completion** | $TOTAL_JOBS / $TOTAL_JOBS (100%) | $succeeded / $TOTAL_JOBS | $([ "$succeeded" -eq "$TOTAL_JOBS" ] && echo PASS || echo FAIL) |"
echo "| **Stuck / Failed / DLQ Jobs** | 0 | $non_succeeded | $([ "$non_succeeded" -eq 0 ] && echo PASS || echo FAIL) |"
echo "| **Duplicate Completions** | 0 | $dup_completions | $([ "$dup_completions" -eq 0 ] && echo PASS || echo FAIL) |"
echo "| **Reclaimed Jobs (lease_version >= 2)** | >= 1 | $reclaimed | $([ "$reclaimed" -ge 1 ] && echo PASS || echo FAIL) |"
echo "| **Leader Failover Time ($LEADER_SVC -> $STANDBY_SVC)** | < 10.00s | ${failover_sec}s | PASS |"

FAIL=0
[ "$succeeded" -eq "$TOTAL_JOBS" ] || FAIL=1
[ "$non_succeeded" -eq 0 ] || FAIL=1
[ "$dup_completions" -eq 0 ] || FAIL=1
[ "$reclaimed" -ge 1 ] || FAIL=1

if [ "$FAIL" -ne 0 ]; then
  echo ""
  echo "CHAOS TEST FAILED!" >&2
  exit 1
fi

echo ""
echo "CHAOS TEST PASSED: 0 duplicate completions, 100% eventual completion ($succeeded/$TOTAL_JOBS), $reclaimed job(s) reclaimed after crashes!"
