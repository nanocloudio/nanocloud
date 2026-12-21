#!/usr/bin/env bash
# Node-plane cadence E2E — the kubelet-side liveness plane (pod_lifecycle +
# the probe chain, timer_class = "wall_clock") is admissible on an
# adaptive-cadence domain and sleeps when idle, like the reconciler plane.
#
# Two proofs (both independent of the 0x1B EXEC/READ seam, so this does not
# depend on the sandbox runtime workload path):
#   1. ADMISSIBILITY — fluxor-node-adaptive.yaml (the pod-lifecycle chain + the
#      probe chain on an adaptive-cadence domain) builds: the build's gate
#      refuses a module there that counts ticks as time.
#   2. IDLE — booted on an empty store, the plane's loop wakes far below the
#      1ms tick rate (voluntary_ctxt_switches of the runtime's main thread over
#      a wall-clock window): nothing in it polls.
#
# Correctness of the timing (grace/backoff/kill on dev_millis) is covered by
# pod-lifecycle-e2e; readiness-probe behaviour by probe-e2e.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
. "$ROOT/scripts/fluxor-env.sh"
MODULES_DIR="$ROOT/target/fluxor/aarch64/modules"
GRAPH="$NC_GRAPHS/debian/fluxor-node-adaptive.yaml"

if [ -z "${FLUXOR_RUNTIME:-}" ]; then
  FLUXOR_RUNTIME="$(nc_fluxor_runtime "$ROOT")"
fi

command -v fluxor >/dev/null || { echo "FAIL: fluxor CLI not on PATH (cargo install --locked --path ../fluxor/tools)"; exit 1; }
for f in "$FLUXOR_RUNTIME" "$GRAPH"; do
  [ -e "$f" ] || { echo "FAIL: missing $f (fluxor sync && fluxor modules build --target bcm2712)"; exit 1; }
done

WARMUP="${NC_CADENCE_WARMUP:-2}"
WINDOW="${NC_CADENCE_WINDOW:-4}"

vctx() { awk '/^voluntary_ctxt_switches:/{print $2}' "/proc/$1/status" 2>/dev/null; }

echo "== 1. admissibility: build the pod-lifecycle and probe chains on an adaptive-cadence domain =="
D="$(mktemp -d /tmp/nc-node-cad-XXXXXX)"
if ! nc_build_workload "$ROOT" "$GRAPH" "$D/node.img" "$D" >"$D/build.log" 2>&1; then
  echo "FAIL: the node/liveness plane did not build on an adaptive-cadence domain — is every module (store_source/store_effect/decision) still attesting a timer_class?"; tail -20 "$D/build.log"; rm -rf "$D"; exit 1
fi
echo "   ok: the whole node plane admitted on domain main (adaptive_flags=1) — the"
echo "       pod-lifecycle and probe CHAINS, every engine attesting its timer_class"

echo "== 2. idle: boot on an empty store, measure voluntary context switches =="
: > "$D/store.log"
FLUXOR_LOG=warn "$FLUXOR_RUNTIME" \
  --image "$D/node.img" >"$D/run.log" 2>&1 &
PID=$!
sleep "$WARMUP"
if ! kill -0 "$PID" 2>/dev/null; then
  echo "FAIL: node-plane runtime exited early:"; tail -15 "$D/run.log"; rm -rf "$D"; exit 1
fi
V0="$(vctx "$PID")"; sleep "$WINDOW"; V1="$(vctx "$PID")"
kill "$PID" 2>/dev/null || true; wait "$PID" 2>/dev/null || true
rm -rf "$D"
if [ -z "${V0:-}" ] || [ -z "${V1:-}" ]; then echo "FAIL: no vctx counters"; exit 1; fi
IDLE=$(( V1 - V0 ))
echo "   idle wakeups over ${WINDOW}s: $IDLE"
MAX_IDLE=$(( WINDOW * 100 ))
if [ "$IDLE" -gt "$MAX_IDLE" ]; then
  echo "FAIL: idle wakeups $IDLE (> $MAX_IDLE over ${WINDOW}s) — something in the node plane polls"; exit 1
fi
echo "== E2E green: node/liveness plane admitted on an adaptive-cadence domain and idle at ~$(( IDLE / WINDOW ))/s (vs ~1000/s at a 1ms tick) =="
