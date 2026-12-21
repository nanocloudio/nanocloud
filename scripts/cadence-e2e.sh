#!/usr/bin/env bash
# Cadence E2E — an idle nanocloud control plane does not wake the core, on a
# fixed-cadence domain and on an adaptive-cadence one alike.
#
# It boots the SAME scheduler fmod twice, differing only in the domain config:
#   fixed    = packaging/debian/fluxor-scheduler.yaml  (tick_us=1000)
#   adaptive = packaging/debian/fluxor-cadence.yaml    (adaptive_flags=1,
#                                                        floor 1ms / ceiling 50ms)
#
# A module is stepped only when something it waits on changes (a store
# change, an input, a window it armed), and a domain with nothing due sleeps
# until the next wake, whatever its cadence flags: idle is no flag. With an
# EMPTY store the scheduler cold-starts, finds nothing to bind, and waits on
# its store subscriptions. We count the runtime loop's VOLUNTARY CONTEXT
# SWITCHES over a fixed wall-clock idle window: each park→wake of the loop is
# one voluntary switch, so the count is its wake rate.
#
# Assertions:
#   1. the adaptive graph builds: every module on its adaptive-cadence domain
#      attests a cadence-safe timer_class (the build's gate);
#   2. both graphs idle at no more than MAX_IDLE_PER_S wakes a second. Both
#      measured 0 over 4 s and 8 s windows on a Pi 5 (the 1 ms tick this
#      replaced woke ~1000/s); 5/s leaves room for a stray wake without
#      admitting a domain that ticks;
#   3. each runtime is still up after its window: a quiet loop, not a dead one.
#
# The counter (/proc/<pid>/status voluntary_ctxt_switches, the runtime's main
# thread, which runs the graph's domain loop) is an exact integer and needs no
# special kernel config.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
. "$ROOT/scripts/fluxor-env.sh"
MODULES_DIR="$ROOT/target/fluxor/aarch64/modules"
FIXED_GRAPH="$NC_GRAPHS/debian/fluxor-scheduler.yaml"
ADAPTIVE_GRAPH="$NC_GRAPHS/debian/fluxor-cadence.yaml"

if [ -z "${FLUXOR_RUNTIME:-}" ]; then
  FLUXOR_RUNTIME="$(nc_fluxor_runtime "$ROOT")"
fi

command -v fluxor >/dev/null || { echo "FAIL: fluxor CLI not on PATH (cargo install --locked --path ../fluxor/tools)"; exit 1; }
for f in "$FLUXOR_RUNTIME" "$FIXED_GRAPH" "$ADAPTIVE_GRAPH"; do
  [ -e "$f" ] || { echo "FAIL: missing $f (fluxor sync && fluxor modules build --target bcm2712)"; exit 1; }
done

WARMUP="${NC_CADENCE_WARMUP:-2}"   # seconds: let cold-start settle into idle
WINDOW="${NC_CADENCE_WINDOW:-4}"   # seconds: idle measurement window
MAX_IDLE_PER_S=5

vctx() { awk '/^voluntary_ctxt_switches:/{print $2}' "/proc/$1/status" 2>/dev/null; }

# measure_idle <graph.yaml> — print the voluntary-ctxt-switch delta over WINDOW
# seconds of idle, for a fresh runtime booted on <graph.yaml> with an empty store.
measure_idle() {
  local graph="$1"
  local D; D="$(mktemp -d /tmp/nc-cadence-XXXXXX)"
  if ! nc_build_workload "$ROOT" "$graph" "$D/node.img" "$D" >"$D/build.log" 2>&1; then
    echo "FAIL: fluxor build failed for $graph" >&2; tail -20 "$D/build.log" >&2; rm -rf "$D"; return 1
  fi
  : > "$D/store.log"   # empty store => scheduler idles after cold-start
  FLUXOR_LOG=warn "$FLUXOR_RUNTIME" \
    --image "$D/node.img" >"$D/run.log" 2>&1 &
  local pid=$!
  sleep "$WARMUP"
  if ! kill -0 "$pid" 2>/dev/null; then
    echo "FAIL: runtime exited early for $graph" >&2; tail -10 "$D/run.log" >&2; rm -rf "$D"; return 1
  fi
  local v0 v1
  v0="$(vctx "$pid")"
  sleep "$WINDOW"
  v1="$(vctx "$pid")"
  if ! kill -0 "$pid" 2>/dev/null; then
    echo "FAIL: runtime exited during the idle window for $graph" >&2; tail -10 "$D/run.log" >&2; rm -rf "$D"; return 1
  fi
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  if grep -qE "MON_FAULT|stranded" "$D/run.log"; then
    echo "FAIL: a module faulted on $graph:" >&2; grep -E "MON_FAULT|stranded" "$D/run.log" | head -5 >&2; rm -rf "$D"; return 1
  fi
  rm -rf "$D"
  if [ -z "${v0:-}" ] || [ -z "${v1:-}" ]; then
    echo "FAIL: could not read voluntary_ctxt_switches for $graph" >&2; return 1
  fi
  echo "$(( v1 - v0 ))"
}

MAX_IDLE=$(( WINDOW * MAX_IDLE_PER_S ))

echo "== 1. fixed cadence (fluxor-scheduler.yaml, 1ms tick) =="
FIXED="$(measure_idle "$FIXED_GRAPH")" || exit 1
echo "   fixed idle wakeups over ${WINDOW}s: $FIXED"

echo "== 2. adaptive cadence (fluxor-cadence.yaml, floor 1ms / ceiling 50ms): admitted and idle =="
ADAPT="$(measure_idle "$ADAPTIVE_GRAPH")" || exit 1
echo "   adaptive idle wakeups over ${WINDOW}s: $ADAPT"

echo "== 3. assert both idle =="
if [ "$FIXED" -gt "$MAX_IDLE" ]; then
  echo "FAIL: fixed graph woke $FIXED times (> $MAX_IDLE over ${WINDOW}s) while idle — something is polling"; exit 1
fi
if [ "$ADAPT" -gt "$MAX_IDLE" ]; then
  echo "FAIL: adaptive graph woke $ADAPT times (> $MAX_IDLE over ${WINDOW}s) while idle — something is polling"; exit 1
fi
echo "== E2E green: an idle control plane sleeps on both cadences (${FIXED} fixed, ${ADAPT} adaptive wakeups/${WINDOW}s, bound ${MAX_IDLE}) =="
