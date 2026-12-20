#!/usr/bin/env bash
# The rooted E2E suite: the graph E2Es that start a node as root, kept out of
# `make ci` and `make test` (fluxor.toml's `[ci.test] scripts` glob,
# `scripts/*-e2e.sh`, does not reach this directory).
#
# A node started as root is a `rooted` node: it splits root across its own
# identity and the `nanocloud-provider` and `nanocloud-secret` accounts, and
# these E2Es drive what only such a node has (block-device volumes, the
# host's network, cgroup limits, the service unit). They need passwordless
# sudo and those accounts, so they run on a host set up for them, never as
# part of the ordinary gate.
#
#   sudo packaging/debian/nanocloud-layout.sh accounts rooted   once per host
#   scripts/rooted/run.sh                    every scripts/rooted/*-e2e.sh
#   scripts/rooted/run.sh pod-spec volumes   only these (names without -e2e.sh)
#
# It builds the modules first (`fluxor build`), then runs each E2E alone (two
# at once false-fail each other), with NANOCLOUD_REQUIRE_E2E=1 so a skip is a
# failure. Each one's output goes to $NC_ROOTED_LOGS (default a fresh
# directory under /tmp); the summary names the log of every failure. Exit 0
# only when every E2E passed.
#
# An E2E belongs here only while it needs `rooted`. A `user` node (the
# default profile) runs isolated workloads and declares TUN devices, routes
# and egress without root, so an E2E that can run on one moves back to
# scripts/.
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
. "$ROOT/scripts/fluxor-env.sh"

# The host must be set up for it before anything runs: a run that refused
# halfway would read as a list of failures rather than one missing setup.
nc_node_users || { echo "FAIL: the rooted suite needs the rooted node's accounts"; exit 1; }
sudo -n true 2>/dev/null \
  || { echo "FAIL: the rooted suite needs passwordless sudo on this host"; exit 1; }

if [ "$#" -gt 0 ]; then
  tests=()
  for n in "$@"; do
    n="${n%.sh}"; n="${n%-e2e}"
    [ -f "$HERE/$n-e2e.sh" ] || { echo "FAIL: no rooted E2E named $n (scripts/rooted/$n-e2e.sh)"; exit 1; }
    tests+=("$HERE/$n-e2e.sh")
  done
else
  tests=("$HERE"/*-e2e.sh)
fi

LOGS="${NC_ROOTED_LOGS:-$(mktemp -d /tmp/nc-rooted-XXXXXX)}"
mkdir -p "$LOGS"

echo "== build =="
(cd "$ROOT" && fluxor build) >"$LOGS/build.log" 2>&1 \
  || { echo "FAIL: fluxor build (log: $LOGS/build.log)"; exit 1; }

passed=(); failed=()
for t in "${tests[@]}"; do
  name="$(basename "$t" -e2e.sh)"
  start=$SECONDS
  printf '== %-20s ' "$name"
  if NANOCLOUD_REQUIRE_E2E=1 bash "$t" >"$LOGS/$name.log" 2>&1; then
    passed+=("$name"); echo "PASS ($((SECONDS - start)) s)"
  else
    failed+=("$name"); echo "FAIL ($((SECONDS - start)) s)"
  fi
done

echo
echo "rooted suite: ${#passed[@]} passed, ${#failed[@]} failed (logs: $LOGS)"
for f in "${failed[@]}"; do echo "  FAIL $f: $LOGS/$f.log"; done
[ "${#failed[@]}" -eq 0 ]
