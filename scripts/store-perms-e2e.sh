#!/usr/bin/env bash
# The control-plane store is readable by its node account only.
#
# It holds Secrets, minted ServiceAccount tokens (the lattice store, in its
# lattice/) and, in vault.img, the sealed keys; files are written 0644, so
# the DIRECTORY is the boundary.
# This runs nanocloud.service's start step (nanocloud-layout.sh, the state
# root swapped for a temp one) as this user, as a `user` node starts it,
# over a fresh install and over an upgrade from a 0755 store holding a 0644
# file, and requires 0700 afterwards both times.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
UNIT="$ROOT/packaging/debian/nanocloud.service"
LAYOUT="$ROOT/packaging/debian/nanocloud-layout.sh"
STATE=/var/lib/nanocloud.io
REAL=$STATE/control-plane/store
fail() { echo "FAIL: $1"; exit 1; }

D="$(mktemp -d /tmp/nc-perms-XXXXXX)"
trap 'rm -rf "$D"' EXIT

pre() { # the unit's start step over the state root $1
  # The root-owned anchors postinst makes; the node's account makes the rest.
  mkdir -p "$1/control-plane"
  NANOCLOUD_STATE_ROOT="$1" NANOCLOUD_RUN_DIR="$D/run" NANOCLOUD_CLUSTER_ENV="$D/none.env" \
    sh "$LAYOUT" start || fail "the start step refused the state root $1"
}
mode() { stat -c '%a' "$1"; }

echo "== 1. the unit hardens the store path it runs in =="
grep -qx "ExecStartPre=/usr/lib/nanocloud/nanocloud-layout.sh start" "$UNIT" || fail "the unit's start step does not write the layout"
grep -qx "STORE=\"\\\$STATE/control-plane/store\"" "$LAYOUT" || fail "the layout does not name the store"
grep -qx "STATE=\"\\\${NANOCLOUD_STATE_ROOT:-$STATE}\"" "$LAYOUT" || fail "the layout's state root is not $STATE"
# The store is lattice's, in the directory the graph runs in (its lattice/),
# and the vault keeps its sealed keys in `vault.img`, a path relative to it:
# both inside the boundary.
grep -q "^WorkingDirectory=$REAL\$" "$UNIT" || fail "the graph does not run in the hardened path (its store would not be inside it)"
for t in controlplane worker; do
  grep -q '^    path: "vault.img"$' "$ROOT/packaging/debian/fluxor-$t.yaml" \
    || fail "the $t graph's vault is not in the directory it runs in"
done

echo "== 2. fresh install =="
pre "$D/fresh"
[ "$(mode "$D/fresh/control-plane/store")" = 700 ] || fail "fresh store is $(mode "$D/fresh/control-plane/store"), want 700"
[ "$(mode "$D/fresh/control-plane/store/lattice")" = 700 ] || fail "fresh lattice store is $(mode "$D/fresh/control-plane/store/lattice"), want 700"
echo "   store: 700, lattice/: 700"

echo "== 3. upgrade from a world-readable store =="
mkdir -p "$D/old/control-plane/store" && chmod 0755 "$D/old/control-plane/store"
echo secret >"$D/old/control-plane/store/store.log" && chmod 0644 "$D/old/control-plane/store/store.log"
pre "$D/old"
[ "$(mode "$D/old/control-plane/store")" = 700 ] || fail "upgraded store is $(mode "$D/old/control-plane/store"), want 700"
echo "   store: 700 (its 0644 log is unreachable to others)"

echo "== E2E green: the store, its tokens and its sealed keys are the node account's alone =="
