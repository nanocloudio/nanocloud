#!/usr/bin/env bash
# Live E2E for the Deployment chain (`dp_*`, Chronicle params) as it ships in
# packaging/debian/fluxor-deployment.yaml — a Deployment's ReplicaSet for its
# template over the control-plane store, consumed through the standard
# storage contracts (`storage.object` + `storage.namespace`). The store is
# single-process, owned by the fluxor-linux runtime, and seeded from its
# durable append-log at init.
#
# Because the store lives INSIDE the runtime process (no shared WAL, no flock),
# the API plane's writes are replayed from `$D/store.log` at boot rather than
# raced in live from an external writer. The chain cold-starts: `dp_source`
# SUBSCRIBEs /deployments.apps/, then a full pass creates the ReplicaSet for
# each Deployment's template:
#
#   /deployments.apps/<ns>/<name>               the Deployment
#   /replicasets.apps/<ns>/<name>-<hash>        its ReplicaSet: owned by it,
#                                               labelled and selected by the
#                                               template's hash, revision 1
#
# Two phases prove durable reconcile: phase A seeds web=3/api=1 and checks the
# ReplicaSets; phase B appends web=5 (the same template) to the same log and
# re-runs (a fresh process replays the updated desired state): the same
# ReplicaSet is scaled, and no other made.
#
# Prereqs: `fluxor sync` and `fluxor modules build --target bcm2712` in this repo.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
. "$ROOT/scripts/fluxor-env.sh"
MODULES_DIR="$ROOT/target/fluxor/aarch64/modules"
GRAPH="$NC_GRAPHS/debian/fluxor-deployment.yaml"

if [ -z "${FLUXOR_RUNTIME:-}" ]; then
  FLUXOR_RUNTIME="$(nc_fluxor_runtime "$ROOT")"
fi

command -v fluxor >/dev/null || { echo "FAIL: fluxor CLI not on PATH (cargo install --locked --path ../fluxor/tools)"; exit 1; }
for f in "$FLUXOR_RUNTIME" "$GRAPH"; do
  [ -e "$f" ] || { echo "FAIL: missing $f (fluxor sync && fluxor modules build --target bcm2712)"; exit 1; }
done

D="$(mktemp -d /tmp/nc-depr-e2e-XXXXXX)"
trap 'rm -rf "$D"' EXIT
fail() { echo "FAIL: $1"; tail -30 "$D/run.log" 2>/dev/null || true; exit 1; }

# Append one put record to the store's durable log (same wire the store writes:
# [rev:u64][op:u8=1][key_len:u16][val_len:u32][key][val]). Single-writer here —
# no flock, because nothing else has the file open (the runtime is not running).
store_put() { # store_put <key> <value>
  python3 - "$D/store.log" "$1" "$2" <<'PY'
import struct, sys, os
path, key, val = sys.argv[1], sys.argv[2].encode(), sys.argv[3].encode()
fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
with os.fdopen(fd, "r+b") as f:
    data = f.read()
    p, last = 0, 0
    while p + 15 <= len(data):
        rev, op, kl, vl = struct.unpack("<QBHI", data[p:p+15])
        if p + 15 + kl + vl > len(data):
            break
        last, p = rev, p + 15 + kl + vl
    f.truncate(p)
    f.seek(0, 2)
    f.write(struct.pack("<QBHI", last + 1, 1, len(key), len(val)) + key + val)
    f.flush(); os.fsync(f.fileno())
PY
}

store_last() { # store_last <key>  — last-writer value of a key in the log
  python3 - "$D/store.log" "$1" <<'PY'
import struct, sys
data = open(sys.argv[1], "rb").read()
want = sys.argv[2].encode()
p, out = 0, None
while p + 15 <= len(data):
    rev, op, kl, vl = struct.unpack("<QBHI", data[p:p+15])
    if p + 15 + kl + vl > len(data):
        break
    k = data[p+15:p+15+kl]; v = data[p+15+kl:p+15+kl+vl]
    if k == want:
        out = v if op == 1 else None
    p += 15 + kl + vl
print(out.decode() if out is not None else "")
PY
}

run_runtime() { # run_runtime — boot the runtime over the seeded log for one window
  nc_build_workload "$ROOT" "$GRAPH" "$D/node.img" "$D"
  FLUXOR_LOG="${FLUXOR_LOG:-warn}" timeout 2.0 "$FLUXOR_RUNTIME" \
    --image "$D/node.img" >"$D/run.log" 2>&1 || true
}

# has <value> <substr...> — assert every substring is present in the value.
has() { local v="$1"; shift; for w in "$@"; do case "$v" in *"$w"*) ;; *) return 1;; esac; done; }

hash_of() { python3 -B "$ROOT/scripts/support/tplhash.py" "$1"; }

echo "== phase A: seed two JSON Deployments, boot, one ReplicaSet per template =="
WEBD='{"metadata":{"name":"web"},"spec":{"replicas":3,"selector":{"matchLabels":{"app":"web"}},"template":{"metadata":{"labels":{"app":"web"}},"spec":{"containers":[{"name":"web","image":"nginx"}]}}}}'
APID='{"metadata":{"name":"api"},"spec":{"replicas":1,"template":{"spec":{"containers":[{"name":"api","image":"redis"}]}}}}'
store_put "/deployments.apps/default/web" "$WEBD"
store_put "/deployments.apps/default/api" "$APID"
HW="$(hash_of "$WEBD")"; HA="$(hash_of "$APID")"
run_runtime

WEB="$(store_last "/replicasets.apps/default/web-$HW")"
API="$(store_last "/replicasets.apps/default/api-$HA")"
has "$WEB" '"replicas":3' '"image":"nginx"' '"kind":"Deployment"' "\"name\":\"web-$HW\"" \
  "\"pod-template-hash\":\"$HW\",\"app\":\"web\"" '"deployment.kubernetes.io/revision":"1"' \
  "\"selector\":{\"matchLabels\":{\"pod-template-hash\":\"$HW\",\"app\":\"web\"}}" \
  || fail "phase A web replicaset wrong: got '$WEB'"
has "$API" '"replicas":1' '"image":"redis"' '"kind":"Deployment"' "\"name\":\"api-$HA\"" \
  || fail "phase A api replicaset wrong: got '$API'"
[ -z "$(store_last /replicasets.apps/default/web)" ] || fail "a ReplicaSet named as its Deployment was written"
echo "   web-$HW: $WEB"
echo "   api-$HA: $API"
for i in 0 1 2; do
  case "$(store_last "/pods/default/web-$HW-$i")" in *"\"pod-template-hash\":\"$HW\""*) ;;
    *) fail "pod web-$HW-$i not made from its ReplicaSet: '$(store_last "/pods/default/web-$HW-$i")'" ;; esac
done
echo "   pods web-$HW-0..2 carry the hash"

echo "== phase B: scale web to 5, re-boot, the same ReplicaSet follows =="
WEBD5="${WEBD/\"replicas\":3/\"replicas\":5}"
[ "$(hash_of "$WEBD5")" = "$HW" ] || fail "a replicas edit changed the template hash"
store_put "/deployments.apps/default/web" "$WEBD5"
run_runtime

WEB2="$(store_last "/replicasets.apps/default/web-$HW")"
has "$WEB2" '"replicas":5' '"image":"nginx"' '"deployment.kubernetes.io/revision":"1"' \
  || fail "phase B web replicaset wrong: got '$WEB2'"
echo "   web-$HW: $WEB2"

echo "== E2E green: JSON Deployment → its template's owned ReplicaSet over the fluxor-native store =="
