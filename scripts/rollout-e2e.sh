#!/usr/bin/env bash
# Live E2E for a Deployment rollout over the fluxor-native store, and the
# `nanocloud` applet's `rollout status` and `rollout undo`.
#
# A Deployment has one ReplicaSet per pod template, `<deployment>-<hash>`
# (the hash a digest of spec.template), whose Pods are `<rs>-<i>`. When the
# template changes (image nginx -> httpd) a second ReplicaSet is created
# for it and scaled up as the first is scaled down, by RollingUpdate's
# bounds. No node runs these Pods, so none becomes available: the
# Deployment allows maxUnavailable 100%, and the rollout completes on
# replicas alone. `rollout undo` writes the previous ReplicaSet's template
# back into the Deployment, and the controller scales THAT ReplicaSet back
# up (renumbered the newest revision) rather than making another.
# Proven on real binaries in ONE process.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
. "$ROOT/scripts/fluxor-env.sh"
MODULES_DIR="$ROOT/target/fluxor/aarch64/modules"
GRAPH="$NC_GRAPHS/debian/fluxor-workload.yaml"

if [ -z "${FLUXOR_RUNTIME:-}" ]; then
  FLUXOR_RUNTIME="$(nc_fluxor_runtime "$ROOT")"
fi

command -v fluxor >/dev/null || { echo "FAIL: fluxor CLI not on PATH"; exit 1; }
for f in "$FLUXOR_RUNTIME" "$GRAPH"; do
  [ -e "$f" ] || { echo "FAIL: missing $f (fluxor modules build --target bcm2712)"; exit 1; }
done

D="$(mktemp -d /tmp/nc-rollout-e2e-XXXXXX)"
trap 'rm -rf "$D"' EXIT
fail() { echo "FAIL: $1"; tail -20 "$D/run.log" 2>/dev/null || true; exit 1; }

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

# The store is this node's replica: read between runs, as that replica.
store_last() { nc_replica_get "$D" "$1"; }

run() { env -C "$D" FLUXOR_LOG=warn timeout 5 "$FLUXOR_RUNTIME" \
  --image "$D/node.img" >"$D/run.log" 2>&1 || true; }

echo "== 1. build config + module table =="
# The reconcilers run as this node's replica of the store (the packaged
# fragment spliced into the workload graph), and so does the CLI: one
# store, held by one process at a time. Seeds are appended to the host log,
# which each start imports through the replica's log.
python3 - "$GRAPH" "$D/workload-template.yaml" <<'PY'
import sys
g = open(sys.argv[1]).read()
assert "\nmodules:\n" in g and "\nwiring:\n" in g
if "\nplatform:\n" not in g:
    g = g.replace("\nmodules:\n", "\nplatform:\n  net: {}\n\nmodules:\n", 1)
g = g.replace("\nmodules:\n", "\nmodules:\n__REPLICA_MODULES__\n", 1)
g = g.replace("\nwiring:\n", "\nwiring:\n__REPLICA_WIRING__\n", 1)
open(sys.argv[2], "w").write(g)
PY
nc_node_pki "$D" || fail "no node PKI"
mkdir -p "$D/lattice"
nc_render_graph "$D" "$D/workload-template.yaml" "$D/workload.yaml" || fail "the workload graph did not render"
# The node's vault, as the packaged node graphs compose it: the replica's
# peer TLS keeps its identity key there.
nc_vault_graph "$D/workload.yaml" "$D" "$D/workload.yaml" || fail "the workload graph's vault did not compose"
nc_build_workload "$ROOT" "$D/workload.yaml" "$D/node.img"

hash_of() { python3 -B "$ROOT/scripts/support/tplhash.py" "$1"; }
field() { python3 -c 'import json,sys
d=json.loads(sys.argv[1] or "{}")
for k in sys.argv[2].split("."):
    d=d.get(k, {}) if isinstance(d, dict) else {}
print(d if d != {} else "")' "$1" "$2"; }
V1='{"metadata":{"name":"web"},"spec":{"replicas":2,"strategy":{"rollingUpdate":{"maxUnavailable":"100%"}},"selector":{"matchLabels":{"app":"web"}},"template":{"metadata":{"labels":{"app":"web"}},"spec":{"containers":[{"name":"web","image":"nginx"}]}}}}'
V2="${V1/nginx/httpd}"
H1="$(hash_of "$V1")"; H2="$(hash_of "$V2")"
[ "$H1" != "$H2" ] || fail "the two templates hash alike"

echo "== 2. rollout v1: Deployment web (replicas=2, image=nginx) -> web-$H1 =="
store_put "/deployments.apps/default/web" "$V1"
run
RS1="$(store_last "/replicasets.apps/default/web-$H1")"
[ "$(field "$RS1" spec.replicas)" = 2 ] || fail "web-$H1 not at 2 replicas: '$RS1'"
case "$RS1" in *'"deployment.kubernetes.io/revision":"1"'*) ;; *) fail "web-$H1 is not revision 1: '$RS1'" ;; esac
for i in 0 1; do
  v="$(store_last "/pods/default/web-$H1-$i")"
  case "$v" in *nginx*"$H1"*|*"$H1"*nginx*) : ;; *) fail "v1 pod web-$H1-$i not nginx+hash: got '$v'";; esac
done
echo "   web-$H1 at revision 1; pods web-$H1-0,1: image=nginx"

echo "== 3. rollout v2: change the image (nginx -> httpd) -> web-$H2 scaled up, web-$H1 down =="
store_put "/deployments.apps/default/web" "$V2"
run
RS1="$(store_last "/replicasets.apps/default/web-$H1")"
RS2="$(store_last "/replicasets.apps/default/web-$H2")"
[ "$(field "$RS2" spec.replicas)" = 2 ] || fail "web-$H2 not scaled to 2: '$RS2'"
[ "$(field "$RS1" spec.replicas)" = 0 ] || fail "web-$H1 not scaled to 0: '$RS1'"
case "$RS2" in *'"deployment.kubernetes.io/revision":"2"'*) ;; *) fail "web-$H2 is not revision 2: '$RS2'" ;; esac
case "$RS2" in *'"image":"httpd"'*) ;; *) fail "web-$H2 does not hold the new template: '$RS2'" ;; esac
for i in 0 1; do
  v="$(store_last "/pods/default/web-$H2-$i")"
  case "$v" in *httpd*) : ;; *) fail "v2 pod web-$H2-$i not httpd: got '$v'";; esac
  [ -z "$(store_last "/pods/default/web-$H1-$i")" ] || fail "old pod web-$H1-$i is still there"
done
EV="$(store_last /events/default/web.ScalingReplicaSet.0)"
case "$EV" in *'Scaled '*' replica set web-'*) echo "   event: $(field "$EV" message)" ;; *) fail "no ScalingReplicaSet event: '$EV'" ;; esac
echo "   web-$H2 (revision 2, httpd) at 2; web-$H1 kept at 0 for undo"

# The CLI verbs run under the cli graph.
nc_cli_graph "$D" "$D/cli.yaml" || fail "the CLI did not render"
nc_build_workload "$ROOT" "$D/cli.yaml" "$D/cli-node.img"
cli() { local v="$1"; shift; env -C "$D" "$FLUXOR_RUNTIME" --image "$D/cli-node.img" -- "$v" --offline "$@" </dev/null 2>/dev/null; }

echo "== 4. nanocloud rollout status default/web =="
ST="$(cli rollout status default/web)"
[ "$ST" = "deployment web: 2/2 pods at revision $H2
status: complete" ] || fail "rollout status wrong: '$ST'"
printf '%s\n' "$ST" | sed 's/^/   /'

echo "== 5. nanocloud rollout undo default/web -> the nginx template, written back =="
cli rollout undo default/web | sed 's/^/   /'
DEP="$(store_last /deployments.apps/default/web)"
[ "$(hash_of "$DEP")" = "$H1" ] || fail "undo did not restore web-$H1's template: '$DEP'"
ST="$(cli rollout status default/web)"
case "$ST" in *"0/2 pods at revision $H1"*"status: progressing") printf '%s\n' "$ST" | sed 's/^/   /' ;; *) fail "rollout status after undo: '$ST'" ;; esac

echo "== 6. re-run: web-$H1 is scaled back up as the newest revision, no third ReplicaSet =="
run
RS1="$(store_last "/replicasets.apps/default/web-$H1")"
RS2="$(store_last "/replicasets.apps/default/web-$H2")"
[ "$(field "$RS1" spec.replicas)" = 2 ] || fail "web-$H1 not scaled back up: '$RS1'"
[ "$(field "$RS2" spec.replicas)" = 0 ] || fail "web-$H2 not scaled down: '$RS2'"
case "$RS1" in *'"deployment.kubernetes.io/revision":"3"'*) ;; *) fail "web-$H1 was not renumbered revision 3: '$RS1'" ;; esac
for i in 0 1; do
  v="$(store_last "/pods/default/web-$H1-$i")"
  case "$v" in *nginx*) : ;; *) fail "post-undo pod web-$H1-$i not nginx: got '$v'";; esac
done
ST="$(cli rollout status default/web)"
[ "$ST" = "deployment web: 2/2 pods at revision $H1
status: complete" ] || fail "rollout status after the undo's rollout: '$ST'"
echo "   web-$H1 revision 3 at 2 (nginx), web-$H2 at 0"

echo "== 7. undo again: back to revision 2 (httpd) =="
cli rollout undo default/web | sed 's/^/   /'
[ "$(hash_of "$(store_last /deployments.apps/default/web)")" = "$H2" ] || fail "the second undo did not restore web-$H2's template"

echo "== 8. a Deployment with one template has nothing to undo =="
store_put "/deployments.apps/default/one" "${V1/\"name\":\"web\"/\"name\":\"one\"}"
run
OUT="$(cli rollout undo default/one || true)"
[ "$OUT" = "error: no previous revision to roll back to" ] || fail "undo of a one-template Deployment: '$OUT'"
echo "   $OUT"

echo "== E2E green: one ReplicaSet per template, RollingUpdate, rollout status + undo (by revision) =="
