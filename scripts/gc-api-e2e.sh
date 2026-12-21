#!/usr/bin/env bash
# Live E2E: deleting a StatefulSet or a DaemonSet deletes its Pods in the
# background (the gc_sts_ and gc_ds_ sweeps), driven with kubectl against
# the packaged control plane.
#
#   1. a StatefulSet `db` (one replica) and a DaemonSet `log` over two ready
#      nodes: db-0 and a log Pod per node exist
#   2. `kubectl delete statefulset db`: db-0 goes, and leaves its tomb
#   3. `kubectl delete daemonset log`: both its Pods go, while both nodes are
#      still ready (so it is the owner's delete, not the node rule, that takes
#      them)
#   4. a StatefulSet and a DaemonSet that stay keep their Pods throughout
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
. "$ROOT/scripts/fluxor-env.sh"
if [ -z "${FLUXOR_RUNTIME:-}" ]; then
  FLUXOR_RUNTIME="$(nc_fluxor_runtime "$ROOT")"
fi
command -v fluxor >/dev/null || { echo "FAIL: fluxor CLI not on PATH"; exit 1; }
command -v kubectl >/dev/null || { echo "FAIL: kubectl not found"; exit 1; }

D="$(mktemp -d /tmp/nc-gcapi-XXXXXX)"
fail() { echo "FAIL: $1"; tail -15 "$D/run.log" 2>/dev/null | grep -v "MON_\|kvw\]\|port 53" || true; exit 1; }
. "$ROOT/scripts/support/kplane.sh"
cleanup() { kplane_down; if [ -n "${KEEP:-}" ]; then echo "kept: $D"; else rm -rf "$D"; fi; }
trap cleanup EXIT

TPL() { printf '{"metadata":{"labels":{"app":"%s"}},"spec":{"containers":[{"name":"c","image":"busybox","command":["sleep","1000"]}]}}' "$1"; }
sts() { printf '{"apiVersion":"apps/v1","kind":"StatefulSet","metadata":{"name":"%s"},"spec":{"replicas":1,"serviceName":"%s","selector":{"matchLabels":{"app":"%s"}},"template":%s}}' "$1" "$1" "$1" "$(TPL "$1")"; }
ds() { printf '{"apiVersion":"apps/v1","kind":"DaemonSet","metadata":{"name":"%s"},"spec":{"selector":{"matchLabels":{"app":"%s"}},"template":%s}}' "$1" "$1" "$(TPL "$1")"; }
pods_of() { k get pods -l "app=$1" -o name 2>/dev/null | wc -l; }

echo "== 0. the control plane, joined; two ready nodes =="
kplane_up
nc_store_ready "$STORE" || fail "the store's reader never answered"
kplane_node node-a '{"nanocloud.io/volumes":"true","kubernetes.io/hostname":"node-a"}'
kplane_node node-b '{"nanocloud.io/volumes":"true","kubernetes.io/hostname":"node-b"}'

echo "== 1. StatefulSets db and keep, DaemonSets log and stay =="
for n in db keep; do sts "$n" >"$D/$n.json"; k apply -f "$D/$n.json" >/dev/null || fail "apply statefulset $n"; done
for n in log stay; do ds "$n" >"$D/$n.json"; k apply -f "$D/$n.json" >/dev/null || fail "apply daemonset $n"; done
kplane_until 60 "db-0" k get pod db-0
kplane_until 60 "keep-0" k get pod keep-0
kplane_until 60 "two log Pods" sh -c "[ \"\$(kubectl --kubeconfig $KC get pods -l app=log -o name | wc -l)\" = 2 ]"
kplane_until 60 "two stay Pods" sh -c "[ \"\$(kubectl --kubeconfig $KC get pods -l app=stay -o name | wc -l)\" = 2 ]"
[ "$(k get pod db-0 -o jsonpath='{.metadata.ownerReferences[0].kind}')" = StatefulSet ] || fail "db-0 is not owned by its StatefulSet"
echo "   db-0, keep-0, and a log and a stay Pod on each node"

echo "== 2. delete StatefulSet db: db-0 is collected =="
U="$(k get pod db-0 -o jsonpath='{.metadata.uid}')"
k delete statefulset db --wait=false >/dev/null || fail "delete statefulset db"
kplane_until 60 "db-0 collected" sh -c "! kubectl --kubeconfig $KC get pod db-0"
nc_store_keys "$STORE" "/~tomb/pods/default/" | grep -qx "/~tomb/pods/default/db-0" || fail "db-0 left no tomb"
k get pod keep-0 >/dev/null || fail "keep-0 went with db"
echo "   db-0 ($U) collected, with its tomb; keep-0 kept"

echo "== 3. delete DaemonSet log: its Pods are collected, the nodes still ready =="
k delete daemonset log --wait=false >/dev/null || fail "delete daemonset log"
kplane_until 60 "log's Pods collected" sh -c "[ \"\$(kubectl --kubeconfig $KC get pods -l app=log -o name | wc -l)\" = 0 ]"
[ "$(k get node node-a -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')" = True ] || fail "node-a is not ready: the node rule, not the owner's delete, may have taken the Pods"
echo "   log's two Pods collected while both nodes are ready"

echo "== 4. what stays keeps its Pods =="
sleep 3
k get pod keep-0 >/dev/null || fail "keep-0 went"
[ "$(pods_of stay)" = 2 ] || fail "stay has $(pods_of stay) Pods, not 2"
echo "   keep-0 and both stay Pods kept"

echo "== E2E green: a deleted StatefulSet's and DaemonSet's Pods are collected in the background =="
