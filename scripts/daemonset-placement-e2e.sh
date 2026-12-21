#!/usr/bin/env bash
# Live E2E: where a DaemonSet places its Pods, driven with kubectl against
# the packaged control plane (daemonset.plan, sched.rs). A DaemonSet places
# a Pod on each Ready node that its template's nodeSelector and required
# node affinity select, whose NoSchedule and NoExecute taints it tolerates
# (with the default DaemonSet tolerations), and whose runtime it runs on: a
# node labelled kubernetes.io/os=fluxor runs only `runtimeClassName: fluxor`
# Pods.
#
#   1. a plain DaemonSet: a Pod on node-a, node-b and the cordoned node-d;
#      none on node-c (tainted NoSchedule) or metal-a (bare metal)
#   2. a nodeSelector: only role=edge; relabelled, node-b gains its Pod and
#      node-a loses it
#   3. required node affinity (In / NotIn) selects as the scheduler does
#   4. a toleration of node-c's taint places a Pod there too
#   5. runtimeClassName fluxor places a Pod on metal-a
#   6. taints added after placement: NoSchedule keeps the Pod, NoExecute
#      takes it away
#
# Nodes are registered as their leases would; nothing runs the Pods.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
. "$ROOT/scripts/fluxor-env.sh"
if [ -z "${FLUXOR_RUNTIME:-}" ]; then
  FLUXOR_RUNTIME="$(nc_fluxor_runtime "$ROOT")"
fi
command -v fluxor >/dev/null || { echo "FAIL: fluxor CLI not on PATH"; exit 1; }
command -v kubectl >/dev/null || { echo "FAIL: kubectl not found"; exit 1; }

D="$(mktemp -d /tmp/nc-dsplace-XXXXXX)"
fail() { echo "FAIL: $1"; tail -15 "$D/run.log" 2>/dev/null | grep -v "MON_\|kvw\]\|port 53" || true; exit 1; }
. "$ROOT/scripts/support/kplane.sh"
cleanup() { kplane_down; if [ -n "${KEEP:-}" ]; then echo "kept: $D"; else rm -rf "$D"; fi; }
trap cleanup EXIT

ds() { # ds <name> <extra template spec members, JSON, may be empty>
  local extra="${2:-}"
  [ -n "$extra" ] && extra="$extra,"
  printf '%s' "{\"apiVersion\":\"apps/v1\",\"kind\":\"DaemonSet\",\"metadata\":{\"name\":\"$1\",\"namespace\":\"default\"},\"spec\":{\"selector\":{\"matchLabels\":{\"ds\":\"$1\"}},\"template\":{\"metadata\":{\"labels\":{\"ds\":\"$1\"}},\"spec\":{$extra\"containers\":[{\"name\":\"c\",\"image\":\"busybox\"}]}}}}" \
    | k apply -f - >/dev/null || fail "apply DaemonSet $1"
}
# on <ds>: the nodes its Pods are on, sorted, space-separated
on() {
  k get pods -l "ds=$1" -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}' 2>/dev/null \
    | sort | tr '\n' ' ' | sed 's/ $//'
}
want() { # want <ds> <nodes…>
  local d="$1"; shift
  local w="$*" got=""
  for _ in $(seq 120); do
    got="$(on "$d")"
    [ "$got" = "$w" ] && return 0
    sleep 0.5
  done
  fail "DaemonSet $d on [$got], want [$w]"
}
# stays <ds> <nodes…>: still exactly there after 8 s
stays() {
  local d="$1"; shift
  sleep 8
  [ "$(on "$d")" = "$*" ] || fail "DaemonSet $d moved: on [$(on "$d")], want [$*]"
}

echo "== 0. the control plane, joined; five nodes =="
kplane_up
kplane_node node-a '{"nanocloud.io/volumes":"true","kubernetes.io/hostname":"node-a","role":"edge","zone":"z1"}'
kplane_node node-b '{"nanocloud.io/volumes":"true","kubernetes.io/hostname":"node-b","role":"core","zone":"z2"}'
kplane_node node-c '{"nanocloud.io/volumes":"true","kubernetes.io/hostname":"node-c","role":"core","zone":"z1"}'
kplane_node node-d '{"nanocloud.io/volumes":"true","kubernetes.io/hostname":"node-d","role":"core","zone":"z3"}'
kplane_node metal-a '{"kubernetes.io/hostname":"metal-a","kubernetes.io/os":"fluxor","role":"edge"}'
k taint node node-c dedicated=db:NoSchedule >/dev/null || fail "taint node-c"
k cordon node-d >/dev/null || fail "cordon node-d"
echo "   node-a (edge), node-b, node-c (tainted dedicated=db:NoSchedule), node-d (cordoned), metal-a (kubernetes.io/os=fluxor)"

echo "== 1. a plain DaemonSet =="
ds plain ""
want plain node-a node-b node-d
echo "   plain: node-a node-b node-d (not the tainted node, not bare metal; cordoning does not stop it)"

echo "== 2. a nodeSelector, and a node relabelled =="
ds edge '"nodeSelector":{"role":"edge"}'
want edge node-a
k label node node-b role=edge --overwrite >/dev/null || fail "relabel node-b"
want edge node-a node-b
k label node node-a role=core --overwrite >/dev/null || fail "relabel node-a"
want edge node-b
echo "   edge: node-a; node-b labelled edge gains its Pod; node-a relabelled core loses it"

echo "== 3. required node affinity =="
ds aff '"affinity":{"nodeAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"zone","operator":"In","values":["z1","z3"]},{"key":"role","operator":"NotIn","values":["edge"]}]}]}}}'
want aff node-a node-d
echo "   aff (zone In z1,z3; role NotIn edge): node-a node-d"

echo "== 4. a toleration of the tainted node =="
ds tol '"tolerations":[{"key":"dedicated","operator":"Equal","value":"db","effect":"NoSchedule"}]'
want tol node-a node-b node-c node-d
echo "   tol: node-a node-b node-c node-d"

echo "== 5. runtimeClassName fluxor on bare metal =="
ds metal '"runtimeClassName":"fluxor","nodeSelector":{"kubernetes.io/os":"fluxor"}'
want metal metal-a
echo "   metal: metal-a"

echo "== 6. taints added after placement =="
k taint node node-b maint=yes:NoSchedule >/dev/null || fail "taint node-b NoSchedule"
stays plain node-a node-b node-d
k taint node node-d evict=yes:NoExecute >/dev/null || fail "taint node-d NoExecute"
want plain node-a node-b
want tol node-a node-b node-c
echo "   node-b NoSchedule: plain keeps its Pod; node-d NoExecute: plain and tol lose theirs"

echo "E2E green: DaemonSet placement follows nodeSelector, affinity, taints and runtime"
