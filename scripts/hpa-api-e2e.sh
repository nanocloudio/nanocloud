#!/usr/bin/env bash
# Live E2E: a HorizontalPodAutoscaler created through the API scales its
# Deployment, on the packaged control plane.
#
#   1. a Deployment (4 replicas) and an autoscaling/v1 HPA naming it, with no
#      targetCPUUtilizationPercentage, both created through the API; the HPA
#      is stored where the API keeps it, /horizontalpodautoscalers/<ns>/<name>,
#      which is where the autoscaler chain (hp_source) reads it
#   2. a CPU sample of 160% arrives: the Deployment is scaled up at once to
#      ceil(4 x 160 / 80) = 8 — upstream's default target of 80%; a target of
#      50 would ask 13 (10, the ceiling), and an unset target that held would
#      leave 4
#
# Nanocloud ships no metrics pipeline: the sample is written by a relay
# spliced into this graph (scripts/support/hpa_relay.plan), from a ConfigMap
# the test creates through the API, as whatever measures the Pods would
# write it.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
. "$ROOT/scripts/fluxor-env.sh"
if [ -z "${FLUXOR_RUNTIME:-}" ]; then
  FLUXOR_RUNTIME="$(nc_fluxor_runtime "$ROOT")"
fi
command -v fluxor >/dev/null || { echo "FAIL: fluxor CLI not on PATH"; exit 1; }
command -v kubectl >/dev/null || { echo "FAIL: kubectl not found"; exit 1; }
command -v redis-cli >/dev/null || { echo "FAIL: redis-cli not found"; exit 1; }

D="$(mktemp -d /tmp/nc-hpaapi-XXXXXX)"
fail() { echo "FAIL: $1"; tail -15 "$D/run.log" 2>/dev/null | grep -v "MON_\|kvw\]\|port 53" || true; exit 1; }
. "$ROOT/scripts/support/kplane.sh"
cleanup() { kplane_down; if [ -n "${KEEP:-}" ]; then echo "kept: $D"; else rm -rf "$D"; fi; }
trap cleanup EXIT
rget() { timeout 10 redis-cli -p "$(cat "$STORE/read.port")" --raw GET "$1" 2>/dev/null || true; }

# The relay: ConfigMaps naming a target become its /hpa-metrics/ sample.
cat >"$D/relay.sh" <<SH
#!/usr/bin/env bash
python3 -B - "\$1" <<'PY'
import sys
p = sys.argv[1]
g = open(p).read()
nodes = '''  - name: hpa_relay_src
    type: store_source
    prefix: "/configmaps/"
    paths: "data.target,data.cpu"
  - name: hpa_relay_put
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "$ROOT/scripts/support/hpa_relay.plan"
      params: { pipeline: rl, stage: y }
    plan:
      build: "@plan_compiler"
      from: "$ROOT/scripts/support/hpa_relay.plan"
      params: { pipeline: rl, param: plan }
    key_prefix: "/hpa-metrics/"
'''
wires = '''  - from: hpa_relay_src.record_out
    to: hpa_relay_put.request_in
'''
head, tail = g.split("\nwiring:\n", 1)
open(p, "w").write(head.rstrip("\n") + "\n" + nodes + "\nwiring:\n" + wires + tail)
PY
SH
chmod +x "$D/relay.sh"
export KPLANE_EDIT="$D/relay.sh"

echo "== 0. the control plane, joined, with a metric relay =="
kplane_up
nc_store_ready "$STORE" || fail "the store's reader never answered"
grep -q "name: hp_source" "$D/graph.yaml" || fail "the control plane carries no autoscaler"
grep -A3 "name: hp_source" "$D/graph.yaml" | grep -q 'prefix: "/horizontalpodautoscalers/"' \
  || fail "hp_source does not read /horizontalpodautoscalers/: $(grep -A3 'name: hp_source' "$D/graph.yaml")"

echo "== 1. a Deployment and an HPA with no target utilisation, through the API =="
printf '%s' '{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"web"},"spec":{"replicas":4,"selector":{"matchLabels":{"app":"web"}},"template":{"metadata":{"labels":{"app":"web"}},"spec":{"containers":[{"name":"c","image":"busybox","command":["sleep","1000"]}]}}}}' >"$D/dep.json"
k apply -f "$D/dep.json" >/dev/null || fail "apply deployment web"
printf '%s' '{"apiVersion":"autoscaling/v1","kind":"HorizontalPodAutoscaler","metadata":{"name":"web","namespace":"default"},"spec":{"scaleTargetRef":{"apiVersion":"apps/v1","kind":"Deployment","name":"web"},"minReplicas":2,"maxReplicas":10}}' >"$D/hpa.json"
k create --raw /apis/autoscaling/v1/namespaces/default/horizontalpodautoscalers -f "$D/hpa.json" >"$D/hpa.out" \
  || fail "create the HPA through the API: $(cat "$D/hpa.out")"
k get --raw /apis/autoscaling/v1/namespaces/default/horizontalpodautoscalers/web >"$D/hpa.get" \
  || fail "the HPA does not read back through the API"
grep -q '"scaleTargetRef"' "$D/hpa.get" || fail "the HPA read back without its spec: $(cat "$D/hpa.get")"
kplane_until 20 "the HPA stored at /horizontalpodautoscalers/default/web" \
  sh -c "timeout 10 redis-cli -p $(cat "$STORE/read.port") --raw GET /horizontalpodautoscalers/default/web | grep -q scaleTargetRef"
echo "   HPA web created (autoscaling/v1), stored at /horizontalpodautoscalers/default/web"
sleep 3
[ "$(k get deploy web -o jsonpath='{.spec.replicas}')" = 4 ] || fail "web was scaled before any sample"
echo "   no sample yet: web holds at 4"

echo "== 2. a 160% sample: scaled at once to ceil(4 x 160 / 80) = 8 =="
k create configmap load-web --from-literal=target=web --from-literal=cpu=160 >/dev/null || fail "create configmap load-web"
kplane_until 20 "the sample at /hpa-metrics/default/web" sh -c "timeout 10 redis-cli -p $(cat "$STORE/read.port") --raw GET /hpa-metrics/default/web | grep -q cpu=160"
kplane_until 30 "web scaled to 8" sh -c "[ \"\$(kubectl --kubeconfig $KC get deploy web -o jsonpath='{.spec.replicas}')\" = 8 ]"
sleep 2
R="$(k get deploy web -o jsonpath='{.spec.replicas}')"
[ "$R" = 8 ] || fail "web moved on to $R (the default target is 80%: 8)"
echo "   web scaled 4 -> 8: the unset target read as upstream's 80%"

echo "== E2E green: an HPA created through the API is read where the API keeps it and scales its Deployment =="
