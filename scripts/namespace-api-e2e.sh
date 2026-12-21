#!/usr/bin/env bash
# Live E2E: deleting a Namespace deletes every namespaced object in it, then
# the Namespace — driven through the API against the packaged control plane.
#
#   1. a namespace `doomed` holding one object of each namespaced kind the
#      API serves beyond Pods: core (ConfigMap, Secret, ServiceAccount,
#      PersistentVolumeClaim, Event, ResourceQuota, LimitRange, Service),
#      apps (Deployment and what it makes), batch (CronJob), autoscaling
#      (HorizontalPodAutoscaler), policy (PodDisruptionBudget), rbac (Role,
#      RoleBinding), networking (NetworkPolicy, Ingress), coordination
#      (Lease), nanocloud.io (Device), and a custom kind (a Widget, its CRD
#      Namespaced) — every one created through the API, each under the key
#      the API gives it
#   2. `kubectl delete namespace doomed`: every one of them goes, and the
#      Namespace after them (the finalizer counts the same collections, the
#      custom one included)
#   3. `default` keeps its ConfigMap and its Widget; a cluster-scoped custom
#      object named `doomed` is not in the namespace and stays
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
. "$ROOT/scripts/fluxor-env.sh"
if [ -z "${FLUXOR_RUNTIME:-}" ]; then
  FLUXOR_RUNTIME="$(nc_fluxor_runtime "$ROOT")"
fi
command -v fluxor >/dev/null || { echo "FAIL: fluxor CLI not on PATH"; exit 1; }
command -v kubectl >/dev/null || { echo "FAIL: kubectl not found"; exit 1; }

D="$(mktemp -d /tmp/nc-nsapi-XXXXXX)"
fail() { echo "FAIL: $1"; tail -15 "$D/run.log" 2>/dev/null | grep -v "MON_\|kvw\]\|port 53" || true; exit 1; }
. "$ROOT/scripts/support/kplane.sh"
cleanup() { kplane_down; if [ -n "${KEEP:-}" ]; then echo "kept: $D"; else rm -rf "$D"; fi; }
trap cleanup EXIT

# post <api path> <json>: create through the API (no discovery needed).
post() { printf '%s' "$2" >"$D/post.json"; k create --raw "$1" -f "$D/post.json" >"$D/post.out" 2>&1 || fail "POST $1: $(cat "$D/post.out")"; }
got() { k get --raw "$1" >/dev/null 2>&1; }
crd() { # crd <plural> <Kind> <scope>
  post /apis/apiextensions.k8s.io/v1/customresourcedefinitions \
    "{\"apiVersion\":\"apiextensions.k8s.io/v1\",\"kind\":\"CustomResourceDefinition\",\"metadata\":{\"name\":\"$1.example.com\"},\"spec\":{\"group\":\"example.com\",\"scope\":\"$3\",\"names\":{\"plural\":\"$1\",\"singular\":\"${2,,}\",\"kind\":\"$2\"},\"versions\":[{\"name\":\"v1\",\"served\":true,\"storage\":true,\"schema\":{\"openAPIV3Schema\":{\"type\":\"object\",\"x-kubernetes-preserve-unknown-fields\":true}}}]}}"
}

echo "== 0. the control plane, joined; one node; two custom kinds =="
kplane_up
nc_store_ready "$STORE" || fail "the store's reader never answered"
kplane_node node-a '{"nanocloud.io/volumes":"true","kubernetes.io/hostname":"node-a"}'
crd widgets Widget Namespaced
crd globals Global Cluster
kplane_until 30 "widgets served" got /apis/example.com/v1/widgets
kplane_until 30 "globals served" got /apis/example.com/v1/globals

echo "== 1. a namespace with an object of every kind, through the API =="
k create namespace doomed >/dev/null || fail "create namespace doomed"
N=/api/v1/namespaces/doomed
post "$N/configmaps" '{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"cm"},"data":{"a":"b"}}'
post "$N/secrets" '{"apiVersion":"v1","kind":"Secret","metadata":{"name":"sec"},"stringData":{"a":"b"}}'
post "$N/serviceaccounts" '{"apiVersion":"v1","kind":"ServiceAccount","metadata":{"name":"sa"}}'
post "$N/persistentvolumeclaims" '{"apiVersion":"v1","kind":"PersistentVolumeClaim","metadata":{"name":"pvc"},"spec":{"accessModes":["ReadWriteOnce"],"resources":{"requests":{"storage":"1Mi"}}}}'
post "$N/events" '{"apiVersion":"v1","kind":"Event","metadata":{"name":"ev"},"involvedObject":{"kind":"ConfigMap","name":"cm","namespace":"doomed"},"reason":"Test","message":"m","type":"Normal"}'
post "$N/resourcequotas" '{"apiVersion":"v1","kind":"ResourceQuota","metadata":{"name":"rq"},"spec":{"hard":{"pods":"50"}}}'
post "$N/limitranges" '{"apiVersion":"v1","kind":"LimitRange","metadata":{"name":"lr"},"spec":{"limits":[{"type":"Container","default":{"cpu":"100m"}}]}}'
post "$N/services" '{"apiVersion":"v1","kind":"Service","metadata":{"name":"svc"},"spec":{"selector":{"app":"web"},"ports":[{"port":80}]}}'
post /apis/apps/v1/namespaces/doomed/deployments '{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"web"},"spec":{"replicas":1,"selector":{"matchLabels":{"app":"web"}},"template":{"metadata":{"labels":{"app":"web"}},"spec":{"containers":[{"name":"c","image":"busybox","command":["sleep","1000"]}]}}}}'
post /apis/batch/v1/namespaces/doomed/cronjobs '{"apiVersion":"batch/v1","kind":"CronJob","metadata":{"name":"cj"},"spec":{"schedule":"0 0 1 1 *","suspend":true,"jobTemplate":{"spec":{"template":{"spec":{"restartPolicy":"Never","containers":[{"name":"c","image":"busybox"}]}}}}}}'
post /apis/autoscaling/v1/namespaces/doomed/horizontalpodautoscalers '{"apiVersion":"autoscaling/v1","kind":"HorizontalPodAutoscaler","metadata":{"name":"hpa"},"spec":{"scaleTargetRef":{"apiVersion":"apps/v1","kind":"Deployment","name":"web"},"maxReplicas":3}}'
post /apis/policy/v1/namespaces/doomed/poddisruptionbudgets '{"apiVersion":"policy/v1","kind":"PodDisruptionBudget","metadata":{"name":"pdb"},"spec":{"minAvailable":1,"selector":{"matchLabels":{"app":"web"}}}}'
post /apis/rbac.authorization.k8s.io/v1/namespaces/doomed/roles '{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"Role","metadata":{"name":"role"},"rules":[{"apiGroups":[""],"resources":["configmaps"],"verbs":["get"]}]}'
post /apis/rbac.authorization.k8s.io/v1/namespaces/doomed/rolebindings '{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"RoleBinding","metadata":{"name":"rb"},"roleRef":{"apiGroup":"rbac.authorization.k8s.io","kind":"Role","name":"role"},"subjects":[{"kind":"ServiceAccount","name":"sa","namespace":"doomed"}]}'
post /apis/networking.k8s.io/v1/namespaces/doomed/networkpolicies '{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"np"},"spec":{"podSelector":{}}}'
post /apis/networking.k8s.io/v1/namespaces/doomed/ingresses '{"apiVersion":"networking.k8s.io/v1","kind":"Ingress","metadata":{"name":"ing"},"spec":{"defaultBackend":{"service":{"name":"svc","port":{"number":80}}}}}'
post /apis/coordination.k8s.io/v1/namespaces/doomed/leases '{"apiVersion":"coordination.k8s.io/v1","kind":"Lease","metadata":{"name":"lease"},"spec":{"holderIdentity":"x"}}'
post /apis/nanocloud.io/v1/namespaces/doomed/devices '{"apiVersion":"nanocloud.io/v1","kind":"Device","metadata":{"name":"dev"},"spec":{}}'
post /apis/example.com/v1/namespaces/doomed/widgets '{"apiVersion":"example.com/v1","kind":"Widget","metadata":{"name":"w1"},"size":1}'
# Outside it: default's objects, and a cluster-scoped object named doomed.
post /api/v1/namespaces/default/configmaps '{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"keep"}}'
post /apis/example.com/v1/namespaces/default/widgets '{"apiVersion":"example.com/v1","kind":"Widget","metadata":{"name":"keep"}}'
post /apis/example.com/v1/globals '{"apiVersion":"example.com/v1","kind":"Global","metadata":{"name":"doomed"}}'

# Each object's API path, and the collection the API keys it under.
OBJS="$N/configmaps/cm|/configmaps/
$N/secrets/sec|/secrets/
$N/serviceaccounts/sa|/serviceaccounts/
$N/persistentvolumeclaims/pvc|/persistentvolumeclaims/
$N/events/ev|/events/
$N/resourcequotas/rq|/resourcequotas/
$N/limitranges/lr|/limitranges/
$N/services/svc|/services/
/apis/apps/v1/namespaces/doomed/deployments/web|/deployments.apps/
/apis/batch/v1/namespaces/doomed/cronjobs/cj|/cronjobs.batch/
/apis/autoscaling/v1/namespaces/doomed/horizontalpodautoscalers/hpa|/horizontalpodautoscalers/
/apis/policy/v1/namespaces/doomed/poddisruptionbudgets/pdb|/poddisruptionbudgets/
/apis/rbac.authorization.k8s.io/v1/namespaces/doomed/roles/role|/roles/
/apis/rbac.authorization.k8s.io/v1/namespaces/doomed/rolebindings/rb|/rolebindings/
/apis/networking.k8s.io/v1/namespaces/doomed/networkpolicies/np|/networkpolicies/
/apis/networking.k8s.io/v1/namespaces/doomed/ingresses/ing|/ingresses/
/apis/coordination.k8s.io/v1/namespaces/doomed/leases/lease|/leases/
/apis/nanocloud.io/v1/namespaces/doomed/devices/dev|/devices.nanocloud.io/
/apis/example.com/v1/namespaces/doomed/widgets/w1|/widgets.example.com/"
while IFS='|' read -r path coll; do
  got "$path" || fail "$path does not read back"
  nc_store_keys "$STORE" "${coll}doomed/" 2>/dev/null | grep -q . || fail "nothing stored under ${coll}doomed/ for $path"
done <<<"$OBJS"
kplane_until 30 "the Deployment's ReplicaSet and Pod" sh -c "kubectl --kubeconfig $KC -n doomed get pods -l app=web -o name | grep -q ."
echo "   $(wc -l <<<"$OBJS") objects in doomed across $(wc -l <<<"$OBJS") collections, and the Deployment's ReplicaSet and Pod"

echo "== 2. delete the namespace: everything in it goes, then the namespace =="
k delete namespace doomed --wait=false >/dev/null || fail "delete namespace doomed"
left() { # every object key still in doomed, whatever its collection
  nc_store_keys "$STORE" 2>/dev/null | grep -a '^/[^~][^/]*/doomed/' | tr '\n' ' '
}
for _ in $(seq 240); do
  k get namespace doomed >/dev/null 2>&1 || break
  sleep 0.5
done
k get namespace doomed >/dev/null 2>&1 \
  && fail "namespace doomed not finalized in 120 s (phase $(k get namespace doomed -o jsonpath='{.status.phase}')); it still holds: $(left)"
while IFS='|' read -r path coll; do
  got "$path" && fail "$path outlived its namespace"
  [ -z "$(nc_store_keys "$STORE" "${coll}doomed/" 2>/dev/null)" ] || fail "${coll}doomed/ still holds: $(nc_store_keys "$STORE" "${coll}doomed/" 2>/dev/null)"
done <<<"$OBJS"
for coll in /pods/ /replicasets.apps/; do
  [ -z "$(nc_store_keys "$STORE" "${coll}doomed/" 2>/dev/null)" ] || fail "${coll}doomed/ still holds: $(nc_store_keys "$STORE" "${coll}doomed/" 2>/dev/null)"
done
echo "   every object gone, the custom one included; the namespace finalized"

echo "== 3. outside the namespace, nothing was touched =="
got /api/v1/namespaces/default/configmaps/keep || fail "default's ConfigMap went"
got /apis/example.com/v1/namespaces/default/widgets/keep || fail "default's Widget went"
got /apis/example.com/v1/globals/doomed || fail "the cluster-scoped Global named doomed went"
echo "   default's ConfigMap and Widget kept; the cluster-scoped Global 'doomed' kept"

echo "== E2E green: a deleted Namespace takes every namespaced collection with it, custom kinds included =="
