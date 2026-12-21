#!/usr/bin/env bash
# Deployment -> ReplicaSets as a Chronicle graph: the Deployment controller
# as params, on its own (no ReplicaSet controller, so no Pods). Three nodes:
#
#   store_scan    /deployments.apps/ with `rollout`: one record per
#                 ReplicaSet a Deployment owns, plus the one its template
#                 has yet to have, each carrying the set's sums
#   apply         per ReplicaSet: CREATE the template's (labelled and
#                 selected by its hash, owned, revision highest + 1), merge
#                 its replicas by the strategy, or DELETE one past
#                 revisionHistoryLimit
#   events        ScalingReplicaSet, from the write's own reply
#
# Proves: one ReplicaSet per template, named `<deployment>-<hash>`; a quiet
# pass writes nothing; a replicas edit scales the same ReplicaSet; Recreate
# scales the old one to zero before the new one up; revisionHistoryLimit
# deletes the oldest idle ReplicaSet; a template past a record is copied
# whole.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODULES_DIR="$ROOT/target/fluxor/aarch64/modules"
. "$ROOT/scripts/fluxor-env.sh"
if [ -z "${FLUXOR_RUNTIME:-}" ]; then
  FLUXOR_RUNTIME="$(nc_fluxor_runtime "$ROOT")"
fi
command -v fluxor >/dev/null || { echo "FAIL: fluxor CLI not on PATH"; exit 1; }
for m in store_scan store_effect store_big store_stamped decision; do
  [ -e "$MODULES_DIR/$m.fmod" ] || { echo "FAIL: missing $m.fmod"; exit 1; }
done

D="$(mktemp -d /tmp/nc-depchron-XXXXXX)"
RUNTIME_PID=""
cleanup() { [ -n "$RUNTIME_PID" ] && kill "$RUNTIME_PID" 2>/dev/null || true; rm -rf "$D"; }
trap cleanup EXIT
fail() { echo "FAIL: $1"; tail -20 "$D/run.log" 2>/dev/null || true; exit 1; }

store_put() {
  python3 - "$D/store.log" "$1" "$2" <<'PY'
import struct, sys, os
path, key, val = sys.argv[1], sys.argv[2].encode(), sys.argv[3].encode()
fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
with os.fdopen(fd, "r+b") as f:
    data = f.read(); p = last = 0
    while p + 15 <= len(data):
        rev, op, kl, vl = struct.unpack("<QBHI", data[p:p+15])
        if p + 15 + kl + vl > len(data): break
        last, p = rev, p + 15 + kl + vl
    f.truncate(p); f.seek(0, 2)
    f.write(struct.pack("<QBHI", last + 1, 1, len(key), len(val)) + key + val)
    f.flush(); os.fsync(f.fileno())
PY
}
store_last() {
  python3 - "$D/store.log" "$1" <<'PY'
import struct, sys
data = open(sys.argv[1], "rb").read(); want = sys.argv[2].encode()
p, out = 0, None
while p + 15 <= len(data):
    rev, op, kl, vl = struct.unpack("<QBHI", data[p:p+15])
    if p + 15 + kl + vl > len(data): break
    k = data[p+15:p+15+kl]; v = data[p+15+kl:p+15+kl+vl]
    if k == want: out = v if op == 1 else None
    p += 15 + kl + vl
print(out.decode() if out is not None else "")
PY
}
# how many records were written for <key> (PUT-if-changed must not spend revisions)
store_writes() {
  python3 - "$D/store.log" "$1" <<'PY'
import struct, sys
data = open(sys.argv[1], "rb").read(); want = sys.argv[2].encode(); p = n = 0
while p + 15 <= len(data):
    rev, op, kl, vl = struct.unpack("<QBHI", data[p:p+15])
    if p + 15 + kl + vl > len(data): break
    if data[p+15:p+15+kl] == want and op == 1: n += 1
    p += 15 + kl + vl
print(n)
PY
}

cat >"$D/graph.yaml" <<YAML
target: linux
tick_us: 1000
scheduler:
  accept_cycles: true
modules:
  - name: store_source
    type: store_scan
    prefix: "/deployments.apps/"
    paths: "metadata.uid"
    rollout: "/replicasets.apps/"
    watch: "/replicasets.apps/"
  - name: apply
    type: store_big
    stamp: 1
    schema: "create=metadata.uid:uuid,metadata.creationTimestamp:now;keep=metadata.uid,metadata.creationTimestamp"
    decision:
      build: "@plan_compiler"
      from: "$ROOT/modules/app/_chronicle/deployment.plan"
      params: { pipeline: st, stage: y }
    plan:
      build: "@plan_compiler"
      from: "$ROOT/modules/app/_chronicle/deployment.plan"
      params: { pipeline: st, param: plan }
    key_prefix: "/replicasets.apps/"
    tomb: "/~tomb"
  - name: events
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "$ROOT/modules/app/_chronicle/deployment.plan"
      params: { pipeline: rec, stage: y }
    plan:
      build: "@plan_compiler"
      from: "$ROOT/modules/app/_chronicle/deployment.plan"
      params: { pipeline: rec, param: plan }
    key_prefix: "/events/"
wiring:
  - from: store_source.record_out
    to: apply.request_in
  - from: apply.response_out
    to: events.request_in
YAML

run() { # run <seconds>
  nc_build_workload "$ROOT" "$D/graph.yaml" "$D/node.img" "$D" >/dev/null
  FLUXOR_LOG=warn "$FLUXOR_RUNTIME" \
    --image "$D/node.img" >>"$D/run.log" 2>&1 &
  RUNTIME_PID=$!
  sleep "$1"
  kill "$RUNTIME_PID" 2>/dev/null || true
  wait "$RUNTIME_PID" 2>/dev/null || true
  RUNTIME_PID=""
}
has() { local v="$1"; shift; for w in "$@"; do case "$v" in *"$w"*) ;; *) return 1;; esac; done; }

hash_of() { python3 -B "$ROOT/scripts/support/tplhash.py" "$1"; }
reps() { printf '%s' "$1" | python3 -c 'import json,sys; t=sys.stdin.read(); print(json.loads(t)["spec"]["replicas"] if t.strip() else "")'; }

echo "== 1. three Deployments, one without spec.replicas =="
WEB_D='{"metadata":{"name":"web","namespace":"default","uid":"web-uid"},"spec":{"replicas":3,"strategy":{"type":"Recreate"},"revisionHistoryLimit":1,"selector":{"matchLabels":{"app":"web"}},"template":{"metadata":{"labels":{"app":"web"}},"spec":{"containers":[{"name":"web","image":"nginx"}]}}}}'
API_D='{"metadata":{"name":"api","namespace":"default"},"spec":{"replicas":1,"template":{"spec":{"containers":[{"name":"api","image":"redis"}]}}}}'
BARE_D='{"metadata":{"name":"bare","namespace":"default"},"spec":{"template":{"spec":{}}}}'
store_put "/deployments.apps/default/web" "$WEB_D"
store_put "/deployments.apps/default/api" "$API_D"
store_put "/deployments.apps/default/bare" "$BARE_D"
H1="$(hash_of "$WEB_D")"
run 5
WEB="$(store_last "/replicasets.apps/default/web-$H1")"
has "$WEB" "\"name\":\"web-$H1\"" '"namespace":"default"' '"kind":"Deployment"' '"uid":"web-uid"' '"replicas":3' '"image":"nginx"' \
  "\"pod-template-hash\":\"$H1\",\"app\":\"web\"" '"deployment.kubernetes.io/revision":"1"' \
  || fail "web ReplicaSet wrong: '$WEB'"
API="$(store_last "/replicasets.apps/default/api-$(hash_of "$API_D")")"
has "$API" '"replicas":1' '"image":"redis"' || fail "api ReplicaSet wrong: '$API'"
BARE="$(store_last "/replicasets.apps/default/bare-$(hash_of "$BARE_D")")"
[ "$(reps "$BARE")" = 1 ] || fail "a Deployment without spec.replicas has one replica, as upstream defaults it: '$BARE'"
echo "   web-$H1, api and bare (1 replica, the default) created, owned, labelled and selected by their hash"
has "$(store_last /events/default/web.ScalingReplicaSet.0)" '"reason":"ScalingReplicaSet"' "Scaled up replica set web-$H1 to 3" \
  || fail "no ScalingReplicaSet event for web: '$(store_last /events/default/web.ScalingReplicaSet.0)'"
echo "   ScalingReplicaSet: Scaled up replica set web-$H1 to 3"

echo "== 2. a quiet pass writes nothing =="
W1="$(store_writes "/replicasets.apps/default/web-$H1")"
run 4
W2="$(store_writes "/replicasets.apps/default/web-$H1")"
[ "$W1" = "$W2" ] || fail "a quiet pass rewrote the ReplicaSet ($W1 -> $W2 writes)"
echo "   $W1 write(s) before, $W2 after"

echo "== 3. scale: replicas 3 -> 5 scales the same ReplicaSet =="
WEB5="${WEB_D/\"replicas\":3/\"replicas\":5}"
store_put "/deployments.apps/default/web" "$WEB5"
run 4
[ "$(reps "$(store_last "/replicasets.apps/default/web-$H1")")" = 5 ] || fail "scale wrong: '$(store_last "/replicasets.apps/default/web-$H1")'"
echo "   web-$H1 at 5"

echo "== 4. Recreate: a new template's ReplicaSet scales up once the old one is at zero =="
WEBV2="${WEB5/nginx/httpd}"
H2="$(hash_of "$WEBV2")"
store_put "/deployments.apps/default/web" "$WEBV2"
run 5
R1="$(store_last "/replicasets.apps/default/web-$H1")"; R2="$(store_last "/replicasets.apps/default/web-$H2")"
[ "$(reps "$R1")" = 0 ] || fail "the old ReplicaSet was not scaled to zero: '$R1'"
[ "$(reps "$R2")" = 5 ] || fail "the new ReplicaSet was not scaled up: '$R2'"
has "$R2" '"image":"httpd"' '"deployment.kubernetes.io/revision":"2"' || fail "web-$H2 wrong: '$R2'"
echo "   web-$H1 at 0 (kept), web-$H2 (revision 2, httpd) at 5"

echo "== 5. revisionHistoryLimit 1: a third template deletes the oldest idle ReplicaSet =="
WEBV3="${WEB5/nginx/caddy}"
H3="$(hash_of "$WEBV3")"
store_put "/deployments.apps/default/web" "$WEBV3"
run 6
[ "$(reps "$(store_last "/replicasets.apps/default/web-$H3")")" = 5 ] || fail "web-$H3 not at 5: '$(store_last "/replicasets.apps/default/web-$H3")'"
[ "$(reps "$(store_last "/replicasets.apps/default/web-$H2")")" = 0 ] || fail "web-$H2 not at 0"
[ -z "$(store_last "/replicasets.apps/default/web-$H1")" ] || fail "web-$H1, past revisionHistoryLimit 1, was kept: '$(store_last "/replicasets.apps/default/web-$H1")'"
echo "   web-$H3 at 5, web-$H2 kept at 0, web-$H1 deleted"

echo "== 6. a REAL template: past the decision scratch and past a record =="
# A Deployment as users write them — env, ports, resources, annotations — its
# pod template well over 4 KiB. The chain carries digests and counts; the
# writer splices the bytes from the stored Deployment.
big() { # big <image> -> the Deployment document
  python3 - "$1" <<'PY2'
import json, sys
img = sys.argv[1]
env = [{"name": "APP_SETTING_%02d" % i, "value": "value-%s-%02d-abcdefghijklmnopqrstuvwxyz" % (img, i)} for i in range(48)]
tmpl = {"metadata": {"labels": {"app": "big", "tier": "backend"},
                     "annotations": {"example.com/note-%d" % i: "annotation text number %d" % i for i in range(8)}},
        "spec": {"containers": [{"name": "big", "image": img, "env": env,
                                 "resources": {"requests": {"cpu": "100m", "memory": "64Mi"}}}]}}
assert len(json.dumps(tmpl, separators=(",", ":"))) >= 4096
print(json.dumps({"metadata": {"name": "big", "namespace": "default", "uid": "big-uid"},
                  "spec": {"replicas": 2, "strategy": {"type": "Recreate"}, "selector": {"matchLabels": {"app": "big"}}, "template": tmpl}},
                 separators=(",", ":")))
PY2
}
BIGD="$(big nginx)"
BH="$(hash_of "$BIGD")"
store_put "/deployments.apps/default/big" "$BIGD"
run 5
BIG="$(store_last "/replicasets.apps/default/big-$BH")"
printf '%s' "$BIG" | python3 -c '
import json, sys
rs = json.load(sys.stdin)
t = rs["spec"]["template"]
assert rs["kind"] == "ReplicaSet" and rs["spec"]["replicas"] == 2, rs.get("kind")
assert len(t["spec"]["containers"][0]["env"]) == 48 and t["spec"]["containers"][0]["image"] == "nginx"
l = rs["metadata"]["labels"]
assert l["app"] == "big" and l["tier"] == "backend" and l["pod-template-hash"] == sys.argv[1], l
assert rs["spec"]["selector"]["matchLabels"] == {"pod-template-hash": sys.argv[1], "app": "big"}, rs["spec"]["selector"]
assert rs["metadata"]["ownerReferences"][0]["uid"] == "big-uid", rs["metadata"]["ownerReferences"]
assert rs["metadata"].get("uid"), "not stamped"
' "$BH" || fail "the large Deployment made no (or a wrong) ReplicaSet: '${BIG:0:200}'"
echo "   ${#BIG}-byte ReplicaSet: template whole, labels + hash, selector, owned, stamped"
BW1="$(store_writes "/replicasets.apps/default/big-$BH")"
run 4
BW2="$(store_writes "/replicasets.apps/default/big-$BH")"
[ "$BW1" = "$BW2" ] || fail "a quiet pass rewrote the large ReplicaSet ($BW1 -> $BW2 writes)"
echo "   a quiet pass spends no revision ($BW1 write(s))"
BIGD2="$(big httpd)"
store_put "/deployments.apps/default/big" "$BIGD2"
run 6
BIG2="$(store_last "/replicasets.apps/default/big-$(hash_of "$BIGD2")")"
case "$BIG2" in *'"image":"httpd"'*'value-httpd-47'*) ;; *) fail "the large Deployment's new template has no ReplicaSet: '${BIG2:0:200}'" ;; esac
[ "$(reps "$(store_last "/replicasets.apps/default/big-$BH")")" = 0 ] || fail "the large old ReplicaSet was not scaled to zero"
echo "   rolled to httpd: a ${#BIG2}-byte ReplicaSet beside the old one at zero"

echo "== E2E green: Deployment -> ReplicaSets as params — one per template, a quiet pass writes nothing, scale, Recreate, revisionHistoryLimit, events, templates of any size =="
