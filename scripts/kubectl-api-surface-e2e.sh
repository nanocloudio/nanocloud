#!/usr/bin/env bash
# Live E2E: the API surface api.md, resources.md and compatibility.md state,
# driven by a real kubectl (and, where kubectl hides it, raw HTTPS) against
# the SHIPPED API plane graph (fluxor-apiplane.yaml), with a node keeping its
# own lease beside it (fluxor-worker.yaml `nl_self`/`nl_renew`).
#
#   - discovery: `/apis` lists autoscaling and apiextensions.k8s.io beside the
#     other built-in groups, each answers its APIResourceList, and
#     `kubectl api-resources` resolves horizontalpodautoscalers and
#     customresourcedefinitions;
#   - metadata.generation is 1 on create, through the API;
#   - a list of graphs, devices and ingressclasses is a typed GraphList,
#     DeviceList and IngressClassList;
#   - /metrics answers `text/plain; version=0.0.4` and /healthz `text/plain`,
#     every other answer `application/json`;
#   - a Namespace created is Active, and Terminating once deleted;
#   - a Node's status.nodeInfo carries its kubeletVersion;
#   - the watch table's 32 registrations are each served, and the ones a
#     client drops are released when its connection closes, so a new watch is
#     served at once rather than at the dropped ones' deadlines.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
. "$ROOT/scripts/fluxor-env.sh"
MODULES_DIR="$ROOT/target/fluxor/aarch64/modules"
GRAPH="$NC_GRAPHS/debian/fluxor-apiplane.yaml"
WORKER="$NC_GRAPHS/debian/fluxor-worker.yaml"
PORT=7451
NODE="node-t"

if [ -z "${FLUXOR_RUNTIME:-}" ]; then
  FLUXOR_RUNTIME="$(nc_fluxor_runtime "$ROOT")"
fi
command -v kubectl >/dev/null || { echo "FAIL: kubectl not on PATH"; exit 1; }
for m in kagi_verify store_effect store_source token_verify decision pipeline http http_chain tls; do
  [ -e "$MODULES_DIR/$m.fmod" ] || { echo "FAIL: missing $m.fmod"; exit 1; }
done

D="$(mktemp -d /tmp/nc-ksurface-XXXXXX)"
nc_lattice_prepare "$D"
RUNTIME_PID=""
WPID=""
cleanup() {
  [ -n "$WPID" ] && kill "$WPID" 2>/dev/null || true
  [ -n "$RUNTIME_PID" ] && kill "$RUNTIME_PID" 2>/dev/null || true
  if [ -n "${KEEP:-}" ]; then echo "kept: $D"; else rm -rf "$D"; fi
}
trap cleanup EXIT
fail() { echo "FAIL: $1"; tail -25 "$D/run.log" 2>/dev/null || true; exit 1; }

store_put() {
  python3 - "$D/store.log" "$1" "$2" <<'PY'
import struct, sys, os, binascii
path, key, val = sys.argv[1], sys.argv[2].encode(), binascii.unhexlify(sys.argv[3])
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

echo "== 1. seed identity and an admin role, with /metrics granted =="
python3 - "$D" <<'PY'
import base64, json, struct, sys, time, binascii
from cryptography.hazmat.primitives.asymmetric import ec, utils
from cryptography.hazmat.primitives import hashes, serialization
D = sys.argv[1]
key = ec.generate_private_key(ec.SECP256R1())
pub = key.public_key().public_bytes(
    serialization.Encoding.X962, serialization.PublicFormat.UncompressedPoint)
ISSUER, KID = b"https://kubernetes.default.svc", b"sa-1"
f8 = lambda b: bytes([len(b)]) + b
f16 = lambda b: struct.pack("<H", len(b)) + b
body = (f8(ISSUER) + struct.pack("<H", 1) + f8(KID) + struct.pack("<H", 1)
        + bytes([1]) + bytes([0x01]) + struct.pack("<I", 1)
        + struct.pack("<Q", 0) + struct.pack("<Q", 0) + f16(pub))
open(f"{D}/keyframe.hex","w").write(
    binascii.hexlify(bytes([0x22]) + struct.pack("<H", len(body)) + body).decode())
b64u = lambda b: base64.urlsafe_b64encode(b).rstrip(b"=")
HDR = b"eyJhbGciOiJFUzI1NiIsInR5cCI6IkpXVCIsImtpZCI6InNhLTEifQ"
now = int(time.time())
claims = {"iss": ISSUER.decode(), "sub": "system:serviceaccount:default:admin",
          "aud": "nanocloud", "iat": now, "exp": now + 3600}
signing = HDR + b"." + b64u(json.dumps(claims, separators=(",", ":")).encode())
r, s = utils.decode_dss_signature(key.sign(signing, ec.ECDSA(hashes.SHA256())))
open(f"{D}/token.admin","w").write(
    (signing + b"." + b64u(r.to_bytes(32,"big") + s.to_bytes(32,"big"))).decode())
PY
store_put "/authn-keys/sa" "$(cat "$D/keyframe.hex")"
. "$ROOT/scripts/support/rbac.sh"
rbac_clusterrole "$D/store.log" admin "*" "*"
rbac_crb "$D/store.log" admins admin ServiceAccount admin default
rbac_clusterrole_urls "$D/store.log" metrics-reader "get" "/metrics"
rbac_crb "$D/store.log" scrapers metrics-reader ServiceAccount admin default
echo "   seeded"

echo "== 2. build the SHIPPED graph, with a TLS front and a node's own lease =="
[ -f "$GRAPH" ] || { echo "FAIL: missing $GRAPH"; exit 1; }
openssl ecparam -name prime256v1 -genkey -noout -out "$D/server.key.pem" 2>/dev/null
openssl req -x509 -new -key "$D/server.key.pem" -subj "/CN=nanocloud" -days 1 \
  -out "$D/server.pem" 2>/dev/null
openssl x509 -in "$D/server.pem" -outform DER -out "$D/server.der" 2>/dev/null
openssl ec -in "$D/server.key.pem" -outform DER -out "$D/server.key.der" 2>/dev/null
python3 - "$GRAPH" "$WORKER" "$D" "$PORT" "$NODE" <<'G'
import sys
g, wk, d, port, node = (open(sys.argv[1]).read(), open(sys.argv[2]).read(),
                        sys.argv[3], sys.argv[4], sys.argv[5])
g = g.replace("modules:\n  - name: http", f"""modules:
  # The vault tls deposits the server's key in (from its key file).
  - name: key_vault
    seal: none
  - name: tls
    mode: 1
    verify_peer: 0
    # Past the watch table's 32 registrations: every raw watch of section 10
    # is its own connection.
    sessions: 40
    cert_file: "{d}/server.der"
    key_file: "{d}/server.key.der"
  - name: http""", 1)
g = g.replace("    port: 7444", f"    port: {port}")
old = """  - from: linux_net.net_out
    to: http.net_in
  - from: http.net_out
    to: linux_net.net_in"""
assert old in g
g = g.replace(old, """  - from: linux_net.net_out
    to: tls.cipher_in
  - from: tls.cipher_out
    to: linux_net.net_in
  - from: tls.clear_out
    to: http.net_in
  - from: http.net_out
    to: tls.clear_in""")
# The node's lease, as the render gives a node: its Node record, renewed.
lease = wk[wk.index("  - name: nl_self\n"):wk.index("\nwiring:")]
facts = f'"kubernetes.io/arch":"arm64","kubernetes.io/os":"linux","kubernetes.io/hostname":"{node}"'
for k, v in (("__NODE_NAME__", node), ("__NODE_WHERE__", f"metadata.name={node}"),
             ("__NODE_FACTS__", facts), ("__NODE_ADDRESS__", "127.0.0.1"),
             ("__NODE_CAPACITY__", '"cpu":"4","memory":"4Gi","pods":"110"')):
    if k not in lease: sys.exit(f"no {k} in fluxor-worker.yaml's lease")
    lease = lease.replace(k, v)
mods, wiring = g.split("\nwiring:\n", 1)
g = (mods.rstrip("\n") + "\n  # ── The node's lease (fluxor-worker.yaml) ──\n" + lease.rstrip("\n")
     + "\n\nwiring:\n" + wiring.rstrip("\n") + "\n"
     + "  - from: nl_self.record_out\n    to: nl_renew.request_in\n")
open(f"{d}/graph.yaml", "w").write(g)
G
nc_build_workload "$ROOT" "$D/graph.yaml" "$D/node.img"
echo "   settling the RBAC grant index"
rbac_settle "$FLUXOR_RUNTIME" "$D/node.img" "$D" present \
  '/rbac-g/system:serviceaccount:default:admin/*|*|*|*|*' \
  '/rbac-g/system:serviceaccount:default:admin/~|get|~|/metrics|~'

echo "== 3. start ONE runtime and hold it for the whole test =="
env -C "$D" FLUXOR_LOG=warn "$FLUXOR_RUNTIME" \
  --image "$D/node.img" >"$D/run.log" 2>&1 &
RUNTIME_PID=$!
for _ in $(seq 80); do
  python3 -c "import socket;socket.create_connection(('127.0.0.1',$PORT),timeout=0.2).close()" 2>/dev/null && break
  kill -0 "$RUNTIME_PID" 2>/dev/null || fail "runtime exited before binding :$PORT"
  sleep 0.1
done
KC="$D/kubeconfig"
cat >"$KC" <<KCFG
apiVersion: v1
kind: Config
clusters:
- name: nc
  cluster:
    server: https://127.0.0.1:$PORT
    insecure-skip-tls-verify: true
users:
- name: admin
  user:
    token: $(cat "$D/token.admin")
contexts:
- name: nc
  context: {cluster: nc, user: admin, namespace: default}
current-context: nc
KCFG
k() { kubectl --kubeconfig "$KC" --request-timeout=20s "$@"; }
# ctype <path> [token]: the answer's status and Content-Type, `<code> <type>`.
ctype() {
  local auth=()
  [ -n "${2:-}" ] && auth=(-H "Authorization: Bearer $(cat "$D/$2")")
  curl -sk --max-time 20 -o "$D/ct.body" -w '%{http_code} %{content_type}' "${auth[@]}" \
    "https://127.0.0.1:$PORT$1"
}

echo "== 4. discovery: autoscaling/v1 and apiextensions.k8s.io/v1 =="
for _ in $(seq 100); do
  k get --raw /apis >"$D/apis.json" 2>/dev/null \
    && grep -q '"autoscaling"' "$D/apis.json" && break
  sleep 0.1
done
python3 - "$D/apis.json" <<'PY' || fail "/apis: a built-in group missing"
import json, sys
gs = {g["name"]: g for g in json.load(open(sys.argv[1]))["groups"]}
for n in ("apps", "batch", "autoscaling", "apiextensions.k8s.io", "networking.k8s.io", "nanocloud.io"):
    g = gs.get(n)
    if not g or g["preferredVersion"]["groupVersion"] != n + "/v1":
        print("group %s: %r" % (n, g)); sys.exit(1)
PY
for gv in autoscaling/v1:horizontalpodautoscalers:HorizontalPodAutoscaler:true \
          apiextensions.k8s.io/v1:customresourcedefinitions:CustomResourceDefinition:false; do
  IFS=: read -r g res kind nsd <<<"$gv"
  k get --raw "/apis/$g" >"$D/gv.json" 2>&1 || { cat "$D/gv.json"; fail "GET /apis/$g"; }
  python3 - "$D/gv.json" "$g" "$res" "$kind" "$nsd" <<'PY' || fail "/apis/$g: $res not listed"
import json, sys
doc = json.load(open(sys.argv[1])); g, res, kind, nsd = sys.argv[2:6]
assert doc["kind"] == "APIResourceList" and doc["groupVersion"] == g, doc
r = {x["name"]: x for x in doc["resources"]}.get(res)
assert r and r["kind"] == kind and r["namespaced"] == (nsd == "true"), r
assert {"create", "get", "list", "watch"} <= set(r["verbs"]), r
PY
done
k api-resources >"$D/ar.txt" 2>&1 || { cat "$D/ar.txt"; fail "kubectl api-resources"; }
grep -Eq '^horizontalpodautoscalers +hpa +autoscaling/v1 +true +HorizontalPodAutoscaler' "$D/ar.txt" \
  || { cat "$D/ar.txt"; fail "kubectl api-resources: no horizontalpodautoscalers"; }
grep -Eq '^customresourcedefinitions +crd,crds +apiextensions.k8s.io/v1 +false +CustomResourceDefinition' "$D/ar.txt" \
  || { cat "$D/ar.txt"; fail "kubectl api-resources: no customresourcedefinitions"; }
k get hpa >"$D/hpa.txt" 2>&1 || { cat "$D/hpa.txt"; fail "kubectl get hpa"; }
k get crds >"$D/crds.txt" 2>&1 || { cat "$D/crds.txt"; fail "kubectl get crds"; }
echo "   /apis lists both; each group-version answers its resource; kubectl get hpa, get crds resolve"

echo "== 5. metadata.generation: 1 on create =="
k create deployment web --image=nginx:1.27 >"$D/c1.out" 2>&1 || { cat "$D/c1.out"; fail "kubectl create deployment"; }
G1="$(k get deployment web -o jsonpath='{.metadata.generation}')"
[ "$G1" = 1 ] || fail "a created Deployment's generation is '$G1', not 1"
k create configmap settings --from-literal=mode=fast >"$D/c2.out" 2>&1 || { cat "$D/c2.out"; fail "kubectl create configmap"; }
k label configmap settings tier=web >"$D/c3.out" 2>&1 || { cat "$D/c3.out"; fail "kubectl label"; }
G2="$(k get configmap settings -o jsonpath='{.metadata.generation}')"
[ "$G2" = 1 ] || fail "a metadata-only change moved the generation to '$G2'"
echo "   Deployment created at generation 1; a label change leaves a ConfigMap at 1"

echo "== 6. typed Lists: GraphList, DeviceList, IngressClassList =="
for p in /apis/nanocloud.io/v1/graphs:GraphList:nanocloud.io/v1 \
         /apis/nanocloud.io/v1/namespaces/default/devices:DeviceList:nanocloud.io/v1 \
         /apis/networking.k8s.io/v1/ingressclasses:IngressClassList:networking.k8s.io/v1 \
         /api/v1/namespaces:NamespaceList:v1; do
  IFS=: read -r path kind av <<<"$p"
  k get --raw "$path" >"$D/list.json" 2>&1 || { cat "$D/list.json"; fail "GET $path"; }
  python3 - "$D/list.json" "$kind" "$av" <<'PY' || fail "$path does not list as $kind"
import json, sys
doc = json.load(open(sys.argv[1]))
assert doc["kind"] == sys.argv[2] and doc["apiVersion"] == sys.argv[3], doc
assert isinstance(doc["items"], list) and doc["metadata"]["resourceVersion"], doc
PY
done
echo "   graphs, devices, ingressclasses, namespaces: each its typed List"

echo "== 7. content types: /metrics, /healthz, a JSON answer =="
R="$(ctype /metrics token.admin)"
[ "$R" = "200 text/plain; version=0.0.4" ] || fail "/metrics answered '$R'"
grep -q '^nanocloud_apiserver_up 1$' "$D/ct.body" || { cat "$D/ct.body"; fail "/metrics body"; }
grep -q '@prom' "$D/ct.body" && fail "/metrics body carries its marker"
R="$(ctype /healthz)"
[ "$R" = "200 text/plain" ] || fail "/healthz answered '$R'"
[ "$(cat "$D/ct.body")" = ok ] || { cat -A "$D/ct.body"; fail "/healthz body"; }
R="$(ctype /version)"
[ "$R" = "200 application/json" ] || fail "/version answered '$R'"
R="$(ctype /api/v1/namespaces/default/configmaps/settings token.admin)"
[ "$R" = "200 application/json" ] || fail "a GET answered '$R'"
echo "   /metrics text/plain; version=0.0.4, /healthz text/plain, the rest application/json"

echo "== 8. Namespace status.phase: Active, then Terminating =="
k create namespace team-a >"$D/n1.out" 2>&1 || { cat "$D/n1.out"; fail "kubectl create namespace"; }
P="$(k get namespace team-a -o jsonpath='{.status.phase}')"
[ "$P" = Active ] || fail "a created Namespace's phase is '$P'"
k get namespace team-a >"$D/n2.out" 2>&1 || { cat "$D/n2.out"; fail "kubectl get namespace"; }
grep -Eq '^team-a +Active ' "$D/n2.out" || { cat "$D/n2.out"; fail "kubectl get namespace: STATUS not Active"; }
k delete namespace team-a --wait=false >"$D/n3.out" 2>&1 || { cat "$D/n3.out"; fail "kubectl delete namespace"; }
P="$(k get namespace team-a -o jsonpath='{.status.phase}')"
[ "$P" = Terminating ] || fail "a deleted Namespace's phase is '$P'"
echo "   team-a Active on create, Terminating once deleted"

echo "== 9. Node status.nodeInfo =="
V=""
for _ in $(seq 150); do
  V="$(k get node "$NODE" -o jsonpath='{.status.nodeInfo.kubeletVersion}' 2>/dev/null || true)"
  [ -n "$V" ] && break
  sleep 0.1
done
[ "$V" = "v1.29.0-nanocloud" ] || fail "Node $NODE nodeInfo.kubeletVersion is '$V'"
VER="$(k get --raw /version | python3 -c 'import json,sys;print(json.load(sys.stdin)["gitVersion"])')"
[ "$V" = "$VER" ] || fail "kubeletVersion '$V' is not the server's gitVersion '$VER'"
echo "   $NODE: kubeletVersion $V, the server's gitVersion"

echo "== 10. the watch table: 32 served, a dropped client's registrations released =="
# 32 raw watches held open, each served (its first ADDED event arrives); a 33rd
# finds the table full and is not served; every one dropped; then a new
# watch is served at once, and sees a change.
PYTHONPATH="$ROOT/scripts/support" python3 -B - "$PORT" "$(cat "$D/token.admin")" <<'PY' || fail "watch table"
import socket, ssl, sys, time
port, token = int(sys.argv[1]), sys.argv[2]
ctx = ssl.create_default_context(); ctx.check_hostname = False; ctx.verify_mode = ssl.CERT_NONE
def watch():
    s = ctx.wrap_socket(socket.create_connection(("127.0.0.1", port), timeout=10))
    s.sendall(("GET /api/v1/namespaces/default/configmaps?watch=true HTTP/1.1\r\n"
               "Host: x\r\nAuthorization: Bearer %s\r\nAccept: application/json\r\n\r\n" % token).encode())
    return s
def served(s, wait):
    # A watch with no resourceVersion starts with the collection as ADDED
    # events: one arriving is the registration served. The response head
    # alone is not (the request chain answers it before the table is asked).
    s.settimeout(wait); buf = b""; end = time.time() + wait
    try:
        while b'"type":"ADDED"' not in buf:
            if time.time() > end: return False
            c = s.recv(4096)
            if not c: return False
            buf += c
    except (socket.timeout, TimeoutError):
        return False
    return True
held = []
for i in range(32):
    s = watch()
    if not served(s, 15):
        print("watch %d not served" % i); sys.exit(1)
    held.append(s)
print("   32 watches served")
extra = watch()
if served(extra, 3):
    print("a 33rd watch was served past the table"); sys.exit(1)
print("   the 33rd waits: the table is full")
for s in held + [extra]:
    s.close()
t0 = time.time()
s = watch()
if not served(s, 10):
    print("a watch after the drop was not served"); sys.exit(1)
print("   a new watch served %.1f s after the drop" % (time.time() - t0))
s.close()
PY
k get configmaps -w --output-watch-events >"$D/w.out" 2>&1 &
WPID=$!
for _ in $(seq 100); do grep -q settings "$D/w.out" 2>/dev/null && break; sleep 0.1; done
grep -q settings "$D/w.out" || { cat "$D/w.out"; fail "kubectl get -w: no listing after the drop"; }
k create configmap after-drop --from-literal=a=b >/dev/null 2>&1 || fail "kubectl create configmap after-drop"
for _ in $(seq 100); do grep -q after-drop "$D/w.out" 2>/dev/null && break; sleep 0.1; done
grep -Eq 'ADDED +after-drop' "$D/w.out" || { cat "$D/w.out"; fail "kubectl get -w did not see the change"; }
kill "$WPID" 2>/dev/null || true; wait "$WPID" 2>/dev/null || true; WPID=""
echo "   kubectl get -w after the drop: listed, then ADDED after-drop"

echo "== E2E green: discovery (autoscaling, apiextensions), generation on create, typed Lists, text content types, Namespace phase, Node nodeInfo, and the watch table released on disconnect =="
