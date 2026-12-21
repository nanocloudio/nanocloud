#!/usr/bin/env bash
# Live E2E: the API's streaming reads, driven by a real kubectl against the
# SHIPPED API plane graph (fluxor-apiplane.yaml).
#
#   - discovery lists `pods/exec` and `pods/attach` in /api/v1;
#   - `kubectl logs` answers the Pod's recorded output tail, with --tail;
#   - `kubectl logs -f` answers the tail, then holds the exchange open and
#     sends each byte its node appends past the count it has sent, until the
#     container's status says it ended — and then kubectl exits 0;
#   - a follow of a container that has already ended answers its tail and ends.
#
# The node's records (/~node/<node>/sandbox-logs/<uid>, the byte count at
# /~node/<node>/sandbox-log-n/<uid>, the status at /~node/<node>/sandbox-status/
# <uid>) are what a node writes; there is no node here, so a driver plays it:
# a remote_channel into a store_effect that appends to the tail exactly as the
# node's sandbox writer does (`append_cap`, `append_tally`). The Pod itself
# reaches the store through the seeded log, as in the other kubectl E2Es.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
. "$ROOT/scripts/fluxor-env.sh"
MODULES_DIR="$ROOT/target/fluxor/aarch64/modules"
GRAPH="$NC_GRAPHS/debian/fluxor-apiplane.yaml"
PORT=7450
UID_="7c1d9e40-2222-4333-8444-555566667777"
NODE_PFX="/~node/node-b"

if [ -z "${FLUXOR_RUNTIME:-}" ]; then
  FLUXOR_RUNTIME="$(nc_fluxor_runtime "$ROOT")"
fi
for m in kagi_verify store_effect store_source token_verify decision pipeline http http_chain tls; do
  [ -e "$MODULES_DIR/$m.fmod" ] || { echo "FAIL: missing $m.fmod"; exit 1; }
done

D="$(mktemp -d /tmp/nc-kstream-XXXXXX)"
nc_lattice_prepare "$D"
RUNTIME_PID=""
F1=""
cleanup() {
  [ -n "$F1" ] && kill "$F1" 2>/dev/null || true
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
put_text() { store_put "$1" "$(printf '%s' "$2" | python3 -c 'import sys,binascii;print(binascii.hexlify(sys.stdin.buffer.read()).decode())')"; }
# put_fmt <key> <printf format>: the bytes exactly, a trailing newline kept.
put_fmt() { store_put "$1" "$(printf "$2" | python3 -c 'import sys,binascii;print(binascii.hexlify(sys.stdin.buffer.read()).decode())')"; }

echo "== 1. seed identity, an admin role, and a Pod that runs on node-b =="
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
put_text "/pods/default/logger" "{\"apiVersion\":\"v1\",\"kind\":\"Pod\",\"metadata\":{\"name\":\"logger\",\"namespace\":\"default\",\"uid\":\"$UID_\"},\"spec\":{\"nodeName\":\"node-b\",\"containers\":[{\"name\":\"c\",\"image\":\"busybox:1\"}]}}"
# What its node recorded so far: the tail, the count of every byte, the status.
put_fmt "$NODE_PFX/sandbox-logs/$UID_" 'one\ntwo\nthree\n'
put_text "$NODE_PFX/sandbox-log-n/$UID_" "14"
put_text "$NODE_PFX/sandbox-status/$UID_" "state=running;code=0"
echo "   seeded"

echo "== 2. build the SHIPPED graph, with a TLS front and the node's stand-in =="
[ -f "$GRAPH" ] || { echo "FAIL: missing $GRAPH"; exit 1; }
openssl ecparam -name prime256v1 -genkey -noout -out "$D/server.key.pem" 2>/dev/null
openssl req -x509 -new -key "$D/server.key.pem" -subj "/CN=nanocloud" -days 1 \
  -out "$D/server.pem" 2>/dev/null
openssl x509 -in "$D/server.pem" -outform DER -out "$D/server.der" 2>/dev/null
openssl ec -in "$D/server.key.pem" -outform DER -out "$D/server.key.der" 2>/dev/null
free_port() { python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])'; }
DRV_PORT="$(free_port)"
python3 - "$GRAPH" "$D" "$PORT" "$DRV_PORT" "$NODE_PFX" <<'G'
import sys
g, d, port, drv, pfx = open(sys.argv[1]).read(), sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5]
g = g.replace("modules:\n  - name: http", f"""modules:
  # The vault tls deposits the server's key in (from its key file).
  - name: key_vault
    seal: none
  - name: tls
    mode: 1
    verify_peer: 0
    cert_file: "{d}/server.der"
    key_file: "{d}/server.key.der"
  # The node's stand-in: appends to a sandbox's tail as its writer does.
  - name: drv
    type: remote_channel
    transport: net
    role: listen
    port: {drv}
    require_peer: 0
    channels: "OctetStream:bytes:16384"
  - name: drv_put
    type: store_effect
    append_cap: 1024
    append_tally: "{pfx}/sandbox-logs/:{pfx}/sandbox-log-n/"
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
    to: tls.clear_in
  - from: linux_net.net_out
    to: drv.transport_in
  - from: drv.transport_out
    to: linux_net.net_in
  - from: drv.ch0_rx
    to: drv_put.request_in
  - from: drv_put.response_out
    to: drv.ch0""")
open(f"{d}/graph.yaml", "w").write(g)
G
nc_build_workload "$ROOT" "$D/graph.yaml" "$D/node.img"
echo "   settling the RBAC grant index"
rbac_settle "$FLUXOR_RUNTIME" "$D/node.img" "$D" present \
  '/rbac-g/system:serviceaccount:default:admin/*|*|*|*|*'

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

# node <op> <value>: the driver's store call (op 11 APPEND to the tail, op 3
# PUT of the status), answered before it returns.
node() {
  PYTHONPATH="$ROOT/scripts/support" python3 -B - "$DRV_PORT" "$1" "$2" "$3" <<'PY'
import struct, sys, fxrc
port, op, key, val = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3], sys.argv[4]
s = fxrc.connect(port, timeout=30)
def field(n, v):
    b = struct.pack("<q", v) if isinstance(v, int) else v.encode()
    return bytes([n, 1 if isinstance(v, int) else 0]) + struct.pack("<H", len(b)) + b
fields = [field(1, 1), field(2, op), field(3, key), field(4, val.replace("\\n", "\n"))]
s.sendall(bytes([len(fields)]) + b"".join(fields))
buf = b""
while len(buf) < 1:
    buf += s.recv(4096)
PY
}
append_log() { node 11 "$NODE_PFX/sandbox-logs/$UID_" "$1"; }
put_status() { node 3 "$NODE_PFX/sandbox-status/$UID_" "$1"; }

echo "== 4. discovery lists pods/exec and pods/attach =="
k get --raw /api/v1 >"$D/disc.json" 2>&1 || { cat "$D/disc.json"; fail "GET /api/v1"; }
python3 - "$D/disc.json" <<'PY' || fail "discovery: pods/exec or pods/attach missing"
import json, sys
rs = {r["name"]: r for r in json.load(open(sys.argv[1]))["resources"]}
for n, kind in (("pods/exec", "PodExecOptions"), ("pods/attach", "PodAttachOptions")):
    r = rs.get(n)
    if not r or r["kind"] != kind or "create" not in r["verbs"]:
        print("resource %s: %r" % (n, r)); sys.exit(1)
PY
echo "   /api/v1: pods/exec (PodExecOptions), pods/attach (PodAttachOptions)"

echo "== 5. kubectl logs: the recorded tail, and --tail =="
k logs logger >"$D/l1.out" 2>&1 || { cat "$D/l1.out"; fail "kubectl logs"; }
[ "$(cat "$D/l1.out")" = "$(printf 'one\ntwo\nthree')" ] || { cat -A "$D/l1.out"; fail "kubectl logs: not the recorded output"; }
k logs logger --tail=1 >"$D/l2.out" 2>&1 || { cat "$D/l2.out"; fail "kubectl logs --tail"; }
[ "$(cat "$D/l2.out")" = "three" ] || { cat -A "$D/l2.out"; fail "kubectl logs --tail=1"; }
echo "   logs: one two three; --tail=1: three"

echo "== 6. kubectl logs -f: the tail, then each append, then the end =="
wait_for() { # wait_for <file> <text> <what>
  for _ in $(seq 150); do grep -q "$2" "$1" 2>/dev/null && return 0; sleep 0.1; done
  cat -A "$1"; fail "$3"
}
kubectl --kubeconfig "$KC" logs -f logger >"$D/f1.out" 2>"$D/f1.err" &
F1=$!
wait_for "$D/f1.out" "three" "kubectl logs -f never sent the tail"
append_log 'four\n'
wait_for "$D/f1.out" "four" "kubectl logs -f did not follow an append"
append_log 'five\n'
wait_for "$D/f1.out" "five" "kubectl logs -f did not follow a second append"
sleep 1
kill -0 "$F1" 2>/dev/null || { cat "$D/f1.err"; fail "kubectl logs -f ended while the container runs"; }
put_status "state=exited;code=0"
for _ in $(seq 150); do kill -0 "$F1" 2>/dev/null || break; sleep 0.1; done
kill -0 "$F1" 2>/dev/null && fail "kubectl logs -f still open after the container ended"
rc=0; wait "$F1" || rc=$?
F1=""
[ "$rc" = 0 ] || { cat "$D/f1.err"; fail "kubectl logs -f exited $rc"; }
[ "$(cat "$D/f1.out")" = "$(printf 'one\ntwo\nthree\nfour\nfive')" ] || { cat -A "$D/f1.out"; fail "kubectl logs -f: not the whole stream, once"; }
echo "   logs -f: one two three, then four, then five as appended; ended (exit 0) with the container"

echo "== 7. kubectl logs -f of an ended container: its tail, then the end =="
timeout 20 kubectl --kubeconfig "$KC" logs -f --tail=2 logger >"$D/f2.out" 2>&1 \
  || { cat "$D/f2.out"; fail "kubectl logs -f of an ended container did not end"; }
[ "$(cat "$D/f2.out")" = "$(printf 'four\nfive')" ] || { cat -A "$D/f2.out"; fail "kubectl logs -f --tail=2: not the last two lines"; }
echo "   logs -f --tail=2: four five, then the end"

echo "== E2E green: discovery lists pods/exec and pods/attach; kubectl logs and logs -f (tail, follow, end) against the Chronicle API plane =="
