#!/usr/bin/env bash
# Live E2E: a Graph — a module subgraph a bare-metal node runs as a Pod —
# is a Kubernetes object. `kubectl apply` of a graphs.nanocloud.io/v1 Graph
# goes through the shipped API plane (discovery lists the group and the
# resource), is stored under the key every node's workload_effect reads
# (/graphs.nanocloud.io/<name>, spec.flxa as hex), and reads back.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PORT=7443

. "$ROOT/scripts/fluxor-env.sh"
if [ -z "${FLUXOR_RUNTIME:-}" ]; then
  FLUXOR_RUNTIME="$(nc_fluxor_runtime "$ROOT")"
fi
command -v fluxor >/dev/null || { echo "FAIL: fluxor CLI not on PATH"; exit 1; }
command -v openssl >/dev/null || { echo "FAIL: openssl not found"; exit 1; }

D="$(mktemp -d /tmp/nc-dep-api-XXXXXX)"
STORE="$D/store"
mkdir -p "$STORE"
nc_lattice_prepare "$STORE"
RUNTIME_PID=""
cleanup() {
  if [ -n "$RUNTIME_PID" ]; then kill "$RUNTIME_PID" 2>/dev/null || true; wait "$RUNTIME_PID" 2>/dev/null || true; fi
  if [ -n "${KEEP:-}" ]; then echo "kept: $D"; else rm -rf "$D"; fi
}
trap cleanup EXIT
fail() { echo "FAIL: $1"; tail -30 "$D/run.log" 2>/dev/null || true; exit 1; }

store_put() { # store_put <key> <hex-value>  — into the host log the store imports
  python3 - "$STORE/store.log" "$1" "$2" <<'PY'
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

echo "== 1. seed the operator's identity: SA key, cluster-admin binding, a ready node =="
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
open(f"{D}/token.admin","w").write((signing + b"." + b64u(r.to_bytes(32,"big") + s.to_bytes(32,"big"))).decode())
PY
store_put "/authn-keys/sa" "$(cat "$D/keyframe.hex")"
. "$ROOT/scripts/support/rbac.sh"
rbac_clusterrole "$STORE/store.log" admin "*" "*"
rbac_crb "$STORE/store.log" admins admin ServiceAccount admin default
put_text "/namespaces/default" '{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"default"}}'
put_text "/nodes/node-1" '{"metadata":{"name":"node-1","labels":{"nanocloud.io/volumes":"true"}},"status":{"ready":true}}'

echo "== 2. render the SHIPPED control plane for this node, build it =="
nc_controlplane_graph "$STORE" "$D/graph.yaml" || fail "the control plane did not render"
# The node's own mint announces apart from the seeded operator key, as the
# bare-metal render (rig-render-controlplane.sh) has it: both at
# /authn-keys/sa and the node's would replace the one this test signs with.
sed -i 's|announce_path: "/authn-keys/sa"|announce_path: "/authn-keys/node"|' "$D/graph.yaml"
nc_build_workload "$ROOT" "$D/graph.yaml" "$D/node.img"

echo "== 3. run it; wait for the API over TLS =="
env -C "$STORE" FLUXOR_LOG=warn "$FLUXOR_RUNTIME" \
  --image "$D/node.img" >"$D/run.log" 2>&1 &
RUNTIME_PID=$!
nc_store_ready "$STORE" 60 || fail "the store never answered"

api() { # api <method> <path> [json-body] -> "<status>|<body>"
  python3 - "$PORT" "$D/token.admin" "$1" "$2" "${3:-}" <<'PY'
import socket, ssl, sys
port, tokf, method, path, body = int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5]
tok = open(tokf).read().strip()
ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
ctx.check_hostname = False; ctx.verify_mode = ssl.CERT_NONE
ctx.minimum_version = ssl.TLSVersion.TLSv1_3
raw = socket.create_connection(("127.0.0.1", port), timeout=10)
s = ctx.wrap_socket(raw, server_hostname="localhost")
b = body.encode()
req = (f"{method} {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {tok}\r\n"
       f"Content-Type: application/json\r\nContent-Length: {len(b)}\r\nConnection: close\r\n\r\n").encode() + b
s.sendall(req)
buf = b""
s.settimeout(10)
try:
    while True:
        chunk = s.recv(4096)
        if not chunk:
            break
        buf += chunk
except (socket.timeout, ssl.SSLError):
    pass
s.close()
head, _, body = buf.partition(b"\r\n\r\n")
status = head.split(b"\r\n", 1)[0].split(b" ", 2)[1].decode() if head else "?"
print(f"{status}|{body.decode(errors='replace')}")
PY
}
for _ in $(seq 60); do
  r="$(api GET /version 2>/dev/null || true)"
  case "$r" in 200\|*) break ;; esac
  sleep 1
done
case "$r" in 200\|*) echo "   GET /version -> 200" ;; *) fail "no API: $r" ;; esac

echo "== 4. discovery lists nanocloud.io/v1 and its graphs =="
r="$(api GET /apis)"
case "$r" in 200\|*'"name":"nanocloud.io"'*) echo "   /apis: nanocloud.io" ;; *) fail "/apis does not list nanocloud.io: ${r:0:200}" ;; esac
r="$(api GET /apis/nanocloud.io/v1)"
case "$r" in 200\|*'"name":"graphs"'*'"kind":"Graph"'*) echo "   /apis/nanocloud.io/v1: graphs" ;; *) fail "no graphs resource: ${r:0:200}" ;; esac

echo "== 5. POST a Graph, as kubectl apply does =="
FLXA="$(python3 "$ROOT/scripts/support/flxa.py" churn_probe:1=0)"
# With the ports it listens on (spec.endpoints): what every replica's CREATE
# grants, so they must reach the nodes as written.
EPS='[{"name":"http","protocol":"TCP","port":8080},{"protocol":"UDP","port":5353}]'
GRAPH="{\"apiVersion\":\"nanocloud.io/v1\",\"kind\":\"Graph\",\"metadata\":{\"name\":\"probe\"},\"spec\":{\"flxa\":\"$FLXA\",\"endpoints\":$EPS}}"
for _ in $(seq 90); do
  r="$(api POST /apis/nanocloud.io/v1/graphs "$GRAPH")"
  case "$r" in 503\|*|403\|*) sleep 1 ;; *) break ;; esac
done
case "$r" in 20[01]\|*) echo "   POST -> ${r%%|*}" ;; *) fail "POST graph: ${r:0:200}" ;; esac
STORED="$(nc_store_get "$STORE" /graphs.nanocloud.io/probe)"
case "$STORED" in *"\"flxa\":\"$FLXA\""*) echo "   stored at /graphs.nanocloud.io/probe with its flxa" ;;
  *) fail "the Graph is not under the key the nodes read: '${STORED:0:200}'" ;; esac
# The endpoints as the nodes read them: parsed, not matched as text.
eps_of() { python3 -c 'import json,sys; o=json.loads(sys.stdin.read()); print(json.dumps(o["spec"].get("endpoints"),sort_keys=True))'; }
WANT="$(printf '%s' "{\"spec\":{\"endpoints\":$EPS}}" | eps_of)"
GOT="$(printf '%s' "$STORED" | eps_of)" || fail "the stored Graph does not parse: '${STORED:0:200}'"
[ "$GOT" = "$WANT" ] || fail "spec.endpoints stored as $GOT, applied as $WANT"
echo "   stored with its spec.endpoints: $GOT"
r="$(api GET /apis/nanocloud.io/v1/graphs/probe)"
case "$r" in 200\|*'"name":"probe"'*"$FLXA"*) echo "   GET graphs/probe -> 200, flxa intact" ;; *) fail "GET graph: ${r:0:200}" ;; esac
GOT="$(printf '%s' "${r#*|}" | eps_of)" || fail "GET graph does not parse: ${r:0:200}"
[ "$GOT" = "$WANT" ] || fail "GET graphs/probe: spec.endpoints $GOT, applied as $WANT"
echo "   GET graphs/probe: spec.endpoints intact"
r="$(api GET /apis/nanocloud.io/v1/graphs)"
case "$r" in 200\|*'"name":"probe"'*) echo "   LIST graphs -> probe" ;; *) fail "LIST graphs: ${r:0:200}" ;; esac

echo "== 6. large objects over HTTP/2, as kubectl apply sends them =="
# kubectl apply doubles a body with its last-applied annotation and speaks
# HTTP/2, which puts two bounds in the path: the 4 KiB record the API
# plane's answer decision reads, and the largest DATA frame the HTTP/2
# front takes whole. 1800 hex characters make a 3895-byte Graph; 9000 make
# an 18295-byte one, which must arrive across frames. Each must be
# created, read back whole, and listed.
command -v curl >/dev/null || fail "curl not found"
graph_json() { # graph_json <name> <hex-len>
  python3 - "$1" "$2" <<'PY'
import json, sys
name, n = sys.argv[1], int(sys.argv[2])
o = {"apiVersion": "nanocloud.io/v1", "kind": "Graph", "metadata": {"name": name},
     "spec": {"flxa": ("0123456789abcdef" * (n // 16 + 1))[:n]}}
o["metadata"]["annotations"] = {"kubectl.kubernetes.io/last-applied-configuration": json.dumps(o) + "\n"}
print(json.dumps(o, separators=(",", ":")))
PY
}
for n in 1800 9000; do
  G="$(graph_json "big-$n" "$n")"
  code="$(curl -sk --http2 -m 20 -o /dev/null -w '%{http_code}' -X POST \
    -H "Authorization: Bearer $(cat "$D/token.admin")" -H 'Content-Type: application/json' \
    --data "$G" "https://127.0.0.1:$PORT/apis/nanocloud.io/v1/graphs" || true)"
  [ "$code" = 201 ] || fail "POST of a ${#G}-byte Graph over HTTP/2 answered '$code'"
  r="$(api GET /apis/nanocloud.io/v1/graphs/big-$n)"
  case "$r" in 200\|*"\"name\":\"big-$n\""*) ;; *) fail "GET big-$n: ${r:0:120}" ;; esac
  [ "${#r}" -gt "${#G}" ] || fail "GET big-$n came back short (${#r} of at least ${#G} bytes)"
  echo "   ${#G}-byte Graph: created over HTTP/2, read back whole"
done
r="$(api GET /apis/nanocloud.io/v1/graphs)"
case "$r" in *'"name":"big-1800"'*'"name":"big-9000"'*) echo "   LIST graphs -> both" ;; *) fail "LIST graphs lacks the large ones: ${r:0:200}" ;; esac

echo "== E2E green: a Graph is a Kubernetes object — discovered, stored where every node reads it, read back =="
