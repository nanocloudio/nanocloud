#!/usr/bin/env bash
# Live E2E: a namespace's MQTT broker for its customer Devices (device_broker),
# on the packaged control plane with the kubelet's graph-pod slice, its volume
# chain and its image plane on the same node (scripts/apps-e2e.sh's shape,
# scripts/fluxor-pod-env-e2e.sh's volumes):
#
#   0. Quantum's `quantum-tenant-broker` package as ONE workload image for
#      every namespace: the package's graph under `workloads:`, its listen
#      port, credential paths and device prefix all bound to the Pod's
#      environment (LISTEN_PORT, SERVER_CERT, SERVER_KEY, CLIENT_CA,
#      DEVICE_URI), and no endpoint of its own — each broker Pod states its
#      port as its container's port, which the node grants it
#      (workload_effect's per-Pod grant); served by a registry stub as
#      `fluxor publish workload` lays it out;
#   1. a customer Device (`spec.class`) in `workshop`, and one in `other`:
#      each namespace gets a port from `broker_ports` and
#      /device-brokers/<ns> = {"phase","authority","serverName","ca","port"}
#      (the contract device_pki reads), a Secret
#      nanocloud-brokers/<ns>-tls under the cluster CA (DNS:mqtt.<td> and
#      IP:<broker_host>, the address rendered for the node), and a graph Pod
#      nanocloud-brokers/<ns> of that one image on its own port, that runs;
#      the record reads Ready; nothing is made in the customer's namespace;
#   2. a device certificate for `workshop` and one for `other`, each by the
#      redemption path (openssl plays the device, as device-adoption-e2e.sh);
#   3. mTLS: the broker's certificate verifies against the record's `ca` as
#      mqtt.<td> (the name a board checks) and as 127.0.0.1 (the address it
#      dials: openssl s_client -verify_ip); mosquitto_sub/pub with the `workshop`
#      certificate: a retained publish to t/<16 hex>/devices/x/cmd reaches a
#      subscriber; `other`'s certificate, and none, are refused at the
#      handshake;
#   4. the power is cut and the node boots again from the same store: the
#      record reads Ready again with the same port, the Secret is not issued
#      again, and the retained command is still there.
#
# The node's address and name for the brokers are rendered as a node's are
# (nanocloud-graph.sh: NANOCLOUD_DEVICE_BROKER_HOST / _NODE, here 127.0.0.1
# and node-1).
#
# PASS = each of those.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PORT=7443
REG_PORT=5397
P_LO=18831
P_HI=18832
TD=nanocloud.local
BNS=nanocloud-brokers
QROOT="$(cd "$ROOT/../quantum" && pwd)"

. "$ROOT/scripts/fluxor-env.sh"
. "$ROOT/scripts/support/workload-node.sh"
if [ -z "${FLUXOR_RUNTIME:-}" ]; then
  FLUXOR_RUNTIME="$(nc_fluxor_runtime "$ROOT")"
fi
for t in fluxor openssl curl python3 mosquitto_pub mosquitto_sub; do
  command -v "$t" >/dev/null || { echo "FAIL: $t not found"; exit 1; }
done
for p in $(seq "$P_LO" "$P_HI"); do
  if ss -lnt 2>/dev/null | grep -q ":$p "; then
    echo "FAIL: port $p is in use; this test will not take a port it does not own"
    exit 1
  fi
done

D="$(mktemp -d /tmp/nc-broker-XXXXXX)"
STORE="$D/store"
mkdir -p "$STORE" "$D/blobs" "$D/mnt"
nc_lattice_prepare "$STORE"
RUNTIME_PID=""
REG_PID=""
cleanup() {
  if [ -n "$RUNTIME_PID" ]; then kill "$RUNTIME_PID" 2>/dev/null || true; wait "$RUNTIME_PID" 2>/dev/null || true; fi
  [ -n "$REG_PID" ] && kill "$REG_PID" 2>/dev/null || true
  if [ -n "${KEEP:-}" ]; then echo "kept: $D"; else rm -rf "$D"; fi
}
trap cleanup EXIT
fail() {
  echo "FAIL: $1"
  grep -a "device_broker\|\[tls\]\|\[workload\]" "$D/run.log" 2>/dev/null | tail -12 | cut -c1-220 || true
  tail -15 "$D/run.log" 2>/dev/null | cut -c1-220 || true
  exit 1
}
get() { nc_store_get "$STORE" "$1"; }

echo "== 0. quantum-tenant-broker as one workload image, for every port of $P_LO-$P_HI =="
# The node's network as a workload's wiring names it: this tree's
# to-workload.py says which (its NODE_NET, else the platform's own name).
NET="$(sed -n 's/^NODE_NET = "\(.*\)"$/\1/p' "$ROOT/scripts/support/to-workload.py")"
NET="${NET:-linux_net}"
python3 - "$QROOT/packaging/service/quantum-tenant-broker/linux.yaml" "$D/qtb.yaml" "$NET" <<'PY' \
  || fail "the package's graph did not convert"
import os, sys, yaml
src, out, net = sys.argv[1], sys.argv[2], sys.argv[3]
g = yaml.safe_load(open(src))
here = os.path.dirname(os.path.abspath(src))
# The package's params, every one but its client id bound to the Pod's
# environment by name: its listen port too (LISTEN_PORT), so the image
# names no port and the Pod gives it one.
fixed = {"client_id": g["params"]["client_id"]["default"]}
def bind(v):
    if isinstance(v, str) and v.startswith("${param:") and v.endswith("}"):
        name = v[len("${param:"):-1]
        return fixed[name] if name in fixed else {"env": name.upper()}
    return v
mods = [{k: bind(v) for k, v in m.items()} for m in g["modules"]]
# Its includes are expanded here, as `include:` expands them (each stack
# module as `<as>_<name>`, its edges renamed, the graph's `<as>.<export>`
# rewritten): a stack param is typed and takes no environment binding, so
# the module param the listen port reaches is bound in place.
exports = {}
wire = []
for inc in g.get("include") or []:
    st = yaml.safe_load(open(os.path.normpath(os.path.join(here, inc["stack"]))))
    a = inc["as"]
    vals = {k: d.get("default") for k, d in (st.get("params") or {}).items()}
    vals.update(inc.get("params") or {})
    def sub(v):
        if isinstance(v, str) and v.startswith("${param:") and v.endswith("}"):
            return bind(vals[v[len("${param:"):-1]])
        return v
    for m in st["modules"]:
        m = {k: sub(v) for k, v in m.items()}
        m.setdefault("type", m["name"])
        m["name"] = a + "_" + m["name"]
        mods.append(m)
    for e in st.get("wiring") or []:
        e = dict(e)
        e["from"], e["to"] = a + "_" + e["from"], a + "_" + e["to"]
        wire.append(e)
    for k, v in st["exports"].items():
        exports[a + "." + k] = a + "_" + v
for e in g["wiring"]:
    e = dict(e)
    for end in ("from", "to"):
        e[end] = exports.get(e[end], e[end])
        m, _, p = e[end].partition(".")
        if m == "linux_net":
            e[end] = net + "." + p
    wire.append(e)
doc = {"target": "linux", "tick_us": g.get("tick_us", 1000), "modules": [], "wiring": [],
       "workloads": [{"modules": mods, "wiring": wire}]}
with open(out, "w") as f:
    f.write("# quantum-tenant-broker (packaging/service) as a workload image: its port the Pod's\n")
    yaml.safe_dump(doc, f, sort_keys=False)
PY
wn_publish "quantum-tenant-broker" "$D/qtb.yaml" "$QROOT"
python3 - "$D/wimg-quantum-tenant-broker/workload-image.json" <<'PY' \
  || fail "the image does not bind the broker's port, credentials and prefix to its environment"
import json, sys
meta = json.load(open(sys.argv[1]))
env = {e["name"] for e in meta["env"]}
assert {"LISTEN_PORT", "SERVER_CERT", "SERVER_KEY", "CLIENT_CA", "DEVICE_URI"} <= env, env
assert not meta.get("endpoints"), ("the image names its own endpoint", meta.get("endpoints"))
PY
echo "   env: LISTEN_PORT SERVER_CERT SERVER_KEY CLIENT_CA DEVICE_URI; no endpoint of its own"
wn_registry "$REG_PORT"

echo "== 1. the node: the plane (device_broker on), its graph-pod slice, volume chain and image plane =="
WN_KEEP="vb_" wn_seed_identity
# The brokers' address and node as a node renders them (nanocloud-graph.sh).
NANOCLOUD_DEVICE_BROKER_HOST=127.0.0.1 NANOCLOUD_DEVICE_BROKER_NODE=node-1 \
  nc_controlplane_graph "$STORE" "$D/graph.yaml" || fail "the control plane did not render"
sed -i 's|announce_path: "/authn-keys/sa"|announce_path: "/authn-keys/node"|' "$D/graph.yaml"
python3 - "$D/graph.yaml" "$P_LO-$P_HI" <<'PY' || fail "device_broker is not in the packaged plane as expected"
import sys
p, ports = sys.argv[1], sys.argv[2]
g = open(p).read()
i = g.index("  - name: device_broker\n")
j = g.index("\n  - name: ", i + 1)
b = g[i:j]
for want in ('broker_host: "127.0.0.1"', 'broker_node: "node-1"',
             'broker_image: "nanocloud/quantum-tenant-broker:1"'):
    if b.count(want) != 1:
        sys.exit("device_broker is not rendered with " + want)
old, new = 'broker_ports: "18831-18930"', 'broker_ports: "%s"' % ports
if b.count(old) != 1:
    sys.exit("device_broker has no " + old)
b = b.replace(old, new)
open(p, "w").write(g[:i] + b + g[j:])
PY
WN_KEEP="vb_" wn_splice "$D/graph.yaml" node-1 "$D/blobs" "localhost:$REG_PORT" || fail "the splice did not apply"
grep -q "type: volume_files" "$D/graph.yaml" || fail "the node has no volume chain"
nc_build_workload "$ROOT" "$D/graph.yaml" "$D/node.img" || fail "the node did not build"
# The vault keeps the cluster CA across the power cut (step 4).
SEAL="$(head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n')"
# The Pod's volumes lie beneath the workload provider's source root, where a
# runtime that hosts workloads in a provider process takes one.
RT_ARGS=(--image "$D/node.img" --mount-root "$D/mnt")
if "$FLUXOR_RUNTIME" --help 2>&1 | grep -q -- --workload-source-root; then
  RT_ARGS+=(--tree-root "$D/rootfs" --workload-source-root "$D")
fi
boot() {
  env -C "$STORE" FLUXOR_SEAL_KEY="$SEAL" FLUXOR_LOG=info "$FLUXOR_RUNTIME" "${RT_ARGS[@]}" \
    >>"$D/run.log" 2>&1 &
  RUNTIME_PID=$!
  nc_store_ready "$STORE" 60 || fail "the store never answered"
  local r=""
  for _ in $(seq 90); do
    r="$(api GET /version 2>/dev/null || true)"
    case "$r" in 200\|*) return 0 ;; esac
    sleep 1
  done
  fail "no API: $r"
}
boot
# The first writes wait out the authenticator's key (ServiceUnavailable).
create() { # create <path> <json>
  local r=""
  for _ in $(seq 60); do
    r="$(api POST "$1" "$2")"
    case "$r" in 503\|*|403\|*) sleep 1 ;; *) break ;; esac
  done
  case "$r" in 20[01]\|*|409\|*) ;; *) fail "POST $1: ${r:0:200}" ;; esac
}
for ns in workshop other; do
  create /api/v1/namespaces '{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"'"$ns"'"}}'
  create "/apis/nanocloud.io/v1/namespaces/$ns/devices" \
    '{"apiVersion":"nanocloud.io/v1","kind":"Device","metadata":{"name":"laptop","namespace":"'"$ns"'"},"spec":{"class":"host"}}'
done
echo "   Devices workshop/laptop and other/laptop (spec.class host)"

# ready <ns> [secs]: the record reads Ready; its JSON in $D/<ns>.rec
ready() {
  local i
  for i in $(seq "${2:-300}"); do
    get "/device-brokers/$1" >"$D/$1.rec" 2>/dev/null || true
    python3 -c 'import json,sys; sys.exit(0 if json.load(open(sys.argv[1])).get("phase")=="Ready" else 1)' \
      "$D/$1.rec" 2>/dev/null && return 0
    sleep 1
  done
  echo "   /device-brokers/$1: $(head -c 300 "$D/$1.rec")"
  echo "   pod: $(api GET "/api/v1/namespaces/$BNS/pods/$1" | cut -c1-400)"
  return 1
}
ready workshop || fail "workshop's broker never read Ready"
ready other 120 || fail "other's broker never read Ready"
python3 - "$D/workshop.rec" "$D/other.rec" "$P_LO" "$P_HI" "$TD" "$D" <<'PY' || fail "the records are not the contract's"
import json, sys
a, b = (json.load(open(f)) for f in sys.argv[1:3])
lo, hi, td, d = int(sys.argv[3]), int(sys.argv[4]), sys.argv[5], sys.argv[6]
for r in (a, b):
    assert set(r) >= {"phase", "authority", "serverName", "ca", "port"}, r
    assert lo <= r["port"] <= hi, r
    assert r["authority"] == "127.0.0.1:%d" % r["port"], r
    assert r["serverName"] == "mqtt." + td, r
    assert r["ca"].startswith("-----BEGIN CERTIFICATE-----"), r
assert a["port"] != b["port"], (a, b)
open(d + "/mqtt-ca.pem", "w").write(a["ca"])
PY
BP="$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["port"])' "$D/workshop.rec")"
OP="$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["port"])' "$D/other.rec")"
echo "   /device-brokers/workshop: Ready, 127.0.0.1:$BP, mqtt.$TD; /device-brokers/other: Ready, port $OP"
for ns in workshop other; do
  r="$(api GET "/api/v1/namespaces/$BNS/pods/$ns")"
  python3 - "${r#*|}" "$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["port"])' "$D/$ns.rec")" "$ns" <<'PY' \
    || fail "the broker Pod $ns is not what device_broker writes: ${r:0:300}"
import json, sys
p = json.loads(sys.argv[1]); port, ns = int(sys.argv[2]), sys.argv[3]
assert p["status"]["phase"] == "Running", p["status"]
c = p["spec"]["containers"][0]
assert p["spec"]["runtimeClassName"] == "fluxor"
# One image for every namespace; the port is the Pod's: its environment
# and its container's port, the endpoint the node grants it.
assert c["image"] == "nanocloud/quantum-tenant-broker:1", c["image"]
env = {e["name"]: e["value"] for e in c["env"]}
assert env["LISTEN_PORT"] == str(port), env
assert c["ports"] == [{"name": "mqtts", "containerPort": port, "protocol": "TCP"}], c["ports"]
assert env["DEVICE_URI"] == "spiffe://nanocloud.local/device/%s/" % ns, env
assert p["spec"]["volumes"][0]["secret"]["secretName"] == ns + "-tls"
PY
done
echo "   Pods $BNS/workshop and $BNS/other Running, both nanocloud/quantum-tenant-broker:1: LISTEN_PORT and containerPort $BP and $OP"
r="$(api GET /api/v1/namespaces/workshop/pods)"
python3 -c 'import json,sys; sys.exit(0 if not json.loads(sys.argv[1]).get("items") else 1)' "${r#*|}" \
  || fail "device_broker made something in the customer's namespace: ${r:0:300}"
echo "   nothing of it in namespace workshop: the broker is $BNS's"
get "/secrets/$BNS/workshop-tls" >"$D/secret.json" || fail "no Secret $BNS/workshop-tls"
python3 - "$D/secret.json" "$D" <<'PY' || fail "the Secret is not the broker's credentials"
import base64, json, sys
s = json.load(open(sys.argv[1])); d = sys.argv[2]
for k in ("tls.crt", "tls.key", "ca.crt"):
    open("%s/srv-%s" % (d, k), "wb").write(base64.b64decode(s["data"][k]))
print(s["metadata"]["annotations"]["nanocloud.io/device-broker-not-after"], file=open(d + "/srv-not-after", "w"))
PY
openssl verify -CAfile "$D/mqtt-ca.pem" "$D/srv-tls.crt" >/dev/null 2>&1 \
  || fail "the broker's certificate does not chain to the record's CA"
SAN="$(openssl x509 -in "$D/srv-tls.crt" -noout -ext subjectAltName 2>/dev/null | tail -1 | sed 's/^ *//')"
case "$SAN" in *"DNS:mqtt.$TD"*) ;; *) fail "the broker's certificate does not name mqtt.$TD: $SAN" ;; esac
case "$SAN" in *"IP Address:127.0.0.1"*) ;; *) fail "the broker's certificate does not name its address 127.0.0.1: $SAN" ;; esac
echo "   Secret $BNS/workshop-tls: $SAN, under the record's CA"

echo "== 2. device certificates by redemption, one per namespace =="
CSRS=/apis/certificates.k8s.io/v1/certificatesigningrequests
redeem() { # redeem <ns>: $D/<ns>.key, $D/<ns>.crt
  local tok tid code
  for _ in $(seq 30); do
    tok="$(get "/device-claim-of/$1/laptop" 2>/dev/null | python3 -c 'import json,sys;print(json.load(sys.stdin).get("token",""))' 2>/dev/null || true)"
    [ -n "$tok" ] && break
    sleep 1
  done
  [[ "$tok" =~ ^[a-z0-9]{6}\.[a-z0-9]{16}$ ]] || fail "no claim token for $1/laptop"
  tid="${tok%%.*}"
  openssl ecparam -name prime256v1 -genkey -noout -out "$D/$1.key" 2>/dev/null
  openssl req -new -key "$D/$1.key" -subj "/CN=laptop" -out "$D/$1.csr" 2>/dev/null
  python3 - "$D/$1.csr" "$tid" >"$D/$1.csr.json" <<'PY'
import base64, json, sys
req = base64.b64encode(open(sys.argv[1], "rb").read()).decode()
print(json.dumps({"apiVersion": "certificates.k8s.io/v1", "kind": "CertificateSigningRequest",
                  "metadata": {"name": "device-" + sys.argv[2]},
                  "spec": {"signerName": "nanocloud.io/device", "request": req}}))
PY
  # 503 is the authority not answering yet: the same request again finishes it.
  for _ in $(seq 20); do
    code="$(curl -sk -o "$D/$1.csr.out" -w '%{http_code}' -X POST -H "Authorization: Bearer $tok" \
      -H 'Content-Type: application/json' --data-binary "@$D/$1.csr.json" "https://127.0.0.1:$PORT$CSRS" || true)"
    [ "$code" = 503 ] || break
    sleep 1
  done
  [ "$code" = 201 ] || fail "redemption for $1/laptop answered $code: $(head -c 300 "$D/$1.csr.out")"
  python3 -c 'import base64,json,sys;print(base64.b64decode(json.load(open(sys.argv[1]))["status"]["certificate"]).decode(),end="")' \
    "$D/$1.csr.out" >"$D/$1.crt"
}
redeem workshop
redeem other
openssl verify -CAfile "$D/mqtt-ca.pem" "$D/workshop.crt" >/dev/null 2>&1 \
  || fail "a device certificate does not chain to the CA the broker is trusted by"
echo "   workshop/laptop: $(openssl x509 -in "$D/workshop.crt" -noout -ext subjectAltName | tail -1 | sed 's/^ *//')"
echo "   other/laptop:    $(openssl x509 -in "$D/other.crt" -noout -ext subjectAltName | tail -1 | sed 's/^ *//')"
# The claim, when the route is served (device_pki): its mqtt values are the record's.
r="$(api GET /apis/nanocloud.io/v1/namespaces/workshop/devices/laptop/claim)"
case "$r" in
  200\|*'"DeviceClaim"'*)
    python3 - "${r#*|}" "$D/workshop.rec" <<'PY' || fail "the claim's mqtt values are not the broker's record"
import json, sys
c = json.loads(sys.argv[1])["provision"]; r = json.load(open(sys.argv[2]))
assert c["mqtt.authority"] == r["authority"] and c["mqtt.server_name"] == r["serverName"], c
assert c["mqtt.ca"].strip() == r["ca"].strip(), "mqtt.ca"
PY
    echo "   GET …/devices/laptop/claim: mqtt.authority/server_name/ca are the record's" ;;
  *) echo "   GET …/devices/laptop/claim -> ${r%%|*} (not checked)" ;;
esac
TOPIC="$(api GET /apis/nanocloud.io/v1/namespaces/workshop/devices/laptop | python3 -c '
import json, sys
b = sys.stdin.read().split("|", 1)[1]
print(json.loads(b)["status"]["mqtt"]["topicPrefix"].replace("/devices/laptop/", "/devices/x/cmd"))')"
[[ "$TOPIC" =~ ^t/[0-9a-f]{16}/devices/x/cmd$ ]] || fail "no topic prefix on workshop/laptop: '$TOPIC'"

echo "== 3. mTLS to the broker =="
# The broker's name and chain, as a board checks them.
hs() { # hs <cert-name|none> <port>: openssl's handshake, verified as mqtt.<td>
  local args=(-connect "127.0.0.1:$2" -servername "mqtt.$TD" -verify_hostname "mqtt.$TD"
              -CAfile "$D/mqtt-ca.pem" -verify_return_error -tls1_3)
  [ "$1" != none ] && args+=(-cert "$D/$1.crt" -key "$D/$1.key")
  # A refusal of the client's certificate arrives after the handshake in TLS
  # 1.3: a read is what shows it.
  (sleep 2; printf '\x10\x00') | timeout 10 openssl s_client "${args[@]}" >"$D/hs-$1.out" 2>&1 || true
}
hs workshop "$BP"
! grep -q "no peer certificate available" "$D/hs-workshop.out" && grep -q "Verify return code: 0" "$D/hs-workshop.out" || fail "the broker's certificate did not verify as mqtt.$TD: $(grep -a 'verify\|error' "$D/hs-workshop.out" | head -3)"
# As a client that dials the address checks it: an iPAddress SAN, no name.
(sleep 2; printf '\x10\x00') | timeout 10 openssl s_client -connect "127.0.0.1:$BP" -verify_ip 127.0.0.1 \
  -CAfile "$D/mqtt-ca.pem" -verify_return_error -tls1_3 -cert "$D/workshop.crt" -key "$D/workshop.key" \
  >"$D/hs-ip.out" 2>&1 || true
! grep -q "no peer certificate available" "$D/hs-ip.out" && grep -q "Verify return code: 0" "$D/hs-ip.out" || fail "the broker's certificate did not verify as 127.0.0.1: $(grep -a 'verify\|error' "$D/hs-ip.out" | head -3)"
echo "   openssl s_client: the broker's certificate verifies as mqtt.$TD, and as 127.0.0.1, under the record's CA"
# mosquitto checks the broker by the address it dials (its iPAddress SAN).
M=(-h 127.0.0.1 -p "$BP" --cafile "$D/mqtt-ca.pem" -q 1)
timeout 20 mosquitto_sub "${M[@]}" --cert "$D/workshop.crt" --key "$D/workshop.key" -i sub-live \
  -t "$TOPIC" -C 1 -W 15 >"$D/live.out" 2>"$D/live.err" &
SUB=$!
sleep 2
timeout 10 mosquitto_pub "${M[@]}" --cert "$D/workshop.crt" --key "$D/workshop.key" -i pub-1 \
  -r -t "$TOPIC" -m on 2>"$D/pub.err" || fail "a workshop device could not publish: $(cat "$D/pub.err")"
wait "$SUB" || true
[ "$(cat "$D/live.out")" = on ] || fail "the subscriber did not receive the command: '$(cat "$D/live.out")' $(cat "$D/live.err")"
echo "   mosquitto_pub -r $TOPIC on -> a subscriber holding a workshop certificate got 'on'"
got="$(timeout 20 mosquitto_sub "${M[@]}" --cert "$D/workshop.crt" --key "$D/workshop.key" -i sub-late \
  -t "$TOPIC" -C 1 -W 15 2>/dev/null || true)"
[ "$got" = on ] || fail "a late subscriber was not handed the retained command: '$got'"
echo "   a subscriber arriving later is handed the retained 'on'"
if timeout 10 mosquitto_pub "${M[@]}" --cert "$D/other.crt" --key "$D/other.key" -i pub-other \
    -t "$TOPIC" -m off 2>"$D/other.err"; then
  fail "a certificate of namespace other was admitted to workshop's broker"
fi
if timeout 10 mosquitto_pub "${M[@]}" -i pub-anon -t "$TOPIC" -m off 2>/dev/null; then
  fail "a client with no certificate was admitted"
fi
got="$(timeout 20 mosquitto_sub "${M[@]}" --cert "$D/workshop.crt" --key "$D/workshop.key" -i sub-check \
  -t "$TOPIC" -C 1 -W 15 2>/dev/null || true)"
[ "$got" = on ] || fail "a refused client changed the retained command: '$got'"
grep -aq "peer auth FAIL" "$D/run.log" || fail "the broker's tls logged no refusal"
echo "   other/laptop's certificate and no certificate: refused at the handshake ($(grep -ao 'peer auth FAIL.*reason=[a-z-]*' "$D/run.log" | sed 's/.*reason=//' | sort -u | tr '\n' ' '))"
# The other namespace's broker takes its own device and not workshop's.
OM=(-h 127.0.0.1 -p "$OP" --cafile "$D/mqtt-ca.pem" -q 1)
timeout 10 mosquitto_pub "${OM[@]}" --cert "$D/other.crt" --key "$D/other.key" -i o-1 -t probe -m up \
  || fail "other's device could not reach other's broker"
if timeout 10 mosquitto_pub "${OM[@]}" --cert "$D/workshop.crt" --key "$D/workshop.key" -i o-2 -t probe -m up 2>/dev/null; then
  fail "workshop's device was admitted to other's broker"
fi
echo "   other's broker (port $OP) admits other/laptop and refuses workshop/laptop"

echo "== 4. the power is cut; the node boots again from the same store =="
NA="$(cat "$D/srv-not-after")"
kill -9 "$RUNTIME_PID"
wait "$RUNTIME_PID" 2>/dev/null || true
RUNTIME_PID=""
boot
ready workshop || fail "workshop's broker did not read Ready again"
BP2="$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["port"])' "$D/workshop.rec")"
[ "$BP2" = "$BP" ] || fail "the port moved across the restart: $BP -> $BP2"
NA2="$(get "/secrets/$BNS/workshop-tls" | python3 -c 'import json,sys;print(json.load(sys.stdin)["metadata"]["annotations"]["nanocloud.io/device-broker-not-after"])')"
[ "$NA2" = "$NA" ] || fail "the Secret was issued again across the restart ($NA -> $NA2)"
got=""
for _ in $(seq 10); do
  got="$(timeout 20 mosquitto_sub "${M[@]}" --cert "$D/workshop.crt" --key "$D/workshop.key" -i sub-after \
    -t "$TOPIC" -C 1 -W 5 2>/dev/null || true)"
  [ "$got" = on ] && break
  sleep 2
done
[ "$got" = on ] || fail "the retained command did not survive the power cut: '$got'"
echo "   Ready again on port $BP, the same certificate, and the retained 'on' still handed out"

echo "== E2E green: a customer Device's namespace gets a broker — a port, a certificate under the cell CA naming its name and address, one quantum-tenant-broker image as a graph pod on the Pod's port — that admits its devices alone, and re-converges after a power cut =="
