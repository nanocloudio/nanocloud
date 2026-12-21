#!/usr/bin/env bash
# Live E2E: a Pod's ServiceAccount token, through the API, to Kubernetes'
# semantics, on a node in the shape a deb node runs
# (scripts/support/pod-node.sh).
#
#   mounted     a Pod naming no ServiceAccount runs as `default`: token,
#               ca.crt and namespace at
#               /var/run/secrets/kubernetes.io/serviceaccount in its
#               container; the token is the ServiceAccount's at the API
#               (refused until a RoleBinding names it, then allowed)
#   automount   `automountServiceAccountToken: false` on the Pod, and on its
#               ServiceAccount (the Pod's own `true` over it): no volume, or
#               the volume
#   projected   a `serviceAccountToken` source of a projected volume: its
#               audience and expirationSeconds are the token's aud and life
#   renewal     NANOCLOUD_E2E_LONG=1: a token of expirationSeconds 600 is
#               written again at 80% of its life (480 s), a new token at the
#               same path
#
# Needs passwordless sudo: the node runs as root, as a `rooted` node's service does.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PORT=7477
REG_PORT=5417

. "$ROOT/scripts/fluxor-env.sh"
if [ -z "${FLUXOR_RUNTIME:-}" ]; then
  FLUXOR_RUNTIME="$(nc_fluxor_runtime "$ROOT")"
fi
command -v fluxor >/dev/null || { echo "FAIL: fluxor CLI not on PATH"; exit 1; }
command -v cc >/dev/null || { echo "FAIL: cc not found (the probe is a static binary)"; exit 1; }
skip() {
  [ "${NANOCLOUD_REQUIRE_E2E:-}" = "1" ] && { echo "FAIL: $1"; exit 1; }
  echo "SKIP: $1"; exit 0
}
sudo -n true 2>/dev/null || skip "passwordless sudo unavailable (the node runs as root)"

D="$(mktemp -d /tmp/nc-podsa-XXXXXX)"
chmod 755 "$D"
STORE="$D/store"
mkdir -p "$STORE" "$D/blobs" "$D/owners" "$D/pods"
nc_lattice_prepare "$STORE"
. "$ROOT/scripts/support/workload-node.sh"
. "$ROOT/scripts/support/pod-node.sh"
CG="/sys/fs/cgroup/nc-podsa-$$"
RUNTIME_PID=""
REG_PID=""
trap pn_cleanup EXIT
fail() { echo "FAIL: $1"; grep -v "WARN\|DEBUG" "$D/run.log" 2>/dev/null | tail -30 || true; exit 1; }
expect() { [ "$2" = "$3" ] || fail "$1:
   got  '$2'
   want '$3'"; }
SA=/var/run/secrets/kubernetes.io/serviceaccount

echo "== 1. the probe image; render and run the node =="
pn_probe_image probe app
wn_registry "$REG_PORT"
wn_seed_identity
put_text "/config/image" "rootfs=$D/rootfs"
pn_render
pn_run
echo "   GET /version -> 200"

pod() { # pod <name> <spec members before containers, JSON, may be empty> <probe steps, JSON list> [container members]
  local extra="${2:-}" cextra="${4:-}"
  [ -n "$extra" ] && extra="$extra,"
  [ -n "$cextra" ] && cextra=",$cextra"
  pn_create /api/v1/namespaces/default/pods "{\"apiVersion\":\"v1\",\"kind\":\"Pod\",\"metadata\":{\"name\":\"$1\"},\"spec\":{\"restartPolicy\":\"Never\",$extra\"containers\":[{\"name\":\"c\",\"image\":\"nanocloud/probe:1\",\"command\":[\"/bin/probe\"],\"args\":$3$cextra}]}}"
}
logline() { pn_logs "$1" | sed -n "s|^$2=||p" | head -1; }
claims() { # claims <jwt> -> its payload, JSON
  python3 -c 'import base64,json,sys; p=sys.argv[1].split(".")[1]; print(json.dumps(json.loads(base64.urlsafe_b64decode(p+"="*(-len(p)%4))),sort_keys=True))' "$1"
}
api_as() { # api_as <token> <method> <path> -> "<status>|<body>", over TLS verified by ca.crt when it is not empty
  python3 - "$PORT" "$1" "$2" "$3" "$D/ca.crt" <<'PY'
import os, socket, ssl, sys
port, tok, method, path, ca = int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5]
ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
ctx.check_hostname = False
if os.path.getsize(ca) > 0:
    ctx.load_verify_locations(ca)
else:
    ctx.verify_mode = ssl.CERT_NONE
ctx.minimum_version = ssl.TLSVersion.TLSv1_3
s = ctx.wrap_socket(socket.create_connection(("127.0.0.1", port), timeout=10), server_hostname="kubernetes.default.svc")
s.sendall((f"{method} {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {tok}\r\nConnection: close\r\n\r\n").encode())
buf = b""
s.settimeout(10)
try:
    while True:
        c = s.recv(65536)
        if not c: break
        buf += c
except Exception:
    pass
head, _, body = buf.partition(b"\r\n\r\n")
print(head.split(b" ")[1].decode() + "|" + body.decode(errors="replace")[:300])
PY
}

echo "== 2. a Pod naming no ServiceAccount: default's token, ca.crt and namespace mounted =="
pod sa "" "[\"cat\",\"$SA/token\",\"cat\",\"$SA/namespace\",\"cat\",\"$SA/ca.crt\",\"sleep\",\"600\"]"
SAU="$CREATED_UID"
pn_wait_log "$SAU" "cat $SA/ca.crt=" 120
TOK="$(logline "$SAU" "cat $SA/token")"
case "$TOK" in eyJ*.*.*) ;; *) fail "the mounted token is not a JWT: '$TOK'" ;; esac
expect "the mounted namespace" "$(logline "$SAU" "cat $SA/namespace")" "default"
logline "$SAU" "cat $SA/ca.crt" | tr '|' '\n' >"$D/ca.crt"
[ ! -s "$D/ca.crt" ] || grep -q "BEGIN CERTIFICATE" "$D/ca.crt" || fail "ca.crt is not PEM: $(head -c 200 "$D/ca.crt")"
C="$(claims "$TOK")"
python3 -c 'import json,sys; c=json.loads(sys.argv[1]); assert c["sub"]=="system:serviceaccount:default:default", c; assert c["aud"] in ("nanocloud",["nanocloud"]), c; assert c["exp"]-c["iat"]==3600, c' "$C" \
  || fail "the mounted token's claims: $C"
echo "   token: sub system:serviceaccount:default:default, 1 h; namespace default; ca.crt $( [ -s "$D/ca.crt" ] && echo PEM || echo empty)"

echo "== 3. the token at the API: refused, then allowed by a RoleBinding to default =="
r="$(api_as "$TOK" GET /api/v1/namespaces/default/configmaps)"
expect "before any role" "${r%%|*}" 403
pn_create /apis/rbac.authorization.k8s.io/v1/namespaces/default/roles '{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"Role","metadata":{"name":"cm-read","namespace":"default"},"rules":[{"apiGroups":[""],"resources":["configmaps"],"verbs":["get","list"]}]}'
pn_create /apis/rbac.authorization.k8s.io/v1/namespaces/default/rolebindings '{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"RoleBinding","metadata":{"name":"cm-read","namespace":"default"},"roleRef":{"apiGroup":"rbac.authorization.k8s.io","kind":"Role","name":"cm-read"},"subjects":[{"kind":"ServiceAccount","name":"default","namespace":"default"}]}'
for _ in $(seq 30); do
  r="$(api_as "$TOK" GET /api/v1/namespaces/default/configmaps)"
  [ "${r%%|*}" = 200 ] && break
  sleep 1
done
expect "once bound" "${r%%|*}" 200
echo "   403, then 200 once the RoleBinding names the ServiceAccount"

echo "== 4. automountServiceAccountToken =="
pod noauto '"automountServiceAccountToken":false' "[\"ls\",\"$SA\",\"sleep\",\"600\"]"
pn_wait_log "$CREATED_UID" "ls $SA="
expect "the Pod's false" "$(logline "$CREATED_UID" "ls $SA")" "ERR"
pn_create /api/v1/namespaces/default/serviceaccounts '{"apiVersion":"v1","kind":"ServiceAccount","metadata":{"name":"quiet","namespace":"default"},"automountServiceAccountToken":false}'
pod quiet '"serviceAccountName":"quiet"' "[\"ls\",\"$SA\",\"sleep\",\"600\"]"
pn_wait_log "$CREATED_UID" "ls $SA="
expect "the ServiceAccount's false" "$(logline "$CREATED_UID" "ls $SA")" "ERR"
pod loud '"serviceAccountName":"quiet","automountServiceAccountToken":true' "[\"cat\",\"$SA/token\",\"sleep\",\"600\"]"
pn_wait_log "$CREATED_UID" "cat $SA/token=" 120
LT="$(logline "$CREATED_UID" "cat $SA/token")"
python3 -c 'import json,sys; assert json.loads(sys.argv[1])["sub"]=="system:serviceaccount:default:quiet"' "$(claims "$LT")" \
  || fail "the Pod's true over its ServiceAccount's false: $(claims "$LT")"
echo "   Pod false: none; ServiceAccount false: none; the Pod's true over it: quiet's token"

echo "== 5. a projected serviceAccountToken: audience and expiry =="
pod proj '"volumes":[{"name":"vt","projected":{"sources":[{"serviceAccountToken":{"path":"vault-token","audience":"vault","expirationSeconds":7200}}]}}]' \
  '["cat","/var/run/secrets/tokens/vault-token","sleep","600"]' '"volumeMounts":[{"name":"vt","mountPath":"/var/run/secrets/tokens"}]'
pn_wait_log "$CREATED_UID" "cat /var/run/secrets/tokens/vault-token=" 120
PT="$(logline "$CREATED_UID" "cat /var/run/secrets/tokens/vault-token")"
C="$(claims "$PT")"
python3 -c 'import json,sys; c=json.loads(sys.argv[1]); assert c["aud"] in ("vault",["vault"]), c; assert c["exp"]-c["iat"]==7200, c; assert c["sub"]=="system:serviceaccount:default:default", c' "$C" \
  || fail "the projected token's claims: $C"
echo "   vault-token: aud vault, 2 h"

if [ "${NANOCLOUD_E2E_LONG:-}" = 1 ]; then
  echo "== 6. renewal at 80% of the token's life =="
  pod renew '"volumes":[{"name":"vt","projected":{"sources":[{"serviceAccountToken":{"path":"t","expirationSeconds":600}}]}}]' \
    '["cat","/t/t","sleep","540","cat","/t/t","sleep","600"]' '"volumeMounts":[{"name":"vt","mountPath":"/t"}]'
  RU="$CREATED_UID"
  pn_wait_log "$RU" "cat /t/t=" 120
  for _ in $(seq 600); do
    [ "$(pn_logs "$RU" | grep -c '^cat /t/t=')" -ge 2 ] && break
    sleep 1
  done
  T1="$(pn_logs "$RU" | sed -n 's|^cat /t/t=||p' | sed -n 1p)"
  T2="$(pn_logs "$RU" | sed -n 's|^cat /t/t=||p' | sed -n 2p)"
  [ -n "$T2" ] && [ "$T1" != "$T2" ] || fail "the token was not renewed within 540 s"
  python3 -c 'import json,sys; a,b=json.loads(sys.argv[1]),json.loads(sys.argv[2]); assert b["iat"]-a["iat"]>=470, (a,b)' "$(claims "$T1")" "$(claims "$T2")" \
    || fail "renewed too early: $(claims "$T1") then $(claims "$T2")"
  echo "   a new token at the same path, minted ~480 s after the first"
fi

echo "E2E green: ServiceAccount tokens mounted, honoured at the API, automount and projected tokens as upstream"
