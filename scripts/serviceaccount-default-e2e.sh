#!/usr/bin/env bash
# Live E2E: every namespace has a `default` ServiceAccount, driven with
# kubectl against the packaged control plane (sa_token.plan).
#
#   1. the namespaces the cluster starts with have one
#   2. a namespace created through the API gains one
#   3. deleted, it is made again
#   4. a deleted namespace's goes with it, and is not made again
#   5. its token, minted through the TokenRequest API, is the
#      ServiceAccount's identity at the API
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
. "$ROOT/scripts/fluxor-env.sh"
if [ -z "${FLUXOR_RUNTIME:-}" ]; then
  FLUXOR_RUNTIME="$(nc_fluxor_runtime "$ROOT")"
fi
command -v fluxor >/dev/null || { echo "FAIL: fluxor CLI not on PATH"; exit 1; }
command -v kubectl >/dev/null || { echo "FAIL: kubectl not found"; exit 1; }

D="$(mktemp -d /tmp/nc-sadflt-XXXXXX)"
fail() { echo "FAIL: $1"; tail -15 "$D/run.log" 2>/dev/null | grep -v "MON_\|kvw\]\|port 53" || true; exit 1; }
. "$ROOT/scripts/support/kplane.sh"
cleanup() { kplane_down; if [ -n "${KEEP:-}" ]; then echo "kept: $D"; else rm -rf "$D"; fi; }
trap cleanup EXIT

has_default() { k -n "$1" get serviceaccount default -o jsonpath='{.metadata.name}/{.metadata.namespace}' 2>/dev/null | grep -qx "default/$1"; }

echo "== 0. the control plane, joined =="
kplane_up

echo "== 1. the namespaces the cluster starts with =="
for ns in $(k get namespaces -o jsonpath='{.items[*].metadata.name}'); do
  kplane_until 30 "namespace $ns has no default ServiceAccount" has_default "$ns"
done
echo "   $(k get namespaces -o jsonpath='{.items[*].metadata.name}'): each has default"

echo "== 2. a new namespace =="
k create namespace team-a >/dev/null || fail "create team-a"
kplane_until 30 "team-a has no default ServiceAccount" has_default team-a
uid1="$(k -n team-a get serviceaccount default -o jsonpath='{.metadata.uid}')"
[ -n "$uid1" ] || fail "team-a's default ServiceAccount has no uid"
[ -n "$(k -n team-a get serviceaccount default -o jsonpath='{.metadata.creationTimestamp}')" ] \
  || fail "team-a's default ServiceAccount has no creationTimestamp"
echo "   team-a: default ($uid1)"

echo "== 3. deleted, it is made again =="
k -n team-a delete serviceaccount default --wait=false >/dev/null || fail "delete team-a/default"
uid2=""
for _ in $(seq 60); do
  uid2="$(k -n team-a get serviceaccount default -o jsonpath='{.metadata.uid}' 2>/dev/null || true)"
  [ -n "$uid2" ] && [ "$uid2" != "$uid1" ] && break
  uid2=""
  sleep 0.5
done
[ -n "$uid2" ] || fail "team-a's default ServiceAccount was not made again"
echo "   team-a: default again ($uid2, a new uid)"

echo "== 4. a deleted namespace =="
# Its ServiceAccount goes with its contents and is not made again: once the
# namespace is gone, nothing of it is left.
k create namespace team-b >/dev/null || fail "create team-b"
kplane_until 30 "team-b has no default ServiceAccount" has_default team-b
k delete namespace team-b --wait=false >/dev/null || fail "delete team-b"
kplane_until 60 "team-b was not deleted" sh -c "! kubectl --kubeconfig $KC get namespace team-b >/dev/null 2>&1"
sleep 6
! has_default team-b || fail "a deleted namespace was given a default ServiceAccount"
[ -z "$(k get serviceaccounts -A -o jsonpath='{range .items[?(@.metadata.namespace=="team-b")]}{.metadata.name}{end}')" ] \
  || fail "team-b's ServiceAccounts outlived it"
echo "   team-b deleted: its default ServiceAccount went with it, not made again"

echo "== 5. its token at the API =="
tok="$(k -n team-a create token default --duration=10m)" || fail "TokenRequest for team-a/default"
# The joined kubeconfig, its user swapped for the token: refused until a
# role is bound to the ServiceAccount, then allowed.
cp "$KC" "$D/kc-sa"
kubectl --kubeconfig "$D/kc-sa" config set-credentials sa --token="$tok" >/dev/null
kubectl --kubeconfig "$D/kc-sa" config set-context --current --user=sa >/dev/null
ksa() { kubectl --kubeconfig "$D/kc-sa" --request-timeout=20s "$@"; }
out="$(ksa -n team-a get configmaps 2>&1 || true)"
case "$out" in *Forbidden*|*forbidden*) ;; *) fail "the token before any role: $out" ;; esac
k -n team-a create role cm-read --verb=get,list --resource=configmaps >/dev/null || fail "create role"
k -n team-a create rolebinding cm-read --role=cm-read --serviceaccount=team-a:default >/dev/null || fail "create rolebinding"
kplane_until 30 "the token was not allowed once its role was bound: $(ksa -n team-a get configmaps 2>&1)" ksa -n team-a get configmaps
out="$(ksa -n team-b get configmaps 2>&1 || true)"
case "$out" in *Forbidden*|*forbidden*|*NotFound*) ;; *) fail "the token outside its role's namespace: $out" ;; esac
who="system:serviceaccount:team-a:default (forbidden, then allowed by a RoleBinding to it)"
echo "   team-a/default's token: $who"

echo "E2E green: a default ServiceAccount in every namespace, made again when deleted, gone with its namespace; its token is its identity"
