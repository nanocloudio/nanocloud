#!/usr/bin/env bash
# Live E2E for the fluxor-native nanocloud applet:
# the `nanocloud` command is a cli-applet whose LOGIC is a PIC fmod
# (modules/app/nanocloud_cli), dispatching verbs (status, get, describe,
# create, apply, delete, scale, help, …) over the `cli` host surface
# (cli_in/cli_out). It reads argv, writes output to stdout, latches an exit
# code, and returns Done so the run-to-completion CLI exits.
#
# Every verb here runs `--offline`: the applet is a stopped node's replica of
# the store, in its state directory. The verbs that need the node's graph
# running (`join`, `token`, `logs`, `exec`) are refused offline, and a verb
# without `--offline` is refused until the applet can reach a node's API.
# Run as `fluxor exec nanocloud -- <cmd>` (busybox symlink → `nanocloud <cmd>`).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
. "$ROOT/scripts/fluxor-env.sh"
MODULES_DIR="$ROOT/target/fluxor/aarch64/modules"
GRAPH="$NC_GRAPHS/debian/fluxor-cli.yaml"

if [ -z "${FLUXOR_RUNTIME:-}" ]; then
  FLUXOR_RUNTIME="$(nc_fluxor_runtime "$ROOT")"
fi

command -v fluxor >/dev/null || { echo "FAIL: fluxor CLI not on PATH"; exit 1; }
for f in "$FLUXOR_RUNTIME" "$MODULES_DIR/nanocloud_cli.fmod" "$GRAPH"; do
  [ -e "$f" ] || { echo "FAIL: missing $f (fluxor modules build --target bcm2712)"; exit 1; }
done

D="$(mktemp -d /tmp/nc-cli-e2e-XXXXXX)"
trap 'rm -rf "$D"' EXIT
fail() { echo "FAIL: $1"; echo "--- got ---"; cat "$D/out.txt" 2>/dev/null; exit 1; }

echo "== 1. seed a control-plane store: 2 nodes, 1 deployment, 1 replicaset, 3 pods =="
python3 - "$D/store.log" <<'PY'
import struct, os
def rec(f,rev,k,v): f.write(struct.pack("<QBHI",rev,1,len(k),len(v))+k+v)
with open(os.sys.argv[1],"wb") as f:
    rec(f,1,b"/nodes/node-1",b"ready=1"); rec(f,2,b"/nodes/node-2",b"ready=1")
    rec(f,3,b"/deployments.apps/default/web",b'{"metadata":{"name":"web"},"spec":{"replicas":3,"template":{"spec":{"containers":[{"image":"nginx"}]}}}}')
    rec(f,4,b"/replicasets.apps/default/web",b"replicas=3;owner=web")
    rec(f,5,b"/pods/default/web-0",b"image=nginx;node=node-1")
    rec(f,6,b"/pods/default/web-1",b"image=nginx;node=node-2")
    rec(f,7,b"/pods/default/web-2",b"image=nginx;node=node-1")
    # a sandbox's captured stdout/stderr + a terminal status (what the sandbox runtime
    # publishes by draining the workload READ op) — for the `logs` verb.
    rec(f,8,b"/sandbox-logs/pod-uid-1",b"starting nginx\nready\n")
    rec(f,9,b"/sandbox-status/pod-uid-1",b"state=exited;code=0")
    # a CA cert (what the device chain publishes) — for the `ca` verb.
    rec(f,10,b"/ca-cert",b"3082deadbeefca")
    # networkpolicy + its enforcement status, a PVC, a device — for policy/volume/get.
    rec(f,11,b"/networkpolicies/default/allow-web",b'{"metadata":{"name":"allow-web"},"spec":{"podSelector":{}}}')
    rec(f,12,b"/np-status/netpolicy",b"enforced=1;rules=3;generation=7")
    rec(f,13,b"/persistentvolumeclaims/default/data",b'{"metadata":{"name":"data"},"spec":{"resources":{"requests":{"storage":"1Gi"}}}}')
    rec(f,14,b"/devices.nanocloud.io/default/sensor1",b'{"metadata":{"name":"sensor1"},"spec":{"kind":"sensor"}}')
    # Pods to pause (one with annotations already) — for pause/resume.
    rec(f,15,b"/pods/default/sleeper",b'{"metadata":{"name":"sleeper","namespace":"default"},"spec":{"containers":[{"name":"c","image":"i"}]}}')
    rec(f,16,b"/pods/default/annot",b'{"metadata":{"name":"annot","namespace":"default","annotations":{"a.b/c":"d"}},"spec":{}}')
    # A log whose tail was trimmed: 6 bytes written ("abcdef"), "cdef" kept.
    rec(f,17,b"/sandbox-logs/pod-uid-2",b"cdef")
    rec(f,18,b"/sandbox-log-n/pod-uid-2",b"6")
    rec(f,19,b"/sandbox-status/pod-uid-2",b"state=exited;code=0")
PY

echo "== 2. build config + module table (cli stack expands cli_in/cli_out) =="
# The applet runs as this node's replica of the store, in its state
# directory: the seeded host log is imported through the replica's log.
nc_cli_graph "$D" "$D/cli.yaml" || fail "the CLI did not render"
nc_build_workload "$ROOT" "$D/cli.yaml" "$D/node.img"

raw() { # raw <expected-exit> <args...>: the applet's argv as given
  local want="$1"; shift
  local rc=0
  env -C "$D" "$FLUXOR_RUNTIME" --image "$D/node.img" \
    -- "$@" >"$D/out.txt" 2>/dev/null </dev/null || rc=$?
  [ "$rc" = "$want" ] || fail "nanocloud $* — exit $rc, want $want"
}
run() { # run <expected-exit> <verb> <args...>: the verb, run --offline
  local want="$1" verb="$2"; shift 2
  raw "$want" "$verb" --offline "$@"
}

echo "== 3. nanocloud status =="
run 0 status
grep -qE "nodes:[[:space:]]+2"       "$D/out.txt" || fail "status nodes"
grep -qE "deployments:[[:space:]]+1" "$D/out.txt" || fail "status deployments"
grep -qE "pods:[[:space:]]+5"        "$D/out.txt" || fail "status pods"
sed 's/^/   /' "$D/out.txt"

echo "== 4. nanocloud get pods =="
run 0 get pods
for name in web-0 web-1 web-2; do grep -qx "$name" "$D/out.txt" || fail "get pods missing $name"; done
sed 's/^/   /' "$D/out.txt"

echo "== 5. nanocloud get nodes =="
run 0 get nodes
grep -qx "node-1" "$D/out.txt" && grep -qx "node-2" "$D/out.txt" || fail "get nodes"

echo "== 6. nanocloud get pods default/web-0 (single object's fields) =="
run 0 get pods default/web-0
grep -q "image=nginx" "$D/out.txt" || fail "get single object fields"
sed 's/^/   /' "$D/out.txt"

echo "== 7. nanocloud delete pods default/web-1 (a store mutation) =="
run 0 delete pods default/web-1
grep -q "deleted" "$D/out.txt" || fail "delete report"
# the mutation persists to the durable log → a fresh get no longer lists web-1.
run 0 get pods
grep -qx "web-1" "$D/out.txt" && fail "web-1 still present after delete"
grep -qx "web-0" "$D/out.txt" || fail "web-0 wrongly removed"
echo "   web-1 deleted; web-0, web-2 remain"

echo "== 8. nanocloud scale deployments default/web 5 (read-modify-write) =="
run 0 scale deployments default/web 5
grep -q "scaled to 5" "$D/out.txt" || fail "scale report"
run 0 get deployments default/web
grep -q '"replicas":5' "$D/out.txt" || fail "scale did not set replicas=5"
grep -q '"image":"nginx"' "$D/out.txt" || fail "scale dropped the image field"
echo "   replicas=2 -> 5 (image preserved)"

API_JSON='{"metadata":{"name":"api"},"spec":{"replicas":2,"template":{"spec":{"containers":[{"image":"httpd"}]}}}}'
echo "== 9. nanocloud create deployments default/api (a new store object) =="
run 0 create deployments default/api "$API_JSON"
grep -q "created" "$D/out.txt" || fail "create report"
run 0 get deployments
grep -qx "api" "$D/out.txt" || fail "created object not listed"
grep -qx "web" "$D/out.txt" || fail "existing object dropped"
# create is not idempotent — a second create of the same key fails.
run 1 create deployments default/api "$API_JSON"
grep -q "already exists" "$D/out.txt" || fail "second create should report already exists"
echo "   created default/api; re-create refused"

echo "== 10. nanocloud apply (upsert): configured for existing, created for new =="
API_JSON5='{"metadata":{"name":"api"},"spec":{"replicas":5,"template":{"spec":{"containers":[{"image":"httpd"}]}}}}'
run 0 apply deployments default/api "$API_JSON5"
grep -q "configured" "$D/out.txt" || fail "apply of existing should be configured"
run 0 get deployments default/api
grep -q '"replicas":5' "$D/out.txt" || fail "apply did not replace the object"
run 0 apply services default/svc '{"metadata":{"name":"svc"},"spec":{"clusterIP":"10.0.0.1"}}'
grep -q "created" "$D/out.txt" || fail "apply of new object should be created"
echo "   apply upserted default/api (replicas=5) and created default/svc"

echo "== 11. nanocloud describe deployments default/web (labelled read) =="
run 0 describe deployments default/web
grep -qE "^Name:[[:space:]]+web"         "$D/out.txt" || fail "describe Name header"
grep -qE "^Namespace:[[:space:]]+default" "$D/out.txt" || fail "describe Namespace header"
grep -q '"image":"nginx"'                 "$D/out.txt" || fail "describe should include the body"
sed 's/^/   /' "$D/out.txt"

echo "== 12. the verbs that need the node's graph running are refused --offline =="
for v in "logs pod-uid-1" "logs -f pod-uid-1" "exec pod-uid-1 -- /bin/echo hi" "exec -it pod-uid-1 -- /bin/sh" "token builder default" "join 6d1f0b9a83c24e57a0e9b3c1d47f2a68 3f9c2e71a8d04b65c1e9f7a23b8d5c04e6a1f92d7b3c8e05a4d6f1b29c7e3a80"; do
  # shellcheck disable=SC2086
  set -- $v
  run 1 "$@"
  grep -qx "error: $1 needs the node's graph running, and does not run --offline" "$D/out.txt" \
    || fail "nanocloud $v --offline was not refused as the guide says"
done
[ -z "$(nc_replica_get "$D" /sandbox-exec/pod-uid-1/cli)" ] || fail "a refused exec still wrote its request"
[ -z "$(nc_replica_get "$D" /tty/pod-uid-1/cli/ctl)" ] || fail "a refused exec -it still opened a terminal"
[ -z "$(nc_replica_get "$D" /token-req/cli)" ] || fail "a refused token still asked for one"
echo "   logs, logs -f, exec, exec -it, token and join refused offline, nothing written"

echo "== 13. a verb without --offline is refused, naming --offline =="
raw 1 status
grep -q "^error: status: .*--offline" "$D/out.txt" || fail "an online status was not refused: $(cat "$D/out.txt")"
raw 1 get pods --node 127.0.0.1:7443 --kubeconfig /nonexistent
grep -q "^error: get: .*--offline" "$D/out.txt" || fail "an online get was not refused: $(cat "$D/out.txt")"
raw 1 join --node 127.0.0.1:7443 6d1f0b9a83c24e57a0e9b3c1d47f2a68 3f9c2e71a8d04b65c1e9f7a23b8d5c04e6a1f92d7b3c8e05a4d6f1b29c7e3a80
grep -q "^error: join: .*--offline" "$D/out.txt" || fail "an online join was not refused: $(cat "$D/out.txt")"
raw 1 status --offline --node
grep -qx "error: --node needs <host>:<port>" "$D/out.txt" || fail "--node with no value: $(cat "$D/out.txt")"
raw 1 status --offline --kubeconfig
grep -qx "error: --kubeconfig needs a file" "$D/out.txt" || fail "--kubeconfig with no value: $(cat "$D/out.txt")"
# The flags may stand anywhere after the verb, and take their values.
raw 0 get --node 10.0.0.1:7443 pods --offline --kubeconfig=/nonexistent
grep -qx "web-0" "$D/out.txt" || fail "get with its flags spread: $(cat "$D/out.txt")"
echo "   online verbs refused; flags taken anywhere after the verb"

echo "== 16. nanocloud ca (cluster CA certificate, published by the device chain) =="
run 0 ca
grep -q "3082deadbeefca" "$D/out.txt" || fail "ca did not print the CA cert: got '$(cat "$D/out.txt")'"
echo "   ca: $(cat "$D/out.txt")"

echo "== 18. store-native admin verbs: diagnostics / policy / volume / config / get devices =="
run 0 diagnostics
grep -q "control-plane store: reachable" "$D/out.txt" || fail "diagnostics missing health line"
# A one-voter group: replica 0 votes, no learners, and leads.
grep -qE "^  store members: +voters=0 learners=- leader=0$" "$D/out.txt" \
  || fail "diagnostics store members row: $(cat "$D/out.txt")"
grep -qE "pods +4" "$D/out.txt" || fail "diagnostics wrong pod count: $(cat "$D/out.txt")"
run 0 policy
grep -q "allow-web" "$D/out.txt" || fail "policy did not list networkpolicies"
grep -q "enforced=1;rules=3" "$D/out.txt" || fail "policy did not show the enforcement status"
run 0 volume
grep -q "data" "$D/out.txt" || fail "volume did not list the PVC"
run 0 config
grep -q "offline" "$D/out.txt" || fail "config output wrong"
run 0 get devices
grep -qx "sensor1" "$D/out.txt" || fail "get devices did not list sensor1"
run 0 get networkpolicies
grep -qx "allow-web" "$D/out.txt" || fail "get networkpolicies did not list allow-web"
echo "   diagnostics/policy/volume/config/devices/networkpolicies all served from the store"

echo "== 19. nanocloud bundle export (dump every object as key\\tjson lines) =="
run 0 bundle export
grep -q "/pods/default/web-0	" "$D/out.txt" || fail "bundle export missing a pod: $(head -3 "$D/out.txt")"
grep -q "/deployments.apps/default/web	" "$D/out.txt" || fail "bundle export missing the deployment"
grep -q "/ca-cert" "$D/out.txt" && fail "bundle export should only dump resource objects, not /ca-cert"
echo "   exported $(wc -l < "$D/out.txt") objects"

echo "== 20. nanocloud watch <resource> (stream a listing; kubectl get -w semantics) =="
# watch runs until killed; time-box it and assert it emitted the initial snapshot.
timeout 4 env -C "$D" "$FLUXOR_RUNTIME" \
  --image "$D/node.img" -- watch pods --offline </dev/null >"$D/watch.txt" 2>/dev/null || true
grep -q "^---- pods ----" "$D/watch.txt" || fail "watch did not emit a snapshot header: $(cat "$D/watch.txt")"
grep -qx "web-0" "$D/watch.txt" || fail "watch snapshot missing web-0"
echo "   watch streamed the pods snapshot"

echo "== 21. nanocloud bundle apply (round-trip: export | apply into a fresh store) =="
env -C "$D" "$FLUXOR_RUNTIME" --image "$D/node.img" \
  -- bundle export --offline </dev/null >"$D/bundle.txt" 2>/dev/null || true
D2="$(mktemp -d /tmp/nc-cli-restore-XXXXXX)"; trap 'rm -rf "$D" "$D2"' EXIT
# A fresh node: its own replica, its own store.
nc_cli_graph "$D2" "$D2/cli.yaml" || fail "the second CLI did not render"
nc_build_workload "$ROOT" "$D2/cli.yaml" "$D2/node.img"
env -C "$D2" "$FLUXOR_RUNTIME" --image "$D2/node.img" \
  -- bundle apply --offline <"$D/bundle.txt" >"$D2/apply.txt" 2>/dev/null || true
grep -q "applied [1-9]" "$D2/apply.txt" || fail "bundle apply did not apply objects: $(cat "$D2/apply.txt")"
# the restored store now serves the same pods.
env -C "$D2" "$FLUXOR_RUNTIME" --image "$D2/node.img" \
  -- get pods --offline </dev/null >"$D2/pods.txt" 2>/dev/null || true
grep -qx "web-0" "$D2/pods.txt" || fail "restored store missing web-0: $(cat "$D2/pods.txt")"
echo "   $(cat "$D2/apply.txt" | tr -d '\n') → restored store serves web-0"

echo "== 21b. nanocloud pause|resume: the Pod's nanocloud.io/paused annotation, or one sandbox's ask =="
run 0 pause default/sleeper
grep -q 'pod "default/sleeper" paused' "$D/out.txt" || fail "pause sleeper"
run 0 get pods default/sleeper
grep -q '"nanocloud.io/paused":"true"' "$D/out.txt" || fail "sleeper not annotated"
run 0 pause default/annot
run 0 get pods default/annot
grep -q '"annotations":{"nanocloud.io/paused":"true","a.b/c":"d"}' "$D/out.txt" || fail "annot's annotations: $(cat "$D/out.txt")"
run 0 resume default/annot
run 0 get pods default/annot
grep -q '"annotations":{"a.b/c":"d"}' "$D/out.txt" || fail "resume kept or lost the wrong annotations: $(cat "$D/out.txt")"
run 1 pause default/nope
run 0 pause pod-uid-1
[ "$(nc_replica_get "$D" /sandbox-pause/pod-uid-1)" = "pause" ] || fail "pause <sandbox id> did not ask the sandbox"
run 0 resume pod-uid-1
[ "$(nc_replica_get "$D" /sandbox-pause/pod-uid-1)" = "resume" ] || fail "resume <sandbox id> did not ask the sandbox"
echo "   pause/resume <ns/name> (the annotation, others kept), <sandbox id> (/sandbox-pause/)"

echo "== 21c. large objects are read, written and bundled whole, never cut =="
# A ConfigMap of ~6 KiB: past the 4 KiB a value buffer holds, the 2 KiB an
# answer buffer holds and the 1 KiB argv once took.
BIG="$(python3 -B -c 'print("{\"apiVersion\":\"v1\",\"kind\":\"ConfigMap\",\"metadata\":{\"name\":\"big\",\"namespace\":\"default\"},\"data\":{\"blob\":\"" + "x" * 6144 + "\"}}")')"
run 0 apply configmaps default/big "$BIG"
grep -q 'configmaps "default/big" created' "$D/out.txt" || fail "apply of a 6 KiB object: $(head -c 200 "$D/out.txt")"
run 0 get configmaps default/big
[ "$(cut -f2- "$D/out.txt")" = "$BIG" ] || fail "get did not print the 6 KiB object whole ($(wc -c <"$D/out.txt") bytes)"
run 0 describe configmaps default/big
tail -n 1 "$D/out.txt" | grep -qxF "$BIG" || fail "describe did not print the 6 KiB object whole"
run 0 bundle export
grep -qxF "/configmaps/default/big	$BIG" "$D/out.txt" || fail "bundle export cut or left out the 6 KiB object"
# An argv past what cli_in carries is refused at launch, not cut.
HUGE="$(python3 -B -c 'print("{" + "x" * 70000 + "}")')"
rc=0
# (The runtime says so and then does not exit: the timeout ends it.)
timeout 30 env -C "$D" "$FLUXOR_RUNTIME" --image "$D/node.img" -- apply configmaps default/huge --offline "$HUGE" \
  >"$D/out.txt" 2>"$D/err.txt" </dev/null || rc=$?
[ "$rc" != 0 ] || fail "a 70 KB argv was taken"
grep -q "more than the 65536 bytes" "$D/err.txt" || fail "a 70 KB argv was not refused by name: $(tail -3 "$D/err.txt")"
echo "   6 KiB object applied, read, described and exported whole; a 70 KB argv refused at launch"

echo "== 21d. bundle apply streams any length and refuses a line it cannot write =="
D3="$(mktemp -d /tmp/nc-cli-bundle-XXXXXX)"; trap 'rm -rf "$D" "$D2" "$D3"' EXIT
nc_cli_graph "$D3" "$D3/cli.yaml" || fail "the third CLI did not render"
nc_build_workload "$ROOT" "$D3/cli.yaml" "$D3/node.img"
apply3() { # apply3 <expected-exit> <bundle-file>
  local rc=0
  env -C "$D3" "$FLUXOR_RUNTIME" --image "$D3/node.img" -- bundle apply --offline \
    <"$2" >"$D3/out.txt" 2>/dev/null || rc=$?
  [ "$rc" = "$1" ] || fail "bundle apply <$2 — exit $rc, want $1: $(cat "$D3/out.txt")"
}
get3() { env -C "$D3" "$FLUXOR_RUNTIME" --image "$D3/node.img" -- get --offline "$@" </dev/null 2>/dev/null; }
# 200 objects (past the 8 KiB the bundle once held whole), the big one
# among them, the last line with no newline.
python3 -B - "$D3/many.txt" "$BIG" <<'PY'
import sys
out, big = sys.argv[1], sys.argv[2]
with open(out, "w") as f:
    for i in range(200):
        f.write(f'/configmaps/default/cm-{i:03d}\t{{"apiVersion":"v1","kind":"ConfigMap","metadata":{{"name":"cm-{i:03d}","namespace":"default"}}}}\n')
    f.write(f"/configmaps/default/big\t{big}")
PY
apply3 0 "$D3/many.txt"
grep -qx "applied 201 objects" "$D3/out.txt" || fail "bundle apply of 201 lines: $(cat "$D3/out.txt")"
[ "$(get3 configmaps | grep -c '^cm-')" = 200 ] || fail "the 200 small objects were not all applied"
[ "$(get3 configmaps default/big | cut -f2-)" = "$BIG" ] || fail "the big object was not applied whole"
# A line that is not <key><TAB><json>: refused by its number, the lines
# before it written.
printf '/configmaps/default/ok-1\t{"kind":"ConfigMap"}\nno tab here\n/configmaps/default/ok-2\t{}\n' >"$D3/bad.txt"
apply3 1 "$D3/bad.txt"
grep -qx "error: line 2: not a bundle line (<key><TAB><json>); 1 objects applied before it" "$D3/out.txt" \
  || fail "a malformed line: $(cat "$D3/out.txt")"
get3 configmaps | grep -qx "ok-1" || fail "the line before the malformed one was not written"
get3 configmaps | grep -qx "ok-2" && fail "the line after the malformed one was written"
# A key longer than the store holds.
python3 -B -c 'print("/configmaps/default/" + "k" * 300 + "\t{}")' >"$D3/longkey.txt"
apply3 1 "$D3/longkey.txt"
grep -q "^error: line 1: the key is longer than the store holds" "$D3/out.txt" || fail "a long key: $(cat "$D3/out.txt")"
# An object past the store's largest (3 MiB), and a line past the longest
# a key and such an object make.
python3 -B -c 'import sys; sys.stdout.write("/configmaps/default/huge\t{" + "x" * (3 * 1024 * 1024 + 16) + "}\n")' >"$D3/longline.txt"
apply3 1 "$D3/longline.txt"
grep -q "^error: line 1: the object is larger than the store holds (3 MiB)" "$D3/out.txt" || fail "a 3 MiB object: $(cat "$D3/out.txt")"
python3 -B -c 'import sys; sys.stdout.write("/configmaps/default/huge\t{" + "x" * (3 * 1024 * 1024 + 512) + "}\n")' >"$D3/longline.txt"
apply3 1 "$D3/longline.txt"
grep -q "^error: line 1: longer than the store's largest object (3 MiB)" "$D3/out.txt" || fail "a long line: $(cat "$D3/out.txt")"
echo "   201 lines streamed (one of 6 KiB); malformed line, long key and 3 MiB line each refused by number"

echo "== 22. errors: unknown command / resource exit non-zero; help exits 0 =="
raw 0 help
grep -q "commands:" "$D/out.txt" || fail "help output"
raw 0
grep -q "commands:" "$D/out.txt" || fail "no verb lists the verbs"
raw 1 bogus
grep -q "unknown command" "$D/out.txt" || fail "bogus should report unknown command"
run 1 get widgets
grep -q "unknown resource" "$D/out.txt" || fail "get widgets should report unknown resource"
run 1 create pods default/bad "not json"
grep -q "must be a JSON object" "$D/out.txt" || fail "create with a non-JSON body should be rejected"

echo "== E2E green: the nanocloud CLI runs as a fluxor cli-applet (dispatch = PIC fmod logic) =="
