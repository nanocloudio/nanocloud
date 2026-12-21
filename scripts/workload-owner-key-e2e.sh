#!/usr/bin/env bash
# Live E2E: a graph-backed Pod whose own `key_vault` is kept under its
# owner's key (`seal: owner`) runs only once the node agent has given the
# vault that key.
#
# The workload's graph is the composer's (`fluxor build --emit=workload`):
# for the owner-sealed vault it wires `Caller(k) -> key_vault.seal_in`, a lane
# from the workload's creator. workload_effect finds that lane in the graph
# it CREATEs, derives the owner's key from the node's own vault (the HMAC
# tag of its `nanocloud/owner-key` over the owner's uid), and once the
# CREATE answers writes it on the lane (`workload::LANE [k, FROM_CALLER]`),
# before START. Until the key arrives the vault answers every labelled op
# RETRY; owner_key_probe (modules/fixtures) asks it for a labelled key, again
# each time the vault steps it, and logs `[okp] ready` once it is served.
#
# A graph not built as a workload's — encoded by hand, its owner-sealed vault
# with no lane to its `seal_in` — is refused at its CREATE (-22), never run
# with a vault that cannot open.
#
# PASS = the first Pod's sandbox is running and its probe logged
# `[okp] ready` (no `[okp] error`); the second's sandbox failed -22 with
# workload_effect naming the missing lane.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
. "$ROOT/scripts/fluxor-env.sh"
if [ -z "${FLUXOR_RUNTIME:-}" ]; then
  FLUXOR_RUNTIME="$(nc_fluxor_runtime "$ROOT")"
fi
command -v fluxor >/dev/null || { echo "FAIL: fluxor CLI not on PATH"; exit 1; }
D="$(mktemp -d /tmp/nc-owner-key-XXXXXX)"
trap 'rm -rf "$D"' EXIT
fail() { echo "FAIL: $1"; tail -30 "$D/run.log" 2>/dev/null || true; exit 1; }

store_put() { # store_put <key> <value> — one put into the store's durable log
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
store_last() { # store_last <key>
  python3 - "$D/store.log" "$1" <<'PY'
import struct, sys
data = open(sys.argv[1], "rb").read(); want = sys.argv[2].encode(); p, out = 0, None
while p + 15 <= len(data):
    rev, op, kl, vl = struct.unpack("<QBHI", data[p:p+15])
    if p + 15 + kl + vl > len(data): break
    k = data[p+15:p+15+kl]; v = data[p+15+kl:p+15+kl+vl]
    if k == want: out = v if op == 1 else None
    p += 15 + kl + vl
print(out.decode() if out is not None else "")
PY
}

echo "== 1. the workload's graph: owner_key_probe beside its own vault, kept under its owner's key =="
cat >"$D/okey.yaml" <<'YAML'
target: linux
tick_us: 1000
modules: []
wiring: []
workloads:
  - modules:
      - name: okp
        type: owner_key_probe
      - name: key_vault
        seal: owner
YAML
(cd "$ROOT" && fluxor build "$D/okey.yaml" --emit=workload -o "$D/wimg" >"$D/wbuild.log" 2>&1) \
  || { cat "$D/wbuild.log"; fail "fluxor build --emit=workload"; }
python3 - "$D/wimg/graph.flxa" <<'PY' || fail "the composed graph wires no lane from its creator to the vault's seal_in"
import struct, sys
b = open(sys.argv[1], "rb").read()
assert b[:4] == b"FLXG", b[:4]
mods, edges = struct.unpack_from("<HH", b, 6)
p = 36 + 2 * mods
p += (-p) % 4
# A module record (fluxor_contracts::graph): [len u32][flags u8][domain u8]
# [fault_policy u8][0][name_hash u32][step_deadline_us u32][burst_us u32]
# [cadence_earliest_ms u32][cadence_latest_ms u32] then its params, aligned
# to 4. An edge record is 28 bytes, its endpoints first.
hashes = []
for _ in range(mods):
    n = struct.unpack_from("<I", b, p)[0]
    hashes.append(struct.unpack_from("<I", b, p + 8)[0])
    p += n + (-n) % 4
def fnv(s):
    h = 0x811c9dc5
    for c in s:
        h = ((h ^ c) * 0x01000193) & 0xffffffff
    return h
vault = hashes.index(fnv(b"key_vault"))
lanes = [b[p + 28 * i:p + 28 * (i + 1)] for i in range(edges)]
# Caller (kind 4) -> New(vault) (kind 0), input 1 (seal_in).
assert any(e[0] == 4 and e[4] == 0 and e[5] == 1 and struct.unpack_from("<H", e, 6)[0] == vault
           for e in lanes), lanes
PY
echo "   graph.flxa: Caller(k) -> key_vault.seal_in"

echo "== 2. the kubelet graph, with a node vault and owner_key_probe packed for workloads =="
GRAPH="$D/graph.yaml"
python3 - "$NC_GRAPHS/debian/fluxor-podlifecycle.yaml" "$GRAPH" <<'PY'
import sys
g = open(sys.argv[1]).read()
anchor = "\nmodules:\n"
assert g.count(anchor) == 1
# The node's own vault: where workload_effect keeps the key the owners'
# keys are made from.
g = g.replace(anchor, anchor + "  - name: key_vault\n    seal: none\n", 1)
open(sys.argv[2], "w").write(g + "\nworkload_modules:\n  - owner_key_probe\n")
PY
nc_build_workload "$ROOT" "$GRAPH" "$D/node.img" "$D"

echo "== 3. the graphs the node is given, and two pods =="
FLXA="$(python3 -c 'import sys;print(open(sys.argv[1],"rb").read().hex())' "$D/wimg/graph.flxa")"
store_put "/graphs.nanocloud.io/okey" "{\"apiVersion\":\"nanocloud.io/v1\",\"kind\":\"Graph\",\"metadata\":{\"name\":\"okey\"},\"spec\":{\"flxa\":\"$FLXA\"}}"
# By hand: the same two modules, the vault kept under its owner's key, no lane.
BARE="$(python3 "$ROOT/scripts/support/flxa.py" owner_key_probe key_vault:6=2)"
store_put "/graphs.nanocloud.io/bare" "{\"apiVersion\":\"nanocloud.io/v1\",\"kind\":\"Graph\",\"metadata\":{\"name\":\"bare\"},\"spec\":{\"flxa\":\"$BARE\"}}"
store_put "/pod-specs/ok-key"  "graph=okey;desired=running;restart=never;grace=0"
store_put "/pod-specs/ok-bare" "graph=bare;desired=running;restart=never;grace=0"

echo "== 4. run =="
FLUXOR_LOG="${FLUXOR_LOG:-info}" timeout 8 "$FLUXOR_RUNTIME" \
  --image "$D/node.img" $(nc_node_roots "$D") >"$D/run.log" 2>&1 || true

echo "== 5. verify =="
st="$(store_last /sandbox-status/ok-key)"
case "$st" in state=running*) echo "   sandbox ok-key: $st" ;; *) fail "ok-key's sandbox should be running, got '$st'" ;; esac
grep -aq '\[okp\] error' "$D/run.log" && fail "the probe's vault refused it: $(grep -a '\[okp\]' "$D/run.log" | head -3)"
grep -aq '\[okp\] ready' "$D/run.log" \
  || fail "the workload's vault never took its owner's key: $(grep -a '\[okp\]' "$D/run.log" | head -3)"
echo "   $(grep -a -o '\[okp\] ready.*' "$D/run.log" | head -1)  (its vault holds its owner's key)"
st2="$(store_last /sandbox-status/ok-bare)"
case "$st2" in *state=failed*code=-22*) echo "   sandbox ok-bare: $st2" ;; *) fail "ok-bare should have been refused -22, got '$st2'" ;; esac
grep -aq "CREATE refused by the owner's key lanes: -22" "$D/run.log" \
  || fail "workload_effect did not say why ok-bare was refused"
echo "   workload_effect: CREATE refused by the owner's key lanes: -22"

echo "== E2E green: a workload's vault kept under its owner's key takes that key over its creator's lane before it runs, and a graph with no such lane is refused =="
