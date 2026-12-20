#!/usr/bin/env bash
# Full-chain E2E for the readiness bridge:
#
#   the probe chain (probe.plan, probe_collect.plan) drives an exec readiness probe through the sandbox runtime's
#   /sandbox-exec/ seam and writes /probe-status/<uid> = live=..;ready=..
#          │  (the verdict, keyed by pod uid)
#          ▼
#   joins that verdict onto the k8s Pod object at
#   /pods/<ns>/<name> by metadata.uid, and the verdict OVERRIDES the pod's
#   Pod's own Ready condition when selecting a Service's endpoints
#          │
#          ▼
#   the pod is ready in / stays out of ready in /endpoint-lists/<ns>/<name>
#
# This is the hop from a probe verdict to endpoint membership.
# All four modules run in ONE runtime over the shared store, so a REAL probe
# flip propagates to endpoints selection — nothing is hand-seeded on
# /probe-status/.
#
# Two pods behind Service default/web (selector app=web), each seeded with a
# k8s Pod object carrying metadata.uid:
#   web-ready  rp_cmd=/bin/true        static Ready condition False
#              → probe flips ready 0→1 → OVERRIDE includes it (proves the probe,
#                not the static field, put it in the endpoint set)
#   web-fail   rp_cmd=/bin/false       static Ready condition True
#              → probe holds ready=0 → OVERRIDE excludes it (proves the probe can
#                pull a statically-ready pod OUT)
#
# Runs UNPRIVILEGED (null sandboxes; exec is the already-shipped seam).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODULES_DIR="$ROOT/target/fluxor/aarch64/modules"

. "$ROOT/scripts/fluxor-env.sh"
# The container runtime, as the packaged sandbox graph states it.
SANDBOX_MODS="$(python3 "$ROOT/scripts/support/sandbox-block.py" mods "$NC_GRAPHS/debian/fluxor-sandbox.yaml")"
SANDBOX_WIRE="$(python3 "$ROOT/scripts/support/sandbox-block.py" wire "$NC_GRAPHS/debian/fluxor-sandbox.yaml")"
if [ -z "${FLUXOR_RUNTIME:-}" ]; then
  FLUXOR_RUNTIME="$(nc_fluxor_runtime "$ROOT")"
fi

command -v fluxor >/dev/null || { echo "FAIL: fluxor CLI not on PATH (cargo install --locked --path ../fluxor/tools)"; exit 1; }
for f in "$FLUXOR_RUNTIME" \
         "$MODULES_DIR/workload_effect.fmod" \
         ; do
  [ -e "$f" ] || { echo "FAIL: missing $f (fluxor modules build --target bcm2712)"; exit 1; }
done

D="$(mktemp -d /tmp/nc-probe-ep-e2e-XXXXXX)"
trap 'rm -rf "$D"' EXIT
fail() { echo "FAIL: $1"; tail -25 "$D/run.log" 2>/dev/null || true; exit 1; }

# Append one put record to the store's durable log (same wire the store writes:
# [rev:u64][op:u8=1][key_len:u16][val_len:u32][key][val]). Single-writer here —
# no flock, because nothing else has the file open (the runtime is not running).
store_put() { # store_put <key> <value>
  python3 - "$D/store.log" "$1" "$2" <<'PY'
import struct, sys, os
path, key, val = sys.argv[1], sys.argv[2].encode(), sys.argv[3].encode()
fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
with os.fdopen(fd, "r+b") as f:
    data = f.read()
    p, last = 0, 0
    while p + 15 <= len(data):
        rev, op, kl, vl = struct.unpack("<QBHI", data[p:p+15])
        if p + 15 + kl + vl > len(data):
            break
        last, p = rev, p + 15 + kl + vl
    f.truncate(p)
    f.seek(0, 2)
    f.write(struct.pack("<QBHI", last + 1, 1, len(key), len(val)) + key + val)
    f.flush(); os.fsync(f.fileno())
PY
}

store_last() { # store_last <key>  — last-writer value of a key in the log
  python3 - "$D/store.log" "$1" <<'PY'
import struct, sys
data = open(sys.argv[1], "rb").read()
want = sys.argv[2].encode()
p, out = 0, None
while p + 15 <= len(data):
    rev, op, kl, vl = struct.unpack("<QBHI", data[p:p+15])
    if p + 15 + kl + vl > len(data):
        break
    k = data[p+15:p+15+kl]; v = data[p+15+kl:p+15+kl+vl]
    if k == want:
        out = v if op == 1 else None
    p += 15 + kl + vl
print(out.decode() if out is not None else "")
PY
}

store_history() { # store_history <key> — every value ever put, one per line
  python3 - "$D/store.log" "$1" <<'PY'
import struct, sys
data = open(sys.argv[1], "rb").read()
want = sys.argv[2].encode()
p = 0
while p + 15 <= len(data):
    rev, op, kl, vl = struct.unpack("<QBHI", data[p:p+15])
    if p + 15 + kl + vl > len(data):
        break
    k = data[p+15:p+15+kl]; v = data[p+15+kl:p+15+kl+vl]
    if k == want and op == 1:
        print(v.decode(errors="replace"))
    p += 15 + kl + vl
PY
}

echo "== 1. compose the full-chain graph (+ the sandbox runtime + the probe chain + the endpoints chain) =="
cat > "$D/graph.yaml" <<'YAML'
# Full-chain readiness-bridge fixture: the
# pod-lifecycle pipeline plus the endpoints reconciler, all over the one store.
target: linux
tick_us: 1000
# The node's net provider: the sandbox block's `wl` gives it workloads'
# addresses (`addr_ctl`), and an httpGet or tcpSocket probe dials through it.
platform:
  net: {}
scheduler:
  accept_cycles: true
modules:
${SANDBOX_MODS}
  # Liveness/readiness probes are PARAMS (probe.plan, probe_collect.plan):
  # per-probe state at /probe-rt-<l|r>/<uid> (its due/deadline arm the timer),
  # exec attempts over the /sandbox-exec/ seam, verdicts at /probe-status/.
  - name: pb_spec
    type: store_source
    prefix: "/pod-probes/"
    flat: 1
    paths: "lp_cmd,rp_cmd,sp_cmd"
  - name: pb_seed_l
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe.plan"
      params: { pipeline: sd_l, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe.plan"
      params: { pipeline: sd_l, param: plan }
  - name: pb_seed_r
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe.plan"
      params: { pipeline: sd_r, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe.plan"
      params: { pipeline: sd_r, param: plan }
  - name: pb_tl
    type: store_source
    prefix: "/probe-rt-l/"
    flat: 1
    ints: "inflight,due,deadline,seq,fails,oks,verdict"
    now: 1
    due: "due,deadline"
    related: "/pod-probes/!flat:lp_cmd,lp_period#,lp_timeout#,lp_fail#,lp_succ#,lp_delay#;/sandbox-status/!flat:state;/probe-rt-s/!flat:seq,verdict#"
    watch: "/pod-probes/,/sandbox-status/,/probe-rt-"
  - name: pb_tl_rt
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe.plan"
      params: { pipeline: tk_l, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe.plan"
      params: { pipeline: tk_l, param: plan }
    key_prefix: "/probe-rt-l/"
  - name: pb_tl_res
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe.plan"
      params: { pipeline: sm_res, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe.plan"
      params: { pipeline: sm_res, param: plan }
  - name: pb_tl_out
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe.plan"
      params: { pipeline: sm_out, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe.plan"
      params: { pipeline: sm_out, param: plan }
  - name: pb_tl_req
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe.plan"
      params: { pipeline: sm_req, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe.plan"
      params: { pipeline: sm_req, param: plan }
  - name: pb_tr
    type: store_source
    prefix: "/probe-rt-r/"
    flat: 1
    ints: "inflight,due,deadline,seq,fails,oks,verdict"
    now: 1
    due: "due,deadline"
    related: "/pod-probes/!flat:rp_cmd,rp_period#,rp_timeout#,rp_fail#,rp_succ#,rp_delay#;/sandbox-status/!flat:state;/probe-rt-s/!flat:seq,verdict#"
    watch: "/pod-probes/,/sandbox-status/,/probe-rt-"
  - name: pb_tr_rt
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe.plan"
      params: { pipeline: tk_r, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe.plan"
      params: { pipeline: tk_r, param: plan }
    key_prefix: "/probe-rt-r/"
  - name: pb_tr_res
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe.plan"
      params: { pipeline: sm_res, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe.plan"
      params: { pipeline: sm_res, param: plan }
  - name: pb_tr_out
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe.plan"
      params: { pipeline: sm_out, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe.plan"
      params: { pipeline: sm_out, param: plan }
  - name: pb_tr_req
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe.plan"
      params: { pipeline: sm_req, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe.plan"
      params: { pipeline: sm_req, param: plan }
  - name: pb_res
    type: store_source
    prefix: "/sandbox-exec-result/"
    paths: "."
  - name: pb_get
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe_collect.plan"
      params: { pipeline: cl_get, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe_collect.plan"
      params: { pipeline: cl_get, param: plan }
    flat: 1
    ints: "inflight,fails,oks,verdict,fail_n,succ_n"
  - name: pb_dreq
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe_collect.plan"
      params: { pipeline: cl_req, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe_collect.plan"
      params: { pipeline: cl_req, param: plan }
  - name: pb_dres
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe_collect.plan"
      params: { pipeline: cl_res, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe_collect.plan"
      params: { pipeline: cl_res, param: plan }
  - name: pb_dout
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe_collect.plan"
      params: { pipeline: cl_out, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe_collect.plan"
      params: { pipeline: cl_out, param: plan }
  - name: pb_fold
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe_collect.plan"
      params: { pipeline: cl_fold, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe_collect.plan"
      params: { pipeline: cl_fold, param: plan }
  - name: pb_pods
    type: store_source
    prefix: "/pod-probes/"
    related: "/probe-rt-l/!flat:seq,verdict#;/probe-rt-r/!flat:seq,verdict#;/probe-rt-s/!flat:seq,verdict#"
    watch: "/probe-rt-"
  - name: pb_pub
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe_collect.plan"
      params: { pipeline: pub, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe_collect.plan"
      params: { pipeline: pub, param: plan }
    key_prefix: "/probe-status/"
  - name: pb_gone
    type: store_source
    prefix: "/probe-status/"
    unless: "/pod-probes/"
  - name: pb_gone_e
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe_collect.plan"
      params: { pipeline: gone, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/probe_collect.plan"
      params: { pipeline: gone, param: plan }
    key_prefix: "/probe-status/"
  - name: pj_source
    type: store_source
    prefix: "/pod-specs/"
    flat: 1
    paths: "cmd,rootfs,iso,net,tasks,graph,image,args,env,workdir,cpu,mem,eph,pod"
    related: "/pod-resolved/:rootfs,cmd,env,workdir,user,user!uidnum;/pod-specs/:ruid,rgid,nonroot,cfgerr,gate#,dns;/pod-init/~:done#;/sandbox-status/:state"
    watch: "/pod-"
  - name: pj_sandbox
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_project.plan"
      params: { pipeline: art, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_project.plan"
      params: { pipeline: art, param: plan }
    key_prefix: "/"
  - name: pj_runtime
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_project.plan"
      params: { pipeline: rt, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_project.plan"
      params: { pipeline: rt, param: plan }
    key_prefix: "/pod-runtime/"
  - name: pj_msource
    type: store_source
    prefix: "/pod-specs/"
    flat: 1
    paths: "cmd,rootfs,iso,net,tasks,graph,image,args,env,workdir,cpu,mem,eph,pod,envok"
    # `envok`: the workload image pack pod_resolve checked the Pod's env
    # against (no sandbox before it names the pack resolved). Its config
    # error (pod_resolve's) and its sandbox's state, at the numbers pj_source
    # reads them.
    related: "/pod-resolved/:rootfs;/pod-specs/:ruid,rgid,nonroot,cfgerr;/pod-init/~:done#;/sandbox-status/:state"
    watch: "/pod-resolved/"
  - name: pj_metal
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_project.plan"
      params: { pipeline: mtl, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_project.plan"
      params: { pipeline: mtl, param: plan }
    key_prefix: "/"
  # ── image: a reference resolved to a rootfs and an argv ──────────────
  - name: pi_source
    type: store_source
    prefix: "/pod-specs/"
    flat: 1
    paths: "image,image!reg,image!repo,image!tag,image!pin,image!ikey,rootfs,cmd,pull,pod,args"
    watch: "/image-digests/,/image-rootfs/,/image-config/,/image-pull-failed/"
  - name: pi_requests
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_image.plan"
      params: { pipeline: rq, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_image.plan"
      params: { pipeline: rq, param: plan }
    key_prefix: "/image-requests/"
  - name: pi_digest
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_image.plan"
      params: { pipeline: ad, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_image.plan"
      params: { pipeline: ad, param: plan }
    key_prefix: "/image-digests/"
    flat: 1
    paths: "digest,refused"
  - name: pi_rootfs
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_image.plan"
      params: { pipeline: ar, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_image.plan"
      params: { pipeline: ar, param: plan }
    # The rootfs read, or the Pod's event when its image cannot be had.
    key_prefix: "/"
    flat: 1
    paths: "state,path"
  - name: pi_config
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_image.plan"
      params: { pipeline: ac, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_image.plan"
      params: { pipeline: ac, param: plan }
    # The config read, or the pull's failure (/image-pull-failed/).
    key_prefix: "/"
    flat: 1
    paths: "entrypoint!argv,cmd!argv,env,workdir,user,fails,code,why"
  - name: pi_resolved
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_image.plan"
      params: { pipeline: rs, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_image.plan"
      params: { pipeline: rs, param: plan }
    # The resolution, or the Pod's event while its pull is failing.
    key_prefix: "/"
  # ── lifecycle ────────────────────────────────────────────────────────
  - name: pl_source
    type: store_source
    prefix: "/pod-runtime/"
    flat: 1
    ints: "kill_phase,kill_deadline,backoff_until,run_started,paused_since,restarts,was_terminal"
    now: 1
    due: "kill_deadline,backoff_until"
    related: "/pod-specs/:cmd,desired,restart,rootfs,graph,grace#;/sandbox-status/:state,code;/probe-status/:live;/sandboxes/:cmd;/pod-init/~:failed"
    watch: "/pod-specs/,/sandbox-status/,/probe-status/,/sandboxes/"
  - name: pl_runtime
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_lifecycle.plan"
      params: { pipeline: st, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_lifecycle.plan"
      params: { pipeline: st, param: plan }
    key_prefix: "/pod-runtime/"
  - name: pl_kill
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_effect.plan"
      params: { pipeline: kl, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_effect.plan"
      params: { pipeline: kl, param: plan }
    key_prefix: "/sandbox-kill/"
  - name: pl_sandbox
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_effect.plan"
      params: { pipeline: sb, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_effect.plan"
      params: { pipeline: sb, param: plan }
    key_prefix: "/sandboxes/"
    # The phase only: the record is the project chain's, and a lifecycle
    # record still in flight when the prune removed it must not bring it back.
    merge_existing: 1
  - name: pl_metal
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_effect.plan"
      params: { pipeline: mt, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_effect.plan"
      params: { pipeline: mt, param: plan }
    key_prefix: "/metal-sandboxes/"
    merge_existing: 1
  - name: pl_status
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_effect.plan"
      params: { pipeline: st, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_effect.plan"
      params: { pipeline: st, param: plan }
    key_prefix: "/pod-lifecycle-status/"
  - name: pl_events
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_effect.plan"
      params: { pipeline: ev, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_effect.plan"
      params: { pipeline: ev, param: plan }
    key_prefix: "/events/"
  # ── prune ────────────────────────────────────────────────────────────
  - name: pr_source
    type: store_source
    prefix: "/pod-runtime/"
    related: "/sandbox-status/!flat:state;/metal-sandboxes/!flat:graph"
    watch: "/pod-specs/,/sandbox-status/"
  - name: pr_exists
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_project.plan"
      params: { pipeline: ak, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_project.plan"
      params: { pipeline: ak, param: plan }
    key_prefix: "/pod-specs/"
  - name: pr_drop
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_project.plan"
      params: { pipeline: pr, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/pod_project.plan"
      params: { pipeline: pr, param: plan }
    key_prefix: "/"
    # A live sandbox's delete ask edits its record, never recreates one the
    # prune (or its runner) already removed.
    merge_existing: 1
  # Endpoints is PARAMS: Services JOIN the namespace's Pods with the label
  # selector as the join predicate and the probe runner's readiness overriding
  # the static field; the Pod is read for its grace, its node for its zone,
  # and the row it has for its generation and its drain ->
  # /endpoint-rows/<ns>/<svc>/<pod> = ip=…;state=…;zone=…;node=…;gen=…;af=…;
  # uid=…[;at=…;grace=…]; a row whose Pod is gone drains (terminating, 30 s)
  # and expires; and list_children over the rows materialises
  # /endpoint-lists/<ns>/<svc> = "<pod>=<value>,…" — the fold the consumers
  # parse (cluster_dns takes the ready ones). Params from
  # modules/app/_chronicle/endpoints.plan (the rows) and endpoints_doc.plan
  # (the fold). (The API's documents are the packaged graph's; not here.)
  - name: ep_pairs
    type: store_scan
    # store_scan: a joined Pod past the stack (a real template) is read whole
    # on the heap, or it would match no selector.
    prefix: "/services/"
    paths: "spec.selector"
    join: "/pods/"
    join_scoped: 2
    join_match: "metadata.labels:spec.selector"
    join_paths: "status.conditions[type=Ready].status,status.podIP,metadata.uid,spec.nodeName,metadata.deletionTimestamp"
    watch: "/pods/,/probe-status/,/pod-probes/,/nodes/"
  - name: ep_probe
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/endpoints.plan"
      params: { pipeline: ak, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/endpoints.plan"
      params: { pipeline: ak, param: plan }
    key_prefix: "/probe-status/"
    flat: 1
    paths: "ready"
  # A readiness probe declared on this node with no verdict yet: not ready.
  - name: ep_declared
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/endpoints.plan"
      params: { pipeline: dl, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/endpoints.plan"
      params: { pipeline: dl, param: plan }
    key_prefix: "/pod-probes/"
    flat: 1
    paths: "rp_cmd"
  # The Pod, for its grace: the deleter's deletionGracePeriodSeconds, else
  # the spec's terminationGracePeriodSeconds (else 30 s, decided in the plan).
  - name: ep_pod
    # store_stamped: its small heap reads a Pod past a record (a real
    # template) whole, where a plain store_effect is refused.
    type: store_stamped
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/endpoints.plan"
      params: { pipeline: pd, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/endpoints.plan"
      params: { pipeline: pd, param: plan }
    key_prefix: "/pods/"
    ints: "spec.terminationGracePeriodSeconds,metadata.deletionGracePeriodSeconds"
  # Its node, for its zone (`topology.kubernetes.io/zone`).
  - name: ep_node
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/endpoints.plan"
      params: { pipeline: nd, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/endpoints.plan"
      params: { pipeline: nd, param: plan }
    key_prefix: "/nodes/"
    paths: "metadata.labels.\"topology.kubernetes.io/zone\""
  # The slice as it stands: its generation, and the drain it may be in.
  - name: ep_prev
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/endpoints.plan"
      params: { pipeline: pv, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/endpoints.plan"
      params: { pipeline: pv, param: plan }
    key_prefix: "/endpoint-rows/"
    flat: 1
    paths: "ip,state,uid,at"
    ints: "gen,grace"
  # The slice decided; `wall: 2` hands the plan the moment now, recorded as
  # `at=` when a drain begins.
  - name: ep_slices
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/endpoints.plan"
      params: { pipeline: sl, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/endpoints.plan"
      params: { pipeline: sl, param: plan }
    key_prefix: "/endpoint-rows/"
    wall: 2
  - name: ep_sl_source
    type: store_source
    prefix: "/endpoint-rows/"
    flat: 1
    paths: "ip,state,zone,node,gen,af,uid,at,grace"
    related: "/services/^1!json:metadata.name,spec.selector"
    watch: "/pods/,/services/"
  - name: ep_podexists
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/endpoints.plan"
      params: { pipeline: ex, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/endpoints.plan"
      params: { pipeline: ex, param: plan }
    key_prefix: "/pods/"
  # A gone Pod's slice drains (terminating, the moment now, 30 s unless a
  # grace is recorded); a gone Service's goes.
  - name: ep_collect
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/endpoints.plan"
      params: { pipeline: pr, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/endpoints.plan"
      params: { pipeline: pr, param: plan }
    key_prefix: "/endpoint-rows/"
    wall: 2
  # The drain's end: a slice's `at` plus its `grace` arms the timer; the
  # record arrives with now past it and ttl.plan deletes the slice. Nothing
  # polls. A moment of another boot is re-based to the grace's length.
  - name: ep_expiry_src
    type: store_source
    prefix: "/endpoint-rows/"
    flat: 1
    ints: "at!due+grace"
    now: 1
    due: "at!due+grace"
  - name: ep_expire
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/ttl.plan"
      params: { pipeline: ex, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/ttl.plan"
      params: { pipeline: ex, param: plan }
    key_prefix: "/endpoint-rows/"
  - name: ep_svcs
    type: store_source
    prefix: "/services/"
    paths: "spec.selector"
    list_children: "/endpoint-rows/"
    child_sep: "/"
    watch: "/endpoint-rows/"
  - name: ep_write
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/endpoints_doc.plan"
      params: { pipeline: dc, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/endpoints_doc.plan"
      params: { pipeline: dc, param: plan }
    key_prefix: "/endpoint-lists/"
  # A deleted Service's /endpoint-lists/ fold goes with it (its rows are
  # pruned above).
  - name: ep_docs
    type: store_source
    rev: 1
    prefix: "/endpoint-lists/"
    related: "/services/:metadata.name"
    watch: "/services/"
  - name: ep_gone
    type: store_effect
    decision:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/endpoints_doc.plan"
      params: { pipeline: gn, stage: y }
    plan:
      build: "@plan_compiler"
      from: "@NC_ROOT@/modules/app/_chronicle/endpoints_doc.plan"
      params: { pipeline: gn, param: plan }
    key_prefix: "/endpoint-lists/"

wiring:
${SANDBOX_WIRE}
  - from: pb_spec.record_out
    to: pb_seed_l.request_in
  - from: pb_seed_l.response_out
    to: pb_seed_r.request_in
  - from: pb_tl.record_out
    to: pb_tl_rt.request_in
  - from: pb_tl_rt.response_out
    to: pb_tl_res.request_in
  - from: pb_tl_res.response_out
    to: pb_tl_out.request_in
  - from: pb_tl_out.response_out
    to: pb_tl_req.request_in
  - from: pb_tr.record_out
    to: pb_tr_rt.request_in
  - from: pb_tr_rt.response_out
    to: pb_tr_res.request_in
  - from: pb_tr_res.response_out
    to: pb_tr_out.request_in
  - from: pb_tr_out.response_out
    to: pb_tr_req.request_in
  - from: pb_res.record_out
    to: pb_get.request_in
  - from: pb_get.response_out
    to: pb_dreq.request_in
  - from: pb_dreq.response_out
    to: pb_dres.request_in
  - from: pb_dres.response_out
    to: pb_dout.request_in
  - from: pb_dout.response_out
    to: pb_fold.request_in
  - from: pb_pods.record_out
    to: pb_pub.request_in
  - from: pb_gone.record_out
    to: pb_gone_e.request_in
  - from: pj_source.record_out
    to: pj_sandbox.request_in
  - from: pj_sandbox.response_out
    to: pj_runtime.request_in
  - from: pj_msource.record_out
    to: pj_metal.request_in
  - from: pi_source.record_out
    to: pi_requests.request_in
  - from: pi_requests.response_out
    to: pi_digest.request_in
  - from: pi_digest.response_out
    to: pi_rootfs.request_in
  - from: pi_rootfs.response_out
    to: pi_config.request_in
  - from: pi_config.response_out
    to: pi_resolved.request_in
  - from: pl_source.record_out
    to: pl_runtime.request_in
  - from: pl_runtime.response_out
    to: pl_kill.request_in
  - from: pl_kill.response_out
    to: pl_sandbox.request_in
  - from: pl_sandbox.response_out
    to: pl_metal.request_in
  - from: pl_metal.response_out
    to: pl_status.request_in
  - from: pl_status.response_out
    to: pl_events.request_in
  - from: pr_source.record_out
    to: pr_exists.request_in
  - from: pr_exists.response_out
    to: pr_drop.request_in
  - from: ep_pairs.record_out
    to: ep_probe.request_in
  - from: ep_probe.response_out
    to: ep_declared.request_in
  - from: ep_declared.response_out
    to: ep_pod.request_in
  - from: ep_pod.response_out
    to: ep_node.request_in
  - from: ep_node.response_out
    to: ep_prev.request_in
  - from: ep_prev.response_out
    to: ep_slices.request_in
  - from: ep_sl_source.record_out
    to: ep_podexists.request_in
  - from: ep_podexists.response_out
    to: ep_collect.request_in
  - from: ep_expiry_src.record_out
    to: ep_expire.request_in
  - from: ep_svcs.record_out
    to: ep_write.request_in
  - from: ep_docs.record_out
    to: ep_gone.request_in
YAML
# The runtime block, spliced in, and the checkout the programs build from
# (the heredoc above is quoted).
python3 - "$D/graph.yaml" "$SANDBOX_MODS" "$SANDBOX_WIRE" "$ROOT" <<'PY'
import sys
p, mods, wire, root = sys.argv[1:5]
s = open(p).read().replace("${SANDBOX_MODS}", mods).replace("${SANDBOX_WIRE}", wire)
open(p, "w").write(s.replace("@NC_ROOT@", root))
PY
nc_build_workload "$ROOT" "$D/graph.yaml" "$D/node.img" "$D"

echo "== 2. materialize a sleeper bundle + seed the service, pods, and pod-specs =="
mkdir -p "$D/slp"

# Service selects app=web.
store_put "/services/default/web" '{"metadata":{"name":"web"},"spec":{"selector":{"app":"web"}}}'

# web-ready: readiness /bin/true (flips 0->1). Static Ready condition seeded False,
# so inclusion can ONLY come from the probe override.
store_put "/pods/default/web-ready" '{"metadata":{"name":"web-ready","uid":"pod-ready","labels":{"app":"web"}},"status":{"podIP":"10.0.0.7","conditions":[{"type":"Ready","status":"False"}]}}'
store_put "/pod-specs/pod-ready" "cmd=/bin/sleep 60;desired=running"
store_put "/pod-probes/pod-ready" "rp_cmd=/bin/true;rp_period=1;rp_timeout=2;rp_fail=1;rp_succ=1"

# web-fail: readiness /bin/false (holds ready=0). Static Ready condition seeded
# TRUE, so exclusion can ONLY come from the probe override pulling it out.
store_put "/pods/default/web-fail" '{"metadata":{"name":"web-fail","uid":"pod-fail","labels":{"app":"web"}},"status":{"podIP":"10.0.0.8","conditions":[{"type":"Ready","status":"True"}]}}'
store_put "/pod-specs/pod-fail" "cmd=/bin/sleep 60;desired=running"
store_put "/pod-probes/pod-fail" "rp_cmd=/bin/false;rp_period=1;rp_timeout=2;rp_fail=1;rp_succ=1"

echo "== 3. run the pipeline (sandbox launch + probe cadence ~1s) =="
FLUXOR_LOG="${FLUXOR_LOG:-warn}" timeout 10 "$FLUXOR_RUNTIME" \
  --image "$D/node.img" $(nc_node_roots "$D") --allow-null-sandboxes >"$D/run.log" 2>&1 || true

echo "== 4. the probe chain produced a REAL readiness flip on web-ready =="
PR="$(store_last /probe-status/pod-ready)"
[ "$PR" = "live=1;ready=1" ] || fail "pod-ready should be live=1;ready=1, got '$PR'"
store_history /probe-status/pod-ready | head -1 | grep -q 'ready=0' \
  || fail "pod-ready readiness should have STARTED at 0 (proves itself via the probe)"
echo "   /probe-status/pod-ready: ready 0 -> 1"

PF="$(store_last /probe-status/pod-fail)"
case "$PF" in
  *ready=0) echo "   /probe-status/pod-fail: ready held at 0 (/bin/false)";;
  *) fail "pod-fail readiness should be held at 0, got '$PF'";;
esac

echo "== 5. the bridge: endpoints reflect the PROBE verdict, not the static field =="
EP="$(store_last /endpoint-lists/default/web)"
# web-ready: static=false but probe=1 → ready.  web-fail: static=true but probe=0 → notready.
# web-ready was notready (gen 1) until its probe passed: ready is gen 2.
[ "$EP" = "web-fail=ip=10.0.0.8;state=notready;zone=;node=;gen=1;af=4;uid=pod-fail;grace=30000,web-ready=ip=10.0.0.7;state=ready;zone=;node=;gen=2;af=4;uid=pod-ready;grace=30000" ] \
  || fail "endpoints should be web-fail notready and web-ready ready (probe override in AND out), got '$EP'"
echo "   /endpoint-lists/default/web: $EP"

echo "== 6. web-ready APPEARED only after the probe passed (disappear->appear) =="
# Every written endpoints doc: web-ready must not have been present before its
# probe flipped (static ready=false kept it out); the final doc contains it.
if store_history /endpoint-lists/default/web | grep -q 'web-fail=ip=10.0.0.8;state=ready'; then
  fail "web-fail must NEVER be a ready endpoint (its readiness probe fails)"
fi
store_history /endpoint-lists/default/web | tail -1 | grep -q 'web-ready=ip=10.0.0.7;state=ready;' \
  || fail "web-ready must be in the final endpoint set once its probe passed"
echo "   web-fail never ready; web-ready ready on the flip"

echo "== E2E green: readiness bridge closed — a real probe flip reaches Service endpoints via metadata.uid join =="
