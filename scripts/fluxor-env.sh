# Shared fluxor environment for the nanocloud e2e scripts. Sourced, not run.
#
# Two jobs, both anchoring the e2es to the production delivery path:
#
#  1. Runtime resolution — `fluxor sync` materialises the fluxor-linux
#     runtime into the CONSUMING project's tree at
#     <project>/target/<host-triple>/release/fluxor-linux
#     (https://github.com/nanocloudio/.github/blob/master/standards/packaging/dependencies.md#dep-update-vs-sync).
#     That synced path is the only
#     runtime the e2es use; nothing here reads ~/.fluxor/registry.
#
#  2. Workload assembly — `fluxor build <app.fluxor.toml>` emits the
#     workload package (workload.json + per-target graph.yaml,
#     resources.json, node.img) under
#     <project>/target/fluxor/<name>/. That flat triple is exactly what
#     `fluxor publish package` publishes and `fluxor agent commit
#     --package` commits, and its node.img is what the runtime boots.
#     The e2es boot the runtime off the package's image,
#     so the artifact set under test is the one production ships — not
#     a hand-assembled pair of low-level blob commands.

NC_HOST_TRIPLE="${NC_HOST_TRIPLE:-aarch64-unknown-linux-gnu}"

# ── The graphs as they ship ──────────────────────────────────────────
#
# The graphs under packaging/ give every program as a build step (`build:
# "@plan_compiler"` from its .plan, `"@rd_assembler"` from its .rd). What
# ships, boots on the rig and runs here is each graph LOWERED: those steps
# replaced by the bytes they build and nothing else changed
# (scripts/support/lower_graphs.py), under $NC_GRAPHS/debian/ and
# $NC_GRAPHS/rig/. An e2e reads its graph from there, so it runs the bytes
# the deb carries. Lowering again is a no-op unless a graph, a source it
# builds from or the lock moved; the steps themselves are cached by input.
NC_GRAPHS="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/target/nanocloud/graphs"
export NC_GRAPHS
# nc_lower_graphs: bring $NC_GRAPHS up to date with packaging/.
nc_lower_graphs() {
  local root
  root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
  python3 -B "$root/scripts/support/lower_graphs.py" "$root" "$NC_GRAPHS" \
    "$root"/packaging/debian/fluxor-*.yaml "$root"/packaging/rig/*.yaml
}
# nc_program <plan> <pipeline> [<stage>] [<param>]
#   The program `@plan_compiler` builds, as hex: one build step, built exactly
#   as a graph's is (and cached with them), for a test that hands a program to
#   something other than a graph (`chronicle decide`). Fails, naming the plan
#   and why, when it does not compile.
nc_program() {
  local root dir ps
  root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
  mkdir -p "$root/target/nanocloud"
  dir="$(mktemp -d "$root/target/nanocloud/program-XXXXXX")"
  ps="pipeline: $2${3:+, stage: $3}${4:+, param: $4}"
  printf 'target: linux\nmodules:\n  - name: p\n    type: decision\n    program:\n      build: "@plan_compiler"\n      from: "%s"\n      params: { %s }\nwiring: []\n' \
    "$1" "$ps" >"$dir/graph.yaml"
  if ! fluxor build "$dir/graph.yaml" --emit=graph -o "$dir/out.yaml" >/dev/null 2>"$dir/err"; then
    grep -v '^\s*$' "$dir/err" >&2
    rm -rf "$dir"
    return 1
  fi
  python3 -c 'import sys, yaml; print(yaml.safe_load(open(sys.argv[1]))["modules"][0]["program"]["hex"])' "$dir/out.yaml"
  rm -rf "$dir"
}
if ! nc_lower_graphs; then
  echo "fluxor-env: the graphs under packaging/ did not lower (is the fluxor CLI synced?)" >&2
  return 1 2>/dev/null || exit 1
fi

# The environment variables the runtime does not read (an ERE, anchored by
# the caller): each setting is a `fluxor-linux` flag (`--state-dir`,
# `--mount-root`, `--run-dir`, `--instance`, `--plan`, `--cgroup-root`,
# `--proc-allow`, …), a graph-declared `trust_store` (the CA bundle), or has
# no equivalent. A unit or environment file setting one has a setting
# silently dropped.
NC_RETIRED_RUNTIME_ENV='FLUXOR_(STORE_DIR|STATE_DIR|MOUNT_ROOT|RUN_DIR|INSTANCE|PLAN|TUNABLE_DIR|NET_POLICY_DRYRUN|FACTS_DIR|HOST_CGROUP_ROOT|PARAM_STORE|DRAIN_MS|PROC_[A-Z_]+|EXEC|EXEC_LOG_STDERR|CA_BUNDLE)='

# What a `capabilities.add` may grant: every capability nanocloud's Pod API
# names (podres.rs `pr_cap_number`), as the `rooted` privilege profile's
# ceiling (packaging/debian/privilege-rooted.conf; scripts/rooted/service-unit-e2e.sh holds
# the two equal).
NC_CAP_CEILING="CHOWN,DAC_OVERRIDE,DAC_READ_SEARCH,FOWNER,FSETID,KILL,SETGID,SETUID,SETPCAP,LINUX_IMMUTABLE,NET_BIND_SERVICE,NET_BROADCAST,NET_ADMIN,NET_RAW,IPC_LOCK,IPC_OWNER,SYS_MODULE,SYS_RAWIO,SYS_CHROOT,SYS_PTRACE,SYS_PACCT,SYS_ADMIN,SYS_BOOT,SYS_NICE,SYS_RESOURCE,SYS_TIME,SYS_TTY_CONFIG,MKNOD,LEASE,AUDIT_WRITE,AUDIT_CONTROL,SETFCAP,MAC_OVERRIDE,MAC_ADMIN,SYSLOG,WAKE_ALARM,BLOCK_SUSPEND,AUDIT_READ,PERFMON,BPF,CHECKPOINT_RESTORE"

# nc_rooted_identity_flags
#   The identities a runtime an e2e starts as root splits root across, as a
#   `rooted` node's (packaging/debian/privilege-rooted.conf): the providers
#   run as `nanocloud-provider` and the secret holders as `nanocloud-secret`;
#   the runtime itself drops to this user's identity, so the run's files
#   stay this user's.
nc_rooted_identity_flags() {
  printf -- '--service-user=%s:%s --provider-user=nanocloud-provider --secret-provider-user=nanocloud-secret\n' \
    "$(id -u)" "$(id -g)"
}

# nc_root_runtime_flags <source-root>...
#   The fluxor-linux flags of a runtime an e2e starts as root: a `rooted`
#   node's identities (nc_rooted_identity_flags). The workload provider
#   (`nanocloud-provider`, holding no file capability) mounts workload roots
#   and volumes only from beneath its source roots, which it must be able to
#   traverse: each root named is given to the provider's group. Image trees
#   are built under `<first source root>/rootfs` (the runtime's
#   `--tree-root`, made by the spawner, never pre-made), which the e2e's
#   `/config/image` `rootfs=` names. No null sandbox is allowed, as on a node,
#   and the same capability ceiling. Needs the node's accounts
#   (nc_node_users says how).
nc_root_runtime_flags() {
  local d
  nc_node_users || return 1
  for d in "$@"; do
    sudo -n chgrp nanocloud-provider "$d" && sudo -n chmod g+rx "$d" \
      || { echo "FAIL: cannot give $d to nanocloud-provider's group (no node accounts?)" >&2; return 1; }
    printf -- '--workload-source-root=%s ' "$d"
  done
  printf -- '--tree-root=%s/rootfs --workload-cap-ceiling=%s %s\n' \
    "$1" "$NC_CAP_CEILING" "$(nc_rooted_identity_flags)"
}

# nc_node_roots <dir>
#   The roots a runtime an e2e starts unprivileged serves its workloads
#   from, under <dir>: the volume provider's mount root (made here: the
#   provider refuses a missing or unwritable one) and the tree root image
#   layers are unpacked into (the spawner's to make). The defaults, under
#   /var/lib/fluxor, are root's, as a node's packaging makes them.
nc_node_roots() {
  mkdir -p "$1/mnt" || return 1
  printf -- '--mount-root=%s/mnt --tree-root=%s/trees\n' "$1" "$1"
}

# nc_node_users
#   Whether this host has the accounts a runtime started as root splits root
#   across: a `rooted` node's providers' (`nanocloud-provider`) and secret
#   holders' (`nanocloud-secret`).
#   A runtime started as root refuses to share them with its own identity,
#   so an e2e that starts one as root needs them, as the package's `rooted`
#   profile creates them. Says how to make them when they are missing.
nc_node_users() {
  local u missing=""
  for u in nanocloud-provider nanocloud-secret; do
    id -u "$u" >/dev/null 2>&1 || missing="$missing $u"
  done
  [ -z "$missing" ] && return 0
  echo "this host has no node accounts ($missing ): run \`sudo packaging/debian/nanocloud-layout.sh accounts rooted\` in nanocloud" >&2
  return 1
}

# nc_fluxor_runtime <project-root>
#   Print the synced runtime path, running `fluxor sync` once if it is
#   not materialised yet. Fails (non-zero, message on stderr) if sync
#   cannot produce it.
nc_fluxor_runtime() {
  local root="$1"
  local rt="$root/target/$NC_HOST_TRIPLE/release/fluxor-linux"
  if [ ! -e "$rt" ]; then
    (cd "$root" && fluxor sync >/dev/null 2>&1) || true
  fi
  if [ ! -e "$rt" ]; then
    echo "FAIL: fluxor-linux not materialised at $rt (run 'fluxor sync' in $root)" >&2
    return 1
  fi
  printf '%s\n' "$rt"
}

# nc_build_workload <project-root> <graph.yaml> <node.img-out> [<store-dir>]
#   Assemble the graph's runnable blobs through the production package
#   path: write a minimal workload source manifest referencing the
#   graph, run `fluxor build` on it (which emits the committed package —
#   workload.json/resources.json/graph.yaml — and builds
#   node.img per target through the same cores), then stage the image
#   where the caller wants it. The throwaway
#   package directory is removed afterwards so parallel e2e runs never
#   collide under target/fluxor/.
#
#   With <store-dir> (absolute, at most 96 bytes), the graph's store is
#   fluxor's `store` module, composed in front of its modules (nc_store_graph)
#   and durable on <store-dir>/store.log — the log an e2e seeds and reads
#   back. A packaged graph names no store of its own: the node it is a part
#   of composes one.
#
#   A node's own paths are the image's directory's (nc_node_paths): the
#   workloads' roots (owner_fs `root`) and the vault's disk image.
nc_build_workload() {
  local root="$1" graph="$2" image_out="$3" store="${4:-}"
  local stem base mdir name
  base="$(basename "$graph")"
  stem="${base%.*}"
  name="e2e-${stem}-$$"
  mdir="$(mktemp -d "${TMPDIR:-/tmp}/nc-workload-XXXXXX")"
  # Absolute graph path: the manifest may live outside the tree.
  case "$graph" in
    /*) ;;
    *) graph="$(cd "$(dirname "$graph")" && pwd)/$base" ;;
  esac
  if [ -n "$store" ]; then
    nc_store_graph "$graph" "$store" "$mdir/store-$base" || { rm -rf "$mdir"; return 1; }
    graph="$mdir/store-$base"
  fi
  nc_node_paths "$graph" "$(cd "$(dirname "$image_out")" && pwd)" "$mdir/$base" \
    || { rm -rf "$mdir"; return 1; }
  graph="$mdir/$base"
  cat >"$mdir/app.fluxor.toml" <<EOF
[workload]
name = "$name"
version = "0.0.0"

[[implementation]]
target = "linux"
graph = "$graph"
EOF
  if ! FLUXOR_PROJECT_ROOT="$root" fluxor build "$mdir/app.fluxor.toml" \
      >/dev/null 2>"$mdir/build.err"; then
    cat "$mdir/build.err" >&2
    rm -rf "$mdir"
    echo "FAIL: fluxor build (workload package) failed for $graph" >&2
    return 1
  fi
  rm -rf "$mdir"
  local tdir="$root/target/fluxor/$name/linux"
  cp "$tdir/node.img" "$image_out"
  local rc=$?
  rm -rf "$root/target/fluxor/$name"
  return $rc
}

# nc_store_graph <graph.yaml> <store-dir> <out.yaml>
#   <graph.yaml> with fluxor's `store` module first among its modules,
#   durable on <store-dir> (its `store.log`; the store also keeps transient
#   `store.bak`/`store.cpy` there while it rewrites the log at open), sized
#   for a control plane's keyspace. First: the modules that call it as they
#   construct find it there.
nc_store_graph() {
  local graph="$1" store="$2" out="$3"
  case "$store" in
    /*) ;;
    *) store="$(cd "$store" && pwd)" ;;
  esac
  [ "${#store}" -le 96 ] || { echo "FAIL: store dir past 96 bytes: $store" >&2; return 1; }
  python3 - "$graph" "$store" "$out" <<'PY'
import sys
src, store, out = sys.argv[1:]
g = open(src).read()
head, sep, rest = g.partition("\nmodules:\n")
if not sep:
    sys.exit(f"nc_store_graph: no modules: in {src}")
mod = (
    "  # The graph's store (nc_store_graph): durable on the e2e's directory.\n"
    "  - name: store\n"
    f"    dir: \"{store}\"\n"
    "    durable: on\n"
    "    objects: 16384\n"
    "    value_bytes: 33554432\n"
    "    history: 32768\n"
    "    stage_max: 4194304\n"
    "    reads: 64\n"
    "    writes: 8\n"
    "    grants: 16\n"
)
open(out, "w").write(head + sep + mod + rest)
PY
}

# nc_node_paths <graph.yaml> <dir> <out.yaml>
#   <graph.yaml> with a node's own paths under <dir>, as a test's node keeps
#   them: the workloads' roots (owner_fs `root`, /var/lib/nanocloud.io/owners
#   on a node) at <dir>/owners, and the vault's disk image (`vault.img`, in
#   the node's state directory) at <dir>/vault.img.
nc_node_paths() {
  # The workloads' roots exist before the node starts, as the unit makes
  # them (nanocloud.service's `install -d … owners`): owner_fs builds each
  # workload's root beneath it and does not make it.
  mkdir -p -m 0700 "$2/owners" || return 1
  python3 - "$1" "$2" "$3" <<'PY'
import sys
src, d, out = sys.argv[1:]
g = open(src).read()
g = g.replace('    root: "/var/lib/nanocloud.io/owners"\n', f'    root: "{d}/owners"\n')
g = g.replace('    path: "vault.img"\n', f'    path: "{d}/vault.img"\n')
open(out, "w").write(g)
PY
}

# nc_vault_graph <graph.yaml> <dir> <out.yaml>
#   <graph.yaml> with a node's key vault first among its modules, its records
#   in <dir>/vault.img sealed under FLUXOR_SEAL_KEY, as the packaged node
#   graphs compose it (fluxor-controlplane.yaml): for a test graph whose
#   modules keep keys across its runs.
nc_vault_graph() {
  python3 - "$1" "$2" "$3" <<'PY'
import sys
src, d, out = sys.argv[1:]
g = open(src).read()
head, sep, rest = g.partition("\nmodules:\n")
mods, wsep, wires = rest.partition("\nwiring:\n")
if not sep or not wsep:
    sys.exit(f"nc_vault_graph: no modules:/wiring: in {src}")
vault = ("  - name: key_vault\n    image: 8192\n    slots: 32\n    persisted: 32\n"
         "  - name: vault_disk\n    type: file_block\n"
         f"    path: \"{d}/vault.img\"\n    volume: platform\n    blocks: 32\n")
wire = "  - from: vault_disk.blocks\n    to: key_vault.blocks\n"
open(out, "w").write(head + sep + vault + mods + wsep + wire + wires)
PY
}

# The node's sealing key, as postinst gives a node one (FLUXOR_SEAL_KEY, 64
# hex digits): the key the graph's vault seals its records under. A script
# that tests a key of its own sets it on the runtime's command line.
export FLUXOR_SEAL_KEY="${FLUXOR_SEAL_KEY:-$(printf '%064x' 7)}"

# ── The lattice store ─────────────────────────────────────────────────
#
# The packaged control-plane graphs keep their store in lattice
# (`kv_state_worker_store`): the runtime runs IN the state directory
# (`store_dir: lattice`, `import_log: store.log`, both relative). Seeding stays what it was
# (append to `$D/store.log`: the store imports what was appended at its
# next start); a single store is read back through `lattice-store-dump`,
# the lattice store's own reader, a replicated one live (below).

# nc_lattice_prepare <dir>
#   Make <dir> a state directory the lattice store can open.
nc_lattice_prepare() {
  mkdir -p "$1/lattice"
}

# nc_lattice_dump_bin
#   Print the path of `lattice-store-dump`, building it from the lattice
#   checkout in the fluxor workspace (LATTICE_ROOT overrides) if needed.
nc_lattice_dump_bin() {
  local lroot="${LATTICE_ROOT:-}"
  if [ -z "$lroot" ]; then
    lroot="$(sed -n 's/^ *"\(.*\/lattice\)",$/\1/p' "$HOME/.fluxor/workspace.toml" 2>/dev/null | head -1)"
  fi
  local manifest="$lroot/tools/store_dump/Cargo.toml"
  local bin="$lroot/tools/store_dump/target/release/lattice-store-dump"
  if [ ! -f "$manifest" ]; then
    echo "FAIL: no lattice checkout with tools/store_dump (set LATTICE_ROOT)" >&2
    return 1
  fi
  if [ ! -x "$bin" ] || [ -n "$(find "$lroot/tools/store_dump/src" "$lroot/modules/common" -newer "$bin" -print -quit 2>/dev/null)" ]; then
    cargo build -q --release --manifest-path "$manifest" >&2 || return 1
  fi
  printf '%s\n' "$bin"
}

# ── The control plane's replicated store ─────────────────────────────
#
# fluxor-controlplane.yaml is a template: its store is one replica of a
# replicated group (clustor's consensus and durability under lattice's
# store), rendered per node by packaging/debian/nanocloud-graph.sh. Its
# writes live in the group's log until the store flushes them, so it is
# read live: a test's rendering adds lattice's redis edge as its reader
# (`<dir>/read.port`), and nc_store_get / nc_store_keys read through it
# while the runtime runs.

# nc_node_pki <dir>
#   A node's peer PKI in <dir>/pki (its peer key, itself as replica 0, an
#   operator key among the anchors) and the API's certificate
#   (<dir>/server.der), as postinst provisions them.
nc_node_pki() {
  local dir="$1" pki="$1/pki" n
  mkdir -p "$pki/peers" "$pki/operators"
  for n in peer operator; do
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
      -keyout "$pki/$n.key.pem" -out "$pki/$n.pem" -days 1 -subj "/CN=nc-$n" \
      -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=digitalSignature" \
      -addext "extendedKeyUsage=serverAuth,clientAuth" 2>/dev/null || return 1
  done
  openssl x509 -in "$pki/peer.pem" -outform DER -out "$pki/peer.der" || return 1
  openssl ec -in "$pki/peer.key.pem" -outform DER -out "$pki/peer.key.der" 2>/dev/null || return 1
  cp "$pki/peer.pem" "$pki/peers/0.pem"
  cp "$pki/operator.pem" "$pki/operators/test.pem"
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
    -keyout "$dir/server.key.pem" -out "$dir/server.pem" -days 1 -subj "/CN=nanocloud" 2>/dev/null \
    && openssl x509 -in "$dir/server.pem" -outform DER -out "$dir/server.der" \
    && openssl ec -in "$dir/server.key.pem" -outform DER -out "$dir/server.key.der" 2>/dev/null
}

# nc_render_graph <dir> <template> <out.yaml>
#   Render <template> as replica 0 of a one-voter group, with the PKI
#   nc_node_pki made in <dir>, and the API's certificate paths at <dir>.
nc_render_graph() {
  local dir="$1" template="$2" out="$3" root base
  root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
  base=$((23000 + ($$ % 500) * 2))
  NANOCLOUD_CLUSTER_ENV=/nonexistent NANOCLOUD_PKI="$dir/pki" NANOCLOUD_NODE_NAME=node-a \
    NANOCLOUD_FLUXOR_ABI="$(sh "$root/scripts/fluxor-abi.sh" "$root")" \
    NANOCLOUD_PEER_PORT="$base" NANOCLOUD_PEERS="0=127.0.0.1:$base" \
    NANOCLOUD_REPLICA_FRAGMENT="$NC_GRAPHS/debian/fluxor-replica.yaml" \
    sh "$root/packaging/debian/nanocloud-graph.sh" "$template" "$out.rendered" || return 1
  sed -e "s#/etc/nanocloud.io/certs/server.der#$dir/server.der#" \
      -e "s#/etc/nanocloud.io/certs/server.key.der#$dir/server.key.der#" \
      "$out.rendered" >"$out"
}

# nc_controlplane_graph <dir> <out.yaml>
#   The control plane for a one-voter group in <dir> (nc_node_pki, then
#   rendered), with lattice's redis edge as the test's reader.
nc_controlplane_graph() {
  local dir="$1" out="$2" root port
  root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
  port=$((23000 + ($$ % 500) * 2 + 1))
  [ -f "$dir/pki/peer.der" ] || nc_node_pki "$dir" || return 1
  nc_render_graph "$dir" "$NC_GRAPHS/debian/fluxor-controlplane.yaml" "$dir/cp.rendered.yaml" || return 1
  python3 - "$dir/cp.rendered.yaml" "$out" "$port" <<'PY' || return 1
import sys
src, out, port = sys.argv[1:]
mods, wiring = open(src).read().split("\nwiring:\n", 1)
reader = (
    "  # The test's reader: lattice's redis edge, a GET answered by this\n"
    "  # replica's store.\n"
    "  - name: redis_edge_anchor\n    params:\n      listen_port: " + port + "\n")
edges = (
    "  - from: linux_net.net_out\n    to: redis_edge_anchor.net_in\n    buffer_bytes: 65536\n"
    "  - from: redis_edge_anchor.net_out\n    to: linux_net.net_in\n"
    "  - from: redis_edge_anchor.kv_out\n    to: kv_request_router.redis_in\n"
    "  - from: kv_request_router.redis_out\n    to: redis_edge_anchor.kv_in\n")
open(out, "w").write(mods + "\n" + reader + "\nwiring:\n" + wiring.rstrip("\n") + "\n" + edges)
PY
  echo "$port" >"$dir/read.port"
}

# nc_cli_graph <dir> <out.yaml>
#   The CLI applet as the node in <dir>'s replica (nc_node_pki, then the
#   packaged template rendered): run it with `env -C <dir>`, the replica's
#   service stopped.
nc_cli_graph() {
  local dir="$1" out="$2" root
  root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
  [ -f "$dir/pki/peer.der" ] || nc_node_pki "$dir" || return 1
  mkdir -p "$dir/lattice"
  nc_render_graph "$dir" "$NC_GRAPHS/debian/fluxor-cli.yaml" "$out"
}

# nc_replica_get <dir> <key>
#   The value the replica in <dir> holds at <key> (empty: none), read while
#   nothing else holds it: a reader graph runs as that replica — the
#   store's fragment and lattice's redis edge, nothing that writes — for as
#   long as one GET takes. The GET is linearizable (a ReadIndex fence): it
#   answers once the replica has applied everything its log committed. Built once per <dir> against <project-root>
#   (NC_BUILD_ROOT, default this checkout).
nc_replica_get() {
  local dir="$1" key="$2" root port pid rc=0
  root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
  port=$((23000 + ($$ % 500) * 2 + 1))
  if [ ! -f "$dir/reader.img" ]; then
    [ -f "$dir/pki/peer.der" ] || nc_node_pki "$dir" || return 1
    cat >"$dir/reader-template.yaml" <<YAML
target: linux
tick_us: 1000
scheduler:
  accept_cycles: true
platform:
  net: {}
modules:
  # The vault the replica's link ends deposit their keys in: nothing kept.
  - name: key_vault
    seal: none
__REPLICA_MODULES__
  - name: redis_edge_anchor
    params:
      listen_port: $port
  - name: kv_request_router
    params:
      replicated: 1
      lin_reads: 1
wiring:
__REPLICA_WIRING__
  - from: linux_net.net_out
    to: redis_edge_anchor.net_in
    buffer_bytes: 65536
  - from: redis_edge_anchor.net_out
    to: linux_net.net_in
  - from: redis_edge_anchor.kv_out
    to: kv_request_router.redis_in
  - from: kv_request_router.redis_out
    to: redis_edge_anchor.kv_in
  - from: kv_request_router.kv_out
    to: kv_state_worker_store.commands
  - from: kv_state_worker_store.responses
    to: kv_request_router.kv_in
  - from: kv_request_router.proposal_out
    to: gateway.client_requests
  - from: gateway.client_responses
    to: kv_request_router.gateway_reject
  - from: kv_request_router.lin_read_out
    to: consensus.read
  - from: consensus.applied
    to: kv_request_router.read_release
YAML
    nc_render_graph "$dir" "$dir/reader-template.yaml" "$dir/reader.yaml" || return 1
    nc_build_workload "${NC_BUILD_ROOT:-$root}" "$dir/reader.yaml" "$dir/reader.img" \
      >/dev/null || return 1
  fi
  mkdir -p "$dir/lattice"
  env -C "$dir" FLUXOR_LOG=warn "${FLUXOR_RUNTIME:-$(nc_fluxor_runtime "$root")}" \
    --image "$dir/reader.img" >>"$dir/reader.log" 2>&1 &
  pid=$!
  local end=$((SECONDS + 30))
  until [ "$(redis-cli -p "$port" PING 2>/dev/null)" = PONG ]; do
    [ "$SECONDS" -lt "$end" ] || { rc=1; break; }
    sleep 0.2
  done
  # The fence needs the group's authority (leadership, the control plane's
  # proof): until then the read answers CLUSTERDOWN, and is asked again.
  local v=""
  while [ "$rc" = 0 ]; do
    v="$(redis-cli -p "$port" --raw GET "$key" 2>/dev/null || true)"
    case "$v" in CLUSTERDOWN*) ;; *) break ;; esac
    [ "$SECONDS" -lt "$end" ] || { rc=1; break; }
    sleep 0.2
  done
  [ "$rc" = 0 ] && printf '%s\n' "$v"
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  return "$rc"
}

# nc_store_ready <dir> [seconds]
#   Wait until the store in <dir> answers its reader.
nc_store_ready() {
  # 120 s by default: done at the first PONG, so the bound only matters on a
  # host loaded by a full CI run, where a plane's store has taken past 30.
  local port end=$((SECONDS + ${2:-120}))
  port="$(cat "$1/read.port")"
  until [ "$(redis-cli -p "$port" PING 2>/dev/null)" = PONG ]; do
    [ "$SECONDS" -lt "$end" ] || return 1
    sleep 0.2
  done
}

# nc_store_get <dir> <key>
#   The value the lattice store in <dir> holds at <key> (empty: none).
nc_store_get() {
  if [ -f "$1/read.port" ]; then
    redis-cli -p "$(cat "$1/read.port")" --raw GET "$2" 2>/dev/null || true
    return 0
  fi
  local bin
  bin="$(nc_lattice_dump_bin)" || return 1
  "$bin" "$1/lattice" --prefix "$2" | python3 -c '
import sys
key = sys.argv[1].encode()
for line in sys.stdin.buffer.read().split(b"\n"):
    k, sep, v = line.partition(b"\t")
    if sep and k == key:
        sys.stdout.buffer.write(v)
        break
' "$2"
}

# nc_store_scan <redis-cli command...>
#   Every key a RESP store holds, one per line: its SCAN pages, walked until
#   the cursor comes back 0. A reply that is not a page fails: a listing cut
#   short must not read as a store with fewer keys.
nc_store_scan() {
  local cursor=0 page
  while :; do
    page="$("$@" --raw SCAN "$cursor" COUNT 1000 2>/dev/null)" || return 1
    cursor="${page%%$'\n'*}"
    case "$cursor" in
      "" | *[!0-9]*)
        echo "nc_store_scan: SCAN answered: ${page:0:120}" >&2
        return 1
        ;;
    esac
    case "$page" in *$'\n'*) printf '%s\n' "${page#*$'\n'}" ;; esac
    [ "$cursor" != 0 ] || return 0
  done
}

# nc_store_keys <dir> [prefix]
#   Every live key in the lattice store in <dir>, one per line.
nc_store_keys() {
  if [ -f "$1/read.port" ]; then
    # The prefix applied here: a SCAN walks every key.
    nc_store_scan redis-cli -p "$(cat "$1/read.port")" \
      | awk -v p="${2:-}" 'index($0, p) == 1' | sort
    return 0
  fi
  local bin
  bin="$(nc_lattice_dump_bin)" || return 1
  "$bin" "$1/lattice" --keys --prefix "${2:-}"
}

# nc_freezer_unavailable
#   Whether this host can do what the Linux workload backend's PAUSE does —
#   and, when it cannot, why, on stdout (empty when it can). The backend makes
#   a child cgroup of the runtime's own (its `--cgroup-root`, else the cgroup
#   /proc/self/cgroup names; the probe asks of the latter, as a runtime given
#   no `--cgroup-root` does), moves the container into it (falling back
#   to a threaded child under a threaded root) and writes `cgroup.freeze`;
#   this does exactly that with a throwaway sleeper. Asked of the host, not of
#   `id -u`: root in a user namespace can freeze in a cgroup its own uid was
#   delegated (a `systemd-run --user` scope) and cannot in one it was not, and
#   an ordinary user in a delegated scope can as well.
nc_freezer_unavailable() {
  [ -r /sys/fs/cgroup/cgroup.controllers ] || { echo "no cgroup2 mount at /sys/fs/cgroup"; return 0; }
  local base rel cg pid why=""
  rel="$(sed -n 's/^0:://p' /proc/self/cgroup)"
  [ -n "$rel" ] || { echo "no unified-hierarchy line in /proc/self/cgroup"; return 0; }
  base="/sys/fs/cgroup${rel%/}"
  cg="$base/nc-freeze-probe.$$"
  mkdir "$cg" 2>/dev/null || { echo "cannot create a child cgroup of $base (uid $(id -u); not delegated to it)"; return 0; }
  sleep 30 & pid=$!
  if ! echo "$pid" > "$cg/cgroup.procs" 2>/dev/null; then
    echo threaded > "$cg/cgroup.type" 2>/dev/null || true
    echo "$pid" > "$cg/cgroup.procs" 2>/dev/null || why="cannot move a process into a child of $base (the cgroup2 common-ancestor rule)"
  fi
  if [ -z "$why" ]; then
    if echo 1 > "$cg/cgroup.freeze" 2>/dev/null; then
      local i
      for i in 1 2 3 4 5 6 7 8 9 10; do
        grep -qx 'frozen 1' "$cg/cgroup.events" 2>/dev/null && break
        sleep 0.1
      done
      grep -qx 'frozen 1' "$cg/cgroup.events" 2>/dev/null || why="cgroup.freeze accepted but $cg never reported frozen"
      echo 0 > "$cg/cgroup.freeze" 2>/dev/null || true
    else
      why="cannot write cgroup.freeze under $base"
    fi
  fi
  kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null
  rmdir "$cg" 2>/dev/null || true
  printf '%s' "$why"
  return 0
}
