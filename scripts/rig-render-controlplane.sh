#!/usr/bin/env bash
# The control plane for the bare-metal Pi 5 rig (no Linux): the SHIPPED
# fluxor-controlplane.yaml, composed as the package composes its role
# (nanocloud-compose.sh: the plane, its peers trusted by the cluster's own
# authority, NetworkPolicy on), then carried onto metal — the metal role.
# Its image is the same for every board: what makes one board itself (its
# name, address, replica, peers, labels, capacity, scope) is that board's
# provisioning record, every value the role's params named turned into a
# provisioned key (`${provision:nanocloud.<param>}`). This board's values
# are written as one file per key (target/pi5/render/provision/<key>, from
# nanocloud-graph.sh, as a Linux node's are), which the scenarios that boot
# this graph name in their `[provision]` table; the render refuses a key a
# scenario does not name.
#
#   rig-render-controlplane.sh [out.yaml]     (default: target/pi5/render/pi5-controlplane.yaml)
#
# What changes on metal, and nothing else (the HPA chain stays off: its
# metrics are another graph's, which a board does not run):
#   - target pi5; the platform's net stack (rp1_gem -> ip) replaces linux_net,
#     and the debug stack reports over UDP;
#   - the API listens on :6443 through `tls` (no host_tcp);
#   - the store's disk is the board's: nvme -> fat32 under lattice's store and
#     clustor's write-ahead log, both at the FAT32 root (root_path: 1), with
#     the step deadlines lattice requires on bare metal, and 1024 revisions
#     of history rather than 65536;
#   - every module that calls the store (its manifest requires storage.object
#     or storage.namespace) gets the same deadline: a call is answered inside
#     the caller's step, and on the board's disk one can take longer than the
#     2 ms default — the guard would kill the API plane's own store_effect;
#     so do the modules doing public-key work in a step (tls handshakes,
#     token_verify's signature checks), and fat32, whose own step issues
#     synchronous device commands;
#   - `ip` is declared here rather than left to the net stack, with the
#     capacities the node's workloads need (lanes, peers, held addresses,
#     datagram flows, resolver entries) and the packet-policy tables it
#     enforces on metal (`policy_tables`: NetworkPolicy's and the proxy's);
#   - the packet-policy chain (fluxor-netpolicy.yaml) is rendered
#     (NANOCLOUD_NETPOLICY=1), and with the pod plane its `np_apply` writes
#     the board's table beside the proxy's `px_apply`;
#   - with the pod plane, the node's net_route writer (node_routes): the
#     board's Pod CIDR as its segment row (ip realizes it), its peer routes,
#     its held addresses (deliver only), and addresses of their own for its
#     graph-backed Pods;
#   - `sntp` anchors the wall clock, so token expiry and certificate validity
#     are judged against trusted time;
#   - this node registers itself and keeps its lease (node_lease.plan `renew`,
#     as a worker does): a k3s-style single node is server and agent;
#   - the node is its own PKI (node_pki): the API's TLS key is born in the
#     board's vault (`identity_label`) and certified on the board by kagi's
#     authority (`nanocloud.ca`, the key that also signs ServiceAccount
#     tokens), and the operator's first credential is minted there and
#     released once by a join secret the node logs with its authority's key
#     digest (scripts/rig-join.sh). The image carries no API key, no API
#     certificate and no ServiceAccount key; what is seeded is policy — the
#     namespaces and a cluster-admin binding for kube-system/admin;
#   - the store's peer links are trusted by that same authority
#     (NANOCLOUD_PEER_TRUST=authority): each link end's key is born in the
#     vault and certified as …/replica-<id>.server / .client, and peers bind
#     by those principals. No peer key is rendered either. A worker's slot
#     is declared by address (NANOCLOUD_RIG_PEERS, "id=host:port ...", or
#     the file target/pi5/render/peers): node_pki declares its Devices
#     (nanocloud-peers/replica-<id>.server, .client) and a ServiceAccount,
#     node-bootstrap-<id>, that may patch and read those two alone, and the
#     join hands the operator that ServiceAccount's credential (rig-join.sh
#     writes it as node-<id>.token). The worker is certified through the API
#     with it, and admitted as a learner once its principal binds
#     (scripts/node-join-e2e.sh; NC_PLANE=<board> runs its worker half here).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# $NC_GRAPHS: the shipped graphs, lowered (their programs built once).
. "$ROOT/scripts/fluxor-env.sh"
OUT="${1:-$ROOT/target/pi5/render/pi5-controlplane.yaml}"
NODE="${NANOCLOUD_RIG_NODE:-pi5-a}"
PKI="$ROOT/target/pi5/pki"   # no longer read: nothing is rendered from it
WORK="$(dirname "$OUT")"
mkdir -p "$WORK"
# The rig build renders without the caller's environment, so the group's
# peers are also a file beside the render (`target/pi5/render/peers`, one
# "id=host:port ..." line), as the pod plane's switch is.
PEERS="${NANOCLOUD_RIG_PEERS:-$(cat "$WORK/peers" 2>/dev/null || echo 0=127.0.0.1:7450)}"

# ── The shipped template, composed as the package composes the plane's role,
# with the cluster's own authority behind the peer links. The packet-policy
# chain is on: `ip` enforces its table on metal.
NANOCLOUD_PEER_TRUST=authority NANOCLOUD_NETPOLICY=1 NANOCLOUD_PODS=0 \
  sh "$ROOT/packaging/debian/nanocloud-compose.sh" \
  "$NC_GRAPHS/debian/fluxor-controlplane.yaml" "$WORK/cp.linux.yaml"

# ── Onto metal.
# The registry's CA (public: the cluster's certificate, never its key), as
# DER for the image plane's tls client.
REGISTRY_CA="${NANOCLOUD_RIG_REGISTRY_CA:-/var/lib/nanocloud.io/secure_assets/ca.crt}"
if [ -r "$REGISTRY_CA" ]; then
  openssl x509 -in "$REGISTRY_CA" -outform DER -out "$WORK/registry-ca.der"
fi
NANOCLOUD_RIG_PEERS="$PEERS" python3 - "$WORK/cp.linux.yaml" "$WORK/metal.role.yaml" "$ROOT" "$PKI" "$NODE" <<'PY'
import json, os, re, sys

src, out, root, pki, node = sys.argv[1:6]
g = open(src).read()

# Module types that call the store, from their manifests.
import glob
consumers = {
    mf.split("/")[-2]
    for mf in glob.glob(f"{root}/modules/*/*/manifest.toml")
    if re.search(r'requires_contract\s*=\s*"storage\.(object|namespace)"', open(mf).read())
}

def sub(old, new, count=1):
    global g
    n = g.count(old)
    if n != count:
        sys.exit(f"render: expected {count} x {old[:60]!r}, found {n}")
    g = g.replace(old, new)

def sub_re(pat, new, count=1):
    global g
    g, n = re.subn(pat, new, g, flags=re.M)
    if n != count:
        sys.exit(f"render: expected {count} x /{pat}/, found {n}")

sub("target: linux\n", "target: pi5\n")
sub_re(r"^platform:\n(?:  .*\n|  #.*\n)*?    write_buf_kib: \d+\n",
       "platform:\n  net: {}\n  debug:\n    to: net\n    monitor: true\n")
sub("    host_tcp: 1\n", "")
sub("    port: 7443\n", "    port: 6443\n")
# The API's identity is the board's: a vault key, certified by node_pki
# (rendered so by NANOCLOUD_PEER_TRUST=authority, with the join).
if g.count('    identity_label: "nanocloud.api"\n') != 1 or "  - name: node_pki\n" not in g:
    sys.exit("render: the API's identity is not the vault's, or no node_pki certifies it")
sub_re(r"^(\s+- from: |\s+to: )linux_net\.", r"\1ip.", count=g.count("linux_net."))

# The store and the log on the board's disk, at the FAT32 root.
DEADLINE_US = 12000
deadline = (f"    step_deadline_us: {DEADLINE_US}\n    step_deadline_burst_us: 16000\n"
            "    fault_policy: tolerate\n")
# A store source's walk stops between objects once it has spent half its
# step's deadline (store_source `step_budget_us`, set below): an object's
# reads cost milliseconds on the board, and the object in hand always
# completes, so the other half is that object's.
sub("  - name: kv_state_worker_store\n    params:\n      state_store: 1\n"
    "      store_dir: lattice\n      import_log: store.log\n",
    "  - name: kv_state_worker_store\n" + deadline +
    "    params:\n      state_store: 1\n      root_path: 1\n")
# This node is its own plane AND its own worker, in one store: the pod
# plane's private records (what a worker's replica keeps under its scope)
# live under /~node/<node>/ here too, which is where the plane's pod_specs
# writes them — the kubelet chains name them plainly and the store maps.
# NANOCLOUD_RIG_PODPLANE=1 opts in (M2 work): with the pod plane the store
# sits past its 12 ms budget on this NVMe (7 writes/s, 5 ms each, plus its
# flushes) and the API starves — rig run 1791590538. Off, the render is the
# one M1 passes with.
# The rig build renders without the caller's environment, so the switch is
# also a file beside the render: `touch target/pi5/render/.podplane`.
work = os.path.dirname(out)
podplane = (os.environ.get("NANOCLOUD_RIG_PODPLANE", "0") == "1"
            or os.path.exists(os.path.join(work, ".podplane")))
# E3, a stateful Pod: `target/pi5/render/volume/` holds the Graph's composed graph
# (`flxa.hex`: tls → loam_volume → stateful_probe, built off-node by
# scripts/metal-volume-e2e.sh's recipe) and this node's Loam capability
# (`node.cap`). The render then packs the Pod's module types and writes the
# capability onto the board's FAT32 root at bring-up (fat32_seed, the path
# the graph names) and seeds the Graph object `probe-vol`.
# Pods of workload images (`NANOCLOUD_RIG_IMAGES=1`, or `.images` beside the
# render): the image plane runs on the board — http_fetch through a `tls`
# client that authenticates the registry as registry.nanocloud.io by the
# cluster's CA, image.plan/image_asm.plan, the pod plane's resolution
# chain (pod_image.plan) — and its blob cache is the FAT32's /blobs.
images = podplane and (os.environ.get("NANOCLOUD_RIG_IMAGES", "0") == "1"
                       or os.path.exists(os.path.join(work, ".images")))
registry = os.environ.get("NANOCLOUD_RIG_REGISTRY", "192.168.1.10:5000")
ca_der = os.path.join(work, "registry-ca.der")
volume_dir = os.path.join(work, "volume")
volume = podplane and os.path.exists(os.path.join(volume_dir, "flxa.hex"))
# The pod plane's writes (sandbox phases, pod runtime) land on the same
# store, and beside the plane's they put the store past its 12 ms step
# (run 1791590538: 711 store step-timeouts, the API starved). A larger
# budget is not available — a burst may not exceed 16 × the domain tick —
# so the store's per-write cost has to fall (a run-block cache; the plan's
# A4) before the pod plane runs on this board.
SCOPED = ("/pod-,/sandboxes/,/metal-sandboxes/,/sandbox-,/tty/,/probe-,"
          "/volume-binds/,/image-,/volume-ops/,/np-status/")
# (The scope is the board's value: its record says it, the pod plane's or
# not; below.)
# A shorter watch-resume window on the board (past it a watch is answered
# 410 and relists, as from any etcd that has compacted). Every block a
# lookup walks on bare metal is a device read, and history is what the
# runs are mostly made of: 65536 revisions of it put ~2,000 block reads
# into each replicated write.
sub("      history_revisions: 65536\n", "      history_revisions: 1024\n")
sub("  - name: durability\n    params:\n",
    "  - name: durability\n" + deadline +
    "    params:\n      root_path: 1\n      segment_bytes: 8192\n")

js = lambda o: json.dumps(json.dumps(o, separators=(",", ":")))
# The namespaces, who the joined admin is, and each worker slot (its
# Devices and the one credential that may give them keys) are node_pki's to
# declare: the join writes them once, if absent, beside the credentials it
# mints — no module spent per key on a board seated near its module ceiling.
seeds = []
# This node's lease, as a worker keeps it (fluxor-worker.yaml).
worker = open(f"{os.environ['NC_GRAPHS']}/debian/fluxor-worker.yaml").read()
m = re.search(r"(  - name: nl_self\n.*?)\nwiring:\n", worker, re.S)
# Its labels: a Pi 5 (arm64) running fluxor on the metal, not Linux; the ABI
# its image is built against.
import subprocess
abi = subprocess.run(["sh", f"{root}/scripts/fluxor-abi.sh", root], capture_output=True,
                     text=True, check=True).stdout.strip()
facts = (f'"kubernetes.io/arch":"arm64","kubernetes.io/os":"fluxor",'
         f'"kubernetes.io/hostname":"{node}","nanocloud.io/fluxor-abi":"{abi}"')
# Its address: the board's (status.addresses InternalIP, hence its Pods'
# hostIP/podIP), the one the driver and the render's peer address use.
board_ip = os.environ.get("NANOCLOUD_RIG_IP", "192.168.1.9")
# Its capacity, what the scheduler fits requests against: the Pi 5's four
# cores and the memory its Pods are given — the kernel's state arena (1 GiB),
# not the board's DRAM.
capacity = os.environ.get("NANOCLOUD_RIG_CAPACITY",
                          '"cpu":"4","memory":"1048576Ki","pods":"110"')
# Each the board's value, a param of the metal role (its record, below).
P = lambda n: "${param:" + n + "}"
lease = (m.group(1).replace("__NODE_NAME__", P("node_name")).replace("__NODE_FACTS__", P("node_facts"))
         .replace("__NODE_CAPACITY__", P("node_capacity")).replace("__NODE_WHERE__", P("node_where"))
         .replace("__NODE_ADDRESS__", P("node_address")).rstrip("\n") + "\n")

# The board's disk FIRST, as lattice's own pi5 graphs declare it: the store
# opens its disk at construction, and a store constructed before its FS
# provider exists cannot open one at all (it quarantines, and the kernel
# refuses the graph). Constructed first, fat32 answers "not yet" until it
# has mounted, which the store waits out.
disk = ("  # ── Metal: the board's disk under the store and the log ──────────────\n"
        "  - name: nvme\n    bind: m2_primary\n    namespace: 1\n    queue_depth: 32\n"
        "  - name: fat32\n    path: /\n    init_free_hint: 20000\n    clear_free_region: 4096\n")
# The vault's records (the authority's key, the API's, the link ends'): the
# template's key_vault over its vault_disk, a file on that FAT32 (the
# board's default `fs`, not the host's `platform`), two 16 KiB slots. Not
# over nvme.blocks: fat32 holds that channel, and a storage.block source
# answers on one channel only (a second edge from it composes as a tee,
# which carries no requests). The seal is each board's own record value
# (`nanocloud.vault-seal`), with no default: `hardware` seals under the
# board's OTP device key, `none` keeps the keys readable on the disk (pi5-a:
# no OTP key, its fuses are left alone). A record without the key, or
# `hardware` on a board without a device key, leaves the vault out and the
# boot record names it.
VAULT_TPL = ("  - name: key_vault\n    image: 8192\n    slots: 32\n    persisted: 32\n"
             "  - name: vault_disk\n    type: file_block\n    path: \"vault.img\"\n"
             "    # The host's file system, as the node reaches it.\n    volume: platform\n"
             "    blocks: 32\n")
if g.count(VAULT_TPL) != 1:
    sys.exit("render: the template's key_vault/vault_disk block is not the one this render adapts")
g = g.replace(VAULT_TPL,
              f"  - name: key_vault\n    image: 16384\n    slots: 32\n    persisted: 32\n    seal: " + P("vault_seal") + "\n"
              "  - name: vault_disk\n    type: file_block\n    path: /vault.img\n"
              "    block_size: 512\n    blocks: 64\n")
# The node's IP stack, declared here so it takes the params below (the net
# stack's own `ip` would carry its defaults only; the stack keeps its
# rp1_gem -> conn_guard -> ip wiring for a module of this name). Its
# defaults otherwise: DHCP, no static address.
#   lanes          workload lanes (networked Pods): the lane capacity ip
#                  declares (its manifest's `[lanes] capacity_param`); ip's
#                  address table holds 1 + lanes + max_held
#   lane_endpoints datagram endpoints per lane: lanes x this stays inside the
#                  wire's 256 (a u8 endpoint id)
#   max_peers      the other nodes of the group (its declared slots), for the
#                  ARP table and the peer routes
#   max_held       addresses the node answers for (node-terminated services)
#   max_dg_flows   datagram flows: at least (lanes + 1) x the per-lane floor
#                  (16), which construction checks
#   dns_cache / dns_pending  resolver entries per owner, sized for a Pod's
#                  search list (three domains and the bare name)
#   policy_tables  the packet-policy tables ip enforces and translates:
#                  NetworkPolicy's (np_apply) and the proxy's (px_apply)
# Every table lives in ip's heap, whose default cap (16 MiB, elastic on
# aarch64: it commits what the tables touch) holds these several times over
# (~0.7 MiB: 33 owners' 8 KiB stashes, resolver and event entries, 1024
# flows, two policy tables twice over), so no `heap.arena_bytes` is given.
LANES = 32
peer_slots = [p for p in os.environ.get("NANOCLOUD_RIG_PEERS", "").split() if "=" in p]
ip_mod = (
    "  # ── Metal: the node's IP stack, with its capacities and policy tables ──\n"
    "  - name: ip\n    params:\n"
    f"      lanes: {LANES}\n      lane_endpoints: {256 // LANES}\n"
    f"      max_peers: {max(len(peer_slots) - 1, 1)}\n      max_held: 16\n"
    f"      max_dg_flows: 1024\n      dns_cache: 16\n      dns_pending: 8\n"
    '      policy_tables: "netpolicy,proxy"\n')
head, rest = g.split("\nmodules:\n", 1)
g = head + "\nmodules:\n" + disk + ip_mod + rest

extra = [
    "  # ── Metal: trusted wall-clock time (four public servers, quorum two) ──\n",
    "  - name: sntp\n    params:\n"
    '      server0: "0xA29FC801"\n      server1: "0xA29FC87B"\n'
    '      server2: "0xD8EF2300"\n      server3: "0xD8EF2304"\n'
    "      quorum: 2\n      boot_delay_ms: 15000\n",
]
# The Graphs the Pods name are applied through the API, as an operator
# applies them (the driver's `probe`, the E3 driver's `probe-vol`), not
# seeded: a seed is a module, and the board sits near its module ceiling.
for name, k, obj, hexval in seeds:
    v = f"      value_hex: \"{hexval}\"\n" if hexval else f"      value: {js(obj)}\n"
    extra.append(f"  - name: {name}\n    type: store_seed\n    params:\n      key: \"{k}\"\n{v}")
extra.append("  # ── This node's lease (node_lease.plan renew) ───────────────────────\n")
extra.append(lease)
if volume:
    cap = open(os.path.join(volume_dir, "node.cap")).read()
    extra.append("  # ── E3: this node's Loam capability, on the root at bring-up ──────────\n")
    extra.append("  - name: seed_node_cap\n    type: fat32_seed\n" + deadline +
                 "    params:\n      path: \"/NODE.CAP\"\n      data: " + json.dumps(cap) + "\n")
# The pod plane (the deb's kubelet.yaml, a second process on Linux) runs in
# this one graph on metal, over the scoped store above — the slice of it a
# graph-backed Pod needs. A metal node runs module subgraphs, not
# processes: the image pull and assembly, probes, volume binds, TTY and the
# host sandbox chain stay out (they are 39 of its 63 modules, and the pi5
# kernel seats 255).
kube = open(f"{os.environ['NC_GRAPHS']}/debian/fluxor-podlifecycle.yaml").read()
kube_mods = kube[kube.index("modules:\n") + len("modules:\n"):kube.index("\nwiring:")]
kube_wire = kube[kube.index("wiring:\n") + len("wiring:\n"):]
KEEP_PREFIX = ("pj_", "pl_", "pr_") + (("pi_",) if images else ())
KEEP = {"wl", "owner_fs", "sb_mspec", "sb_mspecd", "sb_sig", "sb_sigd", "sb_pause",
        "sb_paused", "sb_ev", "sb_evout"}
def kept(name):
    return name in KEEP or name.startswith(KEEP_PREFIX)
blocks = re.split(r"(?m)^(?=  - name: )", kube_mods)
kept_mods = [b for b in blocks if b.startswith("  - name: ") and kept(b.split()[2])]
pairs, frm = [], None
for line in kube_wire.splitlines():
    m = re.match(r"  - from: (\S+)$", line)
    if m:
        frm = m.group(1)
        continue
    m = re.match(r"    to: (\S+)$", line)
    if m and frm:
        pairs.append((frm, m.group(1)))
        frm = None
kube_edges = "".join(f"  - from: {a}\n    to: {b}\n" for a, b in pairs
                     if kept(a.split(".")[0]) and kept(b.split(".")[0]))
if podplane:
    extra.append("  # ── The pod plane: packaging/debian/fluxor-podlifecycle.yaml, its graph-pod slice ──\n")
    pod = "".join(kept_mods).rstrip("\n") + "\n"
    # The node's Service enforcement (fluxor-proxy.yaml's net_apply, as
    # nanocloud-graph.sh splices it into a node): the proxy rows as the
    # board's packet filter, its node ports DNATed at the board's address,
    # its own backends known by its name (a `Local` traffic policy, host
    # ports). The board's filter translates only its own traffic
    # (`DNAT_LOCAL`): node ports and host ports are rendered scope=local and
    # the status says `inbound=unsupported`.
    proxy = open(f"{os.environ['NC_GRAPHS']}/debian/fluxor-proxy.yaml").read()
    m = re.search(r"(  - name: px_apply\n(?:    .*\n)+)", proxy)
    if not m:
        sys.exit("render: fluxor-proxy.yaml has no px_apply")
    pod += m.group(1).replace('    table: "proxy"\n',
                              f'    table: "proxy"\n    node_address: "{P("node_address")}"\n    node_name: "{P("node_name")}"\n')
    # NetworkPolicy's rows (fluxor-netpolicy.yaml's np_apply, spliced as
    # nanocloud-graph.sh splices it with NANOCLOUD_NETPOLICY=1): the board's
    # packet filter, which ip enforces (`policy_tables`).
    npol = open(f"{os.environ['NC_GRAPHS']}/debian/fluxor-netpolicy.yaml").read()
    m = re.search(r"(  - name: np_apply\n(?:    .*\n)+)", npol)
    if not m:
        sys.exit("render: fluxor-netpolicy.yaml has no np_apply")
    pod += m.group(1)
    # The node's net_route writer (node_routes, as nanocloud-graph.sh splices
    # it into a node): its segment from its Pod CIDR (svc_alloc's) — the row
    # ip TAKEs and realizes — its peer routes to every other node's, and the
    # load-balancer addresses it may answer for (`deliver` only, the board's
    # HOLD_DELIVER: a Service it terminates itself; one backed by its
    # workloads reads `unsupported`). Its graph-backed Pods get addresses of
    # their own on it (`graph_pods`: ip attaches module workloads).
    pod += (f'  - name: node_routes\n    type: node_routes\n    node_name: "{P("node_name")}"\n'
            f'    cluster_cidr: "{P("cluster_cidr")}"\n    graph_pods: "1"\n')
    if images:
        pod = pod.replace('    blobs: "/var/lib/nanocloud.io/image/blobs"\n', '    blobs: "/blobs"\n')
    # The workloads' roots, on the board's FAT32 beneath owner_fs.
    pod = pod.replace('    root: "/var/lib/nanocloud.io/owners"\n', '    root: "/owners"\n')
    # `wl` gives each graph-backed Pod its address through ip, the board's
    # net provider, as it does through linux_net on a Linux node.
    kube_edges += ("  - from: wl.addr_ctl_out\n    to: ip.addr_ctl\n"
                   "  - from: ip.addr_evt\n    to: wl.addr_evt_in\n")
    extra.append(pod)
else:
    kube_edges = ""
if images:
    pull = open(f"{os.environ['NC_GRAPHS']}/debian/fluxor-imagepull.yaml").read()
    pull_mods = pull[pull.index("modules:\n") + len("modules:\n"):pull.index("\nwiring:")]
    pull_mods = (pull_mods.replace('authority: "registry.nanocloud.io:5000"', f'authority: "{P("registry_addr")}"')
                 .replace('dir: "/var/lib/nanocloud.io/image/blobs"', 'dir: "/blobs"')
                 .replace("__NODE_FACTS__", P("node_facts")))
    # No tree provider on metal: images run there as packs, never unpacked
    # into a root, so image_unpack is left out and image_effect answers an
    # assembly 501 (image_asm.plan: refused).
    pull_mods = "".join(b for b in re.split(r"(?m)^(?=  - name: )", pull_mods)
                        if not b.startswith("  - name: im_unpack\n"))
    extra.append("  # ── The image plane: packaging/debian/fluxor-imagepull.yaml, behind tls ──\n")
    extra.append(pull_mods.rstrip("\n") + "\n")
    extra.append("  - name: fetch_tls\n    type: tls\n    mode: 0\n    alpn_h1_only: 1\n"
                 "    peer_auth: 2\n    trust: \"" + ca_der + "\"\n"
                 "    verify_hostname: \"registry.nanocloud.io\"\n")
    for line in pull[pull.index("wiring:\n") + len("wiring:\n"):].split("\n  - from: "):
        line = line.strip()
        if not line:
            continue
        line = line if line.startswith("- from: ") else "- from: " + line
        if "linux_net." in line:
            continue  # fetch's net pair: through fetch_tls below
        if "im_unpack." in line:
            continue  # left out on metal (above)
        kube_edges += "  " + line.rstrip("\n") + "\n"
    kube_edges += ("  - from: ip.net_out\n    to: fetch_tls.cipher_in\n"
                   "  - from: fetch_tls.cipher_out\n    to: ip.net_in\n"
                   "  - from: fetch_tls.clear_out\n    to: fetch.net_in\n"
                   "  - from: fetch.net_out\n    to: fetch_tls.clear_in\n")
    consumers.add("http_fetch")

edges = [kube_edges,
         "  - from: nvme.blocks\n    to: fat32.blocks\n",
         "  - from: sntp.net_out\n    to: ip.net_in\n",
         "  - from: ip.net_out\n    to: sntp.net_in\n"]
for name, *_ in seeds:
    edges.append(f"  - from: {name}.status\n    to: {name}.changes\n")
consumers.add("store_seed")
consumers.update({"tls", "token_verify"})
# The node's authority and its ServiceAccount mint sign (and, on a vault
# that cannot keep keys, generate) P-256 keys in a step: past 2 ms on this
# board, and a terminated certificate_endpoint never certifies the API.
consumers.update({"certificate_endpoint", "token_mint"})
# The API's front: an HTTP/2 connection's setup (kubectl's first request)
# crossed the 2 ms default once on this board, and a terminated http never
# answers again — the API looked dead with every module behind it healthy.
consumers.update({"http"})
# The disk: fat32's own step frees unlinked chains and completes fences with
# synchronous NVMe commands, past 16 ms on this NVMe, and a terminated fat32
# answers every FS call UNKNOWN_OP (the store quarantines). NOT nvme: with a
# budget and `tolerate` on it the board boots dark.
consumers.update({"fat32"})
# The vault file: each of its requests is an FS call into fat32.
consumers.update({"file_block"})
edges.append("  - from: nl_self.record_out\n    to: nl_renew.request_in\n")

mods, wiring = g.split("\nwiring:\n", 1)
mods = mods.rstrip("\n") + "\n" + "".join(extra)

# Store callers get the store's deadline (see the header).
def with_deadline(m):
    name, rest = m.group(1), m.group(0)
    t = re.search(r"^    type: (\S+)$", rest, re.M)
    head = f"  - name: {name}\n"
    own = re.search(r"^    step_deadline_us: (\d+)$", rest, re.M)
    if t and t.group(1) in ("store_source", "store_scan", "store_watch") \
            and "step_budget_us:" not in rest:
        # Half of the deadline the source steps under, its own or the store's.
        us = int(own.group(1)) if own else DEADLINE_US
        rest = head + f"    step_budget_us: {us // 2}\n" + rest[len(head):]
    if (t.group(1) if t else name) not in consumers or own:
        return rest
    return head + deadline + rest[len(head):]
mods = re.sub(r"^  - name: (\S+)\n(?:(?!  - name: ).*\n)*", with_deadline, mods, flags=re.M)

# Not on metal: the HorizontalPodAutoscaler chain (hp_*). It scales on
# /hpa-metrics/, which the autoscale graph's metrics pipeline writes — and
# that graph does not run on a board — so here it would only seat six of the
# kernel's 255 module slots that graph-backed Pods need.
NOT_ON_METAL = ("hp_",)
def on_metal(name):
    return not name.startswith(NOT_ON_METAL)
mods = "".join(b for b in re.split(r"(?m)^(?=  - name: )", mods)
               if not b.startswith("  - name: ") or on_metal(b.split()[2]))
wired = re.split(r"(?m)^(?=  - from: )", wiring)
def edge_on_metal(e):
    m = re.match(r"  - from: (\S+?)\.\S+\n    to: (\S+?)\.", e)
    return not m or (on_metal(m.group(1)) and on_metal(m.group(2)))
wiring = "".join(e for e in wired if edge_on_metal(e))
g = mods + "\nwiring:\n" + wiring.rstrip("\n") + "\n" + "".join(edges)
# Modules a workload may be staged with: resolved by type hash against this
# image, so they are packed without being instantiated. `probe` is the
# demo Pod's graph (scripts/support/flxa.py churn_probe:1=0).
if podplane:
    g += "\nworkload_modules:\n  - churn_probe\n"
    if volume:
        g += "  - tls\n  - loam_volume\n  - stateful_probe\n"
# The params the metal parts name beside the role's, declared as the
# composer declares a node's values.
DECL = {
    "node_facts": '{ type: string, default: "" }',
    "node_capacity": '{ type: string, default: "" }',
    "node_where": '{ type: string, required: true, example: "metadata.name=node-a" }',
    "node_address": '{ type: string, default: "" }',
    "node_name": '{ type: string, required: true, example: "node-a" }',
    "cluster_cidr": '{ type: string, default: "10.244.0.0/16" }',
    "registry_addr": '{ type: string, default: "registry.nanocloud.io:5000" }',
    "vault_seal": '{ type: string, required: true, allow: [none, hardware], example: "none" }',
}
declared = set(re.findall(r"(?m)^  ([a-z0-9_]+): \{ type: ", g.split("\nmodules:\n", 1)[0]))
for n in sorted(set(re.findall(r"\$\{param:([a-z0-9_]+)\}", g)) - declared):
    if n not in DECL:
        sys.exit(f"render: the metal parts name a value {n} no declaration covers")
    g = g.replace("\nparams:\n", f"\nparams:\n  {n}: {DECL[n]}\n", 1)
open(out, "w").write(g)
print(f"composed {out}: {g.count(chr(10) + '  - name:')} modules, "
      f"{g.count(chr(10) + '  - from:')} edges")
PY

# ── This board's values: nanocloud-graph.sh, as a Linux node gives its own,
# for the board's name, address, peers, labels (the os is fluxor, the ABI
# its image is built against), capacity (the Pi 5's four cores and the
# memory its Pods are given — the kernel's state arena, 1 GiB, not the
# board's DRAM) and scope (its own, when it runs the pod plane). No
# namespace's MQTT broker is placed on the board.
PODS=0
{ [ "${NANOCLOUD_RIG_PODPLANE:-0}" = 1 ] || [ -e "$WORK/.podplane" ]; } && PODS=1
mkdir -p "$WORK/board-pki"
env -i PATH="$PATH" HOME="$HOME" NANOCLOUD_CLUSTER_ENV=/nonexistent \
  NANOCLOUD_ROLE=plane NANOCLOUD_PODS="$PODS" NANOCLOUD_PEER_TRUST=authority \
  NANOCLOUD_NODE_NAME="$NODE" NANOCLOUD_NODE_OS=fluxor \
  NANOCLOUD_DEVICE_BROKER_HOST= NANOCLOUD_DEVICE_BROKER_NODE= \
  NANOCLOUD_NODE_ADDRESS="${NANOCLOUD_RIG_IP:-192.168.1.9}" \
  NANOCLOUD_NODE_CAPACITY="${NANOCLOUD_RIG_CAPACITY:-\"cpu\":\"4\",\"memory\":\"1048576Ki\",\"pods\":\"110\"}" \
  NANOCLOUD_FLUXOR_ABI="$(sh "$ROOT/scripts/fluxor-abi.sh" "$ROOT")" \
  NANOCLOUD_PEER_PORT=7450 NANOCLOUD_PEERS="$PEERS" NANOCLOUD_PKI="$WORK/board-pki" \
  NANOCLOUD_REGISTRY="registry.nanocloud.io:5000" \
  NANOCLOUD_REGISTRY_ADDR="${NANOCLOUD_RIG_REGISTRY:-192.168.1.10:5000}" \
  sh "$ROOT/packaging/debian/nanocloud-graph.sh" --params "$WORK/board.params" \
  "$WORK/metal.role.yaml" "$WORK/board.graph.yaml"

# ── The metal role's image: every value a provisioned key, and this board's
# record, one file per key.
python3 - "$WORK/metal.role.yaml" "$WORK/board.params" "$OUT" "$WORK/provision" "$ROOT/packaging/rig" <<'PY'
import glob, os, re, sys, tomllib

src, params, out, pdir, rig = sys.argv[1:]
g = open(src).read()
head, body = g.split("\nmodules:\n", 1)
decls = dict(re.findall(r"(?m)^  ([a-z0-9_]+): (\{ type: .*\})$", head))
values = tomllib.load(open(params, "rb"))
key = lambda n: "nanocloud." + n.replace("_", "-")
def ref(n):
    d = decls[n]
    # An enum's names a record may give it.
    allow = re.search(r"allow: (\[[^\]]*\])", d)
    allow = ", allow: " + allow.group(1) if allow else ""
    if "required: true" in d:
        if allow:
            return "{ provision: " + key(n) + allow + " }"
        return "${provision:" + key(n) + "}"
    dv = re.search(r'default: ("[^"]*"|[^,}]+)', d).group(1).strip()
    return "{ provision: " + key(n) + ", default: " + dv + allow + " }"
def put(m):
    return m.group(1) + ref(m.group(2))
body, n = re.subn(r"""(?m)^( *[a-z0-9_]+: )["']?\$\{param:([a-z0-9_]+)\}["']?$""", put, body)
if "${param:" in body:
    sys.exit("render: a value is not a whole param: " + re.search(r".*\$\{param:.*", body).group(0))
head = re.sub(r"(?m)^# This node's values .*\nparams:\n(?:  .*\n)*\n?", "", head + "\n")
open(out, "w").write(
    "# GENERATED by scripts/rig-render-controlplane.sh from\n"
    "# packaging/debian/fluxor-controlplane.yaml — do not edit; re-render.\n"
    "# The metal role: every board's values are its provisioning record.\n"
    + head.rstrip("\n") + "\nmodules:\n" + body)
os.makedirs(pdir, exist_ok=True)
for f in glob.glob(os.path.join(pdir, "*")):
    os.remove(f)
def default(p):
    m = re.search(r'default: ("[^"]*"|[^,}]+)', decls.get(p, ""))
    return None if not m else m.group(1).strip().strip('"')
# The record holds every key a scenario that boots this graph names — this
# board's value, or the default where it has none (a key the image names no
# param for is kept in the record unread) — so one set of keys serves every
# variant (the pod plane, the image plane, a worker slot). A value of this
# board's that differs from its default and no scenario names is refused:
# the board would boot with the default.
named = None
given = {}
for sc in sorted(glob.glob(os.path.join(rig, "*.scenario.toml"))):
    t = tomllib.load(open(sc, "rb"))
    if t.get("config") != "pi5-controlplane.yaml":
        continue
    prov = t.get("provision") or {}
    these = set(prov.get("set_file", {})) | set(prov.get("set", {}))
    given.update(prov.get("set", {}))
    if named is not None and these != named:
        sys.exit(f"render: {os.path.basename(sc)} names other provisioned keys than its siblings")
    named = these
named = named or set()
missing = [key(p) for p in decls
           if p not in values and "required: true" in decls[p] and key(p) not in given]
if missing:
    sys.exit("render: the board has no value for " + ", ".join(missing))
for p, v in values.items():
    if p in decls and str(v) != default(p) and key(p) not in named:
        sys.exit(f"render: this board's {key(p)} differs from its default, and no scenario names it")
for k in sorted(named):
    if k in given:
        # The scenario gives this value itself (a fact of the board, not
        # of the render): no file.
        continue
    p = k[len("nanocloud."):].replace("-", "_")
    v = values.get(p, default(p) or "")
    with open(os.path.join(pdir, k), "w") as f:
        f.write(f"{v}\n")
keys = sorted(named)
print(f"rendered {out}: {n} values provisioned, "
      f"{len(keys)} keys in this board's record ({pdir})")
PY
