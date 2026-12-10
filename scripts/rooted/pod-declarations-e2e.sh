#!/usr/bin/env bash
# Live E2E: a workload's network declarations and rendered files, through the
# API, on a node in the shape a deb node runs (scripts/support/pod-node.sh).
#
#   network   a Pod annotated network.nanocloud.io/<container> with a TUN
#             (its MTU and address), a route through it and an egress
#             translation, and no capabilities.add: the provider makes the
#             device in the Pod's own network namespace, owned by the
#             container's uid, so the container attaches to it by name
#             (TUNSETIFF) holding no CAP_NET_ADMIN, and finds its address,
#             MTU and route in place
#   refused   a route that overlaps the cluster's Pod range is refused at
#             CREATE (workload_effect, INVALID): the Pod never runs
#   files     a Pod annotated files.nanocloud.io/<container> with a template
#             from a Secret: the file holds the Secret's key with $(VAR)
#             from the container's env and $(NET_<IF>_*) from its
#             declarations expanded, at its mode, owned by the Pod's fsGroup;
#             and a ConfigMap's key as it is. The Secret's content never
#             reaches the Pod's spec record.
#
# A Pod is given a network of its own here without node_routes: the node's
# segment is stated in the store (/node-net/node-1 seg=1, the node's
# /sandbox-net seg=0) and the plane's IPAM leases the address, so the
# sandbox gets a network namespace of its own, as sandbox-runner-e2e step 8
# proves for a bare sandbox.
#
# The node runs `rooted` (as root, as pod-node.sh runs it): what a `user`
# node refuses at admission (capabilities.add, hostNetwork) is proven by
# the harness (tests/harness/tests/pod_resolve.rs) and by the admission in
# workload_effect, not here.
#
# Needs passwordless sudo and /dev/net/tun. Without them it skips;
# NANOCLOUD_REQUIRE_E2E=1 makes that a failure. KEEP=1 keeps the run's
# directory.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PORT=7474
REG_PORT=5414

. "$ROOT/scripts/fluxor-env.sh"
if [ -z "${FLUXOR_RUNTIME:-}" ]; then
  FLUXOR_RUNTIME="$(nc_fluxor_runtime "$ROOT")"
fi
command -v fluxor >/dev/null || { echo "FAIL: fluxor CLI not on PATH"; exit 1; }
command -v cc >/dev/null || { echo "FAIL: cc not found (the probes are static binaries)"; exit 1; }
skip() {
  [ "${NANOCLOUD_REQUIRE_E2E:-}" = "1" ] && { echo "FAIL: $1"; exit 1; }
  echo "SKIP: $1"; exit 0
}
sudo -n true 2>/dev/null || skip "passwordless sudo unavailable (the node runs as root)"
[ -c /dev/net/tun ] || skip "no /dev/net/tun on this host"

D="$(mktemp -d /tmp/nc-poddecl-XXXXXX)"
chmod 755 "$D"
STORE="$D/store"
mkdir -p "$STORE" "$D/blobs" "$D/owners" "$D/pods"
nc_lattice_prepare "$STORE"
. "$ROOT/scripts/support/workload-node.sh"
. "$ROOT/scripts/support/pod-node.sh"
CG="/sys/fs/cgroup/nc-poddecl-$$"
RUNTIME_PID=""
REG_PID=""
trap pn_cleanup EXIT
fail() { echo "FAIL: $1"; grep -v "WARN\|DEBUG" "$D/run.log" 2>/dev/null | tail -30 || true; exit 1; }
expect() { [ "$2" = "$3" ] || fail "$1:
   got  '$2'
   want '$3'"; }

# /bin/tunprobe: steps over the container's network, then the rest of its
# arguments (after --) run as a command:
#   tun <if>     attach to the device by name (TUNSETIFF, IFF_TUN|IFF_NO_PI)
#   addr <if>    its address and prefix, MTU, and whether it is up
#   route <if>   the routes through it (/proc/net/route), dest/prefix
#   capeff       the effective capability set (hex)
tun_probe() {
  local l="$D/layer-$1"
  mkdir -p "$l/bin"
  cat >"$D/tunprobe.c" <<'EOF'
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <fcntl.h>
#include <net/if.h>
#include <arpa/inet.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <linux/if_tun.h>
static int bits(unsigned long m) { int n = 0; while (m) { n += m & 1; m >>= 1; } return n; }
int main(int argc, char **argv) {
  int i = 1;
  for (; i < argc && strcmp(argv[i], "--"); i++) {
    const char *s = argv[i];
    if (!strcmp(s, "tun") && i + 1 < argc) {
      const char *n = argv[++i];
      int fd = open("/dev/net/tun", O_RDWR);
      struct ifreq r; memset(&r, 0, sizeof r);
      r.ifr_flags = IFF_TUN | IFF_NO_PI;
      strncpy(r.ifr_name, n, IFNAMSIZ - 1);
      if (fd < 0) printf("tun %s=ERR open %d\n", n, errno);
      else if (ioctl(fd, TUNSETIFF, &r)) printf("tun %s=ERR %d\n", n, errno);
      else printf("tun %s=ok\n", n);
    } else if (!strcmp(s, "addr") && i + 1 < argc) {
      const char *n = argv[++i];
      int sk = socket(AF_INET, SOCK_DGRAM, 0);
      struct ifreq a, m, u, f;
      memset(&a, 0, sizeof a); strncpy(a.ifr_name, n, IFNAMSIZ - 1);
      m = a; u = a; f = a;
      if (ioctl(sk, SIOCGIFADDR, &a) || ioctl(sk, SIOCGIFNETMASK, &m)
          || ioctl(sk, SIOCGIFMTU, &u) || ioctl(sk, SIOCGIFFLAGS, &f)) {
        printf("addr %s=ERR %d\n", n, errno);
      } else {
        struct sockaddr_in *ai = (struct sockaddr_in *)&a.ifr_addr;
        struct sockaddr_in *mi = (struct sockaddr_in *)&m.ifr_netmask;
        printf("addr %s=%s/%d mtu=%d %s\n", n, inet_ntoa(ai->sin_addr),
               bits(mi->sin_addr.s_addr), u.ifr_mtu, (f.ifr_flags & IFF_UP) ? "up" : "down");
      }
      close(sk);
    } else if (!strcmp(s, "route") && i + 1 < argc) {
      const char *n = argv[++i];
      FILE *h = fopen("/proc/net/route", "r");
      char line[256], ifn[32]; unsigned long dst, gw, fl, ref, use, met, mask;
      printf("route %s=", n);
      if (h) {
        fgets(line, sizeof line, h);
        while (fgets(line, sizeof line, h)) {
          if (sscanf(line, "%31s %lx %lx %lx %lu %lu %lu %lx", ifn, &dst, &gw, &fl, &ref, &use, &met, &mask) == 8
              && !strcmp(ifn, n)) {
            struct in_addr d = { (in_addr_t)dst };
            printf("%s/%d,", inet_ntoa(d), bits(mask));
          }
        }
        fclose(h);
      } else printf("ERR");
      printf("\n");
    } else if (!strcmp(s, "capeff")) {
      FILE *h = fopen("/proc/self/status", "r"); char line[256];
      while (h && fgets(line, sizeof line, h))
        if (!strncmp(line, "CapEff:", 7)) printf("capeff=%s", line + 7 + strspn(line + 7, " \t"));
      if (h) fclose(h);
    } else printf("step %s=?\n", s);
    fflush(stdout);
  }
  if (i + 1 < argc) { execv(argv[i + 1], argv + i + 1); printf("exec %s=ERR %d\n", argv[i + 1], errno); return 1; }
  return 0;
}
EOF
  cc -static -O2 -o "$l/bin/tunprobe" "$D/tunprobe.c" || fail "the tun probe did not build"
  pn_probe_image "$1" ""
}

echo "== 1. the probe image; render and run the node, its IPAM kept =="
tun_probe probe
wn_registry "$REG_PORT"
wn_seed_identity
put_text "/config/image" "rootfs=$D/rootfs"
# Pod IPAM (ip_) stays in: an own-network Pod waits on its lease.
PN_DROP="jb_ cj_ pc_ hp_ sn_ dv_ dss_ ns_ q_ pdb_ te_ gc_"
pn_render
pn_run
echo "   GET /version -> 200"

echo "== 2. the node's segment: Pods on node-1 get networks of their own =="
put_text "/node-net/node-1" "seg=1;cidr=10.244.1.0/24"
put_text "/~node/node-1/sandbox-net" "seg=0"
put_text "/ipam-pool" "cidr=10.244.1.0/24"

# pod_json <name> <container json> <annotations json> [securityContext json]
pod_json() {
  python3 - "$@" <<'PY'
import json, sys
name, ctr, ann = sys.argv[1], json.loads(sys.argv[2]), json.loads(sys.argv[3])
sc = json.loads(sys.argv[4]) if len(sys.argv) > 4 else {}
spec = {"restartPolicy": "Never", "containers": [ctr]}
if sc: spec["securityContext"] = sc
meta = {"name": name, "annotations": {k: json.dumps(v) for k, v in ann.items()}}
print(json.dumps({"apiVersion": "v1", "kind": "Pod", "metadata": meta, "spec": spec}))
PY
}

echo "== 3. a TUN, a route and an egress, declared; no capabilities =="
NET='{"interfaces":[{"kind":"tun","name":"tun0","mtu":1400,"address":"10.77.0.1/24"}],
      "routes":[{"prefix":"10.78.0.0/16","via":"tun0"}],
      "egress":[{"from":"10.78.0.0/16","translate":"masquerade"}]}'
pn_create /api/v1/namespaces/default/pods "$(pod_json vpn \
  '{"name":"vpn","image":"nanocloud/probe:1","command":["/bin/tunprobe","capeff","tun","tun0","addr","tun0","route","tun0","--","/bin/probe","id"]}' \
  "{\"network.nanocloud.io/vpn\":$NET}" '{"runAsUser":1500}')"
VPN="$CREATED_UID"
pn_wait_phase "$VPN" Succeeded 120
SPEC="$(pn_nodekey "pod-specs/$VPN")"
case "$SPEC" in *";net=own"*";netd="*) ;; *) fail "the spec carries no own network and declarations: '$SPEC'" ;; esac
L="$(pn_logs "$VPN")"
expect "the container's uid" "$(printf '%s\n' "$L" | grep '^uid=' | cut -d' ' -f1)" "uid=1500"
CAPEFF="$(printf '%s\n' "$L" | sed -n 's/^capeff=//p')"
[ -n "$CAPEFF" ] || fail "no capeff in the logs: '$L'"
(( (0x$CAPEFF & (1 << 12)) == 0 )) || fail "the container holds CAP_NET_ADMIN (CapEff $CAPEFF)"
expect "it attaches to its declared TUN" "$(printf '%s\n' "$L" | sed -n 's/^tun tun0=//p')" "ok"
expect "its address, MTU and state" "$(printf '%s\n' "$L" | sed -n 's/^addr tun0=//p')" "10.77.0.1/24 mtu=1400 up"
ROUTES="$(printf '%s\n' "$L" | sed -n 's/^route tun0=//p')"
case "$ROUTES" in *"10.78.0.0/16,"*) ;; *) fail "the declared route is not through tun0: '$ROUTES'" ;; esac
echo "   vpn ($VPN): uid 1500, CapEff $CAPEFF (no NET_ADMIN), tun0 attached, 10.77.0.1/24 mtu 1400, routes $ROUTES"

echo "== 4. a route over the cluster's Pod range is refused at CREATE =="
BAD='{"interfaces":[{"kind":"tun","name":"tun0","address":"10.77.0.1/24"}],
      "routes":[{"prefix":"10.244.0.0/16","via":"tun0"}]}'
pn_create /api/v1/namespaces/default/pods "$(pod_json overlap \
  '{"name":"c","image":"nanocloud/probe:1","command":["/bin/probe","id"]}' \
  "{\"network.nanocloud.io/c\":$BAD}")"
BADUID="$CREATED_UID"
ST=""
for _ in $(seq 90); do
  ST="$(pn_nodekey "sandbox-status/$BADUID" 2>/dev/null || true)"
  case "$ST" in *state=failed*) break ;; esac
  sleep 1
done
expect "the overlapping route's CREATE" "$ST" "state=failed;code=-22"
[ -z "$(pn_logs "$BADUID")" ] || fail "the refused Pod ran: '$(pn_logs "$BADUID")'"
echo "   overlap ($BADUID): $ST"

echo "== 5. rendered files: a Secret's template and a ConfigMap's key =="
TPL="$(printf 'Address = $(NET_TUN0_ADDRESS)/$(NET_TUN0_PREFIX)\nNetmask = $(NET_TUN0_NETMASK)\nPeer = $(PEER)\nKey = s3cr3t-key\n' | base64 -w0)"
pn_create /api/v1/namespaces/default/secrets "{\"apiVersion\":\"v1\",\"kind\":\"Secret\",\"metadata\":{\"name\":\"vpn\"},\"type\":\"Opaque\",\"data\":{\"tun0.conf\":\"$TPL\"}}"
pn_create /api/v1/namespaces/default/configmaps '{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"motd"},"data":{"motd":"hello $(PEER)"}}'
FILES='[{"path":"/etc/vpn.conf","mode":"0440","template":true,"from":{"secretKeyRef":{"name":"vpn","key":"tun0.conf"}}},
        {"path":"/etc/motd","from":{"configMapKeyRef":{"name":"motd","key":"motd"}}}]'
NET1='{"interfaces":[{"kind":"tun","name":"tun0","address":"10.77.0.1/24"}]}'
pn_create /api/v1/namespaces/default/pods "$(pod_json files \
  '{"name":"vpn","image":"nanocloud/probe:1","env":[{"name":"PEER","value":"10.78.0.2"}],"command":["/bin/probe","id","cat","/etc/vpn.conf","stat","/etc/vpn.conf","cat","/etc/motd","mode","/etc/motd"]}' \
  "{\"network.nanocloud.io/vpn\":$NET1,\"files.nanocloud.io/vpn\":$FILES}" '{"runAsUser":1500,"fsGroup":4321}')"
FUID="$CREATED_UID"
pn_wait_phase "$FUID" Succeeded 120
SPEC="$(pn_nodekey "pod-specs/$FUID")"
case "$SPEC" in *s3cr3t*) fail "the Secret's content is in the spec record: '$SPEC'" ;; esac
case "$SPEC" in *"@f/"*) ;; *) fail "the spec names no rendered file: '$SPEC'" ;; esac
L="$(pn_logs "$FUID")"
expect "the template, expanded" "$(printf '%s\n' "$L" | sed -n 's|^cat /etc/vpn.conf=||p')" \
  "Address = 10.77.0.1/24|Netmask = 255.255.255.0|Peer = 10.78.0.2|Key = s3cr3t-key|"
expect "its mode and group" "$(printf '%s\n' "$L" | sed -n 's|^stat /etc/vpn.conf=||p')" "0440 4321"
expect "the ConfigMap's key, as it is" "$(printf '%s\n' "$L" | sed -n 's|^cat /etc/motd=||p')" 'hello $(PEER)'
expect "at the default mode" "$(printf '%s\n' "$L" | sed -n 's|^mode /etc/motd=||p')" "644"
echo "   files ($FUID): /etc/vpn.conf rendered (0440, group 4321), /etc/motd as given (644)"

echo "== E2E green: a TUN, its route and egress declared and attached without capabilities; an overlapping route refused; a Secret's template rendered with the container's env and its interface's address =="
