#!/bin/sh
# This node's graph: its role's graph, composed on the build machine
# (nanocloud-compose.sh), and this node's values for it. Nothing is
# composed or compiled here; the node computes its values and says them.
#
#   nanocloud-graph.sh [--params <file>] <roles dir|markers|template> <out>
#
# The role graph:
#
#   a directory  the package's roles (/usr/share/nanocloud/roles): the graph
#                of this node's role key, `<dir>/<key>.yaml`, the key
#                computed from the role's markers (`<dir>/controlplane.markers`
#                under NANOCLOUD_ROLE=plane, the default, or
#                `<dir>/worker.markers` under NANOCLOUD_ROLE=node) and this
#                node's features
#   a .markers   that role's markers (the CLI applet's: cli.markers)
#   a role graph one already composed (its `params:` block), as it is (the
#                rig's metal role, scripts/rig-render-controlplane.sh)
#   a template   composed now, as the build machine would (a test's or a
#                developer's tree: the fragments beside it, or the
#                NANOCLOUD_*_FRAGMENT overrides)
#
# With --params, <out> is the role graph as built (a link to it) and the
# values are written to <file>, a TOML table `fluxor run --params` takes:
# the unit's way (nanocloud.service). Without it, <out> is the role graph
# with this node's values as its params' defaults.
#
# The features a role key names come from the node: its role, whether it
# runs Pods, NetworkPolicy, its peer trust, how it pulls images (`tls`
# while its registry CA is there, `none` without one, `plain` under
# NANOCLOUD_REGISTRY_TLS=0) and whether its API trusts a client CA (one is
# there). See nanocloud-compose.sh.
#
# Values come from /etc/nanocloud.io/cluster.env (NANOCLOUD_CLUSTER_ENV
# overrides the path), each overridable from the environment:
#
#   NANOCLOUD_ROLE        plane or node                (default: plane)
#   NANOCLOUD_NODE_NAME   this node's name             (default: hostname -s)
#   NANOCLOUD_NODE_ADDRESS  this node's address: its Node's InternalIP, the
#                         hostIP of its Pods (and their podIP, sharing its
#                         network)  (default: the source address of its
#                         default route; none when it has none)
#   NANOCLOUD_NODE_CAPACITY  its capacity, as JSON members (default: its
#                         CPUs, its MemTotal, 110 Pods)
#   NANOCLOUD_FLUXOR_ABI  the fluxor ABI its runtime and modules are built
#                         against, its `nanocloud.io/fluxor-abi` label
#                         (default: /usr/share/nanocloud/fluxor-abi)
#   NANOCLOUD_REPLICA_ID  its replica id in the group  (default: 0)
#   NANOCLOUD_VOTERS      voters, ids 0..N-1           (default: 1)
#   NANOCLOUD_PEERS       "id=host:port ..." for every replica this node
#                         may link to, itself included, ids 0..4 (the peer
#                         router's slots)
#                         (default: "0=127.0.0.1:<NANOCLOUD_PEER_PORT>")
#   NANOCLOUD_PEER_PORT   this node's peer listener    (default: 7450)
#   NANOCLOUD_PKI         the peer PKI directory       (default:
#                         /etc/nanocloud.io/pki)
#   NANOCLOUD_PEER_TRUST  how a peer link is trusted: `pins` (the PKI
#                         directory's keys, the default) or `authority` (the
#                         cluster's own authority certifies each node's vault
#                         keys as …/replica-<id>.<role>; no PKI directory)
#   NANOCLOUD_TRUST_DOMAIN  the SPIFFE trust domain under `authority`
#                         (default: nanocloud.local)
#   NANOCLOUD_CLIENT_CA   another authority whose client certificates the
#                         API accepts beside bearer tokens, a DER bundle
#                         (default: /etc/nanocloud.io/certs/client-ca.der
#                         when present): a management plane's, whose
#                         customers reach this cluster with kubectl directly
#
# Under `authority` a control plane also holds no API key: its API's TLS
# key is born in the vault too and certified by the same authority, and
# node_pki mints the operator's join — announced as
#   [join] secret=<hex> ca-sha256=<hex>
# and spent with scripts/rig-join.sh — with a bootstrap credential for each
# worker slot (every replica in NANOCLOUD_PEERS past the voters).
#   NANOCLOUD_PLANE_API   a worker's control plane API under `authority`,
#                         host:port: its link ends are certified there
#   NANOCLOUD_SCOPED      a node's private prefixes  (default: the
#                         kubelet's, its sandboxes', probes' and image
#                         cache's — every image record, its blob markers
#                         and its fetch queue among them, are /image-…;
#                         see below)
#   NANOCLOUD_PODS        on the control plane: 1 runs Pods here too
#                         (default: 0; a fresh install's cluster.env says 1)
#   NANOCLOUD_NETPOLICY   1 (the default): NetworkPolicy is computed (the
#                         control plane) and enforced (each node); 0 leaves
#                         it out, and a NetworkPolicy then constrains nothing
#   NANOCLOUD_NODE_PORTS  the NodePort range (default: 30000-32767)
#   NANOCLOUD_LB_POOL     the addresses LoadBalancer Services are given,
#                         <a.b.c.d>/<n> (default: none — such a Service stays
#                         pending). Each node DNATs them; ONE node answers
#                         for each on the link that covers it (node_routes:
#                         the holder of its claim, taken over when that node
#                         goes; for `Local`, only a node with an endpoint)
#   NANOCLOUD_CLUSTER_CIDR  the cluster's Pod CIDR (default: 10.244.0.0/16):
#                         each node is given a /24 of it at registration
#                         (svc_alloc, Node.spec.podCIDR), its Pods their
#                         addresses from that (ipam_pod), and every node
#                         routes each other node's /24 to it (node_routes)
#   NANOCLOUD_DNS_PORT    the cluster DNS's port on the control plane
#                         (default: 53)
#   NANOCLOUD_DNS_SERVICE_IP  the ClusterIP of the Service fronting it,
#                         kube-system/kube-dns, inside the Service range
#                         (10.96.0.0/16) — what a Pod's resolv.conf names
#                         (default: 10.96.0.10; empty: no Service, Pods name
#                         the control plane's address)
#   NANOCLOUD_DEVICE_ADDRESS  where a customer's Devices reach this cluster
#                         (docs/architecture/devices.md): the API a board enrolls
#                         at, `<it>:<the API's port>` (device_pki
#                         `enroll_authority`), and — when this node runs
#                         Pods — the namespaces' MQTT brokers (device_broker
#                         `broker_host`, the brokers' Pods placed here). An
#                         IPv4 address is also put in the API's and the
#                         brokers' certificates (iPAddress SANs) for a client
#                         that dials it (default: NANOCLOUD_NODE_ADDRESS;
#                         none when that is none: a Device's claim then
#                         answers 503 until it is set)
#   NANOCLOUD_DEVICE_BROKER_HOST, NANOCLOUD_DEVICE_BROKER_NODE  the address
#                         boards dial the brokers at and the node it is, when
#                         that is not this one (a control plane that runs no
#                         Pods: a worker's) (default: NANOCLOUD_DEVICE_ADDRESS
#                         and this node when it runs Pods; none otherwise:
#                         no namespace gets a broker)
#   NANOCLOUD_DNS_UPSTREAM  where it forwards every name outside
#                         cluster.local, an IPv4 address (default: the first
#                         nameserver of /etc/resolv.conf that is neither
#                         loopback nor this node; none: such names are
#                         REFUSED)
#
# The image pull, from the node's own config (never from the graph's
# artifacts: the CA is named by path, credentials are a store key):
#
#   NANOCLOUD_REGISTRY    the registry a bare image reference means (one
#                         naming another registry is asked of that
#                         registry, by its name — over TLS, only one the
#                         `tls` client below trusts and may name)
#                         (default: registry.nanocloud.io:5000)
#   NANOCLOUD_REGISTRY_ADDR  where it is dialled, host:port (default: the
#                         registry's own name)
#   NANOCLOUD_REGISTRY_TLS   1: through a `tls` client that authenticates
#                         the registry by its CA and its name (the default);
#                         0: plaintext (a registry on a trusted link only)
#   NANOCLOUD_REGISTRY_CA    that CA, DER (default:
#                         /etc/nanocloud.io/certs/ca.der). Absent: the node
#                         runs the role without the pull, and says so
#   NANOCLOUD_IMAGE_BLOBS    the blob cache (default:
#                         /var/lib/nanocloud.io/image/blobs)
#
# A registry's challenge (OCI token auth, or Basic) is answered with the
# imagePullSecrets of the Pods a pull serves (image_auth.plan), then the
# value `user:password` of the store key /registry-auth/<registry host>, when
# the operator writes one, then anonymously.
#
# A worker's replica is scoped to its node: its private records are kept
# under /~node/<node> in the store, apart from every other node's, and its
# graph names them plainly. The control plane is not scoped.
#
# The PKI directory holds this node's peer key (peer.der, peer.key.der),
# each replica's certificate as peers/<id>.pem, and the admin keys as
# operators/*.pem and observers/*.pem (four of each: the `operations`
# slots). A replica's pin and an admin's are the SHA-256 of the key's raw
# point; trust.pem, written here beside <out> (the PKI directory is root's,
# and the node may run as its own account), is every one of those
# certificates — the anchors the peer links accept.
#
# Under `authority` it holds no key. A worker's holds what joining it
# gave (scripts/rig-join.sh writes both beside the operator's kubeconfig):
# plane-ca.der, the cluster's authority its API is verified by, and
# node.token, its slot's bootstrap credential — which may patch and read
# that slot's two Devices (nanocloud-peers/replica-<id>.server, .client)
# and nothing else. Its link ends are certified through them; node_pki
# reads the credential where the node runs, so no graph carries it.
set -eu

PARAMS_OUT=""
if [ "${1:-}" = --params ]; then
    PARAMS_OUT="$2"
    shift 2
fi
SOURCE="$1"
OUT="$2"
mkdir -p "$(dirname "$OUT")"
HERE="$(cd "$(dirname "$0")" && pwd -P)"
TRUST="$(cd "$(dirname "$OUT")" && pwd -P)/trust.pem"
ENV_FILE="${NANOCLOUD_CLUSTER_ENV:-/etc/nanocloud.io/cluster.env}"
# `NANOCLOUD_*=value` lines; a value already in the environment wins.
if [ -r "$ENV_FILE" ]; then
    while IFS= read -r line; do
        case "$line" in
            NANOCLOUD_*=*)
                k="${line%%=*}"
                eval "[ -n \"\${$k+set}\" ] || $line"
                ;;
        esac
    done < "$ENV_FILE"
fi

fail() { echo "nanocloud-graph: $1" >&2; exit 1; }

ROLE="${NANOCLOUD_ROLE:-plane}"
case "$ROLE" in plane|node) ;; *) fail "NANOCLOUD_ROLE is '$ROLE', not plane or node" ;; esac
NODE_NAME="${NANOCLOUD_NODE_NAME:-$(hostname -s)}"
# The node's labels, as JSON members: what a Pod's nodeSelector names.
case "$(uname -m)" in
    aarch64|arm64) ARCH=arm64 ;;
    x86_64|amd64) ARCH=amd64 ;;
    *) ARCH="$(uname -m)" ;;
esac
FLUXOR_ABI="${NANOCLOUD_FLUXOR_ABI:-$(cat /usr/share/nanocloud/fluxor-abi 2>/dev/null || true)}"
# A board's (NANOCLOUD_NODE_OS=fluxor: fluxor on the metal, not Linux).
NODE_FACTS="\"kubernetes.io/arch\":\"$ARCH\",\"kubernetes.io/os\":\"${NANOCLOUD_NODE_OS:-linux}\",\"kubernetes.io/hostname\":\"$NODE_NAME\""
[ -z "$FLUXOR_ABI" ] || NODE_FACTS="$NODE_FACTS,\"nanocloud.io/fluxor-abi\":\"$FLUXOR_ABI\""
# The node's address, as its Node advertises it (node_lease.plan `renew`).
NODE_ADDRESS="${NANOCLOUD_NODE_ADDRESS-$(ip -4 route get 1.1.1.1 2>/dev/null | sed -n 's/.* src \([0-9.]*\).*/\1/p' | head -1)}"
# The node's capacity, as its Node reports it (status.capacity and
# allocatable, node_lease.plan `renew`): what the scheduler fits requests
# within — its CPUs, its memory, and upstream's 110 Pods.
NODE_CAPACITY="${NANOCLOUD_NODE_CAPACITY-\"cpu\":\"$(nproc 2>/dev/null || echo 1)\",\"memory\":\"$(awk '/^MemTotal:/ {print $2}' /proc/meminfo 2>/dev/null || echo 0)Ki\",\"pods\":\"110\"}"
REPLICA_ID="${NANOCLOUD_REPLICA_ID:-0}"
VOTERS="${NANOCLOUD_VOTERS:-1}"
PEER_PORT="${NANOCLOUD_PEER_PORT:-7450}"
PEERS="${NANOCLOUD_PEERS:-0=127.0.0.1:$PEER_PORT}"
PKI="${NANOCLOUD_PKI:-/etc/nanocloud.io/pki}"
PEER_TRUST="${NANOCLOUD_PEER_TRUST:-pins}"
TRUST_DOMAIN="${NANOCLOUD_TRUST_DOMAIN:-nanocloud.local}"
SCOPED="${NANOCLOUD_SCOPED:-/pod-,/sandboxes/,/metal-sandboxes/,/sandbox-,/tty/,/probe-,/volume-binds/,/image-,/volume-ops/,/np-status/}"
PODS="${NANOCLOUD_PODS:-0}"
CLUSTER_CIDR="${NANOCLOUD_CLUSTER_CIDR:-10.244.0.0/16}"
case "$CLUSTER_CIDR" in
    *[!0-9./]*|"") fail "NANOCLOUD_CLUSTER_CIDR is '$CLUSTER_CIDR', not <a.b.c.d>/<n>" ;;
esac
# The node's privilege profile: on a `rooted` node the workload provider
# runs as `nanocloud-provider`, whose uid no shared-posture workload may
# take (workload_effect `provider_uid`). A `user` node's workloads take
# ids the node never holds, so it names none.
PROVIDER_UID=0
case "${NANOCLOUD_PRIVILEGE:-user}" in
    user) ;;
    rooted)
        PROVIDER_UID="$(id -u nanocloud-provider 2>/dev/null)" \
            || fail "NANOCLOUD_PRIVILEGE is rooted, but there is no nanocloud-provider account (dpkg-reconfigure nanocloud makes it)"
        ;;
    *) fail "NANOCLOUD_PRIVILEGE is '${NANOCLOUD_PRIVILEGE}', not user or rooted" ;;
esac
NETPOLICY="${NANOCLOUD_NETPOLICY:-1}"
case "$NETPOLICY" in 0|1) ;; *) fail "NANOCLOUD_NETPOLICY is '$NETPOLICY', not 0 or 1" ;; esac
case "$ROLE" in
    node) SCOPE="$NODE_NAME"; PODS=1 ;;
    *)
        case "$PODS" in
            1) SCOPE="$NODE_NAME" ;;
            0) SCOPE=""; SCOPED="" ;;
            *) fail "NANOCLOUD_PODS is '$PODS', not 0 or 1" ;;
        esac
        ;;
esac
case "$PEER_TRUST" in
    pins)
        [ -r "$PKI/peer.der" ] && [ -r "$PKI/peer.key.der" ] || fail "no peer key in $PKI"
        ;;
    authority) ;;
    *) fail "NANOCLOUD_PEER_TRUST is '$PEER_TRUST', not pins or authority" ;;
esac

REGISTRY="${NANOCLOUD_REGISTRY:-registry.nanocloud.io:5000}"
REGISTRY_ADDR="${NANOCLOUD_REGISTRY_ADDR:-$REGISTRY}"
REGISTRY_TLS="${NANOCLOUD_REGISTRY_TLS:-1}"
REGISTRY_CA="${NANOCLOUD_REGISTRY_CA:-/etc/nanocloud.io/certs/ca.der}"
IMAGE_BLOBS="${NANOCLOUD_IMAGE_BLOBS:-/var/lib/nanocloud.io/image/blobs}"
REGISTRY_HOST="${REGISTRY%%:*}"
case "$REGISTRY" in
    ""|*/*|*" "*|*'"'*) fail "NANOCLOUD_REGISTRY is '$REGISTRY', not host[:port]" ;;
esac
case "$REGISTRY_ADDR$IMAGE_BLOBS$REGISTRY_CA" in
    *'"'*|*" "*) fail "a registry setting holds a quote or a space" ;;
esac
case "$REGISTRY_TLS" in
    0) PULL=plain ;;
    1) PULL=tls ;;
    *) fail "NANOCLOUD_REGISTRY_TLS is '$REGISTRY_TLS', not 0 or 1" ;;
esac
CLIENT_CA="${NANOCLOUD_CLIENT_CA:-/etc/nanocloud.io/certs/client-ca.der}"
[ -n "${NANOCLOUD_CLIENT_CA:-}" ] && [ ! -r "$CLIENT_CA" ] \
    && fail "NANOCLOUD_CLIENT_CA names $CLIENT_CA, which is not readable"
API_CLIENT_CA=0
[ -r "$CLIENT_CA" ] && API_CLIENT_CA=1

# The role graph: the package's, by this node's key, or composed now.
compose() { # compose <markers|template> [<out>]
    NANOCLOUD_ROLE="$ROLE" NANOCLOUD_PODS="$PODS" NANOCLOUD_NETPOLICY="$NETPOLICY" \
        NANOCLOUD_PEER_TRUST="$PEER_TRUST" NANOCLOUD_IMAGE_PULL="$PULL" \
        NANOCLOUD_API_CLIENT_CA="$API_CLIENT_CA" \
        sh "$HERE/nanocloud-compose.sh" "$@"
}
if [ -d "$SOURCE" ]; then
    case "$ROLE" in
        plane) SOURCE="$SOURCE/controlplane.markers" ;;
        node) SOURCE="$SOURCE/worker.markers" ;;
    esac
fi
if [ "$PULL" = tls ] && [ ! -r "$REGISTRY_CA" ] \
    && grep -q "__KUBELET_MODULES__" "$SOURCE" && { [ "$ROLE" = node ] || [ "$PODS" = 1 ]; }; then
    echo "nanocloud-graph: no registry CA at $REGISTRY_CA: this node does not pull images" \
        "(NANOCLOUD_REGISTRY_CA, or NANOCLOUD_REGISTRY_TLS=0)" >&2
    PULL=none
fi
ROLE_LINE="^# This node's values (nanocloud-graph.sh writes them). Role: "
case "$SOURCE" in
    *.markers)
        [ -r "$SOURCE" ] || fail "no role markers at $SOURCE"
        KEY="$(compose --key "$SOURCE")"
        GRAPH="$(dirname "$SOURCE")/$KEY.yaml"
        [ -r "$GRAPH" ] || fail "this package carries no graph for role $KEY ($GRAPH)"
        ;;
    *)
        if grep -q "$ROLE_LINE" "$SOURCE"; then
            GRAPH="$SOURCE"
        else
            GRAPH="${OUT%.yaml}.role.yaml"
            compose "$SOURCE" "$GRAPH"
        fi
        ;;
esac

# Whether it makes a Pod's volumes, from the graph it runs: a graph that
# composes the volume chain (a volume_files module and the writer of
# /volume-binds/, the binds a sandbox waits for) says so in its labels,
# `nanocloud.io/volumes: "true"` — what the scheduler places a Pod that needs
# volumes by and pod_resolve refuses one by (_shared/podvol.rs). A graph
# without it says nothing, and is given no Pod that needs one.
if grep -q '^    type: volume_files$' "$GRAPH" \
    && grep -q '^    key_prefix: "/volume-binds/"$' "$GRAPH"; then
    NODE_FACTS="$NODE_FACTS,\"nanocloud.io/volumes\":\"true\""
fi

# Where a customer's Devices reach this cluster: the API's endpoint in their
# claim, and the node their namespaces' brokers run on and its address.
DEVICE_ADDRESS="${NANOCLOUD_DEVICE_ADDRESS-$NODE_ADDRESS}"
case "$DEVICE_ADDRESS" in
    *[!0-9A-Za-z.:-]*) fail "NANOCLOUD_DEVICE_ADDRESS is '$DEVICE_ADDRESS', not an address or a host name" ;;
esac
API_PORT="$(sed -n '/^  - name: http$/,/^  - name: /s/^    port: \([0-9][0-9]*\)$/\1/p' "$GRAPH" | head -1)"
DEVICE_ENROLL_AUTHORITY=""
case "$DEVICE_ADDRESS" in
    "") ;;
    *:*) DEVICE_ENROLL_AUTHORITY="[$DEVICE_ADDRESS]:${API_PORT:-7443}" ;;
    *) DEVICE_ENROLL_AUTHORITY="$DEVICE_ADDRESS:${API_PORT:-7443}" ;;
esac
# An IPv4 address, for the iPAddress SAN of the API's certificate.
DEVICE_IP=""
if printf '%s' "$DEVICE_ADDRESS" | grep -Eq '^(25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])(\.(25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])){3}$'; then
    DEVICE_IP="$DEVICE_ADDRESS"
fi
if [ "$PODS" = 1 ]; then
    DEVICE_BROKER_HOST="${NANOCLOUD_DEVICE_BROKER_HOST-$DEVICE_ADDRESS}"
    DEVICE_BROKER_NODE="${NANOCLOUD_DEVICE_BROKER_NODE-$NODE_NAME}"
else
    DEVICE_BROKER_HOST="${NANOCLOUD_DEVICE_BROKER_HOST-}"
    DEVICE_BROKER_NODE="${NANOCLOUD_DEVICE_BROKER_NODE-}"
fi
case "$DEVICE_BROKER_HOST$DEVICE_BROKER_NODE" in
    *[!0-9A-Za-z.:-]*) fail "NANOCLOUD_DEVICE_BROKER_HOST/NODE hold something not an address or a name" ;;
esac

# The cluster's Service plane: its DNS, its ports and addresses.
DNS_PORT="${NANOCLOUD_DNS_PORT:-53}"
if [ -n "${NANOCLOUD_DNS_UPSTREAM+set}" ]; then
    DNS_UPSTREAM="$NANOCLOUD_DNS_UPSTREAM"
else
    DNS_UPSTREAM="$(awk -v self="$NODE_ADDRESS" '$1 == "nameserver" && $2 ~ /^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$/ \
        && $2 !~ /^127\./ && $2 != self { print $2; exit }' /etc/resolv.conf 2>/dev/null || true)"
fi
case "$DNS_PORT$DNS_UPSTREAM" in
    *[!0-9.]*) fail "NANOCLOUD_DNS_PORT or NANOCLOUD_DNS_UPSTREAM is not a number or an address" ;;
esac
NODE_PORTS="${NANOCLOUD_NODE_PORTS:-30000-32767}"
LB_POOL="${NANOCLOUD_LB_POOL:-}"
case "$NODE_PORTS" in *[!0-9-]*|"") fail "NANOCLOUD_NODE_PORTS is '$NODE_PORTS', not <lo>-<hi>" ;; esac
case "$LB_POOL" in *[!0-9./]*) fail "NANOCLOUD_LB_POOL is '$LB_POOL', not <a.b.c.d>/<n>" ;; esac
# Where Pods reach it: this node's address, behind the ClusterIP of the
# Service fronting it (/cluster-dns); none without an address.
DNS_SERVICE_IP="${NANOCLOUD_DNS_SERVICE_IP-10.96.0.10}"
case "$DNS_SERVICE_IP" in *[!0-9.]*) fail "NANOCLOUD_DNS_SERVICE_IP is '$DNS_SERVICE_IP', not an address" ;; esac
[ -n "$NODE_ADDRESS" ] || DNS_SERVICE_IP=""

pin() { # the SHA-256 of a certificate's raw P-256 point
    openssl x509 -in "$1" -noout -pubkey \
        | openssl pkey -pubin -outform DER 2>/dev/null | tail -c 65 | sha256sum | cut -d' ' -f1
}

# The values, one `name<TAB>value` line apiece.
VALUES="${OUT%.yaml}.values"
: >"$VALUES"
v() { printf '%s\t%s\n' "$1" "$2" >>"$VALUES"; }
v node_name "$NODE_NAME"
v node_facts "$NODE_FACTS"
v node_address "$NODE_ADDRESS"
v node_capacity "$NODE_CAPACITY"
v replica_id "$REPLICA_ID"
v voters "$VOTERS"
v quorum "$((VOTERS / 2 + 1))"
v peer_port "$PEER_PORT"
v pki "$PKI"
v peer_trust "$TRUST"
v trust_domain "$TRUST_DOMAIN"
v scope "$SCOPE"
v scoped "$SCOPED"
v cluster_cidr "$CLUSTER_CIDR"
v provider_uid "$PROVIDER_UID"
v image_blobs "$IMAGE_BLOBS"
v registry "$REGISTRY"
v registry_addr "$REGISTRY_ADDR"
v registry_host "$REGISTRY_HOST"
v registry_ca "$REGISTRY_CA"
v client_ca "$CLIENT_CA"
v device_enroll_authority "$DEVICE_ENROLL_AUTHORITY"
v device_broker_host "$DEVICE_BROKER_HOST"
v device_broker_node "$DEVICE_BROKER_NODE"
v device_ip "$DEVICE_IP"
v dns_port "$DNS_PORT"
v dns_upstream "$DNS_UPSTREAM"
v dns_service_ip "$DNS_SERVICE_IP"
v node_ports "$NODE_PORTS"
v lb_pool "$LB_POOL"
# Every value whole (a board's record holds each as one key): the ones
# made of others.
v node_where "metadata.name=$NODE_NAME"
v registry_credentials "/registry-auth/$REGISTRY_HOST"
# The peers' SPIFFE path under `authority`: kagi's device identities,
# tenant nanocloud-peers (spiffe://<domain>/device/<tenant>/<device>).
v peer_uri "spiffe://$TRUST_DOMAIN/device/nanocloud-peers/"
v peer_principal "spiffe://$TRUST_DOMAIN/device/nanocloud-peers/replica-"
v peer_cert "$PKI/peer.der"
v peer_key "$PKI/peer.key.der"
v bearer_file "$PKI/node.token"
v plane_ca "$PKI/plane-ca.der"
v replica_subject "CN=replica-$REPLICA_ID"
for role in server client; do
    v "replica_device_$role" "replica-$REPLICA_ID.$role"
    v "replica_remote_$role" "/apis/nanocloud.io/v1/namespaces/nanocloud-peers/devices/replica-$REPLICA_ID.$role"
done

# peer_router: one address and (under `pins`) one pin per replica, ids
# 0..4, its every slot.
MAX=-1
for p in $PEERS; do
    id="${p%%=*}"
    case "$id" in ''|*[!0-9]*) fail "NANOCLOUD_PEERS names '$p', not <id>=<host:port>" ;; esac
    [ "$id" -le 4 ] || fail "replica $id: the peer router has five slots, ids 0..4"
    [ "$id" -gt "$MAX" ] && MAX="$id"
done
[ "$REPLICA_ID" -le "$MAX" ] || fail "replica $REPLICA_ID is not in NANOCLOUD_PEERS"
v peer_count "$((MAX + 1))"
SLOTS=""
for p in $PEERS; do
    id="${p%%=*}"
    v "peer$id" "${p#*=}"
    [ "$id" -ge "$VOTERS" ] && SLOTS="${SLOTS:+$SLOTS,}$id"
    [ "$PEER_TRUST" = pins ] || continue
    cert="$PKI/peers/$id.pem"
    [ -r "$cert" ] || fail "no certificate for replica $id ($cert)"
    v "peer${id}_key" "$(pin "$cert")"
done
# The worker slots a join carries a credential for (a replica past the
# voters).
v join_nodes "$SLOTS"

# Under `authority`, a worker's link ends are certified through the plane's
# API, with the credentials its join gave.
if [ "$PEER_TRUST" = authority ] && [ "$ROLE" = node ]; then
    PLANE_API="${NANOCLOUD_PLANE_API:-}"
    [ -n "$PLANE_API" ] || fail "a worker under authority needs NANOCLOUD_PLANE_API (host:port)"
    [ -r "$PKI/plane-ca.der" ] && [ -r "$PKI/node.token" ] \
        || fail "no join credentials in $PKI (plane-ca.der, node.token)"
    v plane_api "$PLANE_API"
fi

# operations: the keys wire admin is judged by, four of each.
admin_keys() { # admin_keys <dir> <param prefix>
    n=0
    for c in "$1"/*.pem; do
        [ -r "$c" ] || continue
        [ "$n" -lt 4 ] || fail "more than four keys in $1 (the operations slots)"
        v "$2$n" "$(pin "$c")"
        n=$((n + 1))
    done
}
admin_keys "$PKI/operators" operator_key
admin_keys "$PKI/observers" observer_key

# The anchors a pinned peer link accepts: every replica and every admin key.
if [ "$PEER_TRUST" = pins ]; then
    umask 022
    cat "$PKI"/peers/*.pem $(ls "$PKI"/operators/*.pem "$PKI"/observers/*.pem 2>/dev/null) \
        > "$TRUST.new"
    mv "$TRUST.new" "$TRUST"
fi

# The values the role graph declares: a params file beside the graph as
# built (the unit's: fluxor renders them), or written in place (a test's,
# the CLI applet's: the graph as fluxor would render it, its params block
# gone). A declared param this node gives no value keeps its default.
DECLARED="$(awk '/^params:$/ { p = 1; next } p && /^  [a-z0-9_]*: / { sub(/^  /, ""); sub(/:.*/, ""); print; next } p { exit }' "$GRAPH")"
if [ -n "$PARAMS_OUT" ]; then
    umask 022
    awk -F '\t' -v declared=" $(echo $DECLARED) " -v ints=" replica_id voters quorum peer_count peer_port dns_port provider_uid " '
        index(declared, " " $1 " ") {
            val = $2
            if (index(ints, " " $1 " ") == 0) {
                gsub(/\\/, "\\\\", val); gsub(/"/, "\\\"", val); val = "\"" val "\""
            }
            print $1 " = " val
        }' "$VALUES" >"$PARAMS_OUT.new"
    mv "$PARAMS_OUT.new" "$PARAMS_OUT"
    ln -sfn "$(cd "$(dirname "$GRAPH")" && pwd -P)/$(basename "$GRAPH")" "$OUT"
else
    awk -F '\t' '
        NR == FNR { val[$1] = $2; have[$1] = 1; next }
        /^# This node.s values / { next }
        /^params:$/ { p = 1; next }
        p && /^  [a-z0-9_]*: [{] type: / {
            n = $0; sub(/^  /, "", n); sub(/:.*/, "", n)
            if (!(n in have)) {
                d = $0
                if (sub(/.*default: /, "", d)) { sub(/ [}]$/, "", d); gsub(/^"|"$/, "", d) } else d = ""
                val[n] = d
            }
            next
        }
        p && /^$/ { next }
        p { p = 0 }
        {
            line = $0; out = ""
            while ((i = index(line, "${param:")) > 0) {
                rest = substr(line, i + 8); j = index(rest, "}")
                if (j == 0) break
                out = out substr(line, 1, i - 1) val[substr(rest, 1, j - 1)]
                line = substr(rest, j + 1)
            }
            print out line
        }' "$VALUES" "$GRAPH" >"$OUT.new"
    mv "$OUT.new" "$OUT"
fi
rm -f "$VALUES"
