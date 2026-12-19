#!/bin/sh
# Compose a role graph from its template: the build machine's half of a
# node's graph. Every node of a role and its features runs the same graph;
# what makes one node itself is its values, which the graph names as params
# (`${param:<name>}`, declared under `params:`) and the node supplies at
# each start (nanocloud-graph.sh writes them; `fluxor run --params` takes
# them). Nothing here reads the node: no host fact, no PKI, no cluster.env.
#
#   nanocloud-compose.sh <template> <out>     compose the role graph
#   nanocloud-compose.sh --key <template>     print its role key
#
# The role key names a template and the features it was composed with,
# `<template>[.pods].<trust>[.np|.nonp][.pull-<mode>][.clientca]` (a feature
# the template has no part for is left out): the package carries one graph
# per key (/usr/share/nanocloud/roles/<key>.yaml), and a node picks its own
# by computing the same key from its cluster.env.
#
# A template names the graphs it is built from at `__<NAME>_MODULES__` and
# `__<NAME>_WIRING__`; their modules and wiring are spliced there:
#
#   REPLICA  the store's replica (fluxor-replica.yaml;
#            NANOCLOUD_REPLICA_FRAGMENT overrides)
#   KUBELET  the node's pod plane: the kubelet's chains and its sandbox
#            runtime (fluxor-podlifecycle.yaml; NANOCLOUD_KUBELET_FRAGMENT
#            overrides) and its image pull (fluxor-imagepull.yaml;
#            NANOCLOUD_IMAGE_FRAGMENT overrides) — on a worker always; on
#            the control plane when it runs Pods too (pods), with the
#            node's own lease (worker.yaml's), so a cluster of one is its
#            own node — and the node's dataplane enforcement: the
#            `net_apply` nodes of the proxy and the NetworkPolicy graphs
#            (below), which realize the cluster's rows as the node's packet
#            policy
#   SERVICES the cluster's Service plane, on the control plane (a template
#            naming `__SERVICES_MODULES__`): the endpoints controller
#            (fluxor-endpoints.yaml), the cluster DNS (fluxor-dns.yaml), and
#            the proxy's chain (fluxor-proxy.yaml) and the NetworkPolicy
#            chain (fluxor-netpolicy.yaml) — every node of those but their
#            `net_apply`, which each node runs for itself (KUBELET)
#
# A fragment is found beside the template under its source name
# (fluxor-<x>.yaml) or its installed name (<x>.yaml).
#
# The features, from the environment:
#
#   NANOCLOUD_ROLE        plane or node                (default: plane)
#   NANOCLOUD_PODS        on the control plane: 1 runs Pods too (default: 0;
#                         a worker always does)
#   NANOCLOUD_NETPOLICY   1 (the default): NetworkPolicy is computed (the
#                         control plane) and enforced (each node); 0 leaves
#                         it out
#   NANOCLOUD_PEER_TRUST  how a peer link is trusted: `pins` (the PKI
#                         directory's keys, the default) or `authority` (the
#                         cluster's own authority certifies each node's
#                         vault keys)
#   NANOCLOUD_IMAGE_PULL  how the node pulls images: `tls` (through a `tls`
#                         client that authenticates the registry by its CA
#                         and its name, the default), `plain` (a registry on
#                         a trusted link) or `none` (no pull)
#   NANOCLOUD_API_CLIENT_CA  1: the API also accepts client certificates of
#                         another authority, a DER bundle at the param
#                         `client_ca` (default: 0)
set -eu

fail() { echo "nanocloud-compose: $1" >&2; exit 1; }

KEY_ONLY=0
if [ "${1:-}" = --key ]; then
    KEY_ONLY=1
    shift
fi
TEMPLATE="$1"
[ -r "$TEMPLATE" ] || fail "no template at $TEMPLATE"

ROLE="${NANOCLOUD_ROLE:-plane}"
PODS="${NANOCLOUD_PODS:-0}"
NETPOLICY="${NANOCLOUD_NETPOLICY:-1}"
PEER_TRUST="${NANOCLOUD_PEER_TRUST:-pins}"
PULL="${NANOCLOUD_IMAGE_PULL:-tls}"
CLIENT_CA="${NANOCLOUD_API_CLIENT_CA:-0}"
case "$ROLE" in plane|node) ;; *) fail "NANOCLOUD_ROLE is '$ROLE', not plane or node" ;; esac
case "$PODS" in 0|1) ;; *) fail "NANOCLOUD_PODS is '$PODS', not 0 or 1" ;; esac
case "$NETPOLICY" in 0|1) ;; *) fail "NANOCLOUD_NETPOLICY is '$NETPOLICY', not 0 or 1" ;; esac
case "$PEER_TRUST" in pins|authority) ;; *) fail "NANOCLOUD_PEER_TRUST is '$PEER_TRUST', not pins or authority" ;; esac
case "$PULL" in tls|plain|none) ;; *) fail "NANOCLOUD_IMAGE_PULL is '$PULL', not tls, plain or none" ;; esac
case "$CLIENT_CA" in 0|1) ;; *) fail "NANOCLOUD_API_CLIENT_CA is '$CLIENT_CA', not 0 or 1" ;; esac
[ "$ROLE" = node ] && PODS=1

has() { grep -q "$1" "$TEMPLATE"; }
KUBELET=0
[ "$PODS" = 1 ] && has "__KUBELET_MODULES__" && KUBELET=1
SERVICES=0
has "__SERVICES_MODULES__" && SERVICES=1
API=0
has "__API_IDENTITY__" && API=1

# The role key: the template's name and each feature it has a part for.
BASE="$(basename "$TEMPLATE")"
BASE="${BASE%.in}"
BASE="${BASE%.markers}"
BASE="${BASE%.yaml}"
BASE="${BASE#fluxor-}"
KEY="$BASE"
[ "$ROLE" = node ] || [ "$KUBELET" = 0 ] || KEY="$KEY.pods"
KEY="$KEY.$PEER_TRUST"
if [ "$KUBELET" = 1 ] || [ "$SERVICES" = 1 ]; then
    if [ "$NETPOLICY" = 1 ]; then KEY="$KEY.np"; else KEY="$KEY.nonp"; fi
fi
[ "$KUBELET" = 0 ] || KEY="$KEY.pull-$PULL"
[ "$API" = 0 ] || [ "$CLIENT_CA" = 0 ] || KEY="$KEY.clientca"
if [ "$KEY_ONLY" = 1 ]; then
    echo "$KEY"
    exit 0
fi

OUT="$2"
mkdir -p "$(dirname "$OUT")"

# p <name>: the placeholder of a param the node supplies.
p() { printf '${param:%s}' "$1"; }

# The dataplane graphs a node enforces (their net_apply) and the control
# plane computes (the rest).
DATAPLANE="proxy"
[ "$NETPOLICY" = 0 ] || DATAPLANE="$DATAPLANE netpolicy"

# fragment <override> <name>: the graph to splice.
fragment() {
    for f in "$1" "$(dirname "$TEMPLATE")/fluxor-$2.yaml" "$(dirname "$TEMPLATE")/$2.yaml"; do
        [ -n "$f" ] && [ -r "$f" ] && { echo "$f"; return 0; }
    done
    return 1
}
modules_of() { sed -n '/^modules:$/,/^wiring:$/p' "$1" | sed '1d;$d'; }
wiring_of() { sed -n '/^wiring:$/,$p' "$1" | sed '1d'; }
# A dataplane graph split in two: the node's enforcement (its `net_apply`
# nodes) and the rest (the cluster's chains).
#   applied_of <graph>            the net_apply nodes' names
#   split_modules <graph> in|out  their module blocks / every other one
#   split_wiring <graph> in|out   the edges touching them / every other one
applied_of() { modules_of "$1" | awk '/^  - name: /{n=$3} /^    type: net_apply$/{print n}'; }
split_modules() {
    modules_of "$1" | awk -v names=" $(applied_of "$1" | tr '\n' ' ')" -v want="$2" '
        /^  - name: / { hit = index(names, " " $3 " ") > 0 }
        { if ((want == "in") == hit) print }'
}
split_wiring() {
    wiring_of "$1" | awk -v names=" $(applied_of "$1" | tr '\n' ' ')" -v want="$2" '
        function end() { if (e != "" && (want == "in") == hit) printf "%s", e; e = ""; hit = 0 }
        /^  - from: / { end(); split($3, a, "."); hit = index(names, " " a[1] " ") > 0; e = $0 "\n"; next }
        /^    to: / { split($2, a, "."); if (index(names, " " a[1] " ") > 0) hit = 1; e = e $0 "\n"; next }
        /^    / { e = e $0 "\n"; next }
        { end() }
        END { end() }'
}

F="$(fragment "${NANOCLOUD_REPLICA_FRAGMENT:-}" replica)" || fail "no replica fragment beside $TEMPLATE"
REPLICA_MODULES="$(modules_of "$F")"
REPLICA_WIRING="$(wiring_of "$F")"
# The template's router, if it has one, reads the replies to the store's
# own proposals; without one nothing does (the gateway's client_replies).
CLIENT_REPLIES=0
grep -q "^  - from: gateway.client_responses" "$TEMPLATE" && CLIENT_REPLIES=1

KUBELET_MODULES=""
KUBELET_WIRING=""
if [ "$KUBELET" = 1 ]; then
    F="$(fragment "${NANOCLOUD_KUBELET_FRAGMENT:-}" podlifecycle)" || fail "no kubelet graph beside $TEMPLATE"
    # Its blob cache is the pull's; the cluster's Pod range, which no Pod's
    # network declaration may overlap; the provider's uid.
    KUBELET_MODULES="$(modules_of "$F" \
        | sed "s#^    blobs: \"/var/lib/nanocloud.io/image/blobs\"\$#    blobs: \"$(p image_blobs)\"\\n    cluster_cidr: \"$(p cluster_cidr)\"\\n    provider_uid: $(p provider_uid)#")"
    KUBELET_WIRING="$(wiring_of "$F")"
    if [ "$PULL" != none ]; then
        # The image pull, given the node's registry.
        F="$(fragment "${NANOCLOUD_IMAGE_FRAGMENT:-}" imagepull)" || fail "no image graph beside $TEMPLATE"
        IMAGE_MODULES="$(modules_of "$F" | sed \
            -e "s#^    authority: \"registry.nanocloud.io:5000\"\$#    authority: \"$(p registry_addr)\"#" \
            -e "s#^    label: \"registry.nanocloud.io:5000\"\$#    label: \"$(p registry)\"#" \
            -e "s#^    credentials: \"/registry-auth/registry.nanocloud.io\"\$#    credentials: \"$(p registry_credentials)\"#" \
            -e "s#^    dir: \"/var/lib/nanocloud.io/image/blobs\"\$#    dir: \"$(p image_blobs)\"#" \
            -e "s#^    blobs: \"/var/lib/nanocloud.io/image/blobs\"\$#    blobs: \"$(p image_blobs)\"#")"
        IMAGE_WIRING="$(wiring_of "$F")"
        if [ "$PULL" = tls ]; then
            # fetch <-> fetch_tls <-> linux_net, in place of fetch <-> linux_net.
            IMAGE_MODULES="$IMAGE_MODULES
  - name: fetch_tls
    type: tls
    mode: 0
    alpn_h1_only: 1
    peer_auth: 2
    trust: \"$(p registry_ca)\"
    verify_hostname: \"$(p registry_host)\""
            IMAGE_WIRING="$(printf '%s\n' "$IMAGE_WIRING" | awk '
                /^  - from: / { f = $3; next }
                /^    to: / { t = $2
                    if (!((f ~ /^linux_net\./ && t ~ /^fetch\./) || (f ~ /^fetch\./ && t ~ /^linux_net\./)))
                        printf "  - from: %s\n    to: %s\n", f, t
                    next }
                { print }')
  - from: linux_net.net_out
    to: fetch_tls.cipher_in
  - from: fetch_tls.cipher_out
    to: linux_net.net_in
  - from: fetch_tls.clear_out
    to: fetch.net_in
  - from: fetch.net_out
    to: fetch_tls.clear_in"
        fi
        KUBELET_MODULES="$KUBELET_MODULES
$IMAGE_MODULES"
        KUBELET_WIRING="$KUBELET_WIRING
$IMAGE_WIRING"
    fi
    # The node's dataplane enforcement: the proxy's (and NetworkPolicy's)
    # rows, realized as the node's packet policy. Its node and host ports
    # are DNATed at its own address, and its name says which backends are
    # its own.
    NODE_ADDR_LINE="\\n    node_name: \"$(p node_name)\"\\n    node_address: \"$(p node_address)\""
    for g in $DATAPLANE; do
        F="$(fragment "" "$g")" || fail "no $g graph beside $TEMPLATE"
        KUBELET_MODULES="$KUBELET_MODULES
$(split_modules "$F" in | sed "s#^    table: \"proxy\"\$#    table: \"proxy\"$NODE_ADDR_LINE#")"
        KUBELET_WIRING="$KUBELET_WIRING
$(split_wiring "$F" in)"
    done
    # The node's net_route writer: its segment from its Pod CIDR, its peer
    # routes to every other node's, and the load-balancer addresses it
    # answers for (node_routes). Before any Pod of it is given an address
    # of its own: pod_resolve gives one only once the node says its segment
    # is in place.
    KUBELET_MODULES="$KUBELET_MODULES
  - name: node_routes
    type: node_routes
    node_name: \"$(p node_name)\"
    cluster_cidr: \"$(p cluster_cidr)\""
    # The control plane's own lease, as a worker keeps its (worker.yaml).
    if [ "$ROLE" != node ]; then
        F="$(fragment "" worker)" || fail "no worker graph beside $TEMPLATE"
        LEASE="$(sed -n '/^  - name: nl_self$/,/^wiring:$/p' "$F" | sed '$d')"
        [ -n "$LEASE" ] || fail "no node lease (nl_self) in $F"
        KUBELET_MODULES="$KUBELET_MODULES
$LEASE"
        KUBELET_WIRING="$KUBELET_WIRING
  - from: nl_self.record_out
    to: nl_renew.request_in"
    fi
fi

# The cluster's Service plane, where the template names it (the control
# plane): endpoints, DNS, and the proxy's and NetworkPolicy's chains.
SERVICES_MODULES=""
SERVICES_WIRING=""
if [ "$SERVICES" = 1 ]; then
    for g in endpoints dns $DATAPLANE; do
        F="$(fragment "" "$g")" || fail "no $g graph beside $TEMPLATE"
        SERVICES_MODULES="$SERVICES_MODULES
$(split_modules "$F" out)"
        SERVICES_WIRING="$SERVICES_WIRING
$(split_wiring "$F" out)"
    done
    # Its upstream, and where Pods reach it: the node's address, behind the
    # ClusterIP of the Service fronting it (/cluster-dns). Every node's Pod
    # CIDR is carved from the cluster's.
    UP_LINE="\\n    upstream: \"$(p dns_upstream)\"\\n    address: \"$(p node_address)\"\\n    service_ip: \"$(p dns_service_ip)\""
    LB_LINE="\\n    lb_pool: \"$(p lb_pool)\"\\n    cluster_cidr: \"$(p cluster_cidr)\""
    SERVICES_MODULES="$(printf '%s\n' "$SERVICES_MODULES" \
        | sed -e "/^  - name: cluster_dns\$/,/^  - name: /s#^    port: 53\$#    port: $(p dns_port)$UP_LINE#" \
              -e "s#^    node_ports: \"30000-32767\"\$#    node_ports: \"$(p node_ports)\"$LB_LINE#")"
    SERVICES_MODULES="${SERVICES_MODULES#
}"
    SERVICES_WIRING="${SERVICES_WIRING#
}"
fi

# Every value the node gives is a whole param: a board takes each as one
# provisioned key, which cannot be spliced into other text. So the peers'
# SPIFFE path under `authority` (kagi's device identities, tenant
# nanocloud-peers: spiffe://<domain>/device/<tenant>/<device>) is the node's
# `peer_uri`, and its replica's principal under it `peer_principal`.

# peer_router: one address (and under `pins` one pin) per replica slot,
# ids 0..4, the router's every slot; a slot the node leaves empty is none.
PEER_LINES="peer_count: $(p peer_count)"
for id in 0 1 2 3 4; do
    PEER_LINES="$PEER_LINES
      peer$id: \"$(p "peer$id")\""
    [ "$PEER_TRUST" = pins ] || continue
    PEER_LINES="$PEER_LINES
      peer${id}_key: \"$(p "peer${id}_key")\""
done

# How each link end is trusted, and how the router binds a replica.
if [ "$PEER_TRUST" = authority ]; then
    peer_tls() { # peer_tls <role>
        printf '    peer_auth: ca_uri\n    identity_label: "nanocloud.peer.%s"\n    trust_issuer: 1\n    verify_uri: "%s"' \
            "$1" "$(p peer_uri)"
    }
    PEER_SERVER_TRUST="$(peer_tls server)"
    PEER_CLIENT_TRUST="$(peer_tls client)"
    PEER_POLICY="require_identity: principal
      principal_prefix: \"$(p peer_principal)\""
    # The control plane admits a learner slot (an id past its voters) once
    # that slot's principal binds: only its join could have certified it.
    [ "$ROLE" = node ] || PEER_POLICY="$PEER_POLICY
      voters: $(p voters)"
else
    peer_tls() {
        printf '    peer_auth: pinned\n    trust: "%s"\n    cert_file: "%s"\n    key_file: "%s"' \
            "$(p peer_trust)" "$(p peer_cert)" "$(p peer_key)"
    }
    PEER_SERVER_TRUST="$(peer_tls)"
    PEER_CLIENT_TRUST="$(peer_tls)"
    PEER_POLICY="require_identity: pinned"
fi

# Under `authority`, who certifies each link end's vault key: on the
# control plane, its own authority (kagi's certificate_endpoint, in its
# graph); on a worker, that authority through the plane's API — the slot's
# Devices, patched and read back with the slot's bootstrap credential (read
# from the PKI directory where the node runs, never carried in the graph),
# over TLS verified by the joined authority.
PEER_PKI_MODULES=""
PEER_PKI_WIRING=""
API_IDENTITY='    cert_file: "/etc/nanocloud.io/certs/server.der"
    key_file: "/etc/nanocloud.io/certs/server.key.der"'
OWN_AUTHORITY=0
if [ "$PEER_TRUST" = authority ]; then
    if [ "$ROLE" = node ]; then
        for role in server client; do
            PEER_PKI_MODULES="$PEER_PKI_MODULES
  - name: node_pki_peer_$role
    type: node_pki
    remote: \"$(p "replica_remote_$role")\"
    bearer_file: \"$(p bearer_file)\""
            PEER_PKI_WIRING="$PEER_PKI_WIRING
  - from: peer_tls_$role.identity_req
    to: node_pki_peer_$role.identity_req
  - from: node_pki_peer_$role.identity_cert
    to: peer_tls_$role.identity_cert
  - from: node_pki_peer_$role.request_out
    to: plane_api.request_in
  - from: plane_api.response_out
    to: node_pki_peer_$role.response_in"
        done
        PEER_PKI_MODULES="$PEER_PKI_MODULES
  - name: plane_api
    type: http
    variant: h1_exchange
    params:
      mode: 1
      authority: \"$(p plane_api)\"
  - name: plane_tls
    type: tls
    mode: 0
    alpn_h1_only: 1
    peer_auth: 2
    trust: \"$(p plane_ca)\"
    verify_hostname: \"kubernetes.default.svc.cluster.local\""
        PEER_PKI_WIRING="$PEER_PKI_WIRING
  - from: plane_api.net_out
    to: plane_tls.clear_in
  - from: plane_tls.clear_out
    to: plane_api.net_in
  - from: linux_net.net_out
    to: plane_tls.cipher_in
  - from: plane_tls.cipher_out
    to: linux_net.net_in"
    else
        # A plane graph without the authority of its own (the CLI applet,
        # the node's replica run offline) carries it: the same vault key
        # (`nanocloud.ca`) in the same vault certifies the same principals.
        grep -q "^  - name: certificate_endpoint$" "$TEMPLATE" || OWN_AUTHORITY=1
        # The API's identity, and the join — where the graph serves the API
        # (the control plane's; not the CLI applet's): an admin credential
        # for the operator, and one per worker slot (a replica past the
        # voters).
        if [ "$API" = 1 ]; then
            API_IDENTITY='    identity_label: "nanocloud.api"'
            PEER_PKI_MODULES="
  - name: node_pki
    subject: \"CN=kubernetes\"
    tenant: \"nanocloud\"
    device: \"$(p node_name)\"
    dns: \"kubernetes.default.svc.cluster.local\"
    ip: \"$(p device_ip)\"
    join: 1
    join_nodes: \"$(p join_nodes)\""
            PEER_PKI_WIRING="
  - from: tls.identity_req
    to: node_pki.identity_req
  - from: node_pki.identity_cert
    to: tls.identity_cert
  - from: node_pki.request_out
    to: certificate_endpoint.request_in
  - from: certificate_endpoint.response_out
    to: node_pki.response_in"
        fi
        # Both peer link ends in one node_pki: extra identities of the
        # API's where the graph serves the API; otherwise (the CLI applet)
        # a node_pki of their own, the server end its first identity.
        if [ "$API" = 1 ]; then
            PKI_NAME=node_pki
            ROLES="server client"
        else
            PKI_NAME=node_pki_peers
            ROLES="client"
            PEER_PKI_MODULES="$PEER_PKI_MODULES
  - name: node_pki_peers
    type: node_pki
    subject: \"$(p replica_subject)\"
    tenant: \"nanocloud-peers\"
    device: \"$(p replica_device_server)\"
    join: 0"
            PEER_PKI_WIRING="$PEER_PKI_WIRING
  - from: peer_tls_server.identity_req
    to: node_pki_peers.identity_req
  - from: node_pki_peers.identity_cert
    to: peer_tls_server.identity_cert
  - from: node_pki_peers.request_out
    to: certificate_endpoint.request_in
  - from: certificate_endpoint.response_out
    to: node_pki_peers.response_in"
        fi
        n=2
        for role in $ROLES; do
            PEER_PKI_MODULES="$PEER_PKI_MODULES
    id${n}_subject: \"$(p replica_subject)\"
    id${n}_tenant: \"nanocloud-peers\"
    id${n}_device: \"$(p "replica_device_$role")\""
            PEER_PKI_WIRING="$PEER_PKI_WIRING
  - from: peer_tls_$role.identity_req
    to: $PKI_NAME.identity_req_$n
  - from: $PKI_NAME.identity_cert_$n
    to: peer_tls_$role.identity_cert"
            n=$((n + 1))
        done
    fi
fi
if [ "$OWN_AUTHORITY" = 1 ]; then
    PEER_PKI_MODULES="$PEER_PKI_MODULES
  - name: certificate_endpoint
    issuer_cn: \"nanocloud-ca\"
    trust_domain: \"$(p trust_domain)\"
    dns_suffix: \".svc.cluster.local\"
    key_label: \"nanocloud.ca\""
fi
PEER_PKI_MODULES="${PEER_PKI_MODULES#
}"
PEER_PKI_WIRING="${PEER_PKI_WIRING#
}"

# Client certificates at the API, beside bearer tokens on the same listener
# (`verify_peer: 2`: a certificate is asked for, a client without one is
# served as before, one presented is verified, and its identity is
# `peer:<sha256 of its raw public key>` for RBAC). The anchors: under
# `authority` the cluster's own (`trust_issuer`, the issuer of the API's
# certificate), and with `clientca` another authority's — a DER bundle, one
# or more certificates end to end, such as a management plane's (Acorn)
# whose customers' certificates kubectl presents here directly. With no
# anchor at all a certificate could be verified against nothing, so none is
# asked for (`verify_peer: 0`).
API_CLIENT=""
case "$API_IDENTITY" in
    *identity_label*) API_CLIENT='    peer_auth: 2
    trust_issuer: 1' ;;
esac
if [ "$CLIENT_CA" = 1 ]; then
    API_CLIENT="${API_CLIENT:-    peer_auth: 2}
    trust: \"$(p client_ca)\""
fi
if [ -n "$API_CLIENT" ]; then
    API_IDENTITY="    verify_peer: 2
$API_CLIENT
$API_IDENTITY"
else
    API_IDENTITY="    verify_peer: 0
$API_IDENTITY"
fi

# operations: the keys wire admin is judged by, its every slot (a slot the
# node leaves empty pins no one; under `authority` none is pinned: the
# plane's own learner admission is local).
ADMIN_LINES="operator_key0: \"$(p operator_key0)\""
for k in operator_key1 operator_key2 operator_key3 observer_key0 observer_key1 observer_key2 observer_key3; do
    ADMIN_LINES="$ADMIN_LINES
      $k: \"$(p $k)\""
done

fluxor render-template "$TEMPLATE" \
    --var "REPLICA_MODULES=$REPLICA_MODULES" \
    --var "REPLICA_WIRING=$REPLICA_WIRING" \
    --var "KUBELET_MODULES=$KUBELET_MODULES" \
    --var "KUBELET_WIRING=$KUBELET_WIRING" \
    --var "SERVICES_MODULES=$SERVICES_MODULES" \
    --var "SERVICES_WIRING=$SERVICES_WIRING" \
    --var "NODE_NAME=$(p node_name)" \
    --var "NODE_WHERE=$(p node_where)" \
    --var "NODE_FACTS=$(p node_facts)" \
    --var "NODE_ADDRESS=$(p node_address)" \
    --var "NODE_CAPACITY=$(p node_capacity)" \
    --var "REPLICA_ID=$(p replica_id)" \
    --var "VOTERS=$(p voters)" \
    --var "QUORUM=$(p quorum)" \
    --var "PEER_PORT=$(p peer_port)" \
    --var "PKI=$(p pki)" \
    --var "SCOPE=$(p scope)" \
    --var "SCOPED=$(p scoped)" \
    --var "CLIENT_REPLIES=$CLIENT_REPLIES" \
    --var "PEERS=$PEER_LINES" \
    --var "PEER_SERVER_TRUST=$PEER_SERVER_TRUST" \
    --var "PEER_CLIENT_TRUST=$PEER_CLIENT_TRUST" \
    --var "PEER_POLICY=$PEER_POLICY" \
    --var "PEER_PKI_MODULES=$PEER_PKI_MODULES" \
    --var "PEER_PKI_WIRING=$PEER_PKI_WIRING" \
    --var "API_IDENTITY=$API_IDENTITY" \
    --var "DEVICE_ENROLL_AUTHORITY=$(p device_enroll_authority)" \
    --var "DEVICE_BROKER_HOST=$(p device_broker_host)" \
    --var "DEVICE_BROKER_NODE=$(p device_broker_node)" \
    --var "ADMIN_KEYS=$ADMIN_LINES" \
    --output "$OUT.body"

# The params the graph names, declared before its modules: each a node's
# value, one line apiece so a node's values can be written in place
# (nanocloud-graph.sh). Only the params the graph names are declared.
decl() { # decl <name>: its declaration
    case "$1" in
        node_name) echo '{ type: string, required: true, example: "node-a" }' ;;
        replica_id) echo '{ type: integer, default: 0, min: 0, max: 4 }' ;;
        voters|quorum|peer_count) echo '{ type: integer, default: 1, min: 1, max: 5 }' ;;
        peer_port) echo '{ type: integer, default: 7450, min: 1, max: 65535 }' ;;
        dns_port) echo '{ type: integer, default: 53, min: 1, max: 65535 }' ;;
        provider_uid) echo '{ type: integer, default: 0, min: 0, max: 4294967295 }' ;;
        pki) echo '{ type: string, default: "/etc/nanocloud.io/pki" }' ;;
        peer_trust) echo '{ type: string, default: "/run/nanocloud/trust.pem" }' ;;
        trust_domain) echo '{ type: string, default: "nanocloud.local" }' ;;
        plane_api) echo '{ type: string, required: true, example: "10.0.0.1:7443" }' ;;
        node_where) echo '{ type: string, required: true, example: "metadata.name=node-a" }' ;;
        registry_credentials) echo '{ type: string, default: "/registry-auth/registry.nanocloud.io" }' ;;
        peer_uri) echo '{ type: string, default: "spiffe://nanocloud.local/device/nanocloud-peers/" }' ;;
        peer_principal) echo '{ type: string, default: "spiffe://nanocloud.local/device/nanocloud-peers/replica-" }' ;;
        peer_cert) echo '{ type: string, default: "/etc/nanocloud.io/pki/peer.der" }' ;;
        peer_key) echo '{ type: string, default: "/etc/nanocloud.io/pki/peer.key.der" }' ;;
        bearer_file) echo '{ type: string, default: "/etc/nanocloud.io/pki/node.token" }' ;;
        plane_ca) echo '{ type: string, default: "/etc/nanocloud.io/pki/plane-ca.der" }' ;;
        replica_subject) echo '{ type: string, default: "CN=replica-0" }' ;;
        replica_device_server) echo '{ type: string, default: "replica-0.server" }' ;;
        replica_device_client) echo '{ type: string, default: "replica-0.client" }' ;;
        replica_remote_server) echo '{ type: string, default: "/apis/nanocloud.io/v1/namespaces/nanocloud-peers/devices/replica-0.server" }' ;;
        replica_remote_client) echo '{ type: string, default: "/apis/nanocloud.io/v1/namespaces/nanocloud-peers/devices/replica-0.client" }' ;;
        client_ca) echo '{ type: string, default: "/etc/nanocloud.io/certs/client-ca.der" }' ;;
        image_blobs) echo '{ type: string, default: "/var/lib/nanocloud.io/image/blobs" }' ;;
        cluster_cidr) echo '{ type: string, default: "10.244.0.0/16" }' ;;
        registry|registry_addr) echo '{ type: string, default: "registry.nanocloud.io:5000" }' ;;
        registry_host) echo '{ type: string, default: "registry.nanocloud.io" }' ;;
        registry_ca) echo '{ type: string, default: "/etc/nanocloud.io/certs/ca.der" }' ;;
        node_ports) echo '{ type: string, default: "30000-32767" }' ;;
        *) echo '{ type: string, default: "" }' ;;
    esac
}
# Each a whole value, never spliced into text (see above).
SPLICED="$(grep -n '\${param:' "$OUT.body" | grep -Ev "^[0-9]+: *[a-z0-9_]+: (\"\\\$\{param:[a-z0-9_]+\}\"|'\\\$\{param:[a-z0-9_]+\}'|\\\$\{param:[a-z0-9_]+\})\$" || true)"
[ -z "$SPLICED" ] || { rm -f "$OUT.body"; fail "a node's value spliced into other text: $SPLICED"; }
USED="$(grep -o '\${param:[a-z0-9_]*}' "$OUT.body" | sed 's/^\${param:\(.*\)}$/\1/' | sort -u)"
{
    awk '/^modules:$/ { exit } { print }' "$OUT.body"
    echo "# This node's values (nanocloud-graph.sh writes them). Role: $KEY"
    echo "params:"
    for n in $USED; do
        echo "  $n: $(decl "$n")"
    done
    echo
    awk 'f || /^modules:$/ { f = 1; print }' "$OUT.body"
} >"$OUT.new"
rm -f "$OUT.body"
mv "$OUT.new" "$OUT"
