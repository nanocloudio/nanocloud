# Networking

This document describes how a nanocloud cluster carries Kubernetes'
network: the endpoints of each Service, ClusterIP, NodePort, LoadBalancer
and hostPort translation, the cluster DNS, each Pod's address and the routes
between nodes, and NetworkPolicy, down to the packet policy table each node
applies. [compatibility.md](compatibility.md) is normative for the Service,
EndpointSlice and NetworkPolicy fields honoured; this document describes the
mechanism.

Source: `packaging/debian/fluxor-endpoints.yaml`,
`packaging/debian/fluxor-proxy.yaml`, `packaging/debian/fluxor-netpolicy.yaml`,
`packaging/debian/fluxor-dns.yaml`.

## The Service plane

The control plane computes the network as rows in the store, and every node
that runs Pods applies the rows that concern it:

<p align="center">
  <img src="../diagrams/service-path.svg"
       alt="On the control plane, the endpoints chain joins Services with their Pods into endpoint rows, the proxy chain turns ready endpoint rows into DNAT rows, the NetworkPolicy chains turn policies and Pods into allow and isolate rows, and the allocators give Services their ClusterIP, node ports and load-balancer address and each Node its Pod CIDR. The cluster DNS answers from Services and endpoint rows. On each node, two net_apply connectors read the DNAT and policy rows and replace the node's two packet-policy tables through Fluxor's net_policy contract, and the platform applies them with nftables on a Linux node or the packet filter on bare metal; node_routes writes the node's segment, peer routes and held addresses through net_route. A client Pod's packet to a ClusterIP is translated at its own node to a ready backend Pod."
       width="920">
</p>

| Part | Runs on | Reads | Writes |
|---|---|---|---|
| endpoints chain `ep_` | the control plane | Services, Pods, probe verdicts, Nodes | `/endpoint-rows/`, EndpointSlices, Endpoints |
| proxy chain `px_` | the control plane | Services, endpoint rows, Pods | `/np-rows/proxy/` |
| hostPort chain `hpt_src`, `hpt_rows`, `hpt_rowsrc`, `hpt_prune` | the control plane | Pods | `/np-rows/hostport/` |
| NetworkPolicy chains `np_` | the control plane | NetworkPolicies, Pods, Namespaces | `/np-rows/netpolicy/` |
| ClusterIP allocator `is_` | the control plane | Services | `/ipam/svc/`, `spec.clusterIP` |
| `svc_alloc` | the control plane | Services, Nodes | node ports, load-balancer addresses, Pod CIDRs |
| `cluster_dns` | the control plane | Services, endpoint rows | DNS answers, the kube-dns Service |
| `net_apply` (two per node) | every node that runs Pods | the rows above | the node's `proxy` and `netpolicy` tables |
| `node_routes` | every node that runs Pods | Nodes, Services, load-balancer claims | the node's segment, peer routes and held addresses |

The rows are computed once, for the whole cluster, and each node keeps from
them what is its own: a `Local` traffic policy's backends, its host ports, its
held addresses.

## Endpoints

The endpoints chain joins each Service with the Pods of its namespace,
using the Service's label selector as the join's predicate, and writes one
row per endpoint at `/endpoint-rows/<ns>/<svc>/<pod>`:

```text
ip=<ip>;state=<ready|notready|serving|terminating>;zone=<z>;node=<n>;gen=<u32>;af=<4|6>;uid=<uid>[;at=<moment>];grace=<ms>
```

| State | Meaning |
|---|---|
| `ready` | Ready and not being deleted |
| `notready` | addressed, not Ready, not being deleted |
| `serving` | Ready, with `metadata.deletionTimestamp` set |
| `terminating` | being deleted, gone or deselected; draining since `at` for `grace` |

Readiness is the Pod's Ready condition, overridden by the node's readiness
probe verdict when it has one. A Pod that declares a readiness probe with no
verdict yet is not ready, as upstream's kubelet holds a container until its
probe first succeeds. `zone` is the node's `topology.kubernetes.io/zone`
label, and `gen` moves on whenever the endpoint is reused: another address,
another Pod uid under the same name, or a draining endpoint ready again.

Removal drains. A Pod that is deleted, deselected or gone has its row
written `terminating`, keeping a drain the Pod's graceful delete already
began, and the expiry chain deletes the row once its grace has run:
`deletionGracePeriodSeconds`, else `terminationGracePeriodSeconds`, else
30 s. A `notready` row is never drained; it goes at once. The rows of a
deleted Service go at once. A Service without a selector is left alone, as
upstream leaves it: its endpoints are whoever made them.

Every consumer that routes takes `ready` rows only: the proxy and the
cluster DNS. A draining endpoint takes no new flows.

The API's documents are rendered from the Service and its rows by
`store_effect`'s `EP_DOCS` operation and written put-if-changed:
`discovery.k8s.io/v1` EndpointSlices and a `v1` Endpoints, cut and labelled
as upstream's controllers cut and label them. Slices are grouped by address
family and resolved port set, at most 100 endpoints each, the primary
group's first slice named after the Service. The Endpoints holds the first
family's addresses, at most 1000, past which it carries upstream's
`over-capacity: truncated` annotation. An EndpointSlice or Endpoints this
controller manages is deleted with its Service; anyone else's never is.

Source: `modules/app/_chronicle/endpoints.plan`,
`modules/app/_chronicle/endpoints_doc.plan`, `modules/app/_chronicle/ttl.plan`,
`modules/app/_shared/epdoc.rs`, `packaging/debian/fluxor-endpoints.yaml`.

## ClusterIP

A Service's ClusterIP comes from 10.96.0.0/16. An address is claimed by
creating `/ipam/svc/<address as u32>` under the store's absent
precondition, so two allocators that pick the same address cannot both win:
the store answers the loser 409. A cursor at `/ipam-cursor/svc` makes the
pick next-fit, and every attempt advances it. Before the first allocation,
every address Services already hold is claimed, so a restart never hands out
an address in use. The address is committed by patching `spec.clusterIP`,
and a deleted Service's claim is released.

The proxy chain writes one row per (Service, ready backend) at
`/np-rows/proxy/<ns>/<svc>/<pod>`:

```text
kind=dnat;vip=<clusterIP>;vports=…;tports=…;protos=…;backend=<ip>;pnames=…;pnums=…
```

with the Service's node ports, load-balancer address, traffic policies and
the backend's node beside them. A Service with no ClusterIP (headless) or no
ports gets none. A `targetPort` that names a port resolves against the
backend's own Pod (`spec.containers[0].ports[]`), as Kubernetes resolves it
per endpoint, and a backend whose Pod has no port of that name gets no rule
for it. A row is pruned when its Service's ClusterIP moves or its endpoint is
not ready.

Each node translates the ClusterIP at each port to the ready backends, and
the platform balances one address's rows as one service.

Source: `modules/app/_chronicle/ipam_svc.plan`,
`modules/app/_chronicle/proxy.plan`, `packaging/debian/fluxor-proxy.yaml`.

## NodePort and LoadBalancer

`svc_alloc` does what the API server's allocators and a minimal in-cluster
load balancer do, each claim made create-only in the store as a ClusterIP's
is:

- every port of a NodePort or LoadBalancer Service without a `nodePort` gets
  one from the cluster's `node_ports` param (default `30000-32767`), held at
  `/ipam/nodeport/<port>` and written into `spec.ports[i].nodePort`;
- a LoadBalancer Service whose `loadBalancerClass` is unset gets one address
  of the cluster's `lb_pool` param (`<a.b.c.d>/<n>`, its network and
  broadcast addresses excepted), held at `/ipam/lb/<address as u32>`,
  recorded at `/lb-addr/<ns>/<svc>` and stated in `status.loadBalancer`.

The cluster is its own load balancer, as k3s's ServiceLB is. Without a pool
a LoadBalancer Service stays pending, as it does upstream with no
load-balancer controller.

Every node translates its own address at each node port, and the
load-balancer address at each port, to the Service's ready backends. One node
answers for each load-balancer address on the link. `node_routes` claims it
at `/net-hold/<address as u32>`: any ready node for
`externalTrafficPolicy: Cluster`, and for `Local` only a node with an
endpoint of its own. The holder arms the address and every other node fences
it. A claim whose node stops renewing its lease is taken over, deleted
conditional on the revision read and claimed again.

| Node | The holder |
|---|---|
| Linux | announces the address on the link and translates its traffic to the backends |
| bare metal | takes the address as its own and terminates its traffic on the node |

A LoadBalancer Service that names any `loadBalancerClass` is left to that
class's controller, upstream's hook for an external load balancer. The
cluster gives it node ports and nothing else: no pool address, no
`/lb-addr/` record, and its status untouched. The controller, an ordinary
API client, watches Services and EndpointSlices, allocates an address of
its own and writes the status through the Service's `/status` subresource.

Source: `modules/app/svc_alloc/`, `modules/app/node_routes/`,
`modules/app/_chronicle/proxy.plan`.

## hostPort

The hostPort chain (`hpt_src`, `hpt_rows`, `hpt_rowsrc` and `hpt_prune`) reads each
container of each Pod and writes a row for every container with a `hostPort`, on
a node and with an address, at `/np-rows/hostport/<ns>/<pod>/<i>`. The node the
row names translates its own address, or the port's `hostIP`, at each host port
to the Pod's address at the container port. The row is pruned with its Pod or
when the Pod's address moves.

Source: `modules/app/_chronicle/proxy.plan`.

## Traffic policy and source translation

Each row carries the Service's `internalTrafficPolicy` and
`externalTrafficPolicy` and the backend's node, and each node's `net_apply`
holds them to its own backends:

| Address | `Cluster` | `Local` |
|---|---|---|
| ClusterIP | every ready backend; the source translated only on hairpin (a client that is its own backend) | backends on this node only |
| node port, load-balancer address | every ready backend; the source always translated, so the reply returns through this node | backends on this node only; the client's address kept |

An address with no backend on a node under `Local` rejects there.

Source: `modules/app/net_apply/manifest.toml`.

## Cluster DNS

`cluster_dns` runs on the control plane and answers from the store where the
API keeps Services, so an answer is never staler than the Service it reads.
Nothing is projected for it.

| Name | Answer |
|---|---|
| `<svc>.<ns>.svc.cluster.local` A | the Service's ClusterIP; for a headless Service, every ready backend's address, the first 32 by Pod name |
| the same, of an ExternalName Service | a CNAME to `spec.externalName`, whatever type was asked |
| `_<port>._<proto>.<svc>.<ns>.svc.cluster.local` SRV | the named port, target the Service's own name; for a headless Service one per ready backend |
| `<a-b-c-d>.<svc>.<ns>.svc.cluster.local` A | a headless Service's ready backend at that address, found among all its rows |
| any other type of an existing name | no answer, NOERROR |
| any other name in the zone | NXDOMAIN |
| a name outside the zone | forwarded to the node's upstream resolver (`dns_upstream`), its answer relayed; REFUSED with none |

A headless Service's backends are walked from its endpoint rows, page by
page, so every row is seen however many there are. One answer carries at
most 32 addresses, and an answer past 512 bytes is truncated (TC). Answers
are authoritative, with a TTL of 5 s. A store read answered RETRY holds the
query and asks again; it is never answered as absent.

The resolver is fronted by a ClusterIP Service, as Kubernetes fronts its
DNS: `kube-system/kube-dns`, at the cluster's `dns_service_ip` param
(default 10.96.0.10, inside the Service range). `cluster_dns` writes the
Service, its address claim and its one endpoint row itself, UDP 53 to the
port it listens on (`dns_port`, default 53). The address is kept at
`/cluster-dns`, which every Pod's resolv.conf names
([node.md](node.md)), and every node's proxy translates it to the resolver,
so a Pod on any node resolves through it. With no `dns_service_ip`, or one
that is another Service's, `/cluster-dns` is the control plane's address.

Source: `modules/app/cluster_dns/`, `modules/app/_shared/poddns.rs`,
`packaging/debian/fluxor-dns.yaml`.

## Pod addressing

Each Node is given a Pod CIDR, a /24 of the cluster CIDR (the
`cluster_cidr` param, default 10.244.0.0/16), as upstream's node IPAM
controller carves it. `svc_alloc` claims the block at
`/ipam/podcidr/<index>` and writes it into the Node's `spec.podCIDR` and
`spec.podCIDRs`; a Node is never given a second block.

`node_routes` is the node's one writer of Fluxor's `net_route` contract, and
does what a CNI plugin does on a Kubernetes node:

- the node's segment, from its Pod CIDR: its gateway is the CIDR's first
  address, traffic leaving the cluster is translated, and the cluster and
  Service ranges are the cluster's own prefixes;
- a route to every other node's Pod CIDR via that node's InternalIP;
- the load-balancer addresses the node holds.

What took effect is the platform's to say, and `node_routes` writes it to
`/node-net/<node>`. A Pod is given an address of its own only once its node
says the segment is in place.

A Pod's address is leased from its node's Pod CIDR. Resolving the Pod for its
node asks at `/ipam-request/<uid>`, naming the node's CIDR; the allocator claims
an address cluster-wide at `/ipam/pod/<address as u32>` with the same next-fit
cursor and absent precondition as a ClusterIP, and commits it as a create-only
`/ipam-lease/<uid>`, so a lease is never reassigned. The CIDR's first address is
never leased. Once the Pod and its sandbox are gone, the node releases its
request and lease, which frees the address.

| Pod | Its address |
|---|---|
| one container and no init containers, not `hostNetwork` | its own, from its node's Pod CIDR |
| `hostNetwork`, or more than one container | its node's |
| graph-backed, on a Linux node | its node's |
| graph-backed, on a bare-metal node | its own, which `node_routes` asks for |

A Pod that shares its node's address has `podIP` equal to `hostIP`, as a
`hostNetwork` Pod does upstream, and a Service's endpoints reach it there.

Source: `modules/app/node_routes/`, `modules/app/svc_alloc/`,
`modules/app/_chronicle/ipam_pod.plan`,
`modules/app/_chronicle/ipam_pod_release.plan`, `modules/app/_shared/podres.rs`.

## NetworkPolicy

NetworkPolicy is always on: the control plane computes it and every node
that runs Pods enforces it.

The `np_` chains are a sequence of row sets, each level a store round trip
from the one before:

| Rows | From | Key |
|---|---|---|
| selection | each policy joined with its namespace's Pods by `podSelector` | `/np-sel/<ns>/<pol>/<pod>` |
| rule | each ingress or egress rule of a selection, and one isolation per direction | `/np-rows/netpolicy/<ns>/<pol>/<pod>/<dir>-<i>` |
| peer rule | each rule whose peers are given by selector | `/np-rule/<ns>/<pol>/<dir>-<i>` |
| peer | each peer with a selector | `/np-peer/…/<j>` |
| peer namespace | each namespace its `namespaceSelector` selects (absent: the policy's own) | `/np-peerns/…/<ns>` |
| peer address | each Pod its `podSelector` selects there (absent: every Pod) | `/np-peerip/…/<pod>` |
| allow | a selection joined with its policy's peer addresses | `/np-rows/netpolicy/<ns>/<pol>/<subj>/peer~<i>` |

Selection follows upstream's `LabelSelector`: `matchLabels` and
`matchExpressions` together, NotIn and DoesNotExist holding for an object
that lacks the key, and an empty selector selecting every Pod. A selection
the evaluation cannot decide selects, because selection isolates, so an
undecided case fails closed. A policy governs Ingress when its
`policyTypes` name it or name nothing, and Egress when they name it, or name
nothing and it has egress rules. An `ipBlock` peer rides in the rule row with
its `except`, which `net_apply` subtracts.

Every row carries the digest of the row it came from. A row whose parent is
gone, or whose parent's digest has moved, or whose Pod's address has
changed, is deleted conditional on the revision judged, so an edited policy
leaves no stale allowance.

Source: `modules/app/_chronicle/netpolicy.plan`,
`modules/app/_chronicle/netpolicy_peers.plan`,
`modules/app/_chronicle/netpolicy_allow.plan`,
`packaging/debian/fluxor-netpolicy.yaml`.

## From rows to the packet policy

`net_apply` is the connector between the rows and the platform. Each node runs
two: one reads `/np-rows/proxy/` and `/np-rows/hostport/` into the `proxy`
table, the other `/np-rows/netpolicy/` into the `netpolicy` table. Each encodes
its rows as records of Fluxor's `net_policy` contract (allow, drop, isolate,
DNAT) and replaces the table whole, atomically. It never names how the platform
realises the table:

| Node | The platform applies the table with |
|---|---|
| Linux | nftables, in the node's kernel |
| bare metal | the packet filter |

A row set that does not fit the table is not applied: the previous table
stands, and the status says why, so a node never enforces part of a policy.

After every apply, `net_apply` writes the table's state, put-if-changed, to
`/~node/<node>/np-status/proxy` and `/~node/<node>/np-status/netpolicy`:

```text
enforced=1|pending|0;rules=<n>;generation=<g>[;inbound=unsupported][;translate=unsupported]
```

`enforced` is the table's own state, read back from the platform: 1 once its
enforcer has applied exactly this generation, `pending` until it has, and 0
when the platform records the table and enforces nothing. A NetworkPolicy
that exists and is not enforced is a gap the cluster can see. A refused table
reads `error=<answer>`, and one that did not fit `error=table-full`.

On bare metal the platform translates only traffic that starts on the node.
A ClusterIP reaches its backends from the node's own Pods; a node port, a
held load-balancer address or a host port does not reach a backend, and the
`proxy` table's status says `inbound=unsupported`.

Source: `modules/app/net_apply/`, `packaging/debian/fluxor-proxy.yaml`,
`packaging/debian/fluxor-netpolicy.yaml`.

## Limits

The bounds on the Service plane (endpoints per EndpointSlice, addresses in
one Endpoints, a Service's ports and port sets, and a DNS answer) are in
[limit-register.md](limit-register.md), each with what lies past it.

## Why the nodes apply rows they did not compute

A kube-proxy on each node watches every Service and every EndpointSlice and
computes its own rules, so every node repeats the cluster's work and two
nodes can disagree mid-change. Nanocloud computes the rows once, on the
control plane, as programs over the store, and a node's `net_apply` only
encodes them and keeps what is its own. Each table is replaced whole, so a
node is always on one generation of the rows and says which. A node that
enforces nothing says so in its status rather than leaving a policy to look
enforced.

## Related documentation

- [controllers.md](controllers.md): how chains are built
- [node.md](node.md): the node lease that load-balancer takeover reads, a
  Pod's resolv.conf, its probes and its sandbox's network
- [runtimes.md](runtimes.md): which runtimes a Linux node and a bare-metal
  node offer
- [compatibility.md](compatibility.md): the Service, EndpointSlice and
  NetworkPolicy fields honoured
- [store.md](store.md): create-only claims, revisions and node-scoped keys
