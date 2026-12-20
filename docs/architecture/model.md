# The control plane model

This document describes what nanocloud is made of: the Chronicle programs
that hold its logic, the connectors that cross into the outside world, the
Fluxor contracts behind them, and the store every part reads and writes. It
also says what Kubernetes defines and what nanocloud defines, and where the
three projects use the same word differently.

Nanocloud keeps its decisions apart from its effects. What a request means,
what a controller writes and which sandboxes a node runs are Chronicle
programs, run in one Fluxor graph per node, and everything that touches the
outside world sits behind them in connectors.

<p align="center">
  <img src="../diagrams/model.svg"
       alt="Clients send HTTPS requests into one Fluxor graph. The request chain authenticates, authorises and admits each request and writes the replicated store. Controller chains read and write the store. Node chains read and write the store and drive connectors, which call Fluxor contracts. The workload contract runs Pods, which are workloads of their own outside the graph. Every arrow to or from the store is a store connector call."
       width="920">
</p>

## Programs, connectors and contracts

A nanocloud graph has three layers, and each kind of work belongs to exactly
one of them.

| Layer | What it holds | Where it lives |
|---|---|---|
| program | a decision: what a request means, whether it is allowed, what a controller writes, which sandboxes a node should run | Chronicle sources in `modules/app/_chronicle/`, compiled to params that a Chronicle engine or a store connector runs |
| connector | one seam crossed: the store, an HTTP exchange, a sandbox, the packet filter, a volume, a key service | nanocloud's modules in `modules/app/` |
| contract | what the platform provides: sockets, sandboxes, files, packet policy, keys, durable storage | Fluxor's contracts, served by its providers |

A program decides and a connector acts. A program cannot reach a clock, the
network or the store except through the records a connector hands it, so the
rule that turns a Deployment into a ReplicaSet is a function of the objects
it reads. A connector is told which key, which field and which operation,
performs that, and reports what happened; where the answer needs a
decision, the connector carries a program and runs it. A connector never
calls the operating system: every socket, sandbox, file and key it uses comes
through a contract its manifest declares, which the graph is built against
and which a platform may refuse.

Changing a controller changes a program, which is a new param, not a new
module. Every program runs on Chronicle's own evaluator: in one of
Chronicle's engine modules, or inside a store connector, which builds the
same evaluator from Chronicle's published sources so that a read, its
decision and the write it implies happen in one step.

Source: `modules/app/_chronicle/`, `modules/app/*/manifest.toml`.

## The store at the centre

Every object lives in one store. The store is lattice's, served through
Fluxor's `storage.object` and `storage.namespace` contracts: versioned keyed
bytes with compare-and-swap, prefix listing and change subscriptions. The
log that orders every write is clustor's. Control-plane nodes are the log's
voters, each worker is a learner, and every peer link is mutually
authenticated. Each node's graph is its own replica's only writer.

A chain is a sequence of Chronicle engines and store connectors wired
through a graph, such as the request chain or a controller. No chain
addresses another. A request is admitted and written once, and
every chain that cares about the object wakes on the change and writes its
own result back. The store connectors are the only way in and out:

| Connector | What it does |
|---|---|
| `store_source`, `store_scan` | subscribes a prefix and, on any change, emits one record per object under it; `store_scan` reads each object whole on a 4 MiB heap, as every controller of a Pod template needs |
| `store_watch` | a subscription in events mode: what a Kubernetes watch is served from |
| `store_effect`, `store_big`, `store_stamped` | a read or write a chain asks for, answered as a record |
| `store_doc` | the API's writer: creates, replaces, patches, applies and deletes Kubernetes objects through lattice's JSON document dialect |

The store sources are `store_source`, and `store_scan` and `store_watch`,
which share its source. The store writers are `store_effect`, `store_big` and
`store_stamped`, and `store_doc` is the API's writer.

A controller is level-triggered. It is woken by a change but reads the
current objects, never the change, so a missed or repeated wake leaves it
where a single wake would. A watch is a projection of the store's revision
stream, fenced on the store's own revisions, not a poll.

Source: `modules/app/store_source/`, `modules/app/store_effect/`,
`modules/app/store_doc/`, `packaging/debian/fluxor-replica.yaml`.

## A request

The apiserver is a chain, not a module. The `http` module, wave's, terminates
HTTP behind `tls` and hands each request to `http_chain` as an exchange, and
`http_chain` turns it into one request record for the chain. Every stage
after that is a program, and the stages between programs move bytes and
decide nothing:

1. A decode program projects the request into a record, and a decision reads
   the path's shape: which group, resource, namespace and name it names.
2. `kagi_verify` checks the credential's signature, which is kagi's to
   check. A decision derives the identity, verb and resource to authorise.
3. Authorisation is one store probe of a grant index. The RBAC chains keep
   that index true from the Role, ClusterRole, RoleBinding and
   ClusterRoleBinding objects. A write that grants permissions is allowed
   only if its writer holds them already, or holds `escalate` or `bind`.
4. Admission reads the resource's policy and, for a quota, counts live
   objects. A decision then applies defaults, checks required fields and
   refuses what a quota or a disruption budget forbids.
5. The verb becomes one store operation, and a decision renders the status
   and body the client receives.

The API surface is data. `/apis` lists the discovery groups the store holds:
the built-in groups and one for each CustomResourceDefinition's group. The
built-in groups' resource lists and the OpenAPI documents are literals in
decisions. Path resolution reads a path's shape, not a list of kinds.

Source: `modules/app/_chronicle/apiplane*.plan`,
`modules/app/_chronicle/admission*.plan`, `modules/app/_chronicle/kube.plan`,
`modules/app/http_chain/`.

## A controller

A controller is a source and a few store connectors, each carrying a
program. `store_scan` subscribes the prefix the controller reads, such as
every Deployment, and emits a record per object. Each connector after it
reads what it needs, runs its program to decide what should exist (a
ReplicaSet for the current template, the replica count each should have, the
Pods a ReplicaSet is missing) and writes the result. The write wakes the
next controller. A Deployment becomes ReplicaSets, ReplicaSets become Pods and
the scheduler binds each Pod to a node, each step a chain and each hand-off
an object in the store.

Source: `packaging/debian/fluxor-deployment.yaml`,
`modules/app/_chronicle/deployment*.plan`,
`modules/app/_chronicle/scheduler.plan`.

## The node

A node that runs Pods carries the node chains. They read the Pods bound to
the node and decide which sandboxes it should be running, which images it
needs, and what each Pod's status is. `pod_resolve` turns each container
into what its node runs: its environment, command, user, volumes and order,
by Kubernetes' rules. `workload_effect` performs the result through Fluxor's
`workload` contract (making, starting and stopping sandboxes, their logs and
exec) and reports back, and the node chains write the Pod's status from what
it reports.

Networking takes the same shape. Programs compute Service endpoints, routes
and NetworkPolicy as rows in the store, and `net_apply` replaces the node's
packet-policy table (the `net_policy` contract) with them. The platform
applies that table and states whether it is enforced: nftables on a Linux
node, the packet filter on bare metal.

Source: `modules/app/pod_resolve/`, `modules/app/workload_effect/`,
`modules/app/net_apply/`, `modules/app/_chronicle/pod*.plan`.

## Pod runtimes

A Pod's `runtimeClassName` chooses how its containers run:

| `runtimeClassName` | A container runs as | Offered by |
|---|---|---|
| not `fluxor`, with an image | a process in an isolated sandbox, rooted in the image's filesystem | Linux nodes |
| not `fluxor`, without an image | its command, run on the node | Linux nodes |
| `fluxor` | a module graph: a Graph object's, or a pulled workload image's | every node |

A graph-backed Pod is an ordinary Pod to everything above the node. RBAC,
quotas, controllers, the scheduler and `kubectl` treat it as they treat any
other Pod. It takes its environment from `env` and `envFrom` and its volumes
from `volumeMounts`, and its graph binds them by name.

Source: `modules/app/_shared/podres.rs`, `modules/app/pod_resolve/`.

## Built once

A node never compiles. Every program a graph carries is compiled from its
source when the graph is built: a `.plan` by Chronicle's compiler, run as a
build step, and a decode listing (`.rd`, the source of a decode program) by
`rd_asm`. The graph a node runs holds the compiled bytes, and the same build
gives every node the same programs.

Source: `fluxor.toml` (`[uses.stacks]`), `modules/app/rd_asm/`.

## Kubernetes and nanocloud

Kubernetes defines the contract: the object model, API paths and discovery,
RBAC, admission, watch semantics, the status fields clients read, and what
`kubectl` sees. No Kubernetes code runs, and nanocloud's behaviour is held to
upstream's.

What nanocloud adds is kept apart from that contract, under names of its own:
an API group, `nanocloud.io/v1`, and the values it gives a meaning to on
standard resources, such as the runtime class `fluxor`.
[resources.md](resources.md) lists them all, and
[compatibility.md](compatibility.md) covers the standard resources.

## Words that mean different things

Nanocloud is described in Kubernetes' terms, and Fluxor's terms are kept for
Fluxor's mechanisms.

- **Node.** A Kubernetes Node and a Fluxor node are the same machine: one
  Fluxor kernel, booted with one node graph, registered as one Node.
- **Graph.** A Fluxor graph is modules and wiring. A `Graph` object is a
  Kubernetes object that names the module graph a graph-backed Pod runs.
- **Workload.** Every Pod runs as a Fluxor workload, held for its own owner.
  A container or a host process runs on Fluxor's host-process backend, and a
  graph-backed Pod on its graph backend. "Workload" in these docs always
  means Fluxor's; Kubernetes' workload resources are named by their kinds.
- **Chain.** A sequence of Chronicle engines and store connectors wired
  through a graph, such as the request chain. It is distinct from a Chronicle
  pipeline, which is one engine running staged programs.
- **Plan.** A `.plan` file is a Chronicle source. It is not a Fluxor owner
  plan.
- **Device.** A `Device` object is a microcontroller adopted into a namespace
  ([devices.md](devices.md)). In the namespace `nanocloud-peers`, a Device is
  instead a record that names one end of a replica's store link and its key
  ([security.md](security.md#peer-trust)).

## What is not a program

Some Kubernetes rules are not yet expressible as a Chronicle program: they
need loops over lists, civil-date arithmetic or wire formats a program
cannot hold. Each is a shared core in `modules/app/_shared/`, compiled into
the connectors that use it and named here, so a reader knows exactly where
Kubernetes meaning lives outside a program.

| Core | Rule | Compiled into |
|---|---|---|
| `podres.rs`, `poddns.rs` | a container's environment, command, user, volumes and DNS, by the kubelet's rules | `pod_resolve`, `volume_files` |
| `podlive.rs` | a Pod's graceful deletion | `pod_resolve`, `store_doc` |
| `sched.rs` | the scheduler's placement | the store sources |
| `rollout.rs` | a Deployment's ReplicaSets summed and ranked, since a program cannot sum or rank a set | the store sources |
| `labelsel.rs` | label selectors | the store sources and writers |
| `cron.rs` | a CronJob's schedule | the store sources |
| `rbac_cover.rs` | the RBAC escalation check: whether a writer holds what it grants | the store writers |
| `epdoc.rs` | a Service's endpoints folded into one document | the store writers |
| `tomb.rs` | a deleted object's tomb, and when it ends | the store writers, `store_doc` |
| `jsonpatch.rs` | merge, JSON and strategic merge patch, applied where the object is | the store sources and writers, `store_doc` |
| `fieldset.rs` | server-side apply's field ownership: `managedFields` and conflicts | the store writers |
| `k8s_proto.rs` | Kubernetes' protobuf bodies transcoded to JSON at the ingress | `http_chain` |
| `regcred.rs` | registry credentials read from an image pull Secret | `http_fetch` |
| `vip_hold.rs` | which node answers for a load-balancer address | `node_routes` |
| in `svc_alloc` | the order NodePorts and load-balancer addresses are allocated in | `svc_alloc` |
| in `cluster_dns` | which addresses a headless Service's name answers | `cluster_dns` |

Five modules are not connectors at all:

- `node_pki` certifies the node's own API key and mints the single-use join
  secret;
- `device_pki` issues a Device's claim token and signs the certificate it is
  redeemed for;
- `device_broker` makes a namespace's MQTT broker its key and certificate;
- `nanocloud_cli` is the operator's applet, outside every chain;
- `rd_asm` is a build step, run when a graph is built, never on a node.

Source: `modules/app/_shared/`, `modules/app/svc_alloc/`,
`modules/app/cluster_dns/`, `modules/app/node_pki/`, `modules/app/device_pki/`,
`modules/app/device_broker/`, `modules/app/nanocloud_cli/`,
`modules/app/rd_asm/`.

## Related documentation

- [store.md](store.md): the storage contracts, replication, revisions and the
  document engine
- [api.md](api.md): the request path, stage by stage, and the served surface
- [controllers.md](controllers.md): how a controller is built, and each
  family's rules
- [node.md](node.md): what a node does with a Pod bound to it
- [runtimes.md](runtimes.md): the three Pod runtimes
- [connectors.md](connectors.md): every module, its contracts and grants
- [compatibility.md](compatibility.md): what nanocloud does with each
  Kubernetes field
