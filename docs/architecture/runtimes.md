# Pod runtimes

This document describes how a Pod runs on a node: as a container, as a host
process, or as a module graph, and how a Pod's `runtimeClassName` and
whether it names an image choose which. It also says which node offers which
runtime, and how a Fluxor-native workload stays an ordinary Kubernetes Pod.
[node.md](node.md) covers the chains that run every Pod;
[compatibility.md](compatibility.md) is normative for each field.

A Fluxor-native workload is an ordinary Pod with a runtime class. Kubernetes
already has a seam for "the same Pod, run differently": `runtimeClassName`.
Nanocloud uses that seam rather than a kind of its own, so a graph-backed Pod
is created, authorised, counted against quotas, owned by controllers,
scheduled, watched and deleted exactly as any other Pod. Only the node that
runs it treats it differently, through the backend the runtime class and the
image choose:

<p align="center">
  <img src="../diagrams/pod-runtimes.svg"
       alt="A Pod is read by pod_resolve on the control plane and performed on the node by workload_effect through Fluxor's workload contract. A Pod whose runtimeClassName is not fluxor runs on the host-process backend: as a container when it has an image, or as a host process when it has none, on Linux nodes only. A Pod whose runtimeClassName is fluxor runs on the graph backend as a module graph, a Graph object or a workload image, on every node, Linux and bare metal."
       width="920">
</p>

## Choosing a runtime

| `runtimeClassName` | Image | Runs as | Backend | Offered by |
|---|---|---|---|---|
| not `fluxor`, or unset | an image | a container: an isolated sandbox rooted in the image's filesystem | host-process | Linux nodes |
| not `fluxor`, or unset | none | a host process: its command, run on the node | host-process | Linux nodes |
| `fluxor` | a Graph object's name, or a workload image's reference | a module graph | graph | every node |

`fluxor` is the one runtime class name with a meaning of its own. Any other
name, or none, is the container runtime, and no RuntimeClass object is read:
the name alone chooses. `pod_resolve` reads the class when it resolves the
Pod on the control plane, and writes a node record for each container, or
one record for a graph-backed Pod's subgraph.

Source: `modules/app/_shared/podres.rs`, `modules/app/pod_resolve/`.

## Every Pod is a Fluxor workload

Whatever its runtime, every Pod runs as a Fluxor workload, held for its own
owner, through one connector (`workload_effect`) and one contract (`workload`).
The runtime decides only which of Fluxor's backends serves it: a container or a
host process runs on the host-process backend, and a graph-backed Pod on the
graph backend. [model.md](model.md#words-that-mean-different-things) says what
"workload" means here.

Each workload is created under an owner identity derived from its sandbox
id, so the same Pod is the same owner across the node's restarts, and no
Pod reaches another's storage or keys. Its resource limits are the workload
contract's envelope, for every backend: `limits.cpu` as millicores,
`limits.memory` as bytes, and `limits.ephemeral-storage` as the cap on the
storage root the workload's owner keeps. On a Linux node the envelope of a
container or host process is applied as cgroup limits (`cpu.max`,
`memory.max`).

The chains above `workload_effect` do not branch on the runtime. They
create, start, signal and destroy a sandbox, and read its status, the same
way for all three; the node's own boot, restart backoff and graceful
deletion apply to each (see [node.md](node.md)).

Source: `modules/app/workload_effect/`, `modules/app/_chronicle/sandbox.plan`.

## The container runtime

A container whose Pod has an image runs as a process in an isolated
sandbox, on a Linux node:

- its root is the image's filesystem, assembled from the pulled layers (see
  [node.md](node.md#images));
- it runs in a user namespace of its own, so its uid 0 is not the Linux
  machine's;
- its argv, environment, working directory and user come from the
  container and the image by Kubernetes' rules, and nothing of the node's own
  environment reaches it;
- `capabilities.add` and `capabilities.drop` are applied against the
  runtime's defaults, and an unknown capability name is refused;
- `seccompProfile` is applied, the container's over the Pod's: unset means
  `RuntimeDefault` (the runtime's filter), `Unconfined` runs without one, and
  `Localhost` is refused;
- `privileged: true` is refused, with CreateContainerConfigError, rather
  than run without the privileges it asks for;
- the Pod's `fsGroup` and `supplementalGroups` are its supplementary groups,
  and `readOnlyRootFilesystem` makes its root read-only.

What each field becomes, and the exact refusals, are in
[compatibility.md](compatibility.md).

Source: `modules/app/_shared/podres.rs`, `modules/app/workload_effect/`.

## The host-process runtime

A Pod without an image runs its command on the node: a process of the Linux
machine, with the machine's filesystem as its root. Its environment,
working directory and user are resolved as a container's are, and it gets
`HOSTNAME` and a default `PATH`, never the runtime's own environment. A host
process with an address of its own runs isolated, in namespaces of its own.
One that shares the node's namespaces on a `rooted` node and would run as
the workload provider's own uid is refused, because the provider's identity
is the node's.

Source: `modules/app/workload_effect/`, `modules/app/_shared/podres.rs`.

## The fluxor runtime

A Pod with `runtimeClassName: fluxor` is graph-backed. Its one container
names a module graph, which the node stages beside its own node graph and
runs for the Pod's owner:

- a Graph object's name (`nanocloud.io/v1`, see
  [resources.md](resources.md)): its composed graph, built from the node's
  own modules;
- a workload image's reference: a pulled image whose layers are the composed
  graph and one `.fmod` per module, at most 64 modules. `workload_effect`
  reads every layer from the node's blob cache and checks it against its
  digest before each CREATE, and the kernel admits each module by its pinned
  digest. A cached layer that is missing or wrong is fetched again, and the
  Pod waits as `CorruptImageLayer` meanwhile.

Only the first container is the graph: a graph-backed Pod's init containers
and any further containers are not run.

### Configuration

The container's `env` and `envFrom` are resolved as a container's are:
values, ConfigMap and Secret keys, the downward API and `$(VAR)` expansion,
with no Service links and no `HOSTNAME` or `PATH`. Each `NAME=VALUE` fills
the module params the graph binds by name (`port: {env: PORT}`), through
Fluxor's own binding.

A graph states the names it binds and which are required: a Graph object in
its `spec.env`, a workload image in its config blob. `pod_resolve` checks
the Pod against them on the control plane, and a required name the
container does not set holds the Pod in CreateContainerConfigError, as a
missing ConfigMap does. For a workload image, the check waits until the
node's pull has recorded the image's config, and the node makes no sandbox
for an image the control plane has not checked the Pod against.

### Volumes

The container's `volumeMounts` are lent to the graph through the node's
workload `fs` layer, as they are bound to a container: a module's `fs` paths
under a mount resolve beneath the volume, and a read-only mount takes no
change. A claim therefore keeps its state across the Pod's lives. A
`configMap`, `secret`, `projected` or `downwardAPI` volume has the same
AtomicWriter layout it has for a container (each key a link through
`..data`, which an update swaps whole), and the runtime follows a link that
stays beneath the volume, so the graph reads `<mount>/<key>` and sees an
update whole. [volumes.md](volumes.md) covers binding.

### Keys

A graph that keeps its own keys composes a `key_vault` with `seal: owner`.
The keys its modules persist are sealed under the Pod's owner key, which
`workload_effect` writes to that vault over the lane wired to its `seal_in`
once the workload is created and before it starts. The owner key is the
node vault's HMAC-SHA256 tag (`nanocloud/owner-key`) over the workload's
owner uid, so the same Pod opens the same records on that node across
restarts, and no owner's key opens another's. A graph whose owner-sealed
vault has no such lane is refused, with CreateContainerError.

### Ports

The workload listens only on endpoints it is granted. Its Graph's
`spec.endpoints`, or its workload image's config, declares them (`{protocol:
TCP|UDP, port, name}`), and the container's own `ports` are granted beside them:
at most 8 together, each once. A graph-backed Pod with an address of its own
leases its endpoints on that address alone, so replicas each with their own
address share a port. One that shares the node's addresses holds its ports alone
among those that do. A second that names a port already held is refused at its
CREATE: its container waits as CreateContainerError, the message saying another
workload on the node's shared addresses holds the port, and the CREATE is
retried as any refused CREATE is, under the Pod's restart policy and with the
restart backoff ([node.md](node.md#restarts-and-backoff)). The Pod runs once the
port is free.

### What does not apply

A graph-backed Pod is a module graph, not a process:

- it has no SIGTERM window: its node tears it down at once, and
  `terminationGracePeriodSeconds` is not applied;
- it has no exec seam or output session, so it carries no probes, its
  readiness follows running, and exec and logs have nothing to reach.

Source: `modules/app/_shared/podres.rs`, `modules/app/pod_resolve/`,
`modules/app/workload_effect/`, `modules/app/volume_files/`,
`modules/app/_chronicle/pod_project.plan`,
`modules/app/_chronicle/pod_report.plan`.

## Which node offers which runtime

A node offers a runtime when its graph carries the contract's provider for
it:

| Node shape | Container | Host process | Fluxor |
|---|---|---|---|
| Linux node | yes: the Linux workload provider | yes: the Linux workload provider | yes: the kernel's graph backend |
| bare-metal node | no | no | yes: the kernel's graph backend |

A Linux node uses Linux for what only Linux gives a container: namespaces,
cgroups, and a tree provider that builds a root from image layers. A bare-metal
node has no Linux and no tree provider, so it pulls workload images only and
runs graph-backed Pods. The scheduler places only graph-backed Pods on a node
that offers no container runtime.

The chains are the same on both: the same programs resolve, schedule,
run and report a graph-backed Pod on a Linux node and on a bare-metal one,
and only the provider behind the workload contract differs.

Source: `modules/app/workload_effect/manifest.toml`,
`modules/app/image_effect/manifest.toml`,
`packaging/debian/fluxor-sandbox.yaml`.

## Privilege profiles and runtimes

A Linux node runs in one of two privilege profiles, `user` or `rooted`,
which constrain what the container and host-process runtimes may give a
workload; [security.md](security.md#privilege-profiles) defines them and
lists what a `user` node refuses. Graph-backed Pods need nothing a `rooted`
node adds, and run the same under either profile.

Source: `modules/app/workload_effect/manifest.toml`.

## Keeping the Kubernetes contract

Each place where a Fluxor-native workload differs from a container uses a
seam Kubernetes already defines:

| Concern | Kubernetes seam | What it means for a graph-backed Pod |
|---|---|---|
| what runs a Pod | `runtimeClassName` | `fluxor`: the Pod's container is a module graph |
| what the graph is | a container's `image` | a Graph object's name, or a workload image pulled as any image is |
| configuration | `env`, `envFrom`, ConfigMaps, Secrets, the downward API | params the graph binds by name |
| storage | `volumes`, `volumeMounts`, PersistentVolumeClaims | volumes lent to the graph's `fs` paths |
| network | a container's `ports`, Services, NetworkPolicy | endpoints granted to the workload; Services and policy as for any Pod |
| new object kinds | API groups | `nanocloud.io/v1` Graph, served as any group is |
| where it can run | Node labels and scheduling | every node; container Pods only where a container runtime is |
| status | `status.phase`, conditions, `containerStatuses` | the same fields, with readiness following running |

Clients, RBAC, quotas, Deployments, StatefulSets, DaemonSets, Jobs, the
scheduler, disruption budgets and `kubectl` need no change to handle a
graph-backed Pod.

## Why not a Fluxor kind beside the Pod

A workload kind of nanocloud's own would need its own RBAC rules, quota
accounting, controllers, scheduling, garbage collection, status conventions
and client support, and every Kubernetes tool would see a cluster with two
models of a running thing. Kubernetes reserves `runtimeClassName` for
exactly this case, a Pod whose containers a different runtime runs, and
other runtimes use it the same way. Using it puts the whole difference in
one field, read in one place on the control plane and acted on by one
connector on the node, while every object above the node stays a Pod.

## Related documentation

- [node.md](node.md): the chains that run every Pod, its images, probes,
  status and deletion
- [compatibility.md](compatibility.md): each Pod field honoured, refused or
  not served
- [resources.md](resources.md): the Graph kind and the rest of
  `nanocloud.io/v1`
- [volumes.md](volumes.md): how volumes are bound and lent to sandboxes and
  graphs
- [security.md](security.md): privilege profiles, owner keys and the node's
  vault
- [model.md](model.md): programs, connectors, contracts, and the words
  nanocloud shares with Fluxor
