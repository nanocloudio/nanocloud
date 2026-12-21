# The node

This document describes what a node does: how it registers and keeps its
lease, how a Pod bound to it becomes running sandboxes, how its images are
pulled, assembled and collected, and what it writes back into the Pod's
status. [compatibility.md](compatibility.md) is normative for each Pod field
the node honours or refuses; [runtimes.md](runtimes.md) covers how a
container, a host process and a graph-backed Pod differ.

A node is the half of the kubelet that acts, written as chains. Every
decision the kubelet makes (whether to create a sandbox, when to restart it,
when a grace period is spent, what the Pod's status says) is a Chronicle
program over records in the store, and every effect (a sandbox made, an
image fetched, a probe dialled) is a connector behind a Fluxor contract. The
node holds no Pod state in module memory: a node that restarts reads where
it was from the store.

## Registration and the lease

A node registers itself by writing its own Node object, `/nodes/<name>`, and
keeps it fresh. There is no separate Lease object: the Node is the lease.

- `renew` (on the node): writes the Node whole, with `status.ready`, the
  Ready condition (reason `KubeletReady`), `status.heartbeat` (the node's own
  monotonic clock), its labels, addresses and capacity, and its Pod CIDR as
  the control plane allocated it. It renews every 10 s, and at once when
  there is no record, when the control plane has taken the node out of
  service, or when its clock is behind the heartbeat (the node restarted).
- `seen` (on the control plane): records, on the control plane's own clock,
  when the Node last changed. The two machines' clocks are never compared;
  each side reads only its own.
- `stale` (on the control plane): a Node unchanged for 30 s (three missed
  renewals) is patched not ready, with the Ready condition `False` and
  reason `NodeStatusUnknown`, and the readiness projection drops it from
  the set of ready nodes. A node that renews again is ready again.

The Pod CIDR (`spec.podCIDR` and `spec.podCIDRs`) is a /24 of the cluster
CIDR, claimed for the node at its first registration by `svc_alloc`; the
node restates it on every renewal (see [networking.md](networking.md)).

A node's own records live under `/~node/<name>/` in the replicated store.
The control plane writes what it asks of a node there
(`/~node/<name>/pod-specs/<uid>`), and the node's chains read their own
asks by plain names (`/pod-specs/<uid>`) and never another node's. The
node's certificate and its peer identity are covered in
[security.md](security.md).

Source: `modules/app/_chronicle/node_lease.plan`,
`packaging/debian/fluxor-worker.yaml`.

## Labels, address and capacity

A node reads its own facts through Fluxor contracts when it starts: its
address from its net provider, and its architecture, CPUs and memory from
the platform. From them, and the version it serves, it states:

| Field | Value |
|---|---|
| `metadata.labels` | `kubernetes.io/arch`, `kubernetes.io/os` (`linux`, or `fluxor` on a bare-metal node), `kubernetes.io/hostname`, `nanocloud.io/fluxor-abi`, and `nanocloud.io/volumes: "true"` when the node's graph composes the volume chain: what a Pod's `nodeSelector` and affinity are matched against |
| `status.addresses` | `InternalIP` (the node's address) and `Hostname` (its name) |
| `status.capacity` | `cpu`, `memory`, and `pods` (110, upstream's default) |
| `status.allocatable` | the same values as capacity: nothing is reserved for the node itself |
| `status.nodeInfo.kubeletVersion` | `v1.29.0-nanocloud`, the version the API serves as `/version`, which `kubectl get nodes` shows as VERSION |

`nanocloud.io/volumes` is read from the graph the node runs, not from its
host: `nanocloud-graph.sh` states it when the graph has a `volume_files`
module and the writer of `/volume-binds/`, the binds a sandbox waits for. A
node without it makes no volumes. The scheduler places no Pod that needs one
there, and `pod_resolve` refuses such a Pod bound there by name, with
`node "<node>" makes no volumes` (CreateContainerConfigError). A Pod needs
volumes when it mounts one, runs a container of an image (its
`resolv.conf` is a bind), renders files (`files.nanocloud.io/<container>`)
or sets `automountServiceAccountToken: true`. The ServiceAccount token a
Pod is given without asking is made only where the node makes volumes
(`_shared/podvol.rs`).

The `InternalIP` is the `hostIP` of every Pod the node runs, and the address
a Service's endpoints reach a Pod by when the Pod shares the node's network.
The scheduler fits a Pod's requests within `allocatable`; a node that states
no capacity is not limited by one. A node renews at once when its stored
labels differ from what it reads, so a node moved to another Fluxor ABI is
matched by its new label.

Source: `modules/app/_chronicle/node_lease.plan`,
`packaging/debian/fluxor-worker.yaml`.

## From a Pod to sandboxes

A Pod bound to a node passes through a fixed set of chains. Each reads
records and writes records, and the write is what wakes the next:

<p align="center">
  <img src="../diagrams/node-pod-lifecycle.svg"
       alt="On the control plane, pod_resolve reads each scheduled Pod and writes one node record per container into the node's scope of the store. On the node, the project chain turns each record into a desired sandbox and a runtime record; the image chain resolves its image; the lifecycle chain decides the sandbox's phase; the sandbox chain asks workload_effect, which drives the Fluxor workload contract; what it reports lands in the store as sandbox status, which the lifecycle and report chains read. The report chain writes the Pod's status record, which a control-plane chain patches onto the Pod."
       width="920">
</p>

| Chain | Runs on | Reads | Writes |
|---|---|---|---|
| resolve (`pod_resolve`) | the control plane | the Pod, and every object its containers name | one node record per container, `/~node/<node>/pod-specs/<id>`, and its probes |
| project | the node | `/pod-specs/` | the desired sandbox (`/sandboxes/<id>`) and its runtime record (`/pod-runtime/<id>`) |
| image | the node | `/pod-specs/` with an image | the image request, then what it resolved (`/pod-resolved/<id>`) |
| lifecycle | the node | `/pod-runtime/` with the sandbox's status, probes and spec beside it | the sandbox's phase, its kill, the restart count and backoff |
| sandbox | the node | `/sandboxes/` against `/sandbox-status/` | the ops `workload_effect` performs, and what it reports |
| report | the node | everything above for one uid | `/podstatus/<uid>` |
| status | the control plane | `/podstatus/<uid>` | the Pod's `status` |

A Pod's containers are resolved on the control plane, once, because a
container's environment is a function of other objects (ConfigMaps,
Secrets, the namespace's Services, the node, the Pod's own metadata) that
no decision can compute. `pod_resolve` turns each container into a flat
record: its argv, environment, working directory, user and groups, its
volumes, its limits and its restart policy, by the kubelet's rules. A Pod
waiting on an object it names (a ConfigMap that does not exist, an address
without a lease) is resolved again every 3 s. A field too long for the record it
crosses is refused, and the Pod fails, rather than being run cut short. What
each field becomes is in [compatibility.md](compatibility.md).

Each container is a sandbox of its own: `<uid>` is the Pod's first app
container, `<uid>~c<n>` app container n and `<uid>~i<n>` init container n.
Each is pulled, created, restarted and probed on its own, sharing the Pod's
network and volumes.

Source: `modules/app/pod_resolve/`, `modules/app/_shared/podres.rs`,
`modules/app/_chronicle/pod_project.plan`,
`modules/app/_chronicle/pod_containers.plan`,
`packaging/debian/fluxor-podlifecycle.yaml`.

## Sandboxes and the workload contract

The sandbox chain compares each desired sandbox with what the runtime last
reported and asks for the difference: CREATE a sandbox with no workload
under the node's current boot, START a created one whose phase is `start`,
DESTROY one whose phase is `delete`. A sandbox with an address of its own
waits for its address lease and its segment, and one naming volumes waits
until each is bound (see [volumes.md](volumes.md)).

`workload_effect` performs each op through Fluxor's `workload` contract and
reports what happened. It is the connector to the contract as `store_effect`
is to the store, and owns only what cannot live in the store: the table of
live workload handles and the continuous observation of them.

| Op | What it does |
|---|---|
| CREATE | makes the workload: its root, argv, environment, user, limits, binds and address |
| START | starts its process, and stamps the moment it started on every status of that run |
| SIGNAL | delivers `term` or `kill`, each level once |
| PAUSE, RESUME | freezes or thaws it |
| DESTROY | tears it down; a workload it holds no handle for is destroyed by identity, so nothing is leaked |
| EXEC | runs a command in it and reports the exit code and the first 2048 bytes of output |
| TTY_OPEN, TTY_IN, TTY_CLOSE | a terminal session in it |

What it reports lands in the store: `/sandbox-status/<id>`
(`state=;code=;started=`), the output tail at `/sandbox-logs/<id>`, exec results
and terminal output. The runtime's boot is a random value drawn when
`workload_effect` starts, kept at `/sandbox-boot`, and beside each status the
chain records the boot it was made under (`/sandbox-boot-of/<id>`). A status
recorded under another boot describes a workload that is gone, because the node
restarted, so the chain creates it again. The Pod reports Pending meanwhile,
never the Running the last boot left. A CREATE that the kernel says is already
live (it completed while the connector was restarting) is adopted by identity,
never made twice.

Source: `modules/app/_chronicle/sandbox.plan`, `modules/app/workload_effect/`,
`packaging/debian/fluxor-sandbox.yaml`.

## Init containers and order

Init containers run to completion in order before any app container is
created. A container's record states how many init containers must have
completed before it is made (`gate`), and the init chain counts them
(`/pod-init/<uid>`), never backwards. An init container's restart policy is
`OnFailure` unless the Pod's is `Never`. One that fails under `Never` runs
no more, and the Pod has Failed.

Source: `modules/app/_chronicle/pod_containers.plan`,
`modules/app/_chronicle/pod_project.plan`.

## Restarts and backoff

The lifecycle chain is one decision over the runtime record. Its state (the
kill phase and deadline, the restart count, the backoff deadline, the run
clock and its paused span, the terminal latch) is fields on
`/pod-runtime/<id>`. The source arms a kernel timer for whichever deadline
comes first.

`restartPolicy` defaults to `Always`, as the API server defaults it. A
container that ends is restarted as its policy says:

- an exit of 0 under `Always` restarts at once and clears the count;
- a failure (a non-zero exit, a kill, or a liveness probe past its
  threshold) under `Always` or `OnFailure` waits `min(1 s × 2^(n-1), 300 s)`
  before the restart, the count n shown as `restartCount` and the wait as
  `CrashLoopBackOff`;
- a run that lasted 600 s or more before failing starts the ladder again at
  1 s;
- under `Never`, or `OnFailure` after an exit of 0, the container stays
  ended and the Pod reports Succeeded or Failed.

The count goes up on the terminal edge only, once per run. A deletion is
evaluated before any restart, so a Pod being deleted is never restarted.

Source: `modules/app/_chronicle/pod_lifecycle.plan`.

## Probes

`pod_resolve` writes each container's probes as flat fields
(`/pod-probes/<id>`), with upstream's defaults for what the Pod leaves
unstated: period 10 s, timeout 1 s, failure threshold 3, success threshold
1, no initial delay. A probe's state is a record at `/probe-rt-<l|r|s>/<id>`,
written before each attempt so that it is also the attempt's lock.

Every probe runs through the exec seam: the probe chain writes a request at
`/sandbox-exec/<id>/probe-<kind>` and folds the code that lands at
`/sandbox-exec-result/`.

- `exec`: the command runs inside the sandbox; exit 0 passes.
- `httpGet` and `tcpSocket`: `probe_dial` dials them from the node through
  its net provider. An HTTP probe sends upstream's request (`GET <path>
  HTTP/1.1`, `User-Agent: kube-probe/1.30`, the probe's headers) and passes
  on a status from 200 to 399; a TCP probe passes when the connection is
  accepted. A named port is resolved against the container's ports.

A readiness probe gates the Ready condition, and through it the Pod's
Service endpoints and its controller's ready count. A liveness probe that
fails past its threshold restarts the container. A startup probe holds both
back until it passes, and a startup probe that fails for good restarts the
container. A container with no readiness probe is Ready while it runs.
Graph-backed Pods have no exec seam and carry no probes.

Source: `modules/app/_chronicle/probe.plan`,
`modules/app/_chronicle/probe_startup.plan`,
`modules/app/_chronicle/probe_collect.plan`, `modules/app/probe_dial/`.

## Status

The report chain is the kubelet's status manager. It records each moment
once, on the edge that makes it, into `/pod-cond/<uid>`: when the node first
saw the Pod, when the container's run started (the runtime's own `started`,
never inferred from a pass having seen it running), when it terminated and
how, when Ready last changed, and the previous run's termination. Once no
edge is left it writes `/podstatus/<uid>`, only when it changed. A control
plane chain patches that onto the Pod, conditional on the Pod's uid being
the record's, so a record left by a deleted Pod never lands on a new Pod of
the same name.

| Field | What the node writes |
|---|---|
| `status.phase` | Pending, Running, Succeeded or Failed, from the lifecycle chain |
| `startTime`, `hostIP`, `podIP` | the node's address, or the Pod's own when it has one |
| `conditions` | PodScheduled, Initialized, ContainersReady and Ready |
| `containerStatuses` | `ready`, `started`, `restartCount`, `image`, `imageID`, `state` and `lastState` |

A waiting container gives one of the reasons ContainerCreating,
ErrImagePull, ImagePullBackOff, CrashLoopBackOff, CreateContainerError,
CreateContainerConfigError or CorruptImageLayer. A Pod being deleted is
never ready, so it leaves its Service's endpoints at once.

The Pod's phase and its one `containerStatuses` entry are its first app
container's. The other app containers and the init containers run, restart
and are probed, but their statuses are not reported, and
`initContainerStatuses` is not written.

Source: `modules/app/_chronicle/pod_report.plan`,
`modules/app/_chronicle/pod_status.plan`.

## Graceful deletion and the tomb

A Pod's deletion is graceful, as upstream's is. The API marks the Pod
(`deletionTimestamp`, `deletionGracePeriodSeconds`) and it stays
Terminating while the node stops every container of it, init, app and
sidecar alike:

1. The lifecycle chain sends SIGTERM and records the deadline, the grace
   from now.
2. At the deadline, or at once for a grace of 0, it sends SIGKILL and gives
   it 2 s to land, so the container ends `Error 137` as a force-deleted one
   does upstream.
3. Once the kill is seen, and the report has recorded how the container
   ended, the sandbox is destroyed.
4. Once nothing of the Pod runs, `pod_resolve` deletes the Pod outright.

The grace is the delete's `gracePeriodSeconds`, else the Pod's
`terminationGracePeriodSeconds`, else 30. A Pod nothing of which runs
(unscheduled, terminal, never started) is deleted at once. A Pod whose node
never says its containers stopped is deleted 15 s past its grace, so a node
that stopped answering does not hold a deletion for ever. A graph-backed Pod
has no SIGTERM window: its node tears it down at once.

A Pod deleted outright (a controller's or the garbage collector's delete)
leaves a tomb, from which the node still gives the Pod its grace
([store.md](store.md#tombs)).

Source: `modules/app/_shared/podlive.rs`, `modules/app/_shared/tomb.rs`,
`modules/app/_chronicle/pod_lifecycle.plan`,
`modules/app/_chronicle/pod_specs.plan`, `modules/app/_chronicle/tomb.plan`.

## Pause

The annotation `nanocloud.io/paused: "true"` freezes every container of a
Pod through the workload contract's PAUSE, and removing it thaws them (on a
Linux node, the cgroup freezer). The Pod stays Running and is never
restarted for it, and its run clock stops while it is paused, so a pause
does not count toward the 600 s that resets the backoff. Kubernetes has no
verb for this; it is nanocloud's own annotation.

Source: `modules/app/_chronicle/pod_containers.plan`,
`modules/app/_chronicle/pod_lifecycle.plan`.

## Images

The image chains are the kubelet's image manager as programs over the
`http_fetch` connector, which performs one GET at a time behind `tls` and
lands each layer as a SHA-256-verified file in the node's blob cache. Every
key they use is under `/image-` in the node's own scope, so two nodes'
queues and caches never meet in the store. A pull passes through these
stages:

<p align="center">
  <img src="../diagrams/image-pull.svg"
       alt="A Pod's image reference becomes an image request. The pull resolves the tag to a manifest digest, through an index for the node's platform when the tag names one, then fetches the config and every missing layer through http_fetch into the blob cache, offering credentials when the registry asks. Once every layer is cached, image_effect asks Fluxor's image_unpack module to assemble the root. A failed resolve, fetch or assembly backs off and is said on the Pod. Image garbage collection removes unused images past the configured count."
       width="920">
</p>

### References and registries

A bare image reference names the node's own registry,
`registry.nanocloud.io:5000` unless the node is given another. A reference
naming another registry is asked of that registry, by its own name. Over
TLS the node authenticates its own registry with the registry CA it is
given, and only by that registry's name, so another registry over TLS
fails its handshake and the Pod's `ErrImagePull` says it could not be
reached.

The registry CA is a run-time state of the node. A node with no registry CA
still runs: each pull over TLS is refused, and the Pod's `ErrImagePull`
says the node has no registry CA. Pods whose images are cached, and
graph-backed Pods that name a Graph object, are unaffected.

### Tags, digests and platforms

A tag is resolved to its manifest digest, and everything pulled is keyed by the
digest: the manifest, the config, each layer's marker and the assembled root. A
Pod keeps the digest it resolved; a tag moved later is a later Pod's. An image
index (a multi-arch tag) is read for the node's platform, `linux` and its
`kubernetes.io/arch` label, with `arm64` taking a `v8` variant or none. An index
with nothing for the node is the Pod's `ErrImagePull` ("no matching manifest for
linux/arm64/v8 in the manifest list entries"), asked again with the backoff. A
manifest past the node's layer bound (48 layers for a root; 65 for a workload
image: its graph and up to 64 modules) fails the pull, its count named.

`imagePullPolicy` follows upstream's defaults: `Always` for `:latest` or no
tag, `IfNotPresent` otherwise. Under `Always` the Pod's resolution is its
own and the tag is asked of the registry again for that Pod, whatever is
cached. `Never` uses only what is cached, and a reference with nothing
cached is the Pod's `ErrImageNeverPull`.

### Credentials

A registry that asks for credentials (a Bearer token from its realm, or
Basic) is offered them in turn until one serves:

1. the Pod's `imagePullSecrets`, or, when it names none, its
   ServiceAccount's (`default` when it names no ServiceAccount), each
   `kubernetes.io/dockerconfigjson` or `kubernetes.io/dockercfg` Secret's
   entry for that registry;
2. the node's own credentials for that registry host, at the store key
   `/registry-auth/<registry host>` (`user:password`);
3. none.

An entry names a registry by its host name and port, so a scheme and a path in
the key are dropped, and Docker Hub's three names are one. As upstream's kubelet
does by default, an image already on the node is not authorised again: an
`IfNotPresent` Pod runs it whatever credentials it brings, and a pull that
several Pods wait on is asked with the credentials of each. A Pod that must be
refused what it cannot pull itself states `imagePullPolicy: Always`: its pull is
its own, with its own credentials, and a 401 is its `ErrImagePull`. A Pod that
brings credentials to a pull another Pod's refusal is backing off clears that
backoff.

### Assembly

Once every layer of a manifest is cached, `image_effect` asks Fluxor's
`image_unpack` module to assemble the root: each layer's digest checked,
then unpacked in order (gzip or plain tar, OCI whiteouts applied) into a
tree the node's volume provider builds and publishes whole. No process runs
to do it. The verdicts:

- ready: the root is recorded and the Pod's sandbox can be made;
- a cached layer missing or not its digest: the layer is dropped and
  fetched again, then the assembly runs again;
- failed (the node's own failure): retried with the backoff;
- refused (content the node will not unpack: zstd layers, a path that
  climbs out of the root, owners past the sandbox's 65,536 ids, or past a
  limit): said on the Pod and not retried.

A workload image is not assembled: its layers are the composed graph and
the modules, and `workload_effect` reads and re-verifies them at each CREATE
(see [runtimes.md](runtimes.md)). A bare-metal node has no tree provider,
and pulls workload images only.

### Retries

A fetch that fails (the registry unreachable, a TLS failure, a 5xx) is
asked again no sooner than `10 s × 2^(n-1)`, at most 300 s, the kubelet's
image backoff. A failed assembly takes the same ladder. While a pull fails,
the Pods waiting on it are told: `ErrImagePull` at the first failure, then
`ImagePullBackOff` with the count. The Pod stays Pending and resolves by
itself once a retry serves. A failing row never holds the others in the
queue.

### Garbage collection

Images are collected as the kubelet's image GC manager collects them, with
limits in the store record `/config/image`:

| Key | Meaning | Default |
|---|---|---|
| `gc_high` | images held past which collection starts | 20 |
| `gc_low` | images held at which collection stops | 15 |
| `gc_min` | ms an image must have gone unused before it may go | 120000 |
| `gc_max` | ms after which an unused image goes whatever the count; 0 is off | 0 |

Collection removes the least recently used unused image first, one at a
time: its records, its assembled root, and each blob no other image holds.
An image a Pod on the node resolved to, or one being pulled or assembled, is
never a candidate. The limits count images, not bytes: the `fs` contract
states no free space, so the kubelet's disk thresholds have no input. Every
step is a store write a later scan can find done or not done, so a
collection cut off by a power cut goes on from where it stopped.

Source: `modules/app/_chronicle/image.plan`,
`modules/app/_chronicle/pod_image.plan`,
`modules/app/_chronicle/image_auth.plan`,
`modules/app/_chronicle/image_back.plan`,
`modules/app/_chronicle/image_asm.plan`,
`modules/app/_chronicle/image_heal.plan`,
`modules/app/_chronicle/image_gc.plan`, `modules/app/_shared/regcred.rs`,
`modules/app/http_fetch/`, `modules/app/image_effect/`,
`packaging/debian/fluxor-imagepull.yaml`.

## Logs, exec and terminals

A container's output (its stdout and stderr, merged) is read from START on
and appended to `/sandbox-logs/<id>`, a tail bounded to its last 1024
bytes. Beside it, `/sandbox-log-n/<id>` counts every byte the container
ever wrote, so a follower knows where the tail sits in the whole stream.

`kubectl logs` reads the tail of the Pod's first app container from its
node's scope, with `--tail` and `--limit-bytes` applied. `kubectl logs -f`
answers the tail, then holds the exchange open as a watch on
`/sandbox-logs/<id>` and sends the bytes past the count it has already sent,
until the container ends or the client closes. The `nanocloud` applet's
`logs -f` follows a sandbox the same way.

Exec and terminals are records too: a request at `/sandbox-exec/<id>/<req>`
runs once per revision however often it is offered, and a terminal is a
session under `/tty/<id>/<session>/`. The probe chain and the `nanocloud`
applet's `exec` use them, and so do `pods/exec` and `pods/attach`: the API
upgrades the request to a WebSocket (`v5.channel.k8s.io`) and relays its
channels to a terminal session, stdin to the session, its output back, and
resize messages to the terminal. `kubectl exec` and `kubectl attach` work
unchanged.

Source: `modules/app/_chronicle/sandbox.plan`, `modules/app/store_source/`,
`packaging/debian/fluxor-podlifecycle.yaml`.

## Time before the clock is trusted

A board's clock reads 0 until its time protocol answers. A moment the node
records before then (a container's start, a status change, a tomb's
deadline) is stamped as the node's monotonic time and boot, never as a 1970
wall-clock time. Such a moment is rendered as JSON `null` until the clock is
trusted: absent, never wrong. Once the clock is trusted the node rewrites
its recorded moments as wall-clock time, so they outlive the boot. Every
deadline the node acts on is measured on its own monotonic clock.

Source: `modules/app/_shared/moment.rs`,
`modules/app/_chronicle/pod_report.plan`.

## Why not the upstream kubelet

The kubelet is a Linux program. It reaches its containers through a
container runtime over a socket, keeps each Pod's state in its own memory,
and rebuilds that state from the runtime when it restarts. Nanocloud's node
has to run where there is no Linux at all, and to be the same node where
there is.

Writing the kubelet's decisions as programs over store records gives three
properties the kubelet does not have. A node's whole state for a Pod is
records in the replicated store, so a restart, a power cut or a moved
control plane reads exactly where the node was, and the boot recorded beside
every status tells a live workload from a dead one. The decisions are the
same compiled programs on every node, whatever runs the sandbox beneath
them. And the only seam that differs between a Linux node and a bare-metal
one is the Fluxor contract a connector calls, which a platform serves or
refuses.

## Related documentation

- [runtimes.md](runtimes.md): the container, host-process and graph-backed
  runtimes, and which node offers which
- [compatibility.md](compatibility.md): each Pod field the node honours,
  refuses or does not serve
- [volumes.md](volumes.md): how a Pod's volumes are bound and lent to its
  sandboxes
- [networking.md](networking.md): Pod addresses, the node's segment and its
  packet policy
- [security.md](security.md): the node's identity, peer trust and privilege
  profiles
- [model.md](model.md): programs, connectors, contracts and the store
