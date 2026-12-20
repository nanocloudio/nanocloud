# Limit register

Every bound that shapes what a nanocloud cluster may hold or do, and that a
user can reach, is recorded here with its source, so a reader can see the
whole envelope in one place. Fluxor's limit-register check compares the
fenced blocks below with the source, so a row cannot drift from the code it
names.

Nanocloud's own modules are connectors, so most of its bounds are a
connector's buffers and tables. Its decisions are Chronicle programs and its
objects are documents in lattice's store, so the bounds that govern those
belong to Chronicle and lattice. This register names them in
[Bounds from other projects](#bounds-from-other-projects) and records only
nanocloud's own.

A bound that varied by target would be keyed on the memory the target has,
never on a die name. Nanocloud's modules build for the host class, whose
state arena is above 512 KiB (a Linux machine or a Raspberry Pi 5), except
`device_enroll` and `cmd_switch`, which also build for the small class, a
microcontroller with a state arena of at most 512 KiB. No bound below varies
by class.

Two rules govern every limit:

- A bound refuses rather than clips. A request past a bound is answered
  with a Kubernetes status naming it, or the record is failed and counted;
  it is never cut into a smaller one that looks whole. Where a row's Failure
  column says otherwise, that row is the exception, and it says what is
  kept.
- Where a bound matches an upstream Kubernetes default, the row says so,
  and the value follows upstream's.

Dimensions: **B**=bytes, **rec**=records, **obj**=objects, **ctr**=containers,
**sb**=sandboxes, **ses**=sessions, **req**=exchanges, **wat**=watches,
**node**=Nodes, **slot**=replica slots, **port**=ports, **ep**=endpoints,
**ent**=entries.

## Constraints

Three store connectors each read an object whole: `store_source` (whose
source `store_scan` and `store_watch` share) for a projection or a watch,
`store_effect` for a write's result, and `store_doc` for the document engine's
request and answer. They sit on one path, and a connector that held less than
the one beside it would refuse an object the other had accepted. The block
below records that the three are derived identically, and that `store_doc`'s
reply bound fits the buffer it is written into.

```limit-constraints
DOC_MAX@modules/app/store_source/mod.rs == DOC_MAX@modules/app/store_effect/mod.rs | derived
DOC_MAX@modules/app/store_doc/mod.rs == DOC_MAX@modules/app/store_effect/mod.rs | derived
REPLY_RECORD_MAX <= BUF | modules/app/store_doc/mod.rs
```

## API plane

| Limit | Value | Dim | Scope | Kind | Failure | Memory/work | Rationale | Change rule |
|---|---|---|---|---|---|---|---|---|
| `SLOTS` (`http_chain`) | 64 | req | per API plane | capacity | a request past the slots → 503 ServiceUnavailable | one exchange record per slot | the exchanges in hand at once. A watch holds its exchange for as long as it runs, so this bounds the API's concurrent watches and requests together | larger variant |
| `STASH_MAX` | `4 << 20` (4 MiB) | B | per exchange | capacity | a response the client has not taken past it → the exchange is aborted as too slow | held on `ARENA` until the client reads it | a whole large object, so a client reading at network speed is never cut off by a chain that writes at memory speed | tracks the largest response |
| `ARENA` (`http_chain`) | `16 << 20` (16 MiB) | B | per API plane | capacity | a request body the arena cannot hold → 503, never cut; a response it cannot hold → aborted as too slow | one heap arena | every request body and held response comes from it: a few of the largest at once | larger variant |
| `DOC_MAX` (`store_source`, `store_effect`, `store_doc`) | `3 << 20` (3 MiB) | B | per object | capacity | an object past it → 413 on a write; on a watch, 410 Expired on that watch, which a client answers by relisting | read whole onto each connector's heap | a staged request body is at most 3 MiB, so each connector reads any object the API accepted. The three are derived identically (see [Constraints](#constraints)) | all three together |
| `EVH_MAX` | `16 << 20` (16 MiB) | B | per change-feed page | capacity | a record past it → 410 Expired on the watch reading it | one page grown on the heap | a change-feed page holding several of the largest objects | larger variant |
| `MAX_WATCHERS` | 32 | wat | per `store_watch` instance (`ws_evt`) | capacity | a GET, LIST or WATCH registration past the table → not served, and logged, until a registration ends and frees a slot, as it does when its connection drops (`http_chain`'s `release_prefix`); never dropped silently | one cursor per registration | the revision each connection has been served up to, which a change feed's consumer must remember. Held in a table, because a store key rewritten per event would cost a write per event per watcher | larger variant |
| `REPLY_RECORD_MAX` | 4096 | B | per reply record | capacity | a stored object that would carry the reply past it → sent with an empty value, and the answer is a GET the watch chain serves | none of its own | the record the next stage reads, bounded by Chronicle's 4096-byte record | tracks Chronicle's record bound |

Source: `modules/app/http_chain/mod.rs`, `modules/app/store_source/mod.rs`,
`modules/app/store_effect/mod.rs`, `modules/app/store_doc/mod.rs`.

## Pods and the node

| Limit | Value | Dim | Scope | Kind | Failure | Memory/work | Rationale | Change rule |
|---|---|---|---|---|---|---|---|---|
| `MAX_SB` | 64 | sb | per node | capacity | a create past the table → refused by the kernel (`failed`, -12) | one sandbox row each | a node keeps a sandbox for every container of every Pod it hosts, with its exit and logs, running or not, until it is destroyed. It is the kernel's owner table, which the host's workload provider matches | larger variant |
| `MAX_CTRS` | 16 | ctr | per container list of a Pod | capacity | containers past it in either list are not resolved; **the exception to refuse-not-clip** | one cursor | init containers and app containers are each resolved one at a time | larger variant |
| `PR_ARGV_MAX` | 512 | B | per container | capacity | a longer `command` or `args` rendering → the field is OVERFLOW, which the spawn refuses (CreateContainerError), never a cut command | carried in the node's records | the longest command line the node's chains carry | tracks the node record |
| `PR_MAX_FILES` | 16 | ent | per container | capacity | a `files.nanocloud.io/<container>` list past it → the container's files are refused (`more than 16 files`) | one row each | files rendered from ConfigMap or Secret keys into a container | larger variant |
| `PD_MAX_NS` | 3 | ent | per Pod | capacity | nameservers past it are left out of the resolver file, as the kubelet leaves them out; **an exception to refuse-not-clip** | none | the kubelet's own limit on nameservers | follows upstream |
| `PD_MAX_SEARCH` | 32 | ent | per Pod | capacity | search domains past it are left out, as `PD_MAX_NS`; **an exception to refuse-not-clip** | none | the kubelet's own limit on search domains | follows upstream |
| `MAX_GRAPH` | 64 | B | per graph-backed Pod | capacity | a longer Graph name → the Graph is not found | one key buffer | the name a Pod's image gives its Graph object, read at `/graphs.nanocloud.io/<name>` | larger variant |
| `MAX_LAYERS` | 65 | rec | per workload image | capacity | a manifest past it → refused with its count by the image plane | one digest each in the node's image record | a composed graph and up to 64 modules: one subgraph holds at most 64, Fluxor's bound | tracks Fluxor |
| `MAX_ENDPOINTS` | `ep_grant::MAX_ADMITTED_ENDPOINTS` (8) | ep | per graph-backed Pod | capacity | a Graph stating more ports, or one twice → refused | one grant each | the endpoints the node grants a graph, taken from Fluxor's bound rather than restated | tracks Fluxor |
| `MAX_SESS` | `MAX_TTY + 4` (8) | ses | per node | capacity | a session past the table → refused (-12) | one session row each | the `exec` and `attach` commands and terminals open at once | larger variant |
| `MAX_TTY` | 4 | ses | per node | capacity source | n/a: the terminal share of `MAX_SESS` | none | sizes `MAX_SESS` | with `MAX_SESS` |
| `CMD_MAX` | 1024 | B | per session | capacity | a longer command → an `exec` probe or command exits 255; a session is refused | one buffer | a command or terminal command line | larger variant |
| `PR_MEMORY_VOLUME_MAX` | `1 << 30` (1 GiB) | B | per memory-backed emptyDir | capacity | a `sizeLimit`, or a Pod memory limit standing in for one, past it → the container is refused (CreateContainerConfigError) | none | the largest memory filesystem the volume provider mounts | tracks the volume provider |

Source: `modules/app/workload_effect/mod.rs`, `modules/app/pod_resolve/mod.rs`,
`modules/app/_shared/podres.rs`, `modules/app/_shared/poddns.rs`.

## Scheduling and Services

| Limit | Value | Dim | Scope | Kind | Failure | Memory/work | Rationale | Change rule |
|---|---|---|---|---|---|---|---|---|
| `SCH_NODES` | 32 | node | per scheduling pass | capacity | Nodes past it are not considered: the first 32 Ready Nodes by name are; **an exception to refuse-not-clip** | one row each | the candidate table a placement is scored over | larger variant |
| `SCH_VICTIMS` | 32 | obj | per Node | capacity | preemption considers at most 32 victims on one Node | one row each | the Pods a preemption may evict to fit one | larger variant |
| `SCH_TERMS` | 8 | ent | per Pod | capacity | terms past it are not judged: the first 8 of its pod affinity, anti-affinity and topology spread terms are; **an exception to refuse-not-clip** | one row each | the terms one placement scores | larger variant |
| `EPD_SHARD` | 100 | ep | per EndpointSlice | capacity | a group past it continues in the next slice | none | upstream's `maxEndpointsPerSlice` default | follows upstream |
| `EPD_EP_MAX` | 1000 | ep | per v1 Endpoints | capacity | addresses past it are left out and the document carries upstream's `over-capacity` annotation | none | upstream's `maxCapacity` | follows upstream |
| `EPD_PORTS` | 16 | port | per Service | capacity | a Service with more ports renders its first 16; **an exception to refuse-not-clip** | one row each | the ports one render resolves | larger variant |
| `EPD_GROUPS` | 16 | ent | per Service | capacity | a Service whose endpoints fall into more groups → the render is refused and logged, and the Service's EndpointSlices are not rewritten | one row each | the distinct address-family and port-set groups one render cuts EndpointSlices for | larger variant |
| `MAX_PORTS` (`svc_alloc`) | 16 | port | per Service | capacity | ports past it are not allocated a NodePort; **an exception to refuse-not-clip** | one port each | the ports one allocation fills | with `EPD_PORTS` |
| `MAX_PEERS` | 64 | node | per node | capacity | Nodes past it get no route from this node; **an exception to refuse-not-clip** | one route each | one route per other node | larger variant |
| `DNS_MAX` | 512 | B | per DNS message | capacity | a query past it is not served; an answer that would pass it is sent cut short with TC set, as the DNS protocol marks a truncated answer; **an exception to refuse-not-clip** | one buffer each way | the classic UDP ceiling | follows the DNS protocol |

Source: `modules/app/_shared/sched.rs`, `modules/app/_shared/epdoc.rs`,
`modules/app/svc_alloc/mod.rs`, `modules/app/node_routes/mod.rs`,
`modules/app/cluster_dns/mod.rs`.

## Cluster

| Limit | Value | Dim | Scope | Kind | Failure | Memory/work | Rationale | Change rule |
|---|---|---|---|---|---|---|---|---|
| `MAX_SLOTS` | 4 | slot | per control plane | capacity | slots past it in `peers` get no credential; **an exception to refuse-not-clip** | one token each in the join answer | the replicas a join carries credentials for. Every replica but replica 0 joins by its slot, so a cluster holds at most five replicas | larger variant |

Source: `modules/app/node_pki/mod.rs`.

## Controllers

| Limit | Value | Dim | Scope | Kind | Failure | Memory/work | Rationale | Change rule |
|---|---|---|---|---|---|---|---|---|
| `RO_MAX` | 64 | obj | per Deployment | capacity | ReplicaSets past it are not seen, and are neither stepped nor collected; **an exception to refuse-not-clip** | one row each | a Deployment's ReplicaSets summed in one pass: its new one and up to `revisionHistoryLimit` old ones (10 by default) | larger variant |
| `COLLECTIONS_SPEC` | 768 | B | per `store_source` instance | capacity | a longer `join` or `count_children` list → the source refuses to start, and logs it, rather than walk too few collections | one buffer each | a namespace's teardown names every namespaced collection the API serves | larger variant |

Source: `modules/app/_shared/rollout.rs`, `modules/app/store_source/mod.rs`.

## The applet

| Limit | Value | Dim | Scope | Kind | Failure | Memory/work | Rationale | Change rule |
|---|---|---|---|---|---|---|---|---|
| `ARGV_BUF` | 65536 | B | per invocation | capacity | a longer command line → refused at launch, never cut | one buffer in module state | the applet's `args` port, which carries its whole command line | with the `args` port |
| `LINE_MAX` | `MAX_KEY + 1 + DOC_MAX + 1` | B | per `bundle apply` line | capacity | a key past 255 bytes, an object past 3 MiB or a longer line → the bundle is refused at that line, never cut | one line grown on the heap | a key, a tab, the store's largest object and a newline | with `DOC_MAX` |

Source: `modules/app/nanocloud_cli/mod.rs`,
`modules/app/nanocloud_cli/manifest.toml`.

## Bounds kept by hand

Some bounds are a param in a graph or a module's manifest, or a literal in a
Chronicle program or a module, rather than a named constant. Fluxor's check
reads none of these, so these rows are kept by hand. A change to one changes
this table in the same commit.

| Bound | Value | Past it | Source |
|---|---|---|---|
| a request body | 3 MiB | refused by `http_chain`, 413 | `packaging/debian/fluxor-controlplane.yaml` (`http_chain` `max_body_kib`) |
| a body passed inline on the chain | 512 bytes | staged at `/blobs/sha256/<hex>` and passed by reference | `packaging/debian/fluxor-controlplane.yaml` (`http_chain` `body_inline_max`) |
| a ConfigMap's or Secret's data | 1 MiB, upstream's bound | refused, 422 | `modules/app/_chronicle/apiplane.plan` |
| the Events kept | 200 | the lowest keys are deleted first | `modules/app/_chronicle/gc.plan` (`KEEP`) |
| the Nodes in one zone | 1023 | the counts are packed ten bits apiece | `modules/app/_chronicle/zone_summary.plan` |
| a headless Service's DNS answer | the first 32 ready backends, by Pod name | the rest are left out of the answer | `modules/app/cluster_dns/mod.rs` (`addrs`) |
| the heap of `store_scan` and `store_stamped` | 4 MiB | not reached: each holds one object at a time, at most `DOC_MAX` (3 MiB) | `modules/app/store_scan/manifest.toml`, `modules/app/store_stamped/manifest.toml` (`heap_cap`) |
| the heap of `store_big` | 16 MiB | a staged body, object or spliced template it cannot hold → 413 | `modules/app/store_big/manifest.toml` (`heap_cap`) |
| a pipeline's decode program | 2048 B, Chronicle's `PIPE_PROG_BUF` | the program is cut and the pipeline faults when it starts. `kube_facts.rd`, whose kind table grows with each kind the API serves, compiles to within a few bytes of it, so one more entry faults the API plane | `modules/app/_chronicle/kube_facts.rd` |
| the heap of `store_watch` | 32 MiB | not reached: `DOC_MAX` bounds the object it copies, and `EVH_MAX` the change-feed page | `modules/app/store_watch/manifest.toml` (`heap_cap`) |

## Bounds from other projects

These bounds govern nanocloud but belong to the project that enforces them.

| Bound | Value | Owner |
|---|---|---|
| an object as stored | 1.5 MiB, etcd's bound | lattice |
| a record between engines | 4096 B | Chronicle |
| a compiled decision | 16 KiB | Chronicle |
| the rule arms of one decision | 32 | Chronicle |
| the strings one stage builds | 12288 B | Chronicle |
| one `.plan` source | 64 KiB | Chronicle |
| the modules of one subgraph | 64 | Fluxor |
| the endpoints granted one graph | 8 | Fluxor |

## Machine-checked constants

`NAME | source path | right-hand side`, compared with the declaration as
written. Each name here also appears in a table above.

```limit-register
SLOTS | modules/app/http_chain/mod.rs | 64
STASH_MAX | modules/app/http_chain/mod.rs | 4 << 20
ARENA | modules/app/http_chain/mod.rs | 16 << 20
DOC_MAX | modules/app/store_source/mod.rs | 3 << 20
DOC_MAX | modules/app/store_effect/mod.rs | 3 << 20
DOC_MAX | modules/app/store_doc/mod.rs | 3 << 20
EVH_MAX | modules/app/store_source/mod.rs | 16 << 20
MAX_WATCHERS | modules/app/store_source/mod.rs | 32
REPLY_RECORD_MAX | modules/app/store_doc/mod.rs | 4096
MAX_SB | modules/app/workload_effect/mod.rs | 64
MAX_CTRS | modules/app/pod_resolve/mod.rs | 16
PR_ARGV_MAX | modules/app/_shared/podres.rs | 512
PR_MAX_FILES | modules/app/_shared/podres.rs | 16
PD_MAX_NS | modules/app/_shared/poddns.rs | 3
PD_MAX_SEARCH | modules/app/_shared/poddns.rs | 32
MAX_GRAPH | modules/app/workload_effect/mod.rs | 64
MAX_LAYERS | modules/app/workload_effect/mod.rs | 65
MAX_ENDPOINTS | modules/app/workload_effect/mod.rs | ep_grant::MAX_ADMITTED_ENDPOINTS
MAX_SESS | modules/app/workload_effect/mod.rs | MAX_TTY + 4
MAX_TTY | modules/app/workload_effect/mod.rs | 4
CMD_MAX | modules/app/workload_effect/mod.rs | 1024
PR_MEMORY_VOLUME_MAX | modules/app/_shared/podres.rs | 1 << 30
SCH_NODES | modules/app/_shared/sched.rs | 32
SCH_VICTIMS | modules/app/_shared/sched.rs | 32
SCH_TERMS | modules/app/_shared/sched.rs | 8
EPD_SHARD | modules/app/_shared/epdoc.rs | 100
EPD_EP_MAX | modules/app/_shared/epdoc.rs | 1000
EPD_PORTS | modules/app/_shared/epdoc.rs | 16
EPD_GROUPS | modules/app/_shared/epdoc.rs | 16
MAX_PORTS | modules/app/svc_alloc/mod.rs | 16
MAX_PEERS | modules/app/node_routes/mod.rs | 64
DNS_MAX | modules/app/cluster_dns/mod.rs | 512
MAX_SLOTS | modules/app/node_pki/mod.rs | 4
RO_MAX | modules/app/_shared/rollout.rs | 64
COLLECTIONS_SPEC | modules/app/store_source/mod.rs | 768
ARGV_BUF | modules/app/nanocloud_cli/mod.rs | 65536
LINE_MAX | modules/app/nanocloud_cli/mod.rs | MAX_KEY + 1 + DOC_MAX + 1
```

## Related documentation

- [compatibility.md](compatibility.md): what each bound means for a
  Kubernetes resource, field by field
- [api.md](api.md): the request path these bounds sit on
- [store.md](store.md): the document engine and its bounds
- [node.md](node.md): a Pod's sandboxes, image pull and sessions
