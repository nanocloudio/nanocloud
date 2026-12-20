# The store

This document describes the store every part of nanocloud reads and writes:
the two Fluxor contracts it is reached through, how its replicas agree on one
order of writes, how revisions fence a watch, where each kind of record is
kept, and the document engine that gives Kubernetes objects their create,
patch, apply and delete semantics. [model.md](model.md#the-store-at-the-centre)
places the store in the control plane; this is the detail behind it.

## The contracts

Nanocloud's modules reach the store through two of Fluxor's contracts and
through nothing else. Both are provided in every node graph by lattice's
store.

| Contract | What nanocloud uses |
|---|---|
| `storage.object` | `GET` and `PUT` of a key's bytes, `DELETE`, and a write's precondition: `ANY`, `ABSENT` (a create) or `ETAG` (a compare-and-swap on the revision read) |
| `storage.namespace` | `LIST` under a prefix, in pages with a cursor; `SUBSCRIBE` to a prefix; `CHANGES`, the change feed after a revision |

A value is bytes. A Kubernetes object is stored as its JSON, and a record of
the control plane's own is JSON or a flat `k=v;k=v` line. Every answer carries
a fence: a read states the revision it was read at, and a write states how
durable it is, replicated once a quorum holds it.

A precondition is decided where the write lands in the log, at one point in
the order of every write, so a create that finds its key taken is refused
`EXISTS` and a swap whose revision moved is refused `RETRY`. A read followed
by an unconditional write could not give that answer, and no connector writes
that way. A write the store cannot decide inside the call is answered
`IN_PROGRESS`, and the writer asks again with the same bytes until the answer
is the decision: asking again is a second look at the same write, never a
second write. While a write is pending, the connector holds the record that
asked for it and, on each later step, replays the reads that record's serve
already made, so a serve never sees its own write half done.

A read the store cannot answer yet (`RETRY`, or `BUSY` while a device is busy
with a write) is never taken as absence. The pass that met it decides nothing
and runs again on a later step.

A subscription is a doorbell, not a stream. The store rings the subscriber
when anything under its prefix changes, and the subscriber reads what it
needs: current objects for a controller, the change feed for a watch. Rings
coalesce, so a burst of writes is one wake, and the pass a ring owes stays
owed until it completes.

Source: `modules/app/_shared/store.rs`,
`modules/app/store_source/manifest.toml`,
`modules/app/store_effect/manifest.toml`.

## Replicas, voters and learners

The replicas agree on one order of writes through one log:

<p align="center">
  <img src="../diagrams/store.svg"
       alt="Three control-plane nodes are the voters and two workers are learners. Each node's graph has store writers that write only that node's own replica, and store sources that its replica's subscriptions wake. Every replica proposes its writes to one replicated log and applies the log in order; the voters commit each entry and the learners apply it without voting."
       width="920">
</p>

Every node holds a replica of the whole store, and the replicas order every
write through one replicated log, which clustor keeps. The control-plane
nodes are the log's voters, and an entry commits once a quorum of them has
it on disk. Each worker is a learner: it receives the log and applies it,
and does not vote, so adding a worker does not change the quorum.

Replica 0 forms the group alone, as its only voter. Every other replica
joins as a learner, and one whose id is below the cluster's `voters` is
promoted once it has caught up. The leader proposes the new voter set as an
entry of the log, and a change of membership commits only with a quorum of
the old voter set and a quorum of the new, so no change can leave two
quorums that do not overlap. A voter is removed the same way, and stays a
learner.

Each node's graph is its own replica's only writer. A chain on a worker
writes the worker's replica, never another node's, and no node addresses
another: a write made anywhere reaches every replica through the log. Reads
are answered by the local replica.

Replicas talk over peer links, mutually authenticated TLS in both directions,
each end's key certified by the cluster's authority. A replica joins the group
as a learner once a link presenting its slot's certified key binds, with no
operator step. [security.md](security.md#peer-trust) has how the keys are
certified and how a slot is bound.

Source: `packaging/debian/fluxor-replica.yaml`.

## How a write is decided

1. A chain asks a store writer for a write, and the writer calls
   `storage.object` on its own node's replica.
2. The replica proposes the write to the group. A proposal made on a follower
   or a learner is relayed to the leader, one of the voters.
3. The leader appends it to the log. The entry commits once a quorum of
   voters has flushed it to disk.
4. Every replica applies committed entries in log order, and the
   precondition is decided at the entry's place in that order, so every
   replica reaches the same verdict.
5. The writer's replica answers once the entry has applied there, with the
   new revision and a replicated fence. Until then the writer is answered
   `IN_PROGRESS` and asks again.

A worker decides nothing about what the store holds: the voters order its
writes with everyone else's. A worker cut off from a quorum keeps answering
reads from its replica and commits no write until a quorum is reachable
again.

Source: `packaging/debian/fluxor-replica.yaml`, `modules/app/_shared/store.rs`.

## Snapshots and catching up

Each replica keeps the log on its node's disk. From time to time it captures a
snapshot of the store's state and compacts the log before it. A node that
restarts restores its snapshot and replays only the log after it.

A replica that has fallen behind the compacted log, such as a new worker or a
node that lost its disk, cannot be sent the entries it lacks. It asks for an
install instead: the leader streams a portable copy of the store's state,
read at one applied position, to that replica alone. The replica reports the
install complete only once its store holds the state, and it takes the log
from that position on.

The store keeps the last 65,536 revisions of history. A watch or a change
read resumes from any revision in that window, and one older is answered 410
Expired, after which the client lists again.

Source: `packaging/debian/fluxor-replica.yaml`.

## Revisions and watches

Every committed write advances the store's revision. An object's
`metadata.resourceVersion` is the revision of its last write: the document
engine stamps it into every object it answers, and a replace states the
revision it expects. A write that changes nothing (a `PUT` of the same
bytes, or a patch that leaves the object as it was) is answered without
writing and spends no revision, so a quiet cluster's revision stands still.

A Kubernetes watch is a projection of the store's change feed, fenced on its
revisions:

- the request chain authorises a LIST or a WATCH and registers it at
  `/watch-reg/<cid>` with its prefix, the revision to resume from, its label
  and field selectors, `timeoutSeconds`, `limit` and `continue`, and whether
  it wants bookmarks;
- `store_watch` serves the registration: a LIST as the items under the
  prefix, page by page, with the revision the listing was read at as the
  List's `metadata.resourceVersion`; a WATCH as one event per change, read
  from the `CHANGES` feed strictly after the registration's cursor;
- an event carries its change's revision, never one past what the feed has
  delivered whole, so a client that resumes from a revision it was handed is
  sent every change after it, even when a page boundary fell inside one
  revision;
- with nothing new, a watch that asked for bookmarks is sent a BOOKMARK
  carrying the revision it has been served whole;
- a cursor older than the history the store keeps ends the watch with an `ERROR`
  event holding the 410 Expired Status.

A DELETED event carries the object's last state, read from its
[tomb](#tombs). Nothing polls: a watch is woken by its subscription's ring,
as a controller's source is.

Source: `modules/app/_chronicle/apiplane_watch.plan`,
`modules/app/store_source/mod.rs`, `modules/app/store_watch/manifest.toml`.

## The key layout

Keys are paths. A Kubernetes object is stored as its JSON at its own key:

```text
/<resource>/<namespace>/<name>      a namespaced object
/<resource>/<name>                  a cluster-scoped object
```

`<resource>` is the plural resource name, qualified by its group unless the
group is one Kubernetes itself defines:

| API group | Key | Example |
|---|---|---|
| core (`/api/v1`) | bare | `/pods/default/web-0` |
| a built-in group without a dot (`policy`, `autoscaling`) | bare | `/poddisruptionbudgets/default/web` |
| a built-in dotted group (`rbac.authorization.k8s.io`, `networking.k8s.io`, `storage.k8s.io`, `discovery.k8s.io` and the rest Kubernetes defines) | bare | `/clusterroles/cluster-admin` |
| `apps`, `batch` | `<resource>.<group>` | `/deployments.apps/default/web` |
| `nanocloud.io` and every custom group | `<resource>.<group>` | `/graphs.nanocloud.io/blink` |

A custom group is qualified so that its resources never collide with a
built-in one: keyed bare, a custom group's `secrets` would be the core
Secrets, which RBAC would tell apart by group and the store would not. A
subresource (`status`, `scale`, a Pod's `log`) has no key of its own: it is
the object's key read or written through a view (see
[Key marks](#key-marks)).

A worker's private records live in the node's own part of the store:

```text
/~node/<node>/<prefix>...
```

A worker's graph names its private records plainly, `/pod-specs/<uid>` or
`/sandboxes/<id>`, and its replica maps them under `/~node/<node>/`, apart
from every other node's; it still holds the whole store. The scoped prefixes
are the node's own: `/pod-` (its Pods' specs, status and probes),
`/sandboxes/` and `/sandbox-`, `/metal-sandboxes/`, `/tty/`, `/probe-`,
`/image-`, `/volume-binds/`, `/volume-ops/` and `/np-status/`. The control
plane writes what it asks of a node into that node's part, such as
`/~node/<node>/pod-specs/<uid>`, so the node reads its own asks by their
plain names and reads no other node's. The control plane's replica is not
scoped.

The control plane's own records sit beside the objects. The main ones:

| Prefix | What it holds | Writer |
|---|---|---|
| `/~tomb/`, `/~tomb-at/` | a deleted object's last state and the index entry that ends it | the writer that deleted it |
| `/watch-reg/<cid>` | a LIST or WATCH registration | the request chain |
| `/blobs/sha256/<hex>` | a request body past 512 bytes, staged for the chain, with its expiry at `/blobs/at/<hex>` | `http_chain` |
| `/authn-keys/sa` | the ServiceAccount signing key's public half | `kagi_mint` |
| `/rbac-g/` | the grant index authorisation probes | the RBAC chains |
| `/endpoint-rows/<ns>/<svc>/<pod>` | one row per Service backend and its state | the endpoints chain |
| `/ready-nodes/`, `/zone-node/` | the nodes ready to schedule onto, and each node's zone facts | the readiness and zone chains |
| `/ipam/`, `/lb-addr/` | claims on node ports, load-balancer addresses, Pod CIDRs and Pod addresses | `svc_alloc` and the address chains |
| `/np-rows/`, `/dataplane/` | packet policy and edge routes as rows, before a connector applies them | the proxy, NetworkPolicy and route chains |
| `/discovery-groups/`, `/discovery-gv/` | the API groups and versions custom resources add to discovery | the CustomResourceDefinition chains |
| `/join/<secret>` | the operator's first credentials, until the secret is spent | `node_pki` |
| `/registry-auth/<host>` | a registry's `user:password` | the operator |

Source: `modules/app/_chronicle/kube.plan`, `modules/app/_chronicle/kube.rd`,
`packaging/debian/fluxor-worker.yaml`,
`packaging/debian/fluxor-controlplane.yaml`.

## Guarded writes

Every key has one writer, or, where a record carries facts from two sides,
one writer per set of fields. Two writers of one key would undo each other's
guarded writes; one writer makes every write's precondition its own. The
side that does not create a two-sided record writes only into one that
exists: a `PATCH` answers 404 for an absent key, and a `MERGE` with
`merge_existing` answers 404 for an absent key and 409 for one that moved, so
a late write can never bring back a record its owner removed.

Two writers share a key or a prefix only where named:

- `/nodes/<node>`: the node writes its Node whole on every renewal, and the
  control plane patches its status not ready when the renewals stop
  ([node.md](node.md#registration-and-the-lease));
- `cluster_dns` writes its own address claim under `/ipam/svc/` and its own
  endpoint row under `/endpoint-rows/kube-system/kube-dns/`, prefixes whose
  other keys the ClusterIP allocator and the endpoints chain write
  ([networking.md](networking.md#cluster-dns)).

[controllers.md](controllers.md#where-cardinality-lives) has where a change
of cardinality lives.

Source: `modules/app/store_effect/manifest.toml`,
`modules/app/_chronicle/node_lease.plan`, `modules/app/cluster_dns/mod.rs`.

## The document engine

The API writes through `store_doc`, which sends each create, replace, patch,
apply or delete to lattice's JSON document dialect as one document request.
The dialect's executor reads the stored object, applies the operation, and
writes the result as JSON at the object's own key, in one transaction
compared on the revision it read. A write that loses that race reads again
and applies again, unless the request stated the revision it expects; then
the loss is the client's 409.

The engine holds no Kubernetes name. What Kubernetes stamps, keeps, guards,
owns and merges is data: the `schema`, `patch_keys` and `id_paths` params of
the graph's `doc_json_dialect` node.

| Operation | Request | What the engine does |
|---|---|---|
| `CREATE` | `POST` | stamps `metadata.uid`, `metadata.creationTimestamp` and, from `generateName`, a name with five random characters, and writes only if the key is absent; 409 if it is present |
| `REPLACE` | `PUT` | keeps `metadata.uid` and `metadata.creationTimestamp`, and writes conditional on the body's `metadata.resourceVersion` when it states one; 404 if absent, 409 if moved |
| `PATCH_MERGE` | `PATCH`, `application/merge-patch+json` | applies an RFC 7386 merge patch to the stored object |
| `PATCH_JSON` | `PATCH`, `application/json-patch+json` | applies an RFC 6902 JSON Patch; a failed `test` is 422 |
| `PATCH_SMP` | `PATCH`, `application/strategic-merge-patch+json` | merges lists by their keys (`containers` by `name`, `ports` by `containerPort`) with the `$patch`, `$retainKeys` and `$deleteFromPrimitiveList` directives |
| `APPLY` | `PATCH`, `application/apply-patch+yaml` | creates when absent, else merges by key, records each field's manager in `metadata.managedFields`, and refuses a field another manager owns with a 409 Status naming the conflicts |
| `DELETE` | `DELETE` | deletes, or for an object with `metadata.finalizers` stamps `deletionTimestamp` and `deletionGracePeriodSeconds` and keeps it; the write that empties its finalizers deletes it |

An update, a merge or strategic patch, and an apply are conditional on the
`metadata.resourceVersion` their body states, and a stale one is 409, as
upstream's is. The identity paths (`metadata.name`, `metadata.namespace`,
`kind`) cannot be changed by any write. Every write records its manager in
`metadata.managedFields`, and every object answered carries its revision as
`metadata.resourceVersion`.

`store_doc` answers with the object as stored when it fits one record. A
larger object is answered empty, and the chain answers the client through a
GET registration that `store_watch` streams across records.

Source: `modules/app/store_doc/manifest.toml`,
`packaging/debian/fluxor-controlplane.yaml` (`doc_json_dialect`),
`modules/app/_chronicle/kube.plan`.

### Key marks

A write's key may carry marks after a `#`, in the form
`<key>#<view>[@[+]<manager>][!]`. An object's name never holds `#` or `@`.

- `#<view>`: the view the request reads or writes through. `status` writes
  only `status`, `scale` reads and writes a Scale object over
  `spec.replicas`, and `log` reads a Pod's log from its node's part of the
  store.
- `@<manager>`: the field manager the write is recorded under: the request's
  `fieldManager`, else the product of its User-Agent, as upstream names one.
- `@+<manager>`: an apply that forces, taking the fields it names from their
  managers (`force=true`).
- `!`: a dry run, which computes and answers the write and stores nothing
  (`dryRun=All`).

Source: `modules/app/_chronicle/kube.plan` (`mpatch`),
`packaging/debian/fluxor-controlplane.yaml` (`doc_json_dialect`).

### Bounds

An object as stored, a request body and a body passed inline to the chain
each have a bound, and a body past the inline bound is staged at
`/blobs/sha256/<hex>` for five minutes and passed by reference.
[limit-register.md](limit-register.md) gives each bound and what a request
past it is answered.

Source: `packaging/debian/fluxor-controlplane.yaml` (`http_chain`),
`modules/app/http_chain/mod.rs`.

## Tombs

A delete leaves a tomb, the object's last state, so that a watch can send
its DELETED event after the object has gone. The writer that deletes an
object (`store_doc` for the API, or a store writer given a `tomb` prefix for a
controller's delete) writes two records before it sends the delete:

```text
/~tomb-at/<key>     {"deadline":<moment>,"ttl":<ms>,"obj":<identity>}
/~tomb/<key>        {"deadline":<moment>,"obj":<the object>}
```

The index entry is written first, so a tomb is never there without the entry
that ends it. It is small whatever the object's size: its `obj` is the
object pruned to what the tomb chain reads (name, namespace and uid; for a
Pod, its node, runtime class, first image and grace).

A tomb ends at its deadline, by default five minutes after the delete. The
deadline is a moment: wall-clock time when the node's clock is trusted, so it
means the same after a restart, and the boot's monotonic time otherwise. A
deadline a restarted node cannot read is moved to its `ttl` past the restart,
so a tomb always ends. The tomb chain scans the index, and at the deadline
removes the tomb and its entry together.

A Pod's tomb also ends the Pod on its node. While the tomb lives, the Pod's
node spec says `desired=deleted`, so a node catching up still reads the
delete. When the tomb ends, the chain deletes
`/~node/<node>/pod-specs/<uid>` and its containers' records, and the node then
removes every record it keeps under that uid once the sandbox is gone.

Source: `modules/app/_shared/tomb.rs`, `modules/app/_chronicle/tomb.plan`,
`modules/app/store_doc/manifest.toml`.

## Why not etcd

Kubernetes keeps its objects in etcd, a separate process the apiserver
reaches over the network. Nanocloud keeps the store behind Fluxor's storage
contracts instead, for three reasons.

One store contract for every target. Every connector asks for
`storage.object` and `storage.namespace`, and the store connectors build for
the same targets as the rest of the control plane. A bare-metal node runs a
Fluxor kernel and no operating system, so it could not run an etcd process;
it holds a replica of the same store, reached the same way, as a Linux node
does.

The store is a participant in the graph. A replica is modules in the node's
own graph: a write is a contract call to the module beside the writer, and a
subscription rings the reading module directly, with no client library and
no second process to start, secure or keep alive. Because
the graph is its replica's only writer, the HTTP edge, the controllers and
the node's chains all write through the one replica in their graph.

A watch is a projection. The API keeps no watch cache: a watch reads the
store's own change feed from the client's revision, and the revision a client
holds is the store's. A precondition is decided at the write's place in the
log, so a create, a compare-and-swap and a guarded delete are the store's
answer, not a read and a write that another writer could interleave.

## Related documentation

- [model.md](model.md): the control plane's programs, connectors and contracts
- [connectors.md](connectors.md): every module, including the store connectors
  and their contracts
- [api.md](api.md): the request path that ends in the document engine
- [controllers.md](controllers.md): the chains that read and write the store
- [security.md](security.md): the cluster's authority and the peer links' keys
