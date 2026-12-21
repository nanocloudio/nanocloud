# Controllers

This document describes how nanocloud's controllers are built and what each
family of them reads, decides and writes: the workload controllers, Jobs and
CronJobs, the scheduler, priority, disruption budgets and quotas, the
autoscaler, garbage collection, node leases, status, Events, the RBAC grant
index and CustomResourceDefinitions. It covers the mechanism.
[compatibility.md](compatibility.md) is normative for the Kubernetes fields
each controller honours, and this document links to it rather than restating
them.

Every controller is a chain in the control plane's graph, and every hand-off
between controllers is an object in the store. No controller addresses
another, and none is a module of its own: the logic is Chronicle programs,
carried by the store connectors that run them.

Source: `packaging/debian/fluxor-controlplane.yaml`,
`modules/app/_chronicle/`.

## The shape of a controller

A controller is a store source followed by a few store connectors, each
carrying a decision program:

<p align="center">
  <img src="../diagrams/controller.svg"
       alt="Three controller chains side by side under the store. The Deployment controller's store_scan subscribes /deployments.apps/, a store_stamped connector running deployment.plan reads the current ReplicaSet, and a store_big connector running deployment.plan writes the ReplicaSet to /replicasets.apps/. That change wakes the ReplicaSet controller's store_scan, whose connectors running replicaset.plan probe each ordinal and write Pods to /pods/. That change wakes the scheduler's store_scan, which picks a node for one pending Pod, and its connectors running scheduler.plan delete preemption victims and bind the Pod by patching spec.nodeName into /pods/, where the node's chains read it."
       width="920">
</p>

1. `store_scan` (or `store_source` for objects that fit one record)
   subscribes a prefix, such as every Deployment, and on any change under it
   emits one record per object, with the fields its programs read projected
   out of the JSON.
2. Each connector after it, a `store_effect`, `store_stamped` or `store_big`,
   runs its program on the record that arrives. The program decides one store
   operation: what to read next, or what to write, or nothing. The connector
   performs it and hands the answer, with the context the program carried, to
   the next connector.
3. The last write lands under a prefix another controller's source
   subscribes, and that controller wakes.

A Deployment becomes a ReplicaSet, a ReplicaSet becomes Pods, and the
scheduler binds each Pod to a node, each step a chain and each hand-off an
object in the store. The node's chains then read the bound Pod
([node.md](node.md)).

A controller is level-triggered. It is woken by a change but reads the
current objects, never the change, so a missed or repeated wake leaves it
where a single wake would. Every write is guarded so that a re-run costs a
pass and never a revision: a create is create-if-absent, a replace is
conditional on the revision read, and a PUT that changes nothing answers 204
and wakes no one. A controller that writes under a prefix it watches settles
rather than waking itself for ever.

Source: `modules/app/store_source/manifest.toml`,
`modules/app/store_scan/manifest.toml`,
`modules/app/store_effect/manifest.toml`.

## Where cardinality lives

A Chronicle program has no loop. It decides one record at a time, so a
controller whose work is a set (N replicas, one Pod per node, every rule of
a role) gets the set from its source, which fans out before any program
runs:

| Source param | One record per | Used by |
|---|---|---|
| `expand` | index up to a count, or element of an array, or member of an object | ReplicaSet and StatefulSet ordinals, a role's rules, a quota's resources |
| `expand_over` | index past the highest existing child | collecting a surplus far above the desired count |
| `join` | pair of the object and an entry under another prefix | a DaemonSet and each ready node, a Service and each Pod |
| `count` | object, stamped with its position and the total | the scheduler's first placeable Pod, the Event cap |
| `related` | object, with the same key under another prefix projected in | a Job's state beside the Job, a row beside its Service |
| `list_children` | object, its children folded into one field | a quota's status, a Service's endpoint summary |
| `due` | object whose deadline has passed, on the kernel timer | Job deadlines, taint evictions, tomb ends |
| `cron` | CronJob, with its latest and next scheduled minute | CronJobs |
| `sched` | pending Pod, with the node it is placed on | the scheduler |
| `rollout` | ReplicaSet a Deployment owns, and the one its template has yet to have, each with the set's sums | the Deployment controller and its status |

Two rules follow from this, and every controller keeps them.

A change of cardinality is a store round trip whose fan-out a source
performs. When a controller's output is a set of a different size from its
input (a policy's rules, each rule's peers, each peer's namespaces, each
namespace's Pods), it writes one row per element of the new set, and the next
stage's source subscribes those rows and fans out from them. The rows are
keyed so that a row's parent is its key less one segment, and carry their
parent's digest, so a stale row is found and removed.

One writer per key. Each key a controller writes has one writer, or, where
a record carries facts from two sides, one writer per set of fields.
[store.md](store.md#guarded-writes) states the rule and names the records it
allows two writers.

Deadlines live in the store, never in a module. A chain that must act later
writes the moment beside the object, the source arms the kernel timer for the
earliest one, and the record arrives when it is due. Nothing polls.

Source: `modules/app/store_source/manifest.toml`,
`modules/app/_chronicle/replicaset.plan`,
`modules/app/_chronicle/netpolicy_peers.plan`.

## Templates of any size

A Deployment, ReplicaSet, StatefulSet, DaemonSet, Job or CronJob carries its
users' Pod template, with its environment, volumes, probes and resources,
and is routinely kilobytes. The chains never carry it. A record carries
names, digests and verdicts, and a program decides with the template's
digest. The writer copies the template's labels, annotations and spec from
the stored object into the object it writes: a program names the source key
and the paths, and `store_big` splices the bytes. A template is copied whole
at any size the API admits ([store.md](store.md)).

A source that reads such an object is a `store_scan`, which reads one object
at a time onto a heap. Every reader of a workload object or a Pod past one
record reads it whole: the controllers' counts and status, the scheduler's
node load, a Service's endpoints and an eviction's budget.

Source: `modules/app/store_scan/manifest.toml`,
`modules/app/store_big/manifest.toml`,
`modules/app/_chronicle/deployment.plan`.

## Deletes leave a tomb

Every controller that deletes (a ReplicaSet's or StatefulSet's scale-down or
roll, a DaemonSet's Pod on a node gone, garbage collection, a Job's TTL, a
CronJob's history, a namespace's teardown, a preemption, a taint eviction and
the Event cap) does so through a store writer with a `tomb` param, and so leaves
the same tomb an API delete leaves ([store.md](store.md#tombs)).

Source: `modules/app/_shared/tomb.rs`, `modules/app/_chronicle/tomb.plan`,
`modules/app/_chronicle/pod_specs.plan`.

## Workload controllers

| Chain | Reads | Decides and writes | Program |
|---|---|---|---|
| `dp_` | every Deployment, one record per ReplicaSet it owns and one for the ReplicaSet its template has yet to have, each carrying the set's sums | the ReplicaSet `<deployment>-<hash>` for the current template; each ReplicaSet's `replicas`, stepped by the strategy; old ReplicaSets past `revisionHistoryLimit` deleted; the ScalingReplicaSet Event | `deployment.plan` |
| `rs_` | every ReplicaSet, expanded by ordinal, each ordinal's Pod | Pod `<rs>-<i>` created when in range and absent, deleted when out of range; the SuccessfulCreate and SuccessfulDelete Events | `replicaset.plan` |
| `st_` | every StatefulSet, expanded by ordinal, the neighbouring ordinal's Pod | Pod `<sts>-<i>` created once `<sts>-<i-1>` exists and is ready; a surplus deleted once its successor is gone | `statefulset.plan` |
| `ds_` | every DaemonSet joined with the ready nodes, each pair judged for placement; DaemonSet Pods and their node's readiness | one Pod per (DaemonSet, ready node it places a Pod on), its `spec.nodeName` set; a Pod whose node is not ready, is deleted or stops matching, deleted | `daemonset.plan` |

A rollout is the Deployment's. A ReplicaSet holds one template and never changes
it; a new template is a new ReplicaSet, named by the template's hash. The chain
is `dp_source`, a `store_scan` whose `rollout` param reads the Deployment's
ReplicaSets whole and sums them (`rollout.rs`, since a program cannot sum or
rank a set), then `dp_apply`, which creates, scales or deletes the record's
ReplicaSet, and `dp_events`. On each pass every ReplicaSet's decision reads the
set's replicas and available counts and writes the next step: under
RollingUpdate, the new ReplicaSet up by as many as `maxSurge` allows and the old
ones down by as many as `maxUnavailable` allows, counting a Pod available once
it has been Ready for `minReadySeconds`; under Recreate, the old ones to zero,
then the new one up once their Pods are gone. A paused Deployment writes no step
for a new template. Scaled-down ReplicaSets are kept, up to
`revisionHistoryLimit`. `rollout undo` writes the previous ReplicaSet's template
back into the Deployment, as kubectl's does; that template already has its
ReplicaSet, so the controller scales it up and renumbers its revision the
highest, and makes no new ReplicaSet. A rollout with no progress for
`progressDeadlineSeconds` turns the Progressing condition False.

A StatefulSet's order comes from the same per-ordinal shape with two gates.
Scaling up, ordinal `i` waits for `i-1` to be ready. Scaling down, a surplus
ordinal goes only when its successor is absent, which is how a per-record
decision knows it is the highest. Its Pods' claims from
`volumeClaimTemplates`, `<template>-<pod>`, are created from the template
when the Pod is resolved for its node, and are never replaced or deleted with
the Pod ([volumes.md](volumes.md)).

A DaemonSet has a Pod on each ready node where both of these hold, as
upstream's DaemonSet controller decides. The source's `join_place` judges
each (DaemonSet, node) pair with `sched.rs`:

- the template's `nodeSelector` and required node affinity select the node,
  and so does the runtime rule: a `kubernetes.io/os=fluxor` node takes only
  `runtimeClassName: fluxor` Pods;
- every NoSchedule and NoExecute taint on the node is tolerated, by the
  template's tolerations or by upstream's default DaemonSet tolerations:
  not-ready and unreachable (NoExecute), disk, memory and PID pressure and
  unschedulable (NoSchedule), and network-unavailable (NoSchedule) only for
  a `hostNetwork` Pod.

A cordoned node still gets a Pod, because unschedulable is tolerated. A node
that stops matching, by its labels or the template, loses its Pod. A
NoSchedule taint added later keeps the Pod already there, and a NoExecute
taint deletes it. The readiness projection,
`/ready-nodes/<node>`, is the record the scheduler joins too. A Node deleted
outright removes its mark, and its DaemonSet Pods are deleted.

DaemonSets and StatefulSets create what is absent and never replace a Pod
that exists, so a template change reaches only Pods created after it.

[compatibility.md](compatibility.md) lists the fields each kind honours.

Source: `packaging/debian/fluxor-deployment.yaml`,
`packaging/debian/fluxor-statefulset.yaml`,
`packaging/debian/fluxor-daemonset.yaml`,
`modules/app/_chronicle/deployment.plan`,
`modules/app/_chronicle/replicaset.plan`,
`modules/app/_chronicle/statefulset.plan`,
`modules/app/_chronicle/daemonset.plan`, `modules/app/_shared/rollout.rs`,
`modules/app/_shared/sched.rs`, `modules/app/_shared/podres.rs`.

## Jobs and CronJobs

A Job's state lives beside it, flat, at `/job-ctl/<ns>/<job>`: its Pods counted
(active, succeeded, failed, ready), how many it may start on this pass, its
terminal state once latched, and its start, finish, last failure and backoff as
moments. Its deadlines (`activeDeadlineSeconds`, the current backoff,
`ttlSecondsAfterFinished`) are those moments plus a length, armed on the kernel
timer through the source's `due`.

| Chain | Reads | Decides and writes |
|---|---|---|
| seed | a Job with no state record | `/job-ctl/` created with the Job's uid |
| ctl | the state record, its Job, one weighted COUNT of its Pods | the counts, the Pods it may start, a terminal state, a new backoff, the TTL's delete of the Job |
| launch | the state record, expanded by the Pods it should have | NonIndexed: Pod `<job>-<i>`; Indexed: per index whether it is covered, then Pod `<job>-<index>-<attempt>` while within `parallelism` |
| status | the state record | the Job's `.status` and conditions, put-if-changed |
| kill | an active Pod of a suspended or finished Job | the Pod deleted |

A CronJob's schedule is judged by its source (`cron`) against the trusted
wall clock only. A node whose clock is untrusted schedules nothing,
and its times render as null, never as 1970. The next scheduled minute arms
the timer. At a scheduled minute the `run` chain creates the Job
`<cj>-<minutes since 1970>` from `jobTemplate`, unless the CronJob is
suspended, the minute has run, its starting deadline has passed, or its
`concurrencyPolicy` forbids it; Replace deletes the older active Jobs first.
Its state beside it, `/cron-last/<ns>/<cj>`, records the last minute run and
the last success, and `/cron-active/<ns>/<cj>/<job>` lists its active Jobs.
The history chain deletes finished Jobs past the history limits, and the
garbage collector takes their Pods.

Source: `modules/app/_chronicle/job.plan`,
`modules/app/_chronicle/job_launch.plan`,
`modules/app/_chronicle/job_status.plan`,
`modules/app/_chronicle/cronjob.plan`,
`modules/app/_chronicle/cronjob_status.plan`, `modules/app/_shared/cron.rs`.

## The scheduler

The scheduler's placement is the source's. `sc_unbound` is a `store_scan`
over `/pods/`, joined with `/ready-nodes/`, whose `sched` param runs
`sched.rs` on every pending Pod: the filters and scores of upstream's default
profile, in upstream's order. Position 0 goes to the first placeable Pod of
the highest priority, with the node chosen; a Pod no node fits gets
upstream's FailedScheduling message. The programs act on that verdict:

| Stage | Decides and writes |
|---|---|
| `vict` | a preemption victim deleted |
| `bind` | position 0: `spec.nodeName` and PodScheduled True merge-patched; a Pod nothing fits: PodScheduled False, reason Unschedulable, upstream's message, and `nominatedNodeName` when it preempts |
| `record` | the Scheduled, FailedScheduling or Preempted Event, from the write's own reply |

One Pod is bound per pass, and a node's load is measured from the Pods
themselves at pick time, never from a projection that could lag the bind
just made. A Pod whose priority is unresolved is not placed.

Preemption: a Pod nothing fits, whose `preemptionPolicy` is not Never, may
evict lower-priority Pods from a node it fails only for resources. All of
them are taken off, then given back as far as the Pod still fits, those a
PodDisruptionBudget protects first and then by descending priority. The node
chosen has the fewest budget violations, then the lowest highest-victim
priority, then the fewest victims.

A Pod is placed only on a node that offers its runtime. A graph-backed Pod
(`runtimeClassName: fluxor`) fits every node; any other Pod needs a node
that runs containers ([runtimes.md](runtimes.md)). A bare-metal node, labelled
`kubernetes.io/os=fluxor`, runs none.

A Pod that needs volumes is placed only on a node that makes them, one
labelled `nanocloud.io/volumes: "true"` ([node.md](node.md)). Elsewhere it
fails with `node(s) make no volumes`, a reason no preemption is tried for.
The rule is `_shared/podvol.rs`, which `pod_resolve` applies too.

The taint manager (`te_`) reads each bound Pod with what its node's NoExecute
taints do to it. An intolerant Pod is evicted at once; one that tolerates a
taint for `tolerationSeconds` gets a moment at `/taint-evict/<ns>/<pod>` and
is evicted when it is due, unless the taint went first.

Source: `modules/app/_shared/sched.rs`, `modules/app/_shared/labelsel.rs`,
`modules/app/_chronicle/scheduler.plan`,
`packaging/debian/fluxor-scheduler.yaml`.

## PriorityClass

The `pc_` chains make the two system classes every cluster has,
`system-node-critical` (2000001000) and `system-cluster-critical`
(2000000000), and keep `/priority-default/<name>` for the class that is
`globalDefault`. A Pod with no `spec.priority` is patched with its class's
value and `preemptionPolicy`, or the global default's, or priority 0. A Pod
naming a class that does not exist stays unscheduled, with PodScheduled
False and the message upstream gives when it refuses the create.

Source: `modules/app/_chronicle/priority.plan`.

## Disruption budgets and quotas

These controllers keep status. Admission enforces it ([api.md](api.md)).

| Chain | Reads | Decides and writes | Program |
|---|---|---|---|
| `pdb_` | every PodDisruptionBudget; a COUNT of the Pods its selector selects, then of those Ready and not being deleted | `status`: `expectedPods`, `currentHealthy`, `desiredHealthy`, `disruptionsAllowed`, the DisruptionAllowed condition | `pdb.plan` |
| `q_` | every ResourceQuota, expanded over `spec.hard`; a weighted COUNT of what the namespace holds of each resource | `/quota-used/<ns>/<q>/<resource>`, which admission reads; `status.hard` and `status.used` | `quota.plan` |

A label selector is judged by a COUNT whose `count_sel` param names the
selector, since it is a walk over a set. Quota usage is counted just after each
change, so admission reads the figure as of the last count.

Source: `modules/app/_chronicle/pdb.plan`, `modules/app/_chronicle/quota.plan`,
`modules/app/_shared/labelsel.rs`.

## The autoscaler

The autoscaler chain (`hp_source`, `hp_depget`, `hp_metget`, `hp_rec`, `hp_stab`
and `hp_patch`) closes the loop on a HorizontalPodAutoscaler. Its source reads
each autoscaler's target, `minReplicas`, `maxReplicas` and
`targetCPUUtilizationPercentage` (80 when unset), and wakes on every CPU sample
at `/hpa-metrics/<ns>/<target>` (`cpu=<pct>;ts=<time>`). A connector reads the
target Deployment's replicas, a decision computes `ceil(current × cpu / target)`
clamped to the bounds, and an aggregation engine holds a sliding window of those
recommendations, the last 300 s per target, and applies the window's largest. A
scale-up applies at once; a scale-down applies once every higher recommendation
has left the window, which is upstream's default scale-down stabilisation. The
write is a patch of the Deployment's `spec.replicas`, which the Deployment and
ReplicaSet chains carry on to Pods.

Nanocloud carries no metrics pipeline. A CPU sample is written by whatever
measures the Pods, and an autoscaler with no sample holds its target where
it is.

Source: `modules/app/_chronicle/hpa.plan`,
`packaging/debian/fluxor-autoscale.yaml`.

## Garbage collection and namespace teardown

The ownerRef cascade is a sweep per owner kind. A `store_scan` over the
owned kind reads each object's owner reference; when the owner is of the
sweep's kind, a connector probes the owner's key, and the object is deleted
only when the store answers 404. Any other answer, a timeout or a failing
store included, keeps the object until a later pass. An object with no owner
reference is never collected. Each sweep also watches its owners' prefix, so
when an owner goes its children are judged at once.

| Owner | Owned |
|---|---|
| Deployment | ReplicaSet |
| ReplicaSet, StatefulSet, DaemonSet, Job | Pod |
| CronJob | Job |
| ManagementBinding | its ClusterRole, ClusterRoleBinding and ServiceAccount ([management.md](management.md)) |

Namespace teardown is two chains over `/namespaces/`. The sweep joins a
Terminating namespace with every namespaced collection, scoped to the
namespace: the 26 built-in collections the graph lists, and every custom
resource a `/crd-scope/` row names (`join_from`). It deletes each object, and
rescans every second while the namespace holds anything, so an object made
after a pass goes too. The finalizer counts what is left across the same
collections, again every second and at once on a delete, and deletes the
namespace record once the count is 0.

Source: `modules/app/_chronicle/gc.plan`,
`modules/app/_chronicle/namespace.plan`,
`modules/app/_chronicle/management_sweep.plan`,
`packaging/debian/fluxor-namespace-gc.yaml`.

## Nodes

A node keeps its own Node fresh as its lease, and the control plane marks a
Node unchanged for 30 s not ready, which the readiness projection carries to
`/ready-nodes/` for the scheduler and the DaemonSet chains
([node.md](node.md#registration-and-the-lease)).

Source: `modules/app/_chronicle/node_lease.plan`,
`packaging/debian/fluxor-worker.yaml`.

## Status

Status is written by chains of its own, each counting what it reports from
the objects themselves and patching put-if-changed, so a re-count that finds
what the status already says writes nothing:

| Chain | Counts | Writes | Program |
|---|---|---|---|
| `rss_` | a ReplicaSet's Pods, then the Ready ones | `replicas`, `fullyLabeledReplicas`, `readyReplicas`, `availableReplicas`, `observedGeneration` | `replicaset_status.plan` |
| `rsm_` | as `rss_`, every second, for the ReplicaSets whose `readyReplicas` and `availableReplicas` differ: `minReadySeconds` running out is no store change | as `rss_` | `replicaset_status.plan` |
| `dps_` | the sums of its ReplicaSets' status, from the `rollout` source, and its progress record `/deploy-progress/<ns>/<name>` | `replicas`, `updatedReplicas`, `readyReplicas`, `availableReplicas`, `unavailableReplicas`, `observedGeneration`, the Available and Progressing conditions, the revision annotation; the progress record when the rollout moves | `deployment_status.plan` |
| `dpg_` | each progress record, its deadline armed on the kernel timer | the record marked past its deadline once `progressDeadlineSeconds` pass with no progress, which turns Progressing False; deleted when its Deployment is gone | `deployment_status.plan` |
| `dss_`, `sss_` | ready nodes, then the set's Pods and Ready Pods | DaemonSet and StatefulSet status | `set_status.plan` |
| `pst_` | the node's report at `/podstatus/<uid>` | the Pod's phase, addresses, conditions and container statuses | `pod_status.plan` |
| `jb_` status, `cj_` status | the Job's and CronJob's state records | Job and CronJob status | `job_status.plan`, `cronjob_status.plan` |

A Pod's status comes from the node that runs it, and each patch lands only
on the Pod whose uid the report names ([node.md](node.md#status)).

Source: `modules/app/_chronicle/replicaset_status.plan`,
`modules/app/_chronicle/deployment_status.plan`,
`modules/app/_chronicle/set_status.plan`,
`modules/app/_chronicle/pod_status.plan`.

## Events

Controllers record Events as upstream's do: ScalingReplicaSet from the
Deployment chain, SuccessfulCreate and SuccessfulDelete from the ReplicaSet
chain, Scheduled, FailedScheduling and Preempted from the scheduler, and the
node's from its Pod lifecycle. Each is written from the reply of the write it
reports, so an Event never describes a write the store refused. An Event is
named `<object>.<reason>.0`, so a recurring reason rewrites its own Event
rather than adding one. The `gc_` Event cap keeps the 200 highest keys under
`/events/` and deletes the rest.

Source: `modules/app/_chronicle/replicaset.plan`,
`modules/app/_chronicle/scheduler.plan`, `modules/app/_chronicle/gc.plan`.

## The RBAC grant index

Authorisation is one store probe of a grant index ([api.md](api.md)), and
the `rb_` chains keep that index true from the Role, ClusterRole,
RoleBinding and ClusterRoleBinding objects. Each level is a row set derived
from the one before, a store round trip apart:

| Rows | Derived from | Key |
|---|---|---|
| rule | each rule of a role | `/rbac-rule/<role>/<digest>-<i>` |
| perm | each verb × apiGroup × resource × resourceName of a rule | `/rbac-perm/<role>/<digest>-<i>-<m>` |
| bind | each subject of a binding | `/rbac-bind/<role>/<scope>\|<binding>\|<i>` |
| grant | perm joined with bind on the role | `/rbac-g/<id>/<scope>\|<verb>\|<group>\|<res>\|<name>`, which is probed |

A row carries the digest of the object it came from, so an edited role's old
rows are stale by key. The prune chains read each row's source and remove the
row when the source is gone or its digest has moved; a grant goes when its
last source row does. Revocation is as fast as these chains. An aggregating
ClusterRole is served without rewriting any object: each binding of it is
mirrored as a binding of every role its selectors match, to a bounded depth.

Source: `modules/app/_chronicle/rbac_rules.plan`,
`modules/app/_chronicle/rbac_grants.plan`,
`modules/app/_chronicle/rbac_agg.plan`,
`modules/app/_chronicle/rbac_prune.plan`, `packaging/debian/fluxor-rbac.yaml`.

## CustomResourceDefinitions

The API serves a custom kind's objects wherever its path puts them. What it
needs from the CRD is kept as rows, which the `crd_` chains derive:

- `/crd-scope/<plural>.<group>`: the kind's scope, which the request path
  reads (no row is no such kind);
- `/discovery-res/<group>/<version>/<plural>/<digest>`: the kind's
  APIResource per served version, and its status and scale subresources;
- `/discovery-gv/<group>/<rank>~<version>`: one served group-version,
  ranked as upstream prefers a group's versions;
- `/discovery-groups/<group>`: the APIGroup entry `/apis` lists, composed
  from its group-versions.

A CRD is served only as upstream admits one: named `<plural>.<group>`, its
group dotted, its scope Cluster or Namespaced. Any other is stored and serves
nothing. Every row is pruned once what it was derived from stops producing
it ([api.md](api.md)).

Source: `modules/app/_chronicle/crd.plan`,
`modules/app/_chronicle/crd_groups.plan`.

## Other chains of this shape

The same source and connector shape runs the rest of the control plane,
documented with the subject each serves:

- endpoints, the proxy's rows, NetworkPolicy and address allocation:
  [networking.md](networking.md);
- volumes, claims and snapshots: [volumes.md](volumes.md);
- ManagementBindings and their enrolment offers:
  [management.md](management.md);
- Devices and their certificates: [devices.md](devices.md);
- ServiceAccount tokens asked through the store: [security.md](security.md);
- ZoneSummaries: [resources.md](resources.md);
- the node's Pod lifecycle, probes and images: [node.md](node.md).

## Limits

| Limit | Value | Where |
|---|---|---|
| nodes the scheduler considers for one Pod | the first 32 ready nodes, by name | `sched.rs` |
| affinity, anti-affinity and spread terms read per Pod | 8; the rest are not seen | `sched.rs` |
| preemption victims per node | 32 | `sched.rs` |
| fields a source projects | 15 paths and 7 integers per record | `store_source` |
| Events kept | the 200 highest keys | `gc.plan` |
| node lease | renewed every 10 s; not ready after 30 s without a change | `node_lease.plan` |

## Why controllers are programs

Each controller could be a module, with its loop in Rust: one over a
ReplicaSet's replicas, one over a DaemonSet's nodes. Nanocloud's are
programs instead, and the loop belongs to the source. A set-shaped connector
operation, such as "ensure Pods 0 to N", would decide the whole set inside
the connector and leave the program deciding nothing, moving the loop from
one module to another rather than into a program. With the fan-out in the
source, every element is an independent decision over records, deterministic
naming makes `web-0` unrelated to `web-1`, and N guarded single-key writes
converge over passes. Changing a controller changes a param, and the
programs a node runs are the ones compiled from the sources in the
repository ([model.md](model.md#built-once)).

The cost is that a controller is a few connectors where a module would be
one, and a change of cardinality costs a store round trip. The store is
where every controller's state already lives, so the round trip is also what
makes each intermediate set visible and its rows prunable.

## Related documentation

- [model.md](model.md): programs, connectors and contracts, and the store at
  the centre
- [store.md](store.md): keys, revisions, guarded writes, tombs and watches
- [api.md](api.md): the request path, admission, the grant index probe and
  evictions
- [compatibility.md](compatibility.md): the Kubernetes fields each controller
  honours
- [networking.md](networking.md): the Service plane and Pod networking
- [node.md](node.md): what a node does with a bound Pod
