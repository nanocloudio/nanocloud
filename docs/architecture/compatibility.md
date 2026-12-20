# Kubernetes compatibility

This document states, resource by resource and field by field, what
nanocloud does with each Kubernetes resource and field it is given.
Kubernetes defines what every field means; this document says which of those
meanings nanocloud honours, where it honours one differently, and what it
does with the rest. It is normative: where nanocloud's behaviour differs from
it, the code is wrong. Each section closes with the programs and shared cores
that implement it.

It covers what a resource and its fields do. How the API serves objects
(verbs, watch, patches, discovery) is [api.md](api.md)'s, and how each
behaviour is carried out belongs to the architecture document each section
links to.

## 1. Reading this document

Upstream is Kubernetes 1.29: `/version` answers `v1.29.0-nanocloud`, and "as
upstream" means as Kubernetes 1.29 does.

Every item has one of five verdicts:

| Verdict | Meaning |
|---|---|
| honoured | as upstream, with any default stated |
| differs | honoured, with the difference stated |
| refused | rejected, with the error, waiting reason or condition stated |
| not applied | accepted and stored as written, with no effect beyond the one stated |
| not served | the API does not offer it |

A container that is refused is not run. Its Pod stays Pending, and the
container's waiting reason is CreateContainerConfigError when the control
plane refuses it, or CreateContainerError when its node's runtime does, with
a message that names the field. Either is resolved again when what it reads
changes, so a container waiting on a missing ConfigMap starts once the
ConfigMap exists.

A field that a section's tables do not name is not applied. A resource of a
built-in group that this document does not name and discovery does not list
is stored at its path, and nothing in nanocloud acts on it, as for the
resources of [section 10](#10-resources-not-listed-in-discovery).

A graph-backed Pod (`runtimeClassName: fluxor`) is a Pod everywhere above its
node, so everything here holds for it except what
[section 3.14](#314-graph-backed-pods) names.

## 2. Every object

| Field or behaviour | Verdict | What nanocloud does |
|---|---|---|
| `metadata.generation` | honoured | 1 on create, advanced by one on each write that changes `spec`; a write to `status` or `metadata` alone leaves it |
| `metadata.ownerReferences` | differs | an object is collected when its first owner reference names an owner that does not exist, for the pairs below only |
| owner matching | differs | an owner is found by kind and name in the object's namespace, not by uid, so an owner replaced by one of the same name keeps the object |
| `propagationPolicy`, `orphanDependents` | not applied | every cascade is in the background |
| deleting a Namespace | honoured | every namespaced object in it is deleted while it is Terminating, then the Namespace |
| a controller's Event | differs | `count` is 1, and a recurring reason replaces the earlier Event |
| the Events kept | differs | the cluster keeps at most 200 Events, deleting the lowest keys first |
| an object's size | honoured | at most 1.5 MiB as stored; a request body up to 3 MiB is accepted, and an object that would pass 1.5 MiB as stored is refused 413 |

The [limit register](limit-register.md) lists these bounds, and every other
bound a user can reach, with their sources.

Garbage collection follows these owner and object pairs, and no others:

| Owner | Collected when the owner is gone |
|---|---|
| ReplicaSet | its Pods |
| Deployment | its ReplicaSets |
| StatefulSet | its Pods |
| DaemonSet | its Pods |
| Job | its Pods |
| CronJob | its Jobs |

Source: `modules/app/_chronicle/gc.plan`, `modules/app/_chronicle/namespace.plan`,
`modules/app/_chronicle/replicaset.plan`, `packaging/debian/fluxor-controlplane.yaml`.

## 3. Pod

The control plane resolves each container of a Pod once the Pod is
scheduled, by the kubelet's rules, and its node runs every container, init
and app alike, as a sandbox of its own. How a node does that is
[node.md](node.md)'s; which runtime a Pod gets is
[runtimes.md](runtimes.md)'s.

| Field or behaviour | Verdict | What nanocloud does |
|---|---|---|
| `runtimeClassName: fluxor` | honoured | the Pod is graph-backed ([section 3.14](#314-graph-backed-pods)) |
| any other `runtimeClassName` | not applied | the Pod's containers run as sandboxes, as with none |
| `nodeName` set at create | honoured | the Pod is not scheduled; its node runs it |
| more than 16 init or app containers | differs | the containers past the 16th in either list are not resolved |

### 3.1 Images

| Field | Verdict | What nanocloud does |
|---|---|---|
| `image` | honoured | the reference is resolved to a digest, and a multi-architecture index to the manifest for the node's platform |
| `imagePullPolicy` | honoured | defaults to Always for `:latest` or no tag and IfNotPresent otherwise; Always resolves the tag again for each Pod |
| `imagePullPolicy: Never` with nothing cached | honoured | waiting reason ErrImageNeverPull, Pod Pending |
| `imagePullSecrets` | honoured | the Pod's own, else its ServiceAccount's |
| a failed pull | honoured | waiting reason ErrImagePull, then ImagePullBackOff, retried after 10 s doubling to 300 s |

A Pod keeps the digest it resolved: a tag moved later changes only Pods
resolved later.

Source: `modules/app/_chronicle/pod_image.plan`, `modules/app/_chronicle/image.plan`,
`modules/app/_chronicle/image_auth.plan`, `modules/app/_chronicle/image_back.plan`.

### 3.2 Command and arguments

| Field | Verdict | What nanocloud does |
|---|---|---|
| `command`, `args` | honoured | against the image's Entrypoint and Cmd by the Kubernetes rules: both, command only, args only, neither |
| `$(VAR)` in `command` and `args` | honoured | expanded against the container's environment, not the image's; `$$` is `$`, and an unknown name is left as written |

A command, environment, working directory or user too long for the record
that carries it to the node is refused, CreateContainerError. It is never
run cut short.

Source: `modules/app/_shared/podres.rs`, `modules/app/_chronicle/pod_project.plan`.

### 3.3 Environment

A container's environment is, in order: `HOSTNAME` (the Pod's name), the
image's `Env`, the namespace's Service links, `envFrom`, then `env`. A later
definition of a name overrides an earlier one, except that a Service link
never overrides the container's own. `HOME` comes from the image's passwd
when nothing sets it, and `PATH` takes the default
`/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin` when nothing
sets it. Nothing of the node's own environment reaches a container.

| Field | Verdict | What nanocloud does |
|---|---|---|
| the Service links | honoured | `<SVC>_SERVICE_HOST`, `_SERVICE_PORT`, `_SERVICE_PORT_<NAME>`, `<SVC>_PORT` and `_PORT_<p>_<PROTO>[_PROTO\|_PORT\|_ADDR]`, for Services with a cluster IP |
| `enableServiceLinks: false` | honoured | only the default namespace's `kubernetes` links remain |
| `envFrom` | honoured | a ConfigMap's `data` or a Secret's decoded `data`, with `prefix` |
| `env[].value` | honoured | `$(VAR)` expanded against what is defined so far and the Service links |
| `valueFrom.configMapKeyRef`, `secretKeyRef` | honoured | a missing source that is not `optional` is refused, CreateContainerConfigError, until it exists |
| `valueFrom.fieldRef` | honoured | `metadata.name`, `.namespace`, `.uid`, `.labels['<k>']`, `.annotations['<k>']`, `spec.nodeName`, `spec.serviceAccountName`, `status.podIP(s)`, `status.hostIP(s)` |
| any other `fieldRef` path | refused | CreateContainerConfigError |
| `valueFrom.resourceFieldRef` | honoured | `limits` or `requests` of `cpu`, `memory` or `ephemeral-storage`, divided by `divisor` (default 1) and rounded up |
| `resourceFieldRef` of a limit not set | honoured | the node's allocatable |
| `resourceFieldRef` of a request not set | honoured | the limit, else 0 |

Source: `modules/app/_shared/podres.rs`, `modules/app/workload_effect/mod.rs`.

### 3.4 Working directory and user

| Field | Verdict | What nanocloud does |
|---|---|---|
| `workingDir` | honoured | else the image's `WorkingDir`, created when missing, else `/` |
| `runAsUser`, `runAsGroup` | honoured | the container's over the Pod's; a `runAsGroup` alone keeps the image's user |
| image `User` | honoured | `uid[:gid]`, or a name resolved in the image's own `/etc/passwd` and `/etc/group` |
| `runAsNonRoot` | honoured | uid 0, and an image user given as a name, are refused, CreateContainerConfigError |
| `runAsUser` or `runAsGroup` not a number in 0..2147483647 | refused | CreateContainerConfigError |

Source: `modules/app/_shared/podres.rs`, `modules/app/_chronicle/pod_project.plan`,
`modules/app/workload_effect/mod.rs`.

### 3.5 Security context

| Field | Verdict | What nanocloud does |
|---|---|---|
| `fsGroup`, `supplementalGroups` | honoured | the process's supplementary groups, `fsGroup` first |
| `supplementalGroupsPolicy` | honoured | Merge (the default) adds the image's `/etc/group` memberships; Strict does not |
| `readOnlyRootFilesystem` | honoured | the root is read-only and each volume keeps its own access |
| `seccompProfile: RuntimeDefault` | honoured | the runtime's filter; refused, CreateContainerError, on a node that installs none |
| `seccompProfile: Unconfined` | honoured | no filter |
| `seccompProfile` unstated | differs | the runtime's filter wherever the node installs one, as RuntimeDefault |
| `seccompProfile: Localhost` | refused | CreateContainerConfigError |
| `capabilities.add`, `.drop` | honoured | names with or without `CAP_`, and `ALL`; an addition stands whatever is dropped |
| an unknown capability name | refused | CreateContainerConfigError |
| `capabilities.drop` of a default capability, for a process running as root | refused | CreateContainerError, unless the same capability is also added |
| `capabilities.drop`, for a process not running as root | honoured | the process holds only what is added, so the drop is already met |
| `allowPrivilegeEscalation` | not applied | every container runs with no_new_privs set, so it behaves as `false` whatever is stated |
| `privileged` | refused | CreateContainerConfigError |
| `procMount`, `seLinuxOptions`, `appArmorProfile`, `sysctls`, `windowsOptions` | not applied | no effect |

A node whose runtime cannot give what a security context asks (groups, a
read-only root, a filter, an added capability) refuses the container,
CreateContainerError, rather than run it with less. On a node that runs
without root, adding NET_ADMIN, NET_RAW, SYS_ADMIN or MKNOD is refused,
CreateContainerError, with a message naming the `network.nanocloud.io`
declaration that replaces it ([Pod annotations](resources.md#pod-annotations)).
Which nodes those are is [security.md](security.md)'s.

Source: `modules/app/_shared/podres.rs`, `modules/app/workload_effect/mod.rs`.

### 3.6 Volumes

How each volume is provided is [volumes.md](volumes.md)'s.

| Field | Verdict | What nanocloud does |
|---|---|---|
| `persistentVolumeClaim` | honoured | a dynamically provisioned encrypted volume, or a statically provisioned `hostPath` or `local` PersistentVolume bound by `claimRef` or `volumeName` |
| `hostPath` | differs | refused, CreateContainerConfigError, in a namespace whose Pod Security level forbids it ([section 7.4](#74-pod-security)); a path outside the places the node mounts from fails the container's start |
| `emptyDir` | honoured | the Pod's own directory on its node, kept across container restarts, removed with the Pod |
| `emptyDir.medium: Memory` | honoured | bounded by `sizeLimit`, else by the Pod's memory limit when every container states one, else by the runtime's default |
| `emptyDir.medium: Memory` past 1Gi, or any other `medium` | refused | CreateContainerConfigError |
| `configMap`, `secret` | honoured | each key a file, or `items` at their paths, with `defaultMode`, `mode` and `optional`, read-only, updated whole |
| `downwardAPI` | honoured | `fieldRef` of `metadata.name`, `.namespace`, `.uid`, `.labels`, `.annotations` (whole or one key), and `resourceFieldRef` with `containerName` |
| any other `downwardAPI` `fieldRef` | refused | CreateContainerConfigError |
| `projected` | honoured | ConfigMap, Secret and downward API sources |
| `projected` `serviceAccountToken` | honoured | a token for the Pod's ServiceAccount with the source's `audience` and `expirationSeconds`, renewed before it expires |
| `projected` `clusterTrustBundle`, `podCertificate` | refused | CreateContainerConfigError |
| any other volume type | refused | CreateContainerConfigError |
| `volumeMounts[].readOnly` | honoured | as upstream |
| `volumeMounts[].subPath`, `subPathExpr` | refused | CreateContainerConfigError |
| `mountPropagation`, `recursiveReadOnly` | not applied | no effect |
| `fsGroup`, `fsGroupChangePolicy` | honoured | an emptyDir, a claim the Pod may write and projected files are group-owned, under Always or OnRootMismatch |
| StatefulSet `volumeClaimTemplates` | honoured | one claim per ordinal, `<template>-<pod>`, created once and kept |

A Pod's own storage, its root and anything it writes outside a volume, is
ephemeral as an `emptyDir` is: it survives a restart of its node, and a Pod
with a new uid starts empty.

Source: `modules/app/_shared/podres.rs`, `modules/app/_chronicle/volume.plan`,
`modules/app/_chronicle/volume_static.plan`, `modules/app/volume_files/manifest.toml`.

### 3.7 Network and DNS

How a Pod is given an address and how its traffic is carried is
[networking.md](networking.md)'s.

| Field or behaviour | Verdict | What nanocloud does |
|---|---|---|
| a Pod's address | differs | a Pod of one app container and no init containers has its own address from its node's Pod range; any other Pod shares its node's network, and its `podIP` is its `hostIP` |
| `hostNetwork: true` | honoured | the Pod shares its node's network; refused, CreateContainerError, on a node that runs without root |
| `containers[].ports[].hostPort` | honoured | the Pod's node forwards its own address, or the port's `hostIP`, at the host port to the Pod |
| `hostPID`, `hostIPC`, `shareProcessNamespace` | not applied | no effect |
| `dnsPolicy: ClusterFirst` (the default) | honoured | the cluster DNS, the search path `<ns>.svc.cluster.local`, `svc.cluster.local`, `cluster.local`, and `ndots:5` |
| `dnsPolicy: ClusterFirstWithHostNet` | honoured | the same, for a Pod on its node's network too |
| `dnsPolicy: ClusterFirst` with `hostNetwork` | honoured | Default |
| `dnsPolicy: Default` | honoured | the node's own resolv.conf |
| `dnsPolicy: None` | honoured | `dnsConfig` alone |
| any other `dnsPolicy` | refused | CreateContainerConfigError |
| no cluster DNS | honoured | a ClusterFirst Pod gets the node's own file, as the kubelet falls back |
| `dnsConfig` | differs | merged as the kubelet merges it, with the two differences below, at most 3 nameservers and 32 search domains |
| a container mounting its own `/etc/resolv.conf` | honoured | its mount stands |
| `hostname`, `subdomain`, `setHostnameAsFQDN`, `hostAliases` | not applied | no effect |

`dnsConfig` differs from the kubelet's merge in two ways: under ClusterFirst
the node's own search path is not appended, and a Default Pod's `dnsConfig`
is not merged into the node's file.

Source: `modules/app/_shared/poddns.rs`, `modules/app/_shared/podres.rs`,
`modules/app/_chronicle/proxy.plan`, `modules/app/workload_effect/mod.rs`.

### 3.8 Restart policy and init containers

| Field or behaviour | Verdict | What nanocloud does |
|---|---|---|
| `restartPolicy` | honoured | Always, OnFailure or Never; unset is Always, as the API server defaults it |
| restart backoff | differs | 1 s, doubling to 300 s |
| a container that exits 0 under Always | differs | restarted at once, its restart count back to 0 |
| a container that fails after running 10 minutes | differs | restarted after 1 s, its restart count back to 1 |
| `initContainers` | honoured | run in order, each to completion, before any app container starts |
| a failed init container | honoured | run again unless the Pod's `restartPolicy` is Never, which fails the Pod |
| `initContainers[].restartPolicy: Always` | not applied | the container runs as an ordinary init container, and must complete before the app containers start |

Source: `modules/app/_chronicle/pod_lifecycle.plan`, `modules/app/_chronicle/pod_containers.plan`,
`modules/app/_shared/podres.rs`.

### 3.9 Probes

| Field | Verdict | What nanocloud does |
|---|---|---|
| `readinessProbe` | honoured | gates the Pod's Ready and ContainersReady conditions, its Service endpoints and its controller's ready count |
| `startupProbe` | honoured | holds liveness and readiness back until it passes, and restarts the container when it fails; with no readiness probe, readiness follows it |
| `livenessProbe` | honoured | restarts the container, counted as a failure |
| `exec` | honoured | run inside the container's sandbox |
| `httpGet` | honoured | status 200..399 passes; `path` (default `/`), `httpHeaders`, `host` (default the Pod's address) |
| `httpGet` with `scheme: HTTPS` | not applied | the probe is not run |
| `tcpSocket` | honoured | dialled from the node; a named port is the container's port of that name |
| `grpc` | not applied | the probe is not run |
| a port that names no port of the container | not applied | the probe is not run |
| `periodSeconds`, `timeoutSeconds`, `failureThreshold`, `successThreshold`, `initialDelaySeconds` | honoured | upstream's defaults: 10 s, 1 s, 3, 1, 0 |

A container with no probe that runs is Ready while it runs and is never
restarted by a probe.

Source: `modules/app/_shared/podres.rs`, `modules/app/_chronicle/probe.plan`,
`modules/app/_chronicle/probe_startup.plan`, `modules/app/probe_dial/mod.rs`.

### 3.10 Resources

| Field | Verdict | What nanocloud does |
|---|---|---|
| `resources.limits.cpu` | honoured | caps the container's CPU time |
| `resources.limits.memory` | honoured | caps the container's memory |
| `resources.limits.ephemeral-storage` | honoured | caps the Pod's own storage |
| `resources.requests` | differs | used by the scheduler and by `resourceFieldRef`, and not given to the runtime as a CPU weight |
| a limit with no request | honoured | the scheduler takes the limit as the request |
| any other resource name | not applied | neither scheduled nor enforced |

Source: `modules/app/_shared/podres.rs`, `modules/app/_shared/sched.rs`.

### 3.11 Status

| Field | Verdict | What nanocloud does |
|---|---|---|
| `status.phase` | differs | the first app container's |
| `startTime`, `hostIP`, `hostIPs`, `podIP`, `podIPs` | honoured | as upstream, with the address of [section 3.7](#37-network-and-dns) |
| conditions | honoured | PodScheduled, Initialized, ContainersReady and Ready |
| `containerStatuses` | differs | one entry, the first app container's: `name`, `image`, `imageID`, `ready`, `started`, `restartCount`, `state`, `lastState` |
| `initContainerStatuses` | not applied | never written |
| a moment observed before the node's clock is trusted | differs | null until the clock is trusted, never a 1970 time |
| any other status field | not applied | never written |

A waiting container gives one of these reasons: ContainerCreating,
ErrImagePull, ImagePullBackOff, ErrImageNeverPull, CrashLoopBackOff,
CreateContainerError, CreateContainerConfigError, or nanocloud's own
CorruptImageLayer (a graph-backed Pod's cached layer is missing or does not
match its digest, and is fetched again).

Source: `modules/app/_chronicle/pod_status.plan`, `modules/app/_chronicle/pod_report.plan`.

### 3.12 Deletion

| Behaviour | Verdict | What nanocloud does |
|---|---|---|
| `DELETE` of a running Pod | honoured | the Pod is marked with `deletionTimestamp` and `deletionGracePeriodSeconds`, and stays Terminating while its node stops every container with SIGTERM, then SIGKILL once the grace is spent |
| the grace | honoured | `DeleteOptions.gracePeriodSeconds` (an Eviction's `deleteOptions` too), else `terminationGracePeriodSeconds`, else 30 |
| `gracePeriodSeconds: 0` | honoured | the Pod is removed at once and its containers killed |
| a Pod nothing of which runs | honoured | deleted at once: unscheduled, terminal or never started |
| a delete by a controller or the garbage collector | differs | the Pod object is removed at once, and its node still gives its containers their grace |
| a Pod whose node never reports its containers stopped | differs | deleted 15 s past its grace |
| `lifecycle.preStop`, `lifecycle.postStart` | not applied | no hook is run |

Source: `modules/app/_shared/podlive.rs`, `modules/app/_chronicle/pod_lifecycle.plan`,
`modules/app/_chronicle/pod_specs.plan`, `modules/app/pod_resolve/mod.rs`.

### 3.13 Subresources

| Subresource | Verdict | What nanocloud does |
|---|---|---|
| `pods/status` | honoured | as upstream |
| `pods/log` | differs | the first app container's recorded output, whatever `container` names |
| `pods/log` `tailLines`, `limitBytes` | honoured | as upstream |
| `pods/log` `follow` | honoured | answers what is recorded, then streams new output until the container ends or the client closes |
| `pods/log` `container`, `previous`, `sinceSeconds`, `sinceTime`, `timestamps` | not applied | no effect |
| `pods/eviction` | honoured | [section 7.1](#71-poddisruptionbudget-and-eviction) |
| `pods/exec` | honoured | a command in the named container's sandbox, over WebSocket (`v5.channel.k8s.io`), with `stdin`, `stdout`, `stderr`, `tty` and terminal resize |
| `pods/attach` | honoured | the container's own streams, over WebSocket; its stdin only when the container states `stdin` |
| `pods/portforward`, `pods/ephemeralcontainers` | not served | not offered |

Source: `modules/app/_chronicle/kube_facts.rd`, `modules/app/store_source/mod.rs`,
`modules/app/_chronicle/apiplane_admit.plan`.

### 3.14 Graph-backed Pods

A graph-backed Pod runs a module graph in place of containers. How it binds
its environment and volumes is [runtimes.md](runtimes.md)'s. It differs from a
Pod of containers as follows:

| Field or behaviour | Verdict | What nanocloud does |
|---|---|---|
| `containers[0].image` | differs | a Graph object's name, or a workload image's reference |
| `containers[1..]`, `initContainers` | not applied | the Pod is its first container alone |
| `env`, `envFrom` | differs | as [section 3.3](#33-environment), without Service links, `HOSTNAME` or `PATH`; each `NAME=VALUE` fills the graph's params bound to that name |
| a name the graph requires that the container does not set | refused | CreateContainerConfigError |
| `volumeMounts` | honoured | lent to the graph as they are bound to a container |
| `ports` | differs | endpoints its node grants the graph, at most 8, TCP or UDP, each once |
| probes | not applied | none is run, and readiness follows running |
| deletion | differs | no grace: the Pod is deleted at once and its graph stopped |
| `network.nanocloud.io/<container>`, `files.nanocloud.io/<container>` | refused | CreateContainerConfigError |
| `securityContext` | not applied | no effect |

Source: `modules/app/_shared/podres.rs`, `modules/app/_shared/podlive.rs`,
`modules/app/pod_resolve/mod.rs`.

### 3.15 nanocloud's annotations

nanocloud reads three Pod annotations of its own, which Kubernetes does not
have. [resources.md](resources.md#pod-annotations) states them.

### 3.16 Pod fields not applied

These fields are accepted and stored, and have no effect:
`terminationMessagePath`, `terminationMessagePolicy`, `readinessGates`,
`activeDeadlineSeconds`, `schedulerName` (every pending Pod is placed by the
cluster's scheduler), `overhead`, `os`, `hostUsers`, `resizePolicy` and
`ephemeralContainers`. `stdin`, `stdinOnce` and `tty` take effect only
through `pods/attach`.

## 4. Services and the network

How endpoints, address translation, the DNS and NetworkPolicy are carried
out on each node is [networking.md](networking.md)'s.

### 4.1 Service

| Field | Verdict | What nanocloud does |
|---|---|---|
| `type: ClusterIP` | honoured | an unset `clusterIP` is allocated from 10.96.0.0/16, and a stated one is claimed as given; each node that runs Pods translates it to the ready backends, balanced |
| `clusterIP: None` (headless) | honoured | no address translation; the DNS answers the ready backends ([section 4.3](#43-dns-names)) |
| `ports[].targetPort` as a number | honoured | as upstream; unset is the port |
| `ports[].targetPort` as a name | differs | the EndpointSlice resolves it against every container's ports; the nodes' translation resolves it against the first container's alone, and a backend without it there gets no rule for that port |
| `type: NodePort` | honoured | each port without a `nodePort` gets one from 30000-32767; every node translates its own address at that port |
| `type: LoadBalancer`, no `loadBalancerClass` | honoured | node ports, and one address from the cluster's pool, written in `status.loadBalancer.ingress` |
| `type: LoadBalancer` with no pool configured | honoured | node ports, and the Service stays pending, as upstream with no load-balancer controller |
| `loadBalancerClass` set | honoured | node ports only; no address, and `status.loadBalancer` is left to that class's controller |
| `type: ExternalName` | honoured | the DNS answers a CNAME to `externalName`; no address translation |
| `externalTrafficPolicy: Local` | honoured | node ports and the load-balancer address lead only to backends on the node that received the traffic, and the client's address is kept |
| `internalTrafficPolicy: Local` | honoured | the cluster IP leads only to backends on the client's node |
| `sessionAffinity`, `sessionAffinityConfig` | not applied | traffic is balanced per connection |
| `publishNotReadyAddresses` | differs | honoured in EndpointSlices and Endpoints; translation and the DNS still take ready endpoints only |
| `externalIPs`, `loadBalancerIP`, `loadBalancerSourceRanges`, `healthCheckNodePort`, `allocateLoadBalancerNodePorts`, `trafficDistribution` | not applied | no effect |
| a Service without a `selector` | differs | its EndpointSlices and Endpoints are left to whoever writes them, and no node translates its address to them |

Source: `modules/app/_chronicle/proxy.plan`, `modules/app/_chronicle/ipam_svc.plan`,
`modules/app/svc_alloc/manifest.toml`, `modules/app/net_apply/manifest.toml`,
`packaging/debian/fluxor-proxy.yaml`.

### 4.2 EndpointSlice and Endpoints

| Behaviour | Verdict | What nanocloud does |
|---|---|---|
| which Pods | honoured | the Service's selector over its namespace's Pods with an address, gated by readiness |
| a readiness probe that has not passed yet | honoured | the endpoint is not ready |
| conditions | honoured | `ready`, `serving` (ready while being deleted) and `terminating`, as upstream's controllers set them |
| `zone`, `nodeName` | honoured | the node's `topology.kubernetes.io/zone` label and name |
| a Pod deleted, deselected or gone | honoured | its endpoint is `terminating` for its grace (`deletionGracePeriodSeconds`, else `terminationGracePeriodSeconds`, else 30 s), then removed |
| a Pod that stops being ready | honoured | its endpoint turns not ready at once, and is removed at once if it is then deselected or gone |
| slicing | honoured | one group per address family and resolved port set, at most 100 endpoints a slice, the first slice named after the Service |
| v1 Endpoints | honoured | at most 1000 addresses, past which the document carries upstream's `over-capacity` annotation |
| a Service's ports | differs | the first 16 are rendered |
| a deleted Service | honoured | its EndpointSlices and Endpoints go with it |

Source: `modules/app/_chronicle/endpoints.plan`, `modules/app/_chronicle/endpoints_doc.plan`,
`modules/app/_shared/epdoc.rs`.

### 4.3 DNS names

The cluster DNS answers in the zone `cluster.local`, and is fronted by the
ClusterIP Service `kube-system/kube-dns`.

| Name | Verdict | What nanocloud does |
|---|---|---|
| `<svc>.<ns>.svc.cluster.local`, A | honoured | the cluster IP; a headless Service's ready backends; an ExternalName Service's CNAME; NXDOMAIN when there is no such Service |
| a headless Service with many backends | differs | the first 32 ready backends by Pod name; an answer past 512 bytes is truncated |
| `_<port>._<proto>.<svc>.<ns>.svc.cluster.local`, SRV | honoured | the Service's named port, or one record per ready backend of a headless Service |
| `<a-b-c-d>.<svc>.<ns>.svc.cluster.local` | honoured | a headless Service's ready backend at that address |
| `<pod>.<svc>.<ns>.svc.cluster.local` (a StatefulSet Pod's name) | not served | answered NXDOMAIN |
| `<a-b-c-d>.<ns>.pod.cluster.local` | not served | answered NXDOMAIN |
| any other name in the zone | honoured | NXDOMAIN |
| a name outside the zone | honoured | forwarded to the node's own resolver; REFUSED when it has none |

Source: `modules/app/cluster_dns/manifest.toml`, `modules/app/_shared/poddns.rs`.

### 4.4 NetworkPolicy

NetworkPolicy is always on: it is computed on the control plane and
enforced by every node that runs Pods.

| Field | Verdict | What nanocloud does |
|---|---|---|
| `podSelector` | honoured | upstream's LabelSelector; an empty selector selects every Pod of the namespace |
| `policyTypes` | honoured | Ingress when named or when none is named; Egress when named, or when none is named and egress rules exist |
| `ingress[].from`, `egress[].to` | honoured | both directions |
| `namespaceSelector` | honoured | absent means the policy's own namespace, `{}` every namespace |
| `podSelector` and `namespaceSelector` in one peer | honoured | both must match |
| `ipBlock` with `except` | honoured | as upstream |
| `ports[].port` as a number, `protocol` | honoured | TCP when unstated |
| `ports[].port` as a name | differs | allows nothing |
| `ports[].endPort` | not applied | the rule allows `port` alone |
| a selector the controller cannot evaluate | differs | the Pod is selected, so the policy fails closed |

Source: `modules/app/_chronicle/netpolicy.plan`, `modules/app/_chronicle/netpolicy_peers.plan`,
`modules/app/_chronicle/netpolicy_allow.plan`, `modules/app/net_apply/manifest.toml`.

### 4.5 Ingress and IngressClass

Ingresses and IngressClasses are served and stored, with `ingresses/status`.
Nothing in nanocloud acts on them, as upstream with no ingress controller
installed: a controller run in the cluster as an ordinary API client may.

Source: `modules/app/_chronicle/apiplane_admit.plan`.

## 5. Workload controllers

How each controller is built is [controllers.md](controllers.md)'s. Every
controller copies its Pod template whole, whatever its size up to the
largest object the store holds ([section 2](#2-every-object)).

### 5.1 Deployment

| Field or behaviour | Verdict | What nanocloud does |
|---|---|---|
| `replicas`, `selector`, `template` | honoured | one ReplicaSet per template, named `<deployment>-<pod-template-hash>` and labelled with the hash |
| a changed template | honoured | a new ReplicaSet for the new template, scaled up as the old ones are scaled down, by `strategy` |
| `strategy: RollingUpdate`, `maxSurge`, `maxUnavailable` | honoured | as upstream, 25% each when absent |
| `strategy: Recreate` | honoured | every old Pod is gone before the new ReplicaSet is scaled up |
| `minReadySeconds` | honoured | a Pod counts as available once Ready that long |
| `paused` | honoured | template changes wait until it is cleared; scaling still applies |
| `progressDeadlineSeconds` | honoured | Progressing turns False with ProgressDeadlineExceeded when a rollout makes no progress for that long; 600 when absent |
| `revisionHistoryLimit` | honoured | that many old ReplicaSets, scaled to zero, are kept for `rollout undo`; 10 when absent |
| `deployments/scale` | honoured | as upstream |
| status | honoured | `observedGeneration`, `replicas`, `updatedReplicas`, `readyReplicas`, `availableReplicas`, `unavailableReplicas`, and the Available and Progressing conditions |
| Available | honoured | at least `replicas - floor(replicas / 4)` available, upstream's default |

Source: `modules/app/_chronicle/deployment.plan`, `modules/app/_chronicle/deployment_status.plan`,
`modules/app/_chronicle/replicaset.plan`.

### 5.2 ReplicaSet

| Field or behaviour | Verdict | What nanocloud does |
|---|---|---|
| its Pods' names | differs | `<replicaset>-<ordinal>`, not a random suffix |
| `replicas` | honoured | the missing ordinals are created, and those at or past `replicas` deleted |
| `selector` | differs | a ReplicaSet owns the Pods it created, and adopts no other Pod its selector matches |
| `minReadySeconds` | honoured | a Pod counts as available once Ready that long |
| `replicasets/scale` | honoured | as upstream |
| status | honoured | `replicas`, `fullyLabeledReplicas`, `readyReplicas`, `availableReplicas`, `observedGeneration` |

Source: `modules/app/_chronicle/replicaset.plan`, `modules/app/_chronicle/replicaset_status.plan`.

### 5.3 StatefulSet

| Field or behaviour | Verdict | What nanocloud does |
|---|---|---|
| its Pods' names and labels | honoured | `<set>-<ordinal>`, labelled `statefulset.kubernetes.io/pod-name` |
| scaling up | honoured | ordinal `i` is created once `i-1` exists and is Ready |
| scaling down | honoured | the highest ordinal first |
| `podManagementPolicy: Parallel` | not applied | its Pods are created and removed in order |
| `updateStrategy` | differs | defaults to RollingUpdate; Pods are not replaced when the template changes, so a new template reaches only Pods created after it |
| `volumeClaimTemplates` | honoured | [section 3.6](#36-volumes) |
| `persistentVolumeClaimRetentionPolicy` | not applied | claims are kept |
| `statefulsets/scale` | honoured | as upstream |
| status | differs | counts of its Pods and of the Ready ones; `currentRevision` and `updateRevision` are the same |
| a deleted StatefulSet | honoured | its Pods are deleted in the background |

Source: `modules/app/_chronicle/statefulset.plan`, `modules/app/_chronicle/set_status.plan`,
`modules/app/_chronicle/admission.plan`.

### 5.4 DaemonSet

| Field or behaviour | Verdict | What nanocloud does |
|---|---|---|
| placement | differs | one Pod on every Ready Node the template selects, bound to it directly |
| the template's `nodeSelector`, required node affinity, `tolerations` | honoured | a Node gets a Pod only when it matches the selector and the affinity and every NoSchedule and NoExecute taint it carries is tolerated, upstream's default DaemonSet tolerations included ([controllers.md](controllers.md#workload-controllers)) |
| a Node that stops being Ready, or is deleted | differs | its DaemonSet Pod is deleted |
| its Pods' labels | honoured | the template's, beside `controller-revision-hash` |
| `updateStrategy` | differs | defaults to RollingUpdate; Pods are not replaced when the template changes |
| status | honoured | `desiredNumberScheduled` and the counts of its Pods and of the Ready ones |
| a deleted DaemonSet | honoured | its Pods are deleted in the background |

Source: `modules/app/_chronicle/daemonset.plan`, `modules/app/_chronicle/set_status.plan`.

### 5.5 Job

| Field or behaviour | Verdict | What nanocloud does |
|---|---|---|
| `parallelism`, `completions` | honoured | as upstream |
| `completionMode: NonIndexed` | honoured | its Pods are `<job>-<i>` |
| `completionMode: Indexed` | honoured | its Pods are `<job>-<index>-<attempt>`, the index the `batch.kubernetes.io/job-completion-index` annotation and label; the lowest pending indexes start first |
| `JOB_COMPLETION_INDEX` | differs | not set in an Indexed Job's Pods' environment |
| `backoffLimit` | honoured | default 6, with a backoff of 10 s doubling to 6 minutes |
| `activeDeadlineSeconds`, `ttlSecondsAfterFinished`, `suspend` | honoured | as upstream |
| a finished or suspended Job | honoured | its active Pods are deleted |
| its Pods' labels | honoured | the template's, beside `batch.kubernetes.io/controller-uid`, `batch.kubernetes.io/job-name`, `controller-uid` and `job-name` |
| status | honoured | `active`, `succeeded`, `failed`, `ready`, `startTime`, `completionTime`, and the conditions Complete with SuccessCriteriaMet, Failed with FailureTarget (BackoffLimitExceeded or DeadlineExceeded), and Suspended |
| `completedIndexes` | differs | written once the Job is complete |
| `podFailurePolicy`, `backoffLimitPerIndex`, `maxFailedIndexes`, `successPolicy`, `podReplacementPolicy` | not applied | no effect |

Source: `modules/app/_chronicle/job.plan`, `modules/app/_chronicle/job_launch.plan`,
`modules/app/_chronicle/job_status.plan`.

### 5.6 CronJob

| Field or behaviour | Verdict | What nanocloud does |
|---|---|---|
| `schedule` | honoured | the five standard fields with values, ranges, steps, lists, `?`, month and weekday names and weekday 7, and `@yearly`, `@annually`, `@monthly`, `@weekly`, `@daily`, `@midnight`, `@hourly` |
| `timeZone` unset, UTC or an alias of it | honoured | as upstream |
| `timeZone: Etc/GMT±N` | honoured | a fixed offset of up to 14 hours |
| any other `timeZone` | refused | accepted at create and never scheduled |
| `concurrencyPolicy` | honoured | Allow, Forbid, Replace |
| `startingDeadlineSeconds`, `suspend` | honoured | as upstream |
| `successfulJobsHistoryLimit`, `failedJobsHistoryLimit` | honoured | defaults 3 and 1 |
| its Jobs' names | honoured | `<cronjob>-<minutes since 1970>`, the scheduled time an annotation |
| status | honoured | `active`, `lastScheduleTime`, `lastSuccessfulTime` |
| the clock | differs | a schedule is judged only against a trusted wall clock, so nothing runs until the clock is trusted |

Source: `modules/app/_chronicle/cronjob.plan`, `modules/app/_chronicle/cronjob_status.plan`,
`modules/app/_shared/cron.rs`.

### 5.7 HorizontalPodAutoscaler

| Field | Verdict | What nanocloud does |
|---|---|---|
| `autoscaling/v1` HorizontalPodAutoscaler | honoured | served, with its target a Deployment |
| `minReplicas`, `maxReplicas` | honoured | `minReplicas` unset is 1 |
| `targetCPUUtilizationPercentage` | honoured | unset means 80% |
| scale-down stabilisation | differs | a scale-down applies once every higher recommendation has left the chain's window; a scale-up applies at once |
| metrics | differs | no metrics pipeline ships: a CPU sample is written to the store by whatever measures the Pods, and with none the target holds |
| `autoscaling/v2` | not served | only `autoscaling/v1` is offered |

Source: `modules/app/_chronicle/hpa.plan`, `packaging/debian/fluxor-autoscale.yaml`.

## 6. Scheduling

The scheduler places each pending Pod as upstream's default profile does:
the same filters in the same order, and the same scores weighted as upstream
weights them. How it is built is [controllers.md](controllers.md)'s.

### 6.1 Placement

| Field or behaviour | Verdict | What nanocloud does |
|---|---|---|
| `spec.unschedulable` (`kubectl cordon`) | honoured | unless the Pod tolerates `node.kubernetes.io/unschedulable:NoSchedule` |
| `nodeSelector` | honoured | as upstream |
| node affinity, required and preferred | honoured | `In`, `NotIn`, `Exists`, `DoesNotExist`, `Gt`, `Lt`, and `matchFields` on `metadata.name` |
| requests against `status.allocatable` | differs | `cpu`, `memory` and the Pod count only; a container's limit stands for an unstated request, and the largest init container's when larger |
| a Node that reports no allocatable for a resource | honoured | not limited by it |
| pod affinity and anti-affinity on a `topologyKey` | differs | only the new Pod's own terms are judged: an existing Pod's anti-affinity does not keep a new Pod away |
| pod affinity term `namespaces` | honoured | absent means the Pod's own namespace |
| pod affinity term `namespaceSelector` | not applied | no effect |
| `topologySpreadConstraints` | honoured | DoNotSchedule as a filter and ScheduleAnyway as a score, by `maxSkew` |
| `minDomains`, `nodeAffinityPolicy`, `nodeTaintsPolicy`, `matchLabelKeys` | not applied | no effect |
| more than 8 affinity, anti-affinity and spread terms | differs | the first 8 are judged |
| how many Nodes | differs | at most 32 Ready Nodes are considered, the first by name |
| a Node that offers no container runtime | differs | is given graph-backed Pods only |
| a Pod nothing fits | honoured | PodScheduled False, reason Unschedulable, upstream's message, and a FailedScheduling event |

Source: `modules/app/_shared/sched.rs`, `modules/app/_shared/labelsel.rs`,
`modules/app/_chronicle/scheduler.plan`.

### 6.2 Taints and tolerations

| Taint effect | Verdict | What nanocloud does |
|---|---|---|
| NoSchedule | honoured | a Pod that does not tolerate it is not placed there |
| PreferNoSchedule | honoured | scored against |
| NoExecute | honoured | a bound Pod that does not tolerate it is evicted at once, and one that tolerates it for `tolerationSeconds` after that long, unless the taint is removed first |

Source: `modules/app/_shared/sched.rs`, `modules/app/_chronicle/scheduler.plan`.

### 6.3 Priority, preemption and PriorityClass

| Field or behaviour | Verdict | What nanocloud does |
|---|---|---|
| PriorityClass `value`, `globalDefault`, `preemptionPolicy` | honoured | as upstream |
| `system-node-critical`, `system-cluster-critical` | honoured | exist in every cluster, at 2000001000 and 2000000000 |
| `priorityClassName` | differs | resolved to `spec.priority` and `spec.preemptionPolicy` just after the Pod is created, not at admission; the scheduler places no Pod before |
| a `priorityClassName` that names no class | differs | the Pod is admitted and stays Pending, PodScheduled False, "no PriorityClass with name <n> was found" |
| order | honoured | the pending are placed highest priority first |
| preemption | honoured | a Pod that fits a Node only for resources evicts lower-priority Pods there, sparing those a PodDisruptionBudget protects as far as it can, sets `nominatedNodeName`, and records Preempted events |
| `preemptionPolicy: Never` | honoured | the Pod preempts nothing |
| victims | differs | at most 32 on one Node |

Source: `modules/app/_chronicle/priority.plan`, `modules/app/_shared/sched.rs`,
`modules/app/_chronicle/scheduler.plan`.

## 7. Policy

### 7.1 PodDisruptionBudget and Eviction

| Field or behaviour | Verdict | What nanocloud does |
|---|---|---|
| `minAvailable`, `maxUnavailable` | honoured | a number, or a percentage of the expected Pods rounded up |
| status | honoured | `expectedPods`, `currentHealthy`, `desiredHealthy`, `disruptionsAllowed`, `observedGeneration`, and the DisruptionAllowed condition (SufficientPods or InsufficientPods) |
| an Eviction its budget allows | honoured | the disruption is spent atomically, so two evictions cannot spend the last, and the Pod is deleted |
| an Eviction its budget does not allow | honoured | 429 TooManyRequests, so `kubectl drain` waits and retries |
| an Eviction of a Pod two budgets select | honoured | 500, as upstream |
| an Eviction of a Pod that is gone | honoured | 404 |

Source: `modules/app/_chronicle/pdb.plan`, `modules/app/_chronicle/admission_k8s.plan`.

### 7.2 ResourceQuota

| Field or behaviour | Verdict | What nanocloud does |
|---|---|---|
| `pods`, `count/pods` | honoured | Pods not terminal |
| `requests.cpu`, `cpu`, `requests.memory`, `memory`, `limits.cpu`, `limits.memory` | honoured | the Pods' requests or limits |
| `services`, `configmaps`, `secrets`, `persistentvolumeclaims`, `count/<resource>` | honoured | the objects |
| a create that would exceed a quota | honoured | 403 Forbidden, "exceeded quota" |
| a Pod that states no request or limit a quota tracks | honoured | refused, 403 Forbidden |
| status | honoured | `status.hard` and `status.used`, kept current |
| any other resource, such as `services.nodeports` or `requests.storage` | not applied | neither tracked nor enforced |
| `scopes`, `scopeSelector` | not applied | a scoped quota counts as if unscoped |
| usage | differs | counted just after each change, so creates within that moment can pass a quota together |

Source: `modules/app/_chronicle/quota.plan`, `modules/app/_chronicle/admission_k8s.plan`.

### 7.3 LimitRange

LimitRange is not applied. A LimitRange written at its path is stored and
read back as written, and nothing enforces its limits or applies its
defaults. `/api/v1` does not list `limitranges`.

Source: `modules/app/_chronicle/kube_facts.rd`, `modules/app/_chronicle/apiplane_admit.plan`.

### 7.4 Pod Security

| Label or check | Verdict | What nanocloud does |
|---|---|---|
| `pod-security.kubernetes.io/enforce: baseline` or `restricted`, `hostPath` volumes | differs | the Pod is admitted and its containers are refused, CreateContainerConfigError |
| every other check of the baseline and restricted levels | not applied | no effect |
| `pod-security.kubernetes.io/warn`, `audit` | not applied | no effect |

Source: `modules/app/_shared/podres.rs`.

## 8. Identity and access

How credentials are verified and how authorisation is decided is
[security.md](security.md)'s.

### 8.1 RBAC

| Field or behaviour | Verdict | What nanocloud does |
|---|---|---|
| Role, ClusterRole `rules` | honoured | `apiGroups`, `resources` (subresources as `<res>/<sub>`), `verbs` and `resourceNames`, `*` included |
| a rule with no `apiGroups` | honoured | grants no resource |
| `resourceNames` | honoured | a request that names no object (list, create, watch) is never granted by one |
| `nonResourceURLs` | honoured | on ClusterRoles |
| RoleBinding, ClusterRoleBinding subjects | honoured | User, Group and ServiceAccount |
| `aggregationRule` | differs | the aggregated roles' grants reach the aggregating role's subjects, and the aggregating role's own `rules` are not rewritten |
| privilege escalation | honoured | a write of a Role, ClusterRole or binding is allowed only if its writer holds what it grants, or holds `escalate` or `bind` |
| revocation | honoured | a deleted binding, or a rule removed from a role, stops granting |

Source: `modules/app/_chronicle/rbac_rules.plan`, `modules/app/_chronicle/rbac_grants.plan`,
`modules/app/_chronicle/rbac_agg.plan`, `modules/app/_chronicle/rbac_prune.plan`,
`modules/app/_chronicle/apiplane_esc.plan`, `modules/app/_shared/rbac_cover.rs`.

### 8.2 ServiceAccount and TokenRequest

| Field or behaviour | Verdict | What nanocloud does |
|---|---|---|
| `serviceaccounts/token` | honoured | an ES256 token with the `kubernetes.io` claim, answered with its `expirationTimestamp` |
| `spec.expirationSeconds` | honoured | at least 600, else 422 Invalid; an hour when absent |
| `spec.audiences` | differs | the first entry is the token's audience; `nanocloud` when there is none |
| `spec.boundObjectRef` | not applied | the token is bound to no object |
| a ServiceAccount's `imagePullSecrets` | honoured | used for a Pod that states none |
| a ServiceAccount's `secrets` | not applied | no effect |
| a token in a Pod's containers | honoured | `token`, `ca.crt` and `namespace` at `/var/run/secrets/kubernetes.io/serviceaccount`, unless `automountServiceAccountToken` is false on the Pod, or on its ServiceAccount when the Pod does not say; how each is written and renewed is in [security.md](security.md#serviceaccount-tokens) |
| a token in a graph-backed Pod on a bare-metal node | not applied | no mount is given |
| a namespace's `default` ServiceAccount | honoured | created with the namespace, and named by every Pod that names none |

Source: `modules/app/_chronicle/apiplane_token.plan`, `modules/app/_chronicle/sa_token.plan`,
`modules/app/_chronicle/image_auth.plan`.

## 9. CustomResourceDefinitions

| Field or behaviour | Verdict | What nanocloud does |
|---|---|---|
| CustomResourceDefinition | honoured | served at `apiextensions.k8s.io/v1`, which discovery lists |
| a CRD's objects | honoured | served at their paths, at the CRD's `scope`; a path at the other scope is 404 |
| `versions[].served` | honoured | each served version is listed in discovery, and a group's preferred version is its first by upstream's order: GA, then beta, then alpha, each newest first |
| `versions[].subresources.status`, `.scale` | honoured | listed in discovery and served |
| a CRD whose name is not `<plural>.<group>`, whose group is not dotted, or whose scope is neither Cluster nor Namespaced | refused | the CRD is stored and serves nothing |
| `versions[].schema.openAPIV3Schema` | not applied | objects are stored as written, with no validation, pruning or defaulting |
| `conversion` | not applied | every version is stored and served as written |
| `additionalPrinterColumns` | not applied | no effect |

Source: `modules/app/_chronicle/crd.plan`, `modules/app/_chronicle/crd_groups.plan`,
`modules/app/_chronicle/apiplane_scope.plan`.

## 10. Resources not listed in discovery

These are stored at their paths as any object is, but discovery does not
list them and nothing in nanocloud acts on them:

| Resource | Group |
|---|---|
| RuntimeClass | `node.k8s.io` |
| StorageClass, CSIDriver, CSINode, VolumeAttachment | `storage.k8s.io` |
| Lease | `coordination.k8s.io` |
| MutatingWebhookConfiguration, ValidatingWebhookConfiguration | `admissionregistration.k8s.io` |
| LimitRange | core ([section 7.3](#73-limitrange)) |

The resources discovery does list, nanocloud's own `nanocloud.io/v1` group
among them, are [api.md](api.md)'s, and that group's kinds are
[resources.md](resources.md)'s.

Source: `modules/app/_chronicle/apiplane_admit.plan`, `modules/app/_chronicle/crd.plan`.

## Related documentation

- [model.md](model.md): what Kubernetes defines and what nanocloud defines
- [api.md](api.md): the request path, discovery and the verbs every resource is served with
- [node.md](node.md): how a node pulls images and runs, probes and stops a Pod
- [runtimes.md](runtimes.md): the Pod runtimes, and how a graph-backed Pod binds its environment and volumes
- [volumes.md](volumes.md): how each volume type is provided
- [networking.md](networking.md): endpoints, address translation, the DNS and NetworkPolicy on each node
- [controllers.md](controllers.md): the controllers and the scheduler as chains
- [security.md](security.md): credentials, authorisation and privilege
- [resources.md](resources.md): nanocloud's own kinds
