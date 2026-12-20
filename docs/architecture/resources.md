# nanocloud's extensions

This document is the reference for what nanocloud adds to Kubernetes: the
kinds in its own API group, `nanocloud.io/v1`, and the names it gives a
meaning to on standard resources. For each kind it gives the scope, verbs,
path, store key, and the fields and status it carries. Standard resources
are [compatibility.md](compatibility.md)'s. What a Device's adoption or a
ManagementBinding's enrolment does is [devices.md](devices.md)'s and
[management.md](management.md)'s; how the API reaches any resource is
[api.md](api.md)'s.

## Names on standard resources

Each of these is a value a standard Kubernetes field carries:

| Name | Where | What it does |
|---|---|---|
| `fluxor` | a Pod's `runtimeClassName` | runs the Pod as a module graph ([runtimes.md](runtimes.md)) |
| `nanocloud.io/paused`, `network.nanocloud.io/<container>`, `files.nanocloud.io/<container>` | a Pod's annotations | [Pod annotations](#pod-annotations) |
| `nanocloud.io/device` | a CertificateSigningRequest's `signerName` | signs a Device's certificate ([the signer](#the-nanocloudiodevice-signer)) |
| `encrypted.loam.nanocloud.io` | a StorageClass's `provisioner` | provisions encrypted volumes ([volumes.md](volumes.md)) |
| `nanocloud.io/store-voter` | a Node's labels | counts the Node as a store voter in its [ZoneSummary](#zonesummary) |

There is no Certificate kind: a Device's certificate is asked for with
Kubernetes' own CertificateSigningRequest.

## The kinds

Every kind here is an ordinary Kubernetes object: discovered at
`/apis/nanocloud.io/v1`, authorised by RBAC under group `nanocloud.io`,
written through the same request path, stored as one JSON document at its
key and watched like any other. Its key is group-qualified,
`/<plural>.nanocloud.io/[<ns>/]<name>`, as every grouped resource's is, and
a list of it is a typed `<Kind>List`.

| Kind | Resource | Scope | Verbs | Subresources |
|---|---|---|---|---|
| Graph | `graphs` | cluster | create, delete, get, list, patch, update, watch | none |
| Device | `devices` | namespace | create, delete, get, list, patch, update, watch | `status` (get, patch, update), `claim` (get) |
| ZoneSummary | `zonesummaries` | cluster | get, list, watch | none |
| ManagementBinding | `managementbindings` | cluster | create, delete, get, list, patch, update, watch | `enroll` (create), `epoch` (create) |

Source: `modules/app/_chronicle/apiplane_admit.plan`,
`modules/app/_chronicle/kube_facts.rd`,
`packaging/debian/fluxor-controlplane.yaml` (`doc_json_dialect`).

## Graph

A Graph names a module graph for a graph-backed Pod to run. A Pod with
`runtimeClassName: fluxor` whose container's `image` is a Graph's name runs
that graph on its node.

A Graph is at `/apis/nanocloud.io/v1/graphs[/<name>]`, is stored at
`/graphs.nanocloud.io/<name>`, and lists as a `GraphList`. Its spec:

- `spec.flxa`: the composed module graph, hex-encoded. Its modules are
  the node image's own.
- `spec.env`: the params the graph binds to environment names, each
  `{name, module, param, required}`. A Pod whose container does not set a
  required name is held in CreateContainerConfigError, saying which.
- `spec.endpoints`: the ports the graph listens on, each
  `{protocol: TCP|UDP, port, name}`, at most 8 and each once; `protocol`
  defaults to TCP. Every replica's node grants them. A list the node cannot
  state is a config error on the Pod.

A Graph carries no status. How a graph-backed Pod takes its environment and
volumes is [runtimes.md](runtimes.md)'s.

Source: `modules/app/_shared/podres.rs`,
`modules/app/workload_effect/manifest.toml`.

## Device

A Device is a microcontroller adopted into a namespace, with an identity and
a certificate for a key only it holds. A Device with a `spec.class` is a
customer's, adopted by a claim token and a certificate signing request. A
Device in the namespace `nanocloud-peers` is one end of a node's own link,
written by `node_pki` and certified from the key it names.

A Device is at `/apis/nanocloud.io/v1/namespaces/<ns>/devices[/<name>]`, is
stored at `/devices.nanocloud.io/<ns>/<name>`, and lists as a `DeviceList`.
Its spec:

- `spec.class`: what the Device is, such as `pico2w` for a board or `host`
  for a customer's tool. Any class marks a Device for adoption.
- `spec.certificate.lifetime`: how long a certificate lasts, a duration such
  as `24h`; a day when unset, clamped to the cluster's bounds.
- `spec.certificate.maxOffline`: how long after its last certificate expired
  the Device may still re-enrol; unset, however late.
- `spec.revoked`: `true` refuses every redemption and re-enrolment.
- `spec.publicKey`: the key a link-end Device in `nanocloud-peers` holds,
  base64url. Anywhere else, naming a key certifies nothing.

Its status, which a customer Device's adoption writes:

- `status.phase`: `Claimable`, `Enrolled` or `Revoked`.
- `status.lastSeen`: when it last enrolled or re-enrolled (RFC 3339).
- `status.identity`: `spiffeId` (`spiffe://<trust-domain>/device/<ns>/<name>`),
  `keyFingerprint` (`sha256:<hex>` of the 65-byte P-256 point),
  `certificateNotAfter` and `certificateLifetime`.
- `status.mqtt`: `broker` (the namespace's broker, `mqtts://<host:port>`,
  once it is Ready) and `topicPrefix`.
- `status.conditions`: `Claimed`, `CertificateValid`, and `Revoked` once
  revoked.

The status never carries the claim token, a private key or the certificate.
A link-end Device's status is `spiffe`, `publicKey` (the key certified),
`certificate` and `ca`.

`devices/claim` is a read under its own RBAC resource, so `get` on `devices`
does not reach it. It answers a `DeviceClaim`: the Device's namespace, name
and uid, the token's expiry, and a flat `provision` map of strings a board's
provisioning record takes. [devices.md](devices.md) gives the claim, the
token and the adoption in full.

Source: `modules/app/device_pki/manifest.toml`,
`modules/app/_chronicle/device.plan`.

## ZoneSummary

A ZoneSummary is the cluster's own read-only summary of one zone: how many of
its Nodes there are, how many are ready and schedulable, the CPU and memory
they offer and the requests bound to them, and where the store's voters
stand. It is named by the zone, the value of a Node's
`topology.kubernetes.io/zone` label. The cluster derives it from `/nodes/`
and `/pods/`, and no client writes it. Any API client with a grant reads,
lists and watches it: a scheduler extension, a dashboard, an operator
deciding whether a zone can be drained, or an external controller placing
traffic by zone. Draining a zone itself is the standard Node API
(`kubectl cordon`, `kubectl drain`), and needs nothing beyond it.

A ZoneSummary is at `/apis/nanocloud.io/v1/zonesummaries[/<zone>]`, is
stored at `/zonesummaries.nanocloud.io/<zone>`, and lists as a
`ZoneSummaryList`.

`kubectl get zonesummaries` prints the columns Name and Ready
(`ready/total`), and the `nanocloud` applet's `get zonesummaries`
([cli.md](../guides/cli.md)) lists them.

Source: `modules/app/_chronicle/zone_summary.plan`,
`packaging/debian/fluxor-controlplane.yaml` (`ws_evt`).

### RBAC

A grant names resource `zonesummaries` in group `nanocloud.io`, with the
verbs get, list and watch, as upstream's grants do. The packaged control
plane ships no default `view`, `edit` or `admin` ClusterRoles to aggregate
into, so until a grant exists only a `*` grant, cluster-admin's, reaches it.
A `view` role written as an aggregated ClusterRole would carry get, list and
watch on it.

Every write, whether create, update, patch or delete, and the same through
`/status`, is refused 405 MethodNotAllowed for every caller, cluster-admin
included, once RBAC has allowed the verb, as upstream refuses a verb a
resource does not serve. The cluster's own chains write the store directly.

Source: `modules/app/_chronicle/apiplane.plan` (`probe`).

### The summary

```json
{"apiVersion":"nanocloud.io/v1","kind":"ZoneSummary","metadata":{"name":"<zone>"},
 "status":{"readinessGeneration":<u64>,
           "nodes":{"total":n,"ready":n,"schedulable":n},
           "cpuMilli":{"allocatableSchedulable":n,"allocatableReady":n,"requested":n},
           "memoryBytes":{"allocatableSchedulable":n,"allocatableReady":n,"requested":n},
           "voters":{"inside":n,"outside":n,"outsideReady":n},
           "observedAtMs":<unix ms>}}
```

Two chains derive it. The first keeps one row per Node:
`/zone-node/<node>` = `zone=;ready=;sched=;voter=;ca=;ma=;cr=;mr=`.

| Row field | Meaning |
|---|---|
| zone | the `topology.kubernetes.io/zone` label, `""` when absent |
| ready | 1 when the Node's `Ready` condition is `True` |
| sched | 1 when the Node is ready and not `spec.unschedulable` |
| voter | 1 when the Node is labelled `nanocloud.io/store-voter: "true"` |
| ca, ma | `status.allocatable` cpu (milli) and memory (bytes); `status.capacity` when the Node states no allocatable |
| cr, mr | the summed requests of the Pods bound to the Node that are not `Succeeded` or `Failed`; a container's limit stands in for an unstated request, and an init container counts when it is larger |

A row whose Node is gone is deleted, with its readiness record. The chain
also keeps `/zone-ready/<node>` = `<zone>|<0|1>`, written put-if-changed, so
the store itself says, by answering 200 rather than 204, when a Node joined a
zone or its readiness flipped. On that answer the chain merges
`/zone-list/<zone>` `rg=<rev>`, where `rev` is the store revision of that
Node write. Revisions only grow, so this is the revision at which the zone's
readiness was last written: the `readinessGeneration`. A Node's heartbeat
does not move it.

The second runs one pass per zone, driven by `/zone-list/` and by any change
to a row. It makes six sums over the rows:

- nodes and voters, packed ten bits apiece, so a zone holds at most 1023
  Nodes;
- cpu allocatable on ready Nodes and on schedulable Nodes, packed 31 bits
  apiece, at most about 2.1 million cores;
- cpu requested;
- memory allocatable on schedulable Nodes, then on ready Nodes;
- memory requested.

For voters:

- `inside` counts the zone's voters.
- `outside` counts the voters in every other zone and the voters with no
  zone.
- `outsideReady` counts the ready ones among the outside voters.

The figures are merged into `/zone-list/<zone>` `f=`. The summary is written
only when they move, so `observedAtMs`, the wall clock at that write, changes
only when a figure does. When a zone's last Node goes, its summary and its
marker are deleted. A Node with no zone label is never summarised, and still
counts as a voter outside every zone.

The derivation is level-triggered:

- any change to a Node or a Pod reads each Node's Pods again, two counts per
  Node;
- any change to a row sums each zone again.

That cost suits a cluster of tens of Nodes and hundreds of Pods. Nothing in
the packaged control plane sets `nanocloud.io/store-voter`: an operator
labels the Nodes that hold store voters.

Source: `modules/app/_chronicle/zone_node.plan`,
`modules/app/_chronicle/zone_summary.plan`.

## ManagementBinding

A ManagementBinding records one management plane's enrolment and authority
in the cluster: the cluster's side of the bootstrap envelope the management
plane handed it. The cluster's administrator writes it, or a managed
cluster's installer from the envelope; the management plane never does, since
it holds no credential until it enrols.

A ManagementBinding is at
`/apis/nanocloud.io/v1/managementbindings[/<name>]`, is stored at
`/managementbindings.nanocloud.io/<name>`, and lists as a
`ManagementBindingList`. Its spec:

- `spec.clusterUID`: the cluster's UID, as the envelope carries it.
- `spec.envelopeDigest`: the digest of the envelope this cluster received.
- `spec.grant`: the envelope's one-time enrolment grant.
- `spec.authorityEpoch`: the authority epoch the envelope carries; 0 when
  absent.
- `spec.authority`: the management plane's public identity (`name`,
  `issuer`, `certificate`), recorded as given.
- `spec.rules`: RBAC policy rules, what the management plane's credential
  may do in this cluster.

A binding whose UID, digest or grant is empty or holds `/`, `"` or `\` is
offered nothing. A ManagementBinding carries no status: what it does is
visible in the objects the cluster derives from it, the ServiceAccount
`nanocloud-management/<b>`, the ClusterRole and ClusterRoleBinding
`nanocloud-management:<b>`, and its committed epochs. Writing one passes the
escalation check as a ClusterRole and its binding would
([api.md](api.md#the-escalation-check)).

Its two subresources each take one POST and answer a TokenRequest:

- `managementbindings/<b>/enroll`: the bearer credential is the grant, and
  the body names `spec.clusterUID` and `spec.envelopeDigest`. A match spends
  the grant and answers the management plane's credential; anything else is
  403.
- `managementbindings/<b>/epoch`: commits the authority epoch named in the
  `Nanocloud-Authority-Epoch` header, when it is not behind the binding's
  committed epoch, and answers a fresh credential under it.

[management.md](management.md) describes enrolment, the derived objects and
the authority-epoch fence.

Source: `modules/app/_chronicle/management.plan`,
`modules/app/_chronicle/apiplane.plan`,
`modules/app/_chronicle/apiplane_fence.plan`.

## Pod annotations

nanocloud reads three Pod annotations of its own. Kubernetes has none of
them.

- `nanocloud.io/paused: "true"`: freezes every container of the Pod, and
  removing it thaws them. The Pod stays Running, is never restarted for it,
  and its run clock stops.
- `network.nanocloud.io/<container>`: the container's network interfaces,
  routes and egress, given to a Pod that has an address of its own
  ([networking.md](networking.md)). On a Pod that shares its node's network
  it is refused, CreateContainerConfigError.
- `files.nanocloud.io/<container>`: up to 16 files rendered from ConfigMap or
  Secret keys at paths of the container's, optionally with `$(VAR)` expanded
  ([volumes.md](volumes.md)).

Source: `modules/app/_shared/podres.rs`,
`modules/app/_chronicle/pod_containers.plan`.

## The nanocloud.io/device signer

The API serves `certificates.k8s.io/v1` CertificateSigningRequests for one
signer, `nanocloud.io/device`, which `device_pki` runs. A customer Device
redeems its claim token for a certificate with one, and re-enrols with one
signed by the key it enrolled.

A request is at
`/apis/certificates.k8s.io/v1/certificatesigningrequests[/<name>]`, takes
`create` and `get`, and is stored at `/device-csrs/<name>`. Its fields:

- `metadata.name`: `device-<id>`, the claim token's id, on redemption;
  `device-<fp16>`, the first 16 hex digits of the key's SHA-256, on
  re-enrolment.
- `spec.signerName`: `nanocloud.io/device`; any other signer is 403.
- `spec.request`: a base64 PEM PKCS#10 request for a P-256 key, whose own
  signature shows the key is held.
- `status.certificate`: the issued leaf, base64 PEM, with an `Approved`
  condition.

On redemption the bearer credential is the claim token, not a token kagi
verifies; a re-enrolment needs none, because the request's signature by the
enrolled key is the proof. The identity a certificate carries comes from the
claim, never from the request. A GET under the same token reads the request
back. [devices.md](devices.md) gives every answer and when it is given.

Source: `modules/app/device_pki/manifest.toml`,
`modules/app/_chronicle/apiplane_admit.plan`.

## Related documentation

- [api.md](api.md): the request path, discovery and the full served surface
- [devices.md](devices.md): Device adoption, the claim and the signer
- [management.md](management.md): enrolment and authority epochs under a
  management plane
- [runtimes.md](runtimes.md): graph-backed Pods and the Graphs they run
- [compatibility.md](compatibility.md): the Kubernetes resources, field by field
