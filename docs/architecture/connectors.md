# Connectors

This document describes every module in `modules/app/`: the seam it crosses,
the Fluxor contracts its manifest declares, the grants it holds, what it is
told and what it reports, and the targets it builds for. The programs that
tell the connectors what to do are in `modules/app/_chronicle/`, and
[model.md](model.md) describes how the two fit together.

## The connector discipline

A connector is told a key, a field and an operation, performs that, and
reports what happened as a record. It holds the state its seam needs (a
subscription handle, an open exchange, the table of live workload handles)
and no Kubernetes meaning: which key to write, and why, is the record's.
Where an answer needs a decision, the connector carries a program in a param
and runs it on Chronicle's evaluator, so that a read, its decision and the
write it implies happen in one step.

A connector never calls the operating system. Every store key, file,
sandbox, packet table and private key it uses comes through a contract its
manifest declares (`[[resources]] requires_contract`), and the graph is built
against those declarations. An operation that changes the node itself also
needs an op-level grant (`grants`), named in the manifest, which a graph
must give and a platform may refuse. Sockets come as channels to the node's
net provider, wired in the graph.

The Kubernetes rules compiled into connectors as shared cores, and the
modules that are not connectors at all, are listed in
[model.md](model.md#what-is-not-a-program).

Every connector a chain drives speaks Chronicle record frames. Field 1 is the
correlation, echoed on the answer; field 2 is the operation on the way in
and the status on the way out, HTTP-shaped for most (200, 204, 404, 409,
413, 422, 500, 503); fields 30 to 39 and 254 are the carry, echoed
untouched, which is how a chain keeps its context across an effect. A connector that asks
another module in the graph (kagi's services, wave's `http`, an
`image_unpack`) is a requester on Fluxor's exchange contract: one request in
flight, every request answered, and a request the provider lost to a
`LINK DOWN` sent again after its `LINK UP`.

Source: `modules/app/*/manifest.toml`, `modules/app/store_effect/manifest.toml`.

## The store

The store connectors are the only way into and out of the store. Sources are
woken by a subscription and emit records; writers are told an operation and
answer it. [store.md](store.md) describes the store they reach.

| Module | Contracts | Told | Reports |
|---|---|---|---|
| `store_source` | `storage.namespace`, `storage.object`, `timer` | a prefix and the JSON paths to project, with optional joins, expansions and deadlines, as params | one record per object under the prefix on every change, with the revision it was read at and its key |
| `store_scan` | `storage.namespace`, `storage.object`, `timer` | as `store_source` | as `store_source`, reading each object whole on a 4 MiB heap, as a controller of a Pod template needs |
| `store_watch` | `storage.namespace`, `storage.object`, `timer` | a LIST or WATCH registration under `/watch-reg/` | a List's items or a watch's events, as wire lines for the reply stage |
| `store_effect` | `storage.object`, `storage.namespace` | an operation, a key in parts and a value in parts, or a record its `decision` program turns into one | the store's status and value, with projected fields and the carry |
| `store_stamped` | `storage.object`, `storage.namespace` | as `store_effect`, for a controller's whole-object writes | as `store_effect`, with a created object stamped with a uid and creationTimestamp, on a 4 MiB heap |
| `store_big` | `storage.object`, `storage.namespace` | as `store_effect`, with a staged request body or a template to splice from a stored object | as `store_effect`, on a 16 MiB heap |
| `store_doc` | `storage.object`, `storage.namespace` | a Kubernetes create, replace, patch, apply or delete, with its key marks | the document engine's status and the object as stored |

`store_effect`'s operations are the store's (`GET`, `EXISTS`, `PUT`,
`DELETE`, `LIST`, `COUNT`, `CREATE` and `REPLACE` under a precondition,
`TAKE` for a single-use claim) and a few that join bytes or walk keys a
program cannot: `PATCH` of one scalar, `MERGE` into a flat record, `APPEND`,
`DROP_EACH` and `DELETE_FAMILY` across collections, `EP_DOCS` (a Service's
EndpointSlice and Endpoints rendered from its rows) and `COVER` (the RBAC
escalation check). `store_source`, `store_scan` and `store_watch` are one
source built three ways, as are `store_effect`, `store_stamped` and
`store_big`: one graph image carries one build of a module type, so the heap
builds are types of their own, and every other instance keeps bounded
memory.

Source: `modules/app/store_source/manifest.toml`,
`modules/app/store_effect/manifest.toml`, `modules/app/store_doc/manifest.toml`.

## HTTP

| Module | Contracts | Told | Reports |
|---|---|---|---|
| `http_chain` | `storage.object` | an exchange from wave's `http` server on an application route, as its provider | one request envelope to the chain, and the chain's reply envelopes back as the exchange's response |
| `http_effect` | none | a method, a path and a body in parts | the answer's status, its body and chosen top-level JSON members |
| `http_fetch` | `storage.object`, `storage.namespace`, `fs` | a path, an `Accept`, the JSON members to read, or a file name and its expected digest | the status, size, content type and body digest, with the members asked for, or a digest-checked file in place |

`http_chain` stages a body past 512 bytes in the store and hands the chain a
reference, and holds a watch's exchange open past the server's response
credit. `http_effect` reaches an HTTP endpoint in the same graph, such as
kagi's `certificate_endpoint`, or one across the network through wave's
`http` client. `http_fetch` carries one GET at a time over its net pair,
behind a client `tls` or in plaintext. It answers a registry's bearer-token
challenge itself, with the credentials a store key names, fetches a large
file in Range chunks, and answers 304 without a byte on the wire when the
store already holds the result.

Source: `modules/app/http_chain/manifest.toml`,
`modules/app/http_effect/manifest.toml`, `modules/app/http_fetch/manifest.toml`.

## kagi

The identity protocols are kagi's. These connectors carry a chain's record to
one of its services in the graph and the typed answer back, and compile
kagi's own wire rather than restating it.

| Module | Contracts | Told | Reports |
|---|---|---|---|
| `kagi_verify` | `storage.object` | a record holding a bearer credential | a typed identity (subject, issuer, audience, scope, expiry), or kagi's refusal code |
| `kagi_mint` | `storage.object` | a subject, audience, scope and lifetime, and one extra claim | the signed token and its expiry |
| `kagi_storage_effect` | `key_vault` | a volume-key effect: a grant, a creation, a rotation, a revocation, a recovery | the storage-key service's typed outcome |

`kagi_verify` loads the key sets it trusts from the store (`/authn-keys/sa`
by default) and pushes them to `token_verify` unparsed. `kagi_mint` names
the signing key to `token_mint` by its vault label, never as key material,
and stores the public half the mint announces at `/authn-keys/sa`. A status
of 255 from either means no typed answer came, and a chain refuses it as it
refuses a credential that did not verify. `kagi_storage_effect` generates a
volume key in the node's vault and splits it two of three among the
recovery custodians, and the key never leaves the vault.

Source: `modules/app/kagi_verify/manifest.toml`,
`modules/app/kagi_mint/manifest.toml`,
`modules/app/kagi_storage_effect/manifest.toml`.

## Certificates

| Module | Contracts | Told | Reports |
|---|---|---|---|
| `node_pki` | `storage.object`, `storage.namespace`, `fs` | `tls`'s identity requests: a public key to certify | the certificate chain for `tls`, the join secret and its credentials in the store |
| `device_pki` | `storage.object`, `storage.namespace` | the API chain's records for a Device's signing request and claim | each record with the answer to give the client, and a Device's claim token and status in the store |

Neither is a connector: what each writes is a credential's, and the
cryptography behind it belongs to no chain
([model.md](model.md#what-is-not-a-program)).
`node_pki` asks kagi's `certificate_endpoint`, over its own exchange pair,
to certify the node's vault-held TLS keys; on a worker it
asks through the control plane's API instead, with the credential its join
gave, which it reads from a file (`fs`). `device_pki` sits in the request
chain twice, after admission for a `nanocloud.io/device` signing request and
after authorisation for a Device's claim.

Source: `modules/app/node_pki/manifest.toml`,
`modules/app/device_pki/manifest.toml`.

## The node

| Module | Contracts | Grants | Told | Reports |
|---|---|---|---|---|
| `pod_resolve` | `storage.object`, `storage.namespace` | none | a scheduled Pod, from the control plane's source over `/pods/` | one record per container in the node's part of the store, its probes, and a StatefulSet Pod's claims |
| `workload_effect` | `workload`, `storage.object`, `fs`, `key_vault` | `workload.create`, `host_process.exec` | create, start, destroy, signal, pause, resume, exec and terminal operations on six inputs | each sandbox's lifecycle, log, exec and terminal events |
| `image_effect` | none | none | assemble an image's cached layers into a root, or remove a root | `image_unpack`'s verdict |
| `probe_dial` | none | none | an `httpGet` or `tcpSocket` probe, as an argument vector | `0` when it passed and `1` when it did not, at the probe's result key |

`pod_resolve` runs on the control plane: it turns each container into what
its node runs, by the kubelet's rules, and a container Kubernetes would not
create carries the reason, which the node reports as
CreateContainerConfigError. `workload_effect` performs a sandbox's
operations through the `workload` contract and owns what cannot live in the
store: the handles of live workloads and the observation of them. On a
Linux node it runs containers and host processes; on every node it runs
graph-backed Pods and pulled workload images, reading an image's layers from
the blob cache (`fs`, only when its `blobs` param is set) and handing an
owner-sealed vault its key (`key_vault`, optional). `image_effect` asks
Fluxor's `image_unpack` module, and answers 501 where none is wired, as on a
bare-metal node, where an image runs as a pack. `probe_dial`
dials through the node's net provider, as upstream's prober would, and its
answer is folded by the probe chain as an exit code.

Source: `modules/app/pod_resolve/manifest.toml`,
`modules/app/workload_effect/manifest.toml`,
`modules/app/image_effect/manifest.toml`, `modules/app/probe_dial/manifest.toml`.

## Volumes

| Module | Contracts | Grants | Told | Reports |
|---|---|---|---|---|
| `volume_files` | `storage.object`, `fs`, `host_mount` | `host_mount.mount` | a Pod's own volumes (emptyDir, ConfigMap, Secret, projected, downward API) | the volume directories made, projected and removed with the Pod |
| `mount_effect` | `host_mount` | `host_mount.mount` | mount a claim's device, or unmount it | what ran: the privilege, the check's exit status, the answer and the mount point |
| `volume_host` | `workload`, `host_mount`, `key_vault`, `fs` | `workload.create`, `host_mount.mount` | an encrypted volume's subgraph started, unlocked through kagi, published as a block device, flushed and torn down | each step's raw outcome |
| `volume_relay` | `storage.object`, `storage.namespace` | none | an effect only the other side can perform | that side's outcome, written back beside the request |
| `loam_effect` | `fs` | none | a volume's lease, creation, snapshot, restore or deletion | loam's outcome code |

`volume_files` writes a ConfigMap or Secret as one projection, upstream's
AtomicWriter layout, so a reader never sees a mix of two versions.
`mount_effect` and `volume_host` decide nothing: the encrypted-volume chains
map what they report to a typed outcome. `volume_relay` carries effects
between the control plane and a node through the store, under
`/~node/<node>/volume-ops/` one way and `/volume-asks/` the other, so neither
addresses the other. `loam_effect` reaches loam's admin gate through a client
`tls` under the node's certificate, presenting the node's capability file,
which it reads through `fs`.

Source: `modules/app/volume_files/manifest.toml`,
`modules/app/mount_effect/manifest.toml`, `modules/app/volume_host/manifest.toml`,
`modules/app/volume_relay/manifest.toml`, `modules/app/loam_effect/manifest.toml`.

## The network

| Module | Contracts | Grants | Told | Reports |
|---|---|---|---|---|
| `net_apply` | `net_policy`, `storage.namespace`, `storage.object` | `net_policy.replace` | rows under one or two prefixes: allow, drop, isolate, service translation and host ports | the table's enforcement, rule count and generation at its status key |
| `node_routes` | `net_route`, `storage.namespace`, `storage.object` | `net_route.table` | the node's Pod CIDR, every other node's, and the load-balancer addresses it may answer for, read from the store | what took effect, at `/node-net/<node>` and the node's `/sandbox-net` |
| `svc_alloc` | `storage.namespace`, `storage.object` | none | Services and Nodes, read from the store | node ports, load-balancer addresses and Pod CIDRs, each claimed once and written into its object |
| `cluster_dns` | `storage.object`, `storage.namespace` | none | DNS queries on its net pair | answers for Service names read from the store; every other name forwarded to the node's upstream resolver |

`net_apply` encodes the rows the proxy and NetworkPolicy chains decide as
one `net.policy` table and replaces it whole: a row set that does not fit is
not applied, and the previous table stands. The platform applies the table
and says whether it is enforced, and `net_apply` never names which platform
it is. `node_routes` is its node's only `net_route` writer, and one node
answers for each load-balancer address, the node that holds its claim.

Three modules here hold their seam's rules themselves, because each rule is
a walk over a set that a program cannot make: `svc_alloc` claims ports and
addresses in a fixed order (claim, release, allocate, status) so nothing is
handed out twice; `node_routes` decides which node holds an address
(`_shared/vip_hold.rs`); `cluster_dns` answers a headless Service with its
first 32 ready backends by Pod name. Each claim is the store's: a key created
under the `ABSENT` precondition, so two claimants never both win.

Source: `modules/app/net_apply/manifest.toml`,
`modules/app/node_routes/manifest.toml`, `modules/app/svc_alloc/manifest.toml`,
`modules/app/cluster_dns/manifest.toml`.

## Devices

| Module | Contracts | Told | Reports |
|---|---|---|---|
| `device_broker` | `storage.object`, `storage.namespace` | the Devices in the store | per namespace, a port claim, a broker certificate as a Secret, and the broker as a graph-backed Pod, with its state at `/device-brokers/<ns>` |
| `device_enroll` | `channel` | `tls`'s certificate signing request, on a board | the certificate chain back to `tls`, over the cluster's API |
| `cmd_switch` | `channel` | an MQTT command, `on` or `off` | the switch's state, published, and the board's LED set |

`device_broker` runs on the control plane. Like `device_pki` it is not a
connector: it makes the broker's key and has kagi's `certificate_endpoint`
certify it. `device_enroll` and `cmd_switch` run on the device itself, in
the `nanocloud_device` stack on a board or in
`nanocloud_device_linux` as a virtual board on a Linux process host.
`device_enroll` re-enrols by its key, and otherwise redeems the board's claim
token for a certificate. `cmd_switch` is the stack's example application.
[devices.md](devices.md) describes adoption end to end.

Source: `modules/app/device_broker/manifest.toml`,
`modules/app/device_enroll/manifest.toml`, `modules/app/cmd_switch/manifest.toml`,
`packaging/stack/nanocloud_device.yaml`.

## The applet and the build step

| Module | Contracts | Told | Reports |
|---|---|---|---|
| `nanocloud_cli` | `storage.namespace`, `storage.object` | a subcommand and its arguments | the answer on standard output, and an exit code |
| `rd_asm` | `fs` | a decode listing (`.rd`) | its decode program, or one diagnostic line per refusal |

`nanocloud_cli` is the operator's applet, run as `nanocloud <command>`, and
outside every chain. Its verbs run against a running node over the node's
API (`--node <host:port>`); run with the service stopped, it opens the
node's replica directly, for recovery. `rd_asm` is a build step: a graph
names it as `@rd_assembler` for a `pipeline` module's `decode` param, and
the build writes the program into the graph, so no node assembles one.

Source: `modules/app/nanocloud_cli/manifest.toml`,
`modules/app/rd_asm/manifest.toml`, `packaging/stack/rd_asm.yaml`.

## Grants

Six modules hold a grant, and each names only the operations it performs.
A graph must give a module the grants its manifest names, and a platform may
refuse them.

| Grant | What it allows | Held by |
|---|---|---|
| `workload.create` | create, run, signal and inspect workloads | `workload_effect`, `volume_host` |
| `host_process.exec` | run processes and terminals on the node | `workload_effect` |
| `host_mount.mount` | mount, project and remove trees on the node | `volume_files`, `mount_effect`, `volume_host` |
| `net_policy.replace` | replace or clear the node's packet policy | `net_apply` |
| `net_route.table` | read and write the node's routes, segments and held addresses | `node_routes` |

Source: `modules/app/*/manifest.toml` (`grants`).

## Contracts

| Contract | What it gives | Declared by |
|---|---|---|
| `storage.object` | keyed bytes, with preconditions | every store connector, and most others for their records |
| `storage.namespace` | prefix listing, subscriptions and the change feed | the store connectors and the modules that walk a prefix |
| `timer` | a deadline that wakes the module | `store_source`, `store_scan`, `store_watch` |
| `fs` | files: the blob cache, a node's volume files, a capability or credential file | `http_fetch`, `workload_effect`, `volume_files`, `volume_host`, `loam_effect`, `node_pki`, `rd_asm` |
| `workload` | isolated workloads: create, start, signal, wait, pause, resume, destroy | `workload_effect`, `volume_host` |
| `host_mount` | the node's mounts, projections and block devices | `volume_files`, `mount_effect`, `volume_host` |
| `net_policy` | the node's packet policy, as one table | `net_apply` |
| `net_route` | the node's segments, routes and held addresses | `node_routes` |
| `key_vault` | private keys held in the graph's vault, used by handle | `workload_effect`, `volume_host`, `kagi_storage_effect` |
| `channel` | the board's channels to its other modules | `device_enroll`, `cmd_switch` |

Source: `modules/app/*/manifest.toml` (`[[resources]]`).

## Targets

| `hardware_targets` | Modules |
|---|---|
| `bcm2712`, `linux` | every module not listed below |
| `linux` | `volume_files`, `mount_effect`, `volume_host`: each needs `host_mount`, which only a Linux node's volume provider serves, so a bare-metal node's graph carries none of them |
| `rp2350`, `bcm2712`, `linux` | `device_enroll`, `cmd_switch`: the device-side modules |
| `process` | `rd_asm`: a build step runs where the build runs, and Fluxor's placement check refuses it in a bare-metal or microcontroller graph |

Source: `modules/app/*/manifest.toml` (`hardware_targets`), `fluxor.toml`.

## Related documentation

- [model.md](model.md): programs, connectors and contracts, and what is not a program
- [store.md](store.md): the store the store connectors reach
- [node.md](node.md): the node chains that drive `workload_effect`, `image_effect` and `probe_dial`
- [networking.md](networking.md): the rows `net_apply` and `node_routes` apply
- [volumes.md](volumes.md): the volume chains behind the volume connectors
- [devices.md](devices.md): Device adoption, the claim and the broker
