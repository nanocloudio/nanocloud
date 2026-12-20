# Nanocloud

Nanocloud is a Kubernetes control plane and node built on Fluxor, the module
runtime and bare-metal kernel it runs on. It serves the Kubernetes API that
`kubectl` and controllers speak, and runs from one package on a Linux machine
or, with no operating system, on a Raspberry Pi 5. Most of the apiserver, the
controllers and the node's lifecycle are Chronicle programs run by generic
engines; the Kubernetes rules that are not are named shared cores
([model](docs/architecture/model.md#what-is-not-a-program)). Nearly every
module nanocloud owns is a connector, and each crosses one seam, a boundary
into the outside world: the store, a socket, a sandbox, the packet filter, a
volume. A Pod runs as a container, as a process on its node, or as a module
graph, and its `runtimeClassName` and whether it names an image choose which.

<p align="center">
  <img src="docs/diagrams/model.svg"
       alt="Clients send HTTPS requests into one Fluxor graph. The request chain authenticates, authorises and admits each request and writes the replicated store. Controller chains read and write the store. Node chains read and write the store and drive connectors, which call Fluxor contracts. The workload contract runs Pods, which are workloads of their own outside the graph. Every arrow to or from the store is a store connector call."
       width="920">
</p>

## The idea

A Kubernetes control plane is mostly APIs and reconcile loops, and both are
functions over stored objects: a request or a change comes in, and store
reads and writes go out. Nanocloud writes each of them as a Chronicle
program, compiled when a graph is built, and runs the programs in chains: a
chain is a sequence of Chronicle engines and store connectors wired through a
graph. Everything that touches the outside world is kept in connectors
behind Fluxor contracts.

- Kubernetes is the contract. The object model, API paths, discovery, RBAC,
  admission, watches and the status `kubectl` reads follow upstream, and no
  Kubernetes code runs.
- The logic is programs. What a Deployment becomes, whether a request is
  authorised and what a refusal answers are each a Chronicle program, carried
  as a module param. Changing one is a new param, not a new module.
- Effects are connectors. No module calls the operating system. Sockets,
  sandboxes, files, packet policy and private keys are Fluxor contracts that
  a graph is built against and a platform may refuse.
- One replicated store. The store is lattice's, served through Fluxor's
  storage contracts, and clustor's log orders every write: control-plane
  nodes vote and workers learn. A watch is a projection of the store's
  revisions, not a poll.
- A Fluxor-native workload is an ordinary Pod. `runtimeClassName: fluxor`
  runs a Pod as a module graph, named by a Graph object or a workload image.
  RBAC, quotas, controllers and `kubectl` treat it as they treat any other
  Pod.

[The control plane model](docs/architecture/model.md) explains each of these
and how a request, a controller and a node work.

## Deployment shapes

| Shape | Runs on | Carries | Runs a Pod as |
|---|---|---|---|
| Linux node | a Linux machine, from the Debian package | the control plane, a worker, or both | a module graph, a container or a host process |
| bare-metal node | a Raspberry Pi 5, booting Fluxor's kernel with no operating system | the control plane or a worker | a module graph |

<p align="center">
  <img src="docs/diagrams/shapes.svg"
       alt="Two columns. A Linux node, from the Debian package, carries the control plane, a worker or both, and runs a Pod as a module graph, a container or a host process. A bare-metal node, a Raspberry Pi 5 with no operating system, carries the control plane or a worker and runs a Pod as a module graph. A Linux worker can join a bare-metal control plane."
       width="920">
</p>

A node uses Linux for what only Linux gives a container: namespaces,
cgroups, nftables and network block devices. Where there is no Linux, the
same control plane runs on Fluxor's kernel, and the node offers the one
runtime that needs none. A Linux worker can join a bare-metal control plane.
[Pod runtimes](docs/architecture/runtimes.md) says how a Pod chooses.

Either shape is driven with `kubectl`, or with the `nanocloud` command
([the command line](docs/guides/cli.md)).

## Kubernetes and nanocloud

Standard Kubernetes resources follow upstream, and
[the compatibility reference](docs/architecture/compatibility.md) states,
field by field, what is honoured and what differs. What nanocloud adds is kept apart from them, under
names of its own. Its API group, `nanocloud.io/v1`, has four kinds:

| Kind | What it is |
|---|---|
| `Graph` | a module graph for a Pod to run |
| `Device` | a microcontroller adopted into a namespace, with its own certificate and a topic on the namespace's MQTT broker |
| `ZoneSummary` | a read-only summary of one zone's nodes and capacity |
| `ManagementBinding` | a management plane's enrolment and authority in the cluster |

The rest are values that standard resources carry, such as the runtime class
`fluxor` and the certificate signer `nanocloud.io/device`.
[nanocloud's extensions](docs/architecture/resources.md) covers them and the
kinds in full.

## The modules

The programs are in `modules/app/_chronicle/`. Every module in
`modules/app/` is a connector except `node_pki`, `device_pki`,
`device_broker`, `nanocloud_cli` and `rd_asm`, a build step run when a graph
is built; the Kubernetes rules not yet expressible as a program are named in
[the model](docs/architecture/model.md#what-is-not-a-program).

| Modules | What they cross |
|---|---|
| `store_source`, `store_scan`, `store_watch` | store changes into a chain: a subscription under a prefix, one record per object |
| `store_effect`, `store_big`, `store_stamped`, `store_doc` | a chain's reads and writes of the store; `store_doc` writes Kubernetes objects through lattice's JSON document dialect |
| `http_chain` | an HTTP exchange into a chain, and the chain's replies back out |
| `http_effect`, `http_fetch` | a chain's HTTP requests, to a module in the graph or to an origin on the network |
| `kagi_mint`, `kagi_verify`, `kagi_storage_effect` | kagi's token minting, token verification and storage-key service |
| `node_pki`, `device_pki` | certificates: the node's API key and join secret, a Device's claim token and signer |
| `pod_resolve` | a scheduled Pod into what its node runs, by Kubernetes' rules |
| `workload_effect`, `image_effect`, `probe_dial` | sandboxes through the `workload` contract, an image's layers into a sandbox's root, a container's probes |
| `volume_files`, `mount_effect`, `volume_host`, `volume_relay`, `loam_effect` | a Pod's own volumes, and encrypted volumes staged, unlocked, published and relayed through loam |
| `net_apply`, `node_routes`, `svc_alloc` | packet policy, routes and load-balancer addresses, and Service ports |
| `cluster_dns` | DNS: Service names from the store, every other name forwarded |
| `device_broker`, `device_enroll`, `cmd_switch` | Devices: a namespace's MQTT broker, a board's enrolment client, a switch driven by MQTT |
| `nanocloud_cli` | the `nanocloud` applet |
| `rd_asm` | a build step: a decode listing into its program |

[`docs/overview.md`](docs/overview.md) indexes the documentation.

## Quick start

Nanocloud needs a Fluxor checkout beside it. Build and install the `fluxor`
command once:

```bash
make -C ../fluxor install
```

Then build the modules:

```bash
make build
```

[Running Nanocloud](docs/guides/running.md) continues from here: it starts
a control plane from the checkout, joins it with `kubectl`, runs a Fluxor
graph as a Pod, then forms a three-voter cluster on one machine.
[Installing on Linux](docs/guides/installing.md) installs a node as a
service from the Debian package.

## Repository layout

| Path | Contents |
|---|---|
| `modules/app/` | the connectors and the `nanocloud_cli` applet, one directory each |
| `modules/app/_chronicle/` | the programs: `.plan` and `.rd` sources compiled at build time |
| `modules/app/_shared/` | include-only cores: JSON, store operations, and the Kubernetes rules held in code |
| `packaging/debian/` | the node graphs, their fragments and the Debian package sources |
| `docs/` | the documentation; [`docs/overview.md`](docs/overview.md) is the index |

There is no cargo crate. The modules are `no_std` position-independent
sources that link the SDK crates `fluxor sync` stages under `target/fluxor/`,
and `fluxor.toml` is the project's shape.

## Build

| Command | What it does |
|---|---|
| `make build` | build the modules for every target in `fluxor.toml` |
| `make publish` | publish the modules to the local Fluxor store |
| `make clean` | remove build output |
| `make help` | list the targets |

`packaging/debian/build.sh` stages the Debian package from the built modules,
and `tools/install_deb.sh` installs the newest one and restarts the unit.

## Documentation

- [docs/overview.md](docs/overview.md): the index
- [docs/guides/running.md](docs/guides/running.md): from a checkout to a
  running cluster
- [docs/guides/installing.md](docs/guides/installing.md): the Debian
  package, `node.toml` and privilege profiles
- [docs/architecture/model.md](docs/architecture/model.md): programs,
  connectors, contracts and the store
- [docs/architecture/compatibility.md](docs/architecture/compatibility.md):
  what nanocloud does with each Kubernetes resource and field
- [docs/architecture/resources.md](docs/architecture/resources.md): what
  nanocloud adds to Kubernetes
- [docs/architecture/runtimes.md](docs/architecture/runtimes.md): containers,
  host processes and module graphs as Pods
- [docs/guides/bare-metal.md](docs/guides/bare-metal.md): a control plane on
  a Raspberry Pi 5 with no operating system
