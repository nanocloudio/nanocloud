# Nanocloud documentation

Nanocloud is a Kubernetes control plane and node built on Fluxor, for a
Linux machine or a Raspberry Pi 5 with no operating system; the
[README](../README.md) gives the idea and a quick start.

## Start here

- [guides/running.md](guides/running.md): build the modules, start a
  control plane from a checkout, and run a Pod on it
- [architecture/model.md](architecture/model.md): what nanocloud is made of,
  and how a request, a controller and a node work
- [architecture/compatibility.md](architecture/compatibility.md): what
  nanocloud does with each Kubernetes resource and field
- [architecture/runtimes.md](architecture/runtimes.md): how a Pod runs as a
  container, a host process or a module graph

## Architecture

How nanocloud works.

- [architecture/model.md](architecture/model.md): programs, connectors and
  contracts; the store; the request path, controllers and the node; Pod
  runtimes; what Kubernetes defines and what nanocloud defines
- [architecture/store.md](architecture/store.md): the storage contracts,
  replication, revisions and watches, and the document engine
- [architecture/api.md](architecture/api.md): the request path from the TLS
  handshake to the reply, and the served surface
- [architecture/controllers.md](architecture/controllers.md): how a
  controller is built, and what each family reads, decides and writes
- [architecture/node.md](architecture/node.md): registration and leases, a
  Pod's sandboxes, image pull and collection, and Pod status
- [architecture/runtimes.md](architecture/runtimes.md): the three Pod
  runtimes and which node offers which
- [architecture/networking.md](architecture/networking.md): Service
  endpoints and translation, cluster DNS, Pod addresses and routes, and
  NetworkPolicy
- [architecture/volumes.md](architecture/volumes.md): a Pod's own volumes,
  claims, and encrypted volumes from provisioning to crypto-erase
- [architecture/security.md](architecture/security.md): the two roots of
  trust, joining a node, credentials, authorisation and privilege profiles
- [architecture/devices.md](architecture/devices.md): adopting a
  microcontroller as a Device, its certificate and the namespace's broker
- [architecture/management.md](architecture/management.md): a cluster under a
  management plane: binding, enrolment and the authority-epoch fence
- [architecture/connectors.md](architecture/connectors.md): every module, the
  seam it crosses, its contracts and grants

Reference tables:

- [architecture/compatibility.md](architecture/compatibility.md): normative,
  resource by resource and field by field
- [architecture/resources.md](architecture/resources.md): what nanocloud
  adds to Kubernetes: the `nanocloud.io/v1` kinds, the Pod annotations and
  the other names it defines
- [architecture/limit-register.md](architecture/limit-register.md): every
  bound a user can reach, its value, what happens past it, and its source

## Guides

How to use nanocloud.

- [guides/running.md](guides/running.md): a control plane from a checkout,
  a graph-backed Pod, and a three-voter cluster on one machine
- [guides/installing.md](guides/installing.md): the Debian package,
  `node.toml`, privilege profiles, upgrade and removal
- [guides/cluster.md](guides/cluster.md): joining workers under the
  cluster's authority, adding voters, removing a node
- [guides/graph-pods.md](guides/graph-pods.md): a Graph object or a workload
  image as a Pod, with env, volumes and sealed keys
- [guides/registries.md](guides/registries.md): image references, the node
  registry, credentials, pull failures and image collection
- [guides/cli.md](guides/cli.md): the `nanocloud` applet's verbs, and
  `kubectl` against the API
- [guides/bare-metal.md](guides/bare-metal.md): a control plane on a
  Raspberry Pi 5 with no operating system
