# Running Nanocloud

This guide takes nanocloud from a checkout to a running cluster on one Linux
machine: build it, run a single control-plane node, trade its join secret
for a kubeconfig, list the node with `kubectl` and run a graph-backed Pod on
it, then run a cluster of three voting replicas from one embedded graph.
Nothing here runs as root or needs nanocloud's package.
[installing.md](installing.md) covers the Debian package, and
[cluster.md](cluster.md) adding workers on other machines.

Run every command from the root of a nanocloud checkout unless a step says
otherwise. The `fluxor` command finds the project's modules, packages and
stacks from there, and from any directory beneath it.

## What you need

- A Linux machine, with a Rust toolchain to build the `fluxor` command.
- A Fluxor checkout beside this one, at `../fluxor`, and a checkout of each
  other project `fluxor.toml` lists under `[dependencies]`.
- `kubectl`, `curl` and `xxd`.
- For container Pods only, `newuidmap` and `newgidmap` (Debian's `uidmap`
  package) and subordinate id ranges for your account
  ([Run a container Pod](#run-a-container-pod)).

## Build

Build and install the `fluxor` command once, from the Fluxor checkout. The
project's dependencies are resolved from the local Fluxor store, so publish
each of the others there with `make publish` in its checkout, after the
projects it depends on. Then pin what the store holds, materialise it in
the checkout, and build nanocloud's modules:

```bash
make -C ../fluxor install
fluxor update && fluxor sync
make build
```

The operator applet, `nanocloud`, is how you join the cluster. Publish the
project to the local Fluxor store and install the applet from it:

```bash
make publish
fluxor install nanocloud
```

`fluxor exec nanocloud -- <verb>` runs it from anywhere. [cli.md](cli.md)
lists every verb.

## Run a single node

`nanocloud-plane` is the control-plane package: a store voter, the API and
the controllers, and, by default, a node that runs Pods. A replica keeps its
store and its key vault in the directory it starts in, so give it a
directory of its own. Under `target/`, it stays inside the checkout and out
of version control:

```bash
mkdir -p target/run/plane
cd target/run/plane
fluxor run nanocloud-plane \
  --param node_name=plane-0 \
  --param dns_port=5353 \
  --param seal=none \
  2> plane.log
```

Each `--param` is checked against the package's declaration before anything
starts; an unknown name or an ill-typed value is refused, named. The three
here:

- `node_name=plane-0`: the Node object's name. Without it the node takes the
  machine's host name.
- `dns_port=5353`: the port the cluster's resolver listens on. Pods still
  ask `kube-system/kube-dns` on port 53, and the node translates it. The
  default, 53, is below 1024, which a process run as your own user cannot
  bind.
- `seal=none`: the key vault keeps its keys readable on disk. Under the
  default, `key`, a node's keys, the cluster's authority `nanocloud.ca`
  among them, are sealed under a seal key, which the package provisions on
  an installed node; a node set to `key` with no seal key is refused at
  start. `seal=none` is the weaker choice, made explicitly: anyone who can
  read `target/run/plane` holds the cluster's authority. To keep the default
  instead, give your account a seal key once with `fluxor vault init`, or
  give the run one as 64 hex digits in `FLUXOR_SEAL_KEY`, the same key every
  time. [security.md](../architecture/security.md#two-roots) compares the
  three modes.

[installing.md](installing.md#edit-nodetoml) lists every param. To keep
them in a file, write them as `name = value` lines in a `node.toml` and run
`fluxor run nanocloud-plane --params node.toml`.

Fluxor's log goes to standard error, which the command sends to `plane.log`.
Leave the node running, and open a second terminal at the checkout's root
for the steps that follow.

## Get a kubeconfig

Once the authority has answered and the API is serving, the control plane
logs a single-use join secret beside the digest of its authority's key, every
20 seconds until the secret is spent:

```bash
grep -a '\[join\]' target/run/plane/plane.log | tail -1
```

```text
[join] secret=6d1f0b9a83c24e57a0e9b3c1d47f2a68 ca-sha256=3f9c2e71a8d04b65c1e9f7a23b8d5c04e6a1f92d7b3c8e05a4d6f1b29c7e3a80
```

`nanocloud join` trades the secret for credentials. It trusts the API only if
the authority the API presents hashes to the logged digest, so a machine in
the middle cannot hand it an authority of its own:

```bash
fluxor exec nanocloud -- join --node 127.0.0.1:7443 \
  6d1f0b9a83c24e57a0e9b3c1d47f2a68 \
  3f9c2e71a8d04b65c1e9f7a23b8d5c04e6a1f92d7b3c8e05a4d6f1b29c7e3a80 \
  --out target/run/join
```

```text
authority 3f9c2e71…7e3a80 matches
wrote target/run/join/kubeconfig
wrote target/run/join/ca.der
```

The kubeconfig carries an admin token for the ServiceAccount
`kube-system/admin`, bound to `cluster-admin`, and trusts only the cluster's
authority. The secret buys it once: a second `join` with the same secret is
refused. The admin token lasts 30 days; for a new kubeconfig, restart the
node, which logs a new secret, and join again. Beside the kubeconfig,
`join` writes a `node-<id>.token` for each slot the control plane declares,
which a joining replica uses ([cluster.md](cluster.md)).
[security.md](../architecture/security.md#joining-a-node) says what the
control plane mints and why the exchange is safe.

## Check the node

Point `kubectl` at the kubeconfig and list the nodes:

```bash
export KUBECONFIG=$PWD/target/run/join/kubeconfig
kubectl get nodes
```

```text
NAME      STATUS   AGE
plane-0   Ready    52s
```

The control plane is its own node: `pods` defaults to true, so it registered
`plane-0` and keeps its lease. The columns are the ones the API's
server-side Table gives for a Node.

## Run a graph-backed Pod

A graph-backed Pod (`runtimeClassName: fluxor`) runs a module graph
in place of a container. It needs no Linux privileges, no registry and no
image, so it is the first thing to run. The graph below is one `http` module
answering every request with a line of text, on port 8080 through a lane
of the Pod's own:

```bash
mkdir -p target/run/hello
cat > target/run/hello/hello.yaml <<'EOF'
target: linux
tick_us: 1000
modules: []
wiring: []
workloads:
  - endpoints: [{protocol: tcp, port: 8080}]
    modules:
      - name: http
        type: http
        port: 8080
        routes:
          - path: "/"
            body: "hello from a graph-backed Pod\n"
            content_type: "text/plain"
    wiring:
      - from: node_net.net_out
        to: http.net_in
      - from: http.net_out
        to: node_net.net_in
EOF
fluxor build target/run/hello/hello.yaml --emit=workload -o target/run/hello/out
```

The build writes the composed graph to `target/run/hello/out/graph.flxa`. A
Graph object carries it, hex-encoded, with the ports it listens on. Its
module, `http`, is one the node already runs, so the node needs nothing
else:

```bash
FLXA=$(xxd -p target/run/hello/out/graph.flxa | tr -d '\n')
kubectl apply -f - <<EOF
apiVersion: nanocloud.io/v1
kind: Graph
metadata:
  name: hello
spec:
  flxa: "$FLXA"
  endpoints:
    - {protocol: TCP, port: 8080, name: http}
EOF
```

```text
graph.nanocloud.io/hello created
```

A Pod names the Graph as its container's image:

```bash
kubectl apply -f - <<'EOF'
apiVersion: v1
kind: Pod
metadata:
  name: hello
spec:
  runtimeClassName: fluxor
  containers:
    - name: hello
      image: hello
EOF
kubectl get pods
```

```text
pod/hello created
NAME    READY   STATUS    RESTARTS   AGE
hello   1/1     Running   0          4s
```

On a Linux node a graph-backed Pod shares its node's address, so its
`podIP` is the node's. Ask it for its page there:

```bash
curl -s http://$(kubectl get pod hello -o jsonpath='{.status.podIP}'):8080/
```

```text
hello from a graph-backed Pod
```

The Pod was created, authorised, scheduled and is watched as any Pod is;
only the node ran it differently. Delete it and its Graph:

```bash
kubectl delete pod hello
kubectl delete graph hello
```

```text
pod "hello" deleted
graph.nanocloud.io "hello" deleted
```

[graph-pods.md](graph-pods.md) goes on from here, from a fresh Graph:
environment, volumes, owner-sealed keys and workload images.

## Run a container Pod

A Pod without `runtimeClassName: fluxor` runs as a container: an isolated
sandbox rooted in its image's filesystem. That takes two things a fresh
checkout run lacks:

- a registry the node trusts. A bare image reference names the node's
  registry, and the node authenticates it over TLS with the CA it is given.
  With no registry CA, each pull is refused and the Pod's `ErrImagePull`
  says the node has none. [registries.md](registries.md) shows how to give
  the node a registry and its CA (`registry`, `registry_addr`,
  `registry_ca`), and how to pull from others.
- workload ids. A container runs in a user namespace of its own, mapped
  through `newuidmap` and `newgidmap` from your account's subordinate ranges
  in `/etc/subuid` and `/etc/subgid`, 65,536 ids each.

With both in place, stop the node with Ctrl-C, start it again with the
registry params beside the three above, and run a container:

```bash
kubectl run busybox --image=library/busybox:1.36 --restart=Never \
  -- sh -c 'echo hello from a container; sleep 3600'
kubectl get pods
```

```text
pod/busybox created
NAME      READY   STATUS    RESTARTS   AGE
busybox   1/1     Running   0          9s
```

Its output and a shell inside it are the usual commands:

```bash
kubectl logs busybox
kubectl exec busybox -- sh -c 'echo $HOSTNAME'
```

```text
hello from a container
busybox
```

[compatibility.md](../architecture/compatibility.md#3-pod) says what each
Pod field becomes.

## Stop the node

Press Ctrl-C in the node's terminal. The runtime drains its graph and exits.

`target/run/plane` keeps the replica's state: the store's log and snapshots,
the key vault (readable, under `seal=none`) and `plane.log`. Started again
from the same directory, the node resumes the same cluster, with the same
authority, objects and credentials. To start a new cluster instead, remove
the directory, and the kubeconfig that belonged to the old one:

```bash
rm -rf target/run/plane target/run/join
```

## Run a three-voter cluster

A cluster of three voting replicas on one machine is one graph, rendered
once per replica. The graph includes the `nanocloud_plane` stack, which is
what the `nanocloud-plane` package runs, and takes each replica's identity
and ports from placeholders that `fluxor run --replicas` fills in. Replica 0
founds the cluster; replicas 1 and 2 join it with their slots' credentials,
as any replica on another machine would, and are promoted to voters once
they have caught up. Run it from the checkout's root:

```bash
mkdir -p target/run/three
fluxor run --replicas 3 --base-port 7440 --http-offset 3 \
  --var RUN=$PWD/target/run/three - <<'EOF'
target: linux
include:
  - stack: nanocloud_plane
    as: plane
    params:
      node_name: plane-__SELF_ID__
      replica_id: __SELF_ID__
      voters: 3
      peers:
        - "0=127.0.0.1:__PEER0_PORT__"
        - "1=127.0.0.1:__PEER1_PORT__"
        - "2=127.0.0.1:__PEER2_PORT__"
      peer_port: __LISTEN_PORT__
      api_port: __HTTP_PORT__
      dns_port: 535__SELF_ID__
      plane_api: 127.0.0.1:7443
      pki_dir: __RUN__/pki__SELF_ID__
      seal: none
EOF
```

```text
scratch:  /tmp/fluxor-up-48211
template: /tmp/fluxor-stdin-48211.yaml
replicas: 3
ports:    7440..7442

  node 0  pid 48215  port 7440  log /tmp/fluxor-up-48211/n0.stderr
  node 1  pid 48216  port 7441  log /tmp/fluxor-up-48211/n1.stderr
  node 2  pid 48217  port 7442  log /tmp/fluxor-up-48211/n2.stderr

tailing all node logs (Ctrl+C to stop)...
============================================
```

Each replica is a separate `fluxor run` in a working directory of its own,
and every line of its log is printed prefixed with `[n<i>]`. The params are
the same ones the package takes, checked against the stack's declarations
in the same way. `--param` and `--params` do not apply to a `--replicas`
template, and fluxor refuses them, so the values are written in the graph.
Replica 0 founds the cluster and ignores `plane_api` and `pki_dir`. Replicas
1 and 2 wait for a credential in their `pki_dir`, and log that they are
waiting until one appears.

### Placeholders

`fluxor run --replicas N` replaces each placeholder in the graph before it
starts each replica:

| Placeholder | Value for replica i | Here |
|---|---|---|
| `__SELF_ID__` | i, from 0 to N-1 | `replica_id`, the node's name, the last digit of `dns_port`, and each replica's `pki_dir` |
| `__LISTEN_PORT__` | `--base-port` + i (default base 9090) | `peer_port`: 7440, 7441, 7442 |
| `__PEER<i>_PORT__` | `--base-port` + i, for each i from 0 to N-1 | every replica's address in `peers` |
| `__HTTP_PORT__` | `__LISTEN_PORT__` + `--http-offset` (default 10000) | `api_port`: 7443, 7444, 7445 |
| `__<KEY>__` | `VAL`, from `--var KEY=VAL`, the same for every replica | `__RUN__`, the absolute path of `target/run/three` |

A placeholder inside other text is replaced in place, so `535__SELF_ID__`
gives the three resolvers 5350, 5351 and 5352. Replica 0's API is on 7443,
the port `nanocloud` and the kubeconfig expect. Each replica runs in its own
working directory, so a path it reads is given absolute.

## Join the other voters

In a second terminal, take the join line from replica 0's log and join as
before. The join carries a credential for each of the two other slots:

```bash
grep -a '\[join\]' /tmp/fluxor-up-48211/n0.stderr | tail -1
```

```text
[join] secret=b27e4c19d0a35f86e1c9a74b302d5e6f ca-sha256=9a41d7e3c05b82f6a1d4e9c37b0f2a58d6e3c1b94f7a20e85c3d6b1f49a7e2c0
```

```bash
fluxor exec nanocloud -- join --node 127.0.0.1:7443 \
  b27e4c19d0a35f86e1c9a74b302d5e6f \
  9a41d7e3c05b82f6a1d4e9c37b0f2a58d6e3c1b94f7a20e85c3d6b1f49a7e2c0 \
  --out target/run/three/join
```

```text
authority 9a41d7e3…49a7e2c0 matches
wrote target/run/three/join/kubeconfig
wrote target/run/three/join/ca.der
wrote target/run/three/join/node-1.token
wrote target/run/three/join/node-2.token
```

Give each replica its credential, under the names a joining replica reads:

```bash
for i in 1 2; do
  mkdir -p target/run/three/pki$i
  cp target/run/three/join/ca.der target/run/three/pki$i/plane-ca.der
  cp target/run/three/join/node-$i.token target/run/three/pki$i/node.token
done
```

Each replica picks its credential up, certifies its link keys through
replica 0's API, and joins the store as a learner. Once it has caught up,
the store promotes it to a voter and replica 0's vault wraps the cluster's
authority for it.
[security.md](../architecture/security.md#one-authority-every-voter) says how.

## Check the cluster

```bash
export KUBECONFIG=$PWD/target/run/three/join/kubeconfig
kubectl get nodes
fluxor exec nanocloud -- diagnostics --kubeconfig "$KUBECONFIG" | head -3
```

```text
NAME      STATUS   AGE
plane-0   Ready    52s
plane-1   Ready    14s
plane-2   Ready    13s
nanocloud diagnostics
  control-plane store: reachable
  store members:       voters=0,1,2 learners=- leader=0
```

Every replica is a voter and a node. A write commits once two of the three
have it on disk, so the cluster keeps serving with any one replica stopped,
and any of the three certifies keys and mints tokens.
[store.md](../architecture/store.md#replicas-voters-and-learners) says how
the voters are formed and how a write is decided. The graph-backed Pod above
runs here too, once its Graph is created in this cluster; the scheduler
places it on any of the three.

## Stop the cluster

Press Ctrl-C in the terminal running `fluxor run --replicas`. Each replica
is asked to stop and given 11 seconds to drain before it is killed:

```text
shutting down...
done.
```

Each replica's working directory, `/tmp/fluxor-up-<pid>/n<i>`, holds its
store and its key vault, and the run's directory holds each replica's
rendered graph and its log. `fluxor run --replicas` removes the whole
directory when it stops, so a three-voter run always starts as a new
cluster, and its kubeconfig is no use after it. A run that was killed
rather than stopped can leave the directory behind. Remove it, and the
kubeconfig, by hand:

```bash
rm -rf /tmp/fluxor-up-48211 target/run/three
```

## Related documentation

- [cli.md](cli.md): the `nanocloud` applet's verbs, and `kubectl` against
  the API
- [graph-pods.md](graph-pods.md): graph-backed Pods in full: environment,
  volumes, keys and workload images
- [cluster.md](cluster.md): adding workers on other machines under the
  cluster's authority
- [installing.md](installing.md): the Debian package, `node.toml` and
  privilege profiles
- [registries.md](registries.md): image references, registry CAs,
  credentials and pull policy
- [../architecture/model.md](../architecture/model.md): what a control plane
  and a node are made of
- [../architecture/security.md](../architecture/security.md): the seal key,
  the cluster's authority and joining a node
