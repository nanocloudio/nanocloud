# Running a module graph as a Pod

This guide runs module graphs as Kubernetes Pods: it builds a graph,
stores it as a Graph object and runs it with `runtimeClassName: fluxor`,
gives it environment, volumes and keys, then packs a graph that brings its
own modules into a workload image and runs that from a registry. A
graph-backed Pod runs on every node shape, Linux and bare metal, and needs
no Linux privileges. [runtimes.md](../architecture/runtimes.md#the-fluxor-runtime)
says what such a Pod is given and why it is a Pod and not a kind of its own.

Run every command from the root of a nanocloud checkout, with `kubectl`
configured for the cluster (the kubeconfig `nanocloud join` writes; see
[running.md](running.md)). `fluxor build` resolves the modules a graph names
from the checkout's dependencies, lattice's and wave's among them.

## Write a graph

A graph-backed Pod runs one workload graph: modules and their wiring,
written under `workloads:` as a node graph's are, with `node_net` as the
node's network. The graph below is one `http` module that answers every
request with a line of text. Its port is not written in: `{env: PORT}`
binds the param to the Pod's environment, so each Pod says which port it
serves on, and a Pod that does not set `PORT` is refused:

```bash
mkdir -p target/graphs/hello
cat > target/graphs/hello/hello.yaml <<'EOF'
target: linux
tick_us: 1000
modules: []
wiring: []
workloads:
  - modules:
      - name: http
        type: http
        port: {env: PORT}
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
fluxor build target/graphs/hello/hello.yaml --emit=workload -o target/graphs/hello/out
ls target/graphs/hello/out
```

```text
target/graphs/hello/out
graph.flxa  modules  workload-image.json
```

`graph.flxa` is the composed graph as the kernel admits it.
`workload-image.json` lists every module with its digest, the names the
graph binds and the ports it declares. A binding written `{env: NAME}` is
required; `{env: NAME, default: …}` and `{env: NAME, required: false}` are
not:

```bash
jq -c '[.env[] | {name, module, param, required}]' target/graphs/hello/out/workload-image.json
```

```text
[{"name":"PORT","module":"http","param":"port","required":true}]
```

## Store it as a Graph object

A Graph (`nanocloud.io/v1`, cluster-scoped) carries the composed graph as
hex in `spec.flxa`, the bindings in `spec.env`, and any ports it always
listens on in `spec.endpoints`. Its modules must be ones the node's own
image holds: the `http` server this graph is in every control-plane node's
image, and not in a worker's. A graph that needs modules the node lacks is
a workload image (see [Run a workload image](#run-a-workload-image)).

```bash
OUT=target/graphs/hello/out
FLXA=$(xxd -p "$OUT/graph.flxa" | tr -d '\n')
ENV=$(jq -c '[.env[] | {name, module, param, required}]' "$OUT/workload-image.json")
kubectl apply -f - <<EOF
apiVersion: nanocloud.io/v1
kind: Graph
metadata:
  name: hello
spec:
  flxa: "$FLXA"
  env: $ENV
EOF
kubectl get graphs
```

```text
graph.nanocloud.io/hello created
NAME    AGE
hello   3s
```

Creating a Graph needs `create` on `graphs` in the group `nanocloud.io`.
[resources.md](../architecture/resources.md#graph) gives every field.

Source: `modules/app/_chronicle/apiplane_admit.plan`.

## Run it as a Pod

A Pod with `runtimeClassName: fluxor` whose one container names the Graph
as its `image` runs that graph on its node. `PORT` fills the `http` module's
`port`, and the container's `ports` are the endpoints the node grants the
graph, so it may listen there and nowhere else. The `nodeSelector` keeps
the Pod on the control plane, `node-a` in [cluster.md](cluster.md)'s
examples, since a worker's image holds no `http` server:

```bash
kubectl apply -f - <<'EOF'
apiVersion: v1
kind: Pod
metadata:
  name: hello
spec:
  runtimeClassName: fluxor
  nodeSelector:
    kubernetes.io/hostname: node-a
  containers:
    - name: hello
      image: hello
      env:
        - name: PORT
          value: "8080"
      ports:
        - containerPort: 8080
EOF
kubectl get pod hello
```

```text
pod/hello created
NAME    READY   STATUS    RESTARTS   AGE
hello   1/1     Running   0          5s
```

On a Linux node a graph-backed Pod shares its node's address, so its `podIP`
is the node's:

```bash
kubectl get pod hello -o jsonpath='{.status.podIP}{"\n"}'
curl -s http://$(kubectl get pod hello -o jsonpath='{.status.podIP}'):8080/
```

```text
192.168.1.20
hello from a graph-backed Pod
```

The scheduler may place a graph-backed Pod on any node, a bare-metal one
included, and Deployments, StatefulSets, Services and NetworkPolicy treat it
as any Pod. A second Pod on the same node's addresses that names port 8080
is refused while the first holds it: it waits as CreateContainerError, its
message saying another workload holds the port, is tried again with the
restart backoff, and runs once the port is free
([runtimes.md](../architecture/runtimes.md#ports)).

Source: `modules/app/pod_resolve/`, `modules/app/workload_effect/`.

## Pass environment

The container's `env` and `envFrom` are resolved as a container's are:
literal values, ConfigMap and Secret keys, the downward API and `$(VAR)`
expansion. Each resolved `NAME=VALUE` fills the params the graph binds to
`NAME`; nothing else reaches the graph, so it gets no Service links and no
`HOSTNAME` or `PATH`. Taking the port from a ConfigMap looks like this:

```yaml
      env:
        - name: PORT
          valueFrom:
            configMapKeyRef:
              name: hello-config
              key: port
```

A required name the container does not set is refused on the control plane,
before the node creates anything. Without `PORT`:

```bash
kubectl apply -f - <<'EOF'
apiVersion: v1
kind: Pod
metadata:
  name: hello-noport
spec:
  runtimeClassName: fluxor
  containers:
    - name: hello
      image: hello
EOF
kubectl get pod hello-noport
kubectl get pod hello-noport -o jsonpath='{.status.containerStatuses[0].state.waiting}{"\n"}'
```

```text
pod/hello-noport created
NAME           READY   STATUS                       RESTARTS   AGE
hello-noport   0/1     CreateContainerConfigError   0          4s
{"message":"the graph \"hello\" binds http.port to env \"PORT\" but the container does not set it","reason":"CreateContainerConfigError"}
```

The Pod stays Pending and is resolved again every few seconds, so setting
the name (or creating the ConfigMap it reads) lets it run. Delete this one:

```bash
kubectl delete pod hello-noport
```

```text
pod "hello-noport" deleted
```

Source: `modules/app/_shared/podres.rs`, `modules/app/pod_resolve/`.

## Give it volumes

A graph-backed Pod's `volumeMounts` are lent to its graph as they are bound
to a container: a module's file paths under a `mountPath` resolve beneath
the volume, and a read-only mount takes no write. A Pod that gives its graph
a claim for state and a ConfigMap for settings:

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: counter
spec:
  runtimeClassName: fluxor
  containers:
    - name: counter
      image: counter
      volumeMounts:
        - name: state
          mountPath: /var/lib/counter
        - name: settings
          mountPath: /etc/counter
          readOnly: true
  volumes:
    - name: state
      persistentVolumeClaim:
        claimName: counter-state
    - name: settings
      configMap:
        name: counter-settings
```

A module whose path param is `/etc/counter/limit` reads the ConfigMap's
`limit` key, and sees an update whole, never half of one. A module that
writes under `/var/lib/counter` writes to the claim, which keeps it across
the Pod's lives. Without a claim, a graph writes only to the Pod's own
storage, which a power cut keeps and a deletion removes
([volumes.md](../architecture/volumes.md#a-pods-own-storage)). How each
kind of volume is bound is [volumes.md](../architecture/volumes.md)'s.

Source: `modules/app/volume_files/`, `modules/app/workload_effect/`.

## Keep keys in an owner-sealed vault

A graph whose modules keep keys composes its own `key_vault` with
`seal: owner`:

```yaml
workloads:
  - modules:
      - name: key_vault
        seal: owner
      # the modules that ask it for keys
```

The keys its modules persist are sealed under the Pod's owner key, which the
node derives from its own vault and hands to this vault before the graph
starts. The same Pod opens the same keys on that node across restarts, and
no other Pod's key opens them. `fluxor build --emit=workload` wires the lane
the key arrives on; a graph composed by other means without it is refused,
with CreateContainerError. [runtimes.md](../architecture/runtimes.md#keys)
says how the key is derived.

Source: `modules/app/workload_effect/`.

## Run a workload image

A workload image is an OCI image whose layers are the composed graph and
one `.fmod` per module, at most 64 modules. It brings its own modules, so
it runs on a node whose image holds none of them. The graph below is
lattice as a key-value store speaking RESP, its port bound to `PORT`:

```bash
mkdir -p target/graphs/kv
cat > target/graphs/kv/kv.yaml <<'EOF'
target: linux
tick_us: 1000
modules: []
wiring: []
workloads:
  - name: kv
    modules:
      - name: redis_edge_anchor
        type: redis_edge_anchor
        params:
          listen_port: {env: PORT}
      - name: kv_request_router
        type: kv_request_router
      - name: kv_state_worker
        type: kv_state_worker
        params:
          state_store: 1
          command_log: 1
          root_path: 1
      - name: ttl_scheduler
        type: ttl_scheduler
        params:
          propose_wrap: 0
    wiring:
      - from: node_net.net_out
        to: redis_edge_anchor.net_in
      - from: redis_edge_anchor.net_out
        to: node_net.net_in
      - from: redis_edge_anchor.kv_out
        to: kv_request_router.redis_in
      - from: kv_request_router.redis_out
        to: redis_edge_anchor.kv_in
      - from: kv_request_router.kv_out
        to: kv_state_worker.commands
      - from: kv_state_worker.responses
        to: kv_request_router.kv_in
      - from: ttl_scheduler.propose_out
        to: kv_state_worker.commands
      - from: ttl_scheduler.propose_out
        to: ttl_scheduler.tick_in
      - from: kv_state_worker.expiry_out
        to: ttl_scheduler.kv_expiry
      - from: kv_state_worker.sweep_out
        to: kv_state_worker.commands
      - from: ttl_scheduler.expire_out
        to: kv_state_worker.expire
EOF
fluxor build target/graphs/kv/kv.yaml --emit=workload -o target/graphs/kv/out
```

```text
target/graphs/kv/out
```

`fluxor publish workload` makes the build an image in the local Fluxor
store, and `fluxor store push` sends it to a registry. Push it to the node's
registry (here the default, `registry.nanocloud.io:5000`), trusting that
registry's CA:

```bash
fluxor publish workload target/graphs/kv/out --tag kv:1.0
fluxor store push kv:1.0 registry.nanocloud.io:5000/apps/kv:1.0 --ca registry-ca.pem
```

```text
kv:1.0 -> sha256:6c1f0e9a3b52d47e8a0f1c2d3e4b5a69788796a5b4c3d2e1f0a9b8c7d6e5f4a3
Pushed kv:1.0 → registry.nanocloud.io:5000/apps/kv:1.0 (sha256:6c1f0e9a3b52d47e8a0f1c2d3e4b5a69788796a5b4c3d2e1f0a9b8c7d6e5f4a3)
```

The image's config carries the names its graph binds and the ports it
declares, so the control plane checks a Pod against them as it checks one
against a Graph. A Pod runs it by naming the reference:

```bash
kubectl apply -f - <<'EOF'
apiVersion: v1
kind: Pod
metadata:
  name: kv
spec:
  runtimeClassName: fluxor
  containers:
    - name: kv
      image: registry.nanocloud.io:5000/apps/kv:1.0
      env:
        - name: PORT
          value: "6379"
      ports:
        - containerPort: 6379
EOF
kubectl get pod kv
```

```text
pod/kv created
NAME   READY   STATUS              RESTARTS   AGE
kv     0/1     ContainerCreating   0          2s
```

The node pulls the image as it pulls any (see [registries.md](registries.md)
for references, credentials and what a failed pull says), and holds the Pod
until every layer is in its blob cache. Before each start it checks every
layer against its digest, and the kernel admits each module by the digest
the manifest pins. A cached layer found missing or altered is fetched again,
and the Pod waits as CorruptImageLayer meanwhile. Once it runs:

```bash
kubectl get pod kv
redis-cli -h $(kubectl get pod kv -o jsonpath='{.status.podIP}') -p 6379 SET greeting hello
redis-cli -h $(kubectl get pod kv -o jsonpath='{.status.podIP}') -p 6379 GET greeting
```

```text
NAME   READY   STATUS    RESTARTS   AGE
kv     1/1     Running   0          14s
OK
"hello"
```

A graph-backed Pod's `image` is a Graph's name when it holds no `/` and no
`:`, and an image reference otherwise. Write a workload image with its tag
or its registry (`kv:1.0`, `apps/kv`), never as a bare `kv`, which names a
Graph.

Source: `modules/app/_chronicle/image.plan`,
`modules/app/_chronicle/image_heal.plan`, `modules/app/workload_effect/`.

## Read its status, logs and deletion

A graph-backed Pod's status is a Pod's: `status.phase`, the four
conditions, and one `containerStatuses` entry, with readiness following
running since the graph carries no probes. For a workload image, `imageID`
is the manifest digest the node runs:

```bash
kubectl get pod kv -o jsonpath='{.status.containerStatuses[0].imageID}{"\n"}'
```

```text
sha256:6c1f0e9a3b52d47e8a0f1c2d3e4b5a69788796a5b4c3d2e1f0a9b8c7d6e5f4a3
```

A graph has no output session, so `kubectl logs` and `kubectl exec` have
nothing to reach. Its modules' log lines go to the node's own log: on a
Linux node, `/var/log/nanocloud.log`. A module that should report to its
user writes to a volume or serves its state on a port.

Deleting a graph-backed Pod stops its graph at once. It has no SIGTERM
window, so `terminationGracePeriodSeconds` is not applied:

```bash
kubectl delete pod hello kv
kubectl delete graph hello
```

```text
pod "hello" deleted
pod "kv" deleted
graph.nanocloud.io "hello" deleted
```

Delete a Graph only once no Pod names it: a node runs the graph from the
Graph object each time it creates the Pod's workload, so a restart of a Pod
whose Graph is gone does not run.

Source: `modules/app/_chronicle/pod_report.plan`,
`modules/app/workload_effect/`.

## What a graph-backed Pod is refused

A graph-backed Pod is its first container alone, and some fields have no
meaning for a module graph: further containers and init containers are not
run, probes and `securityContext` are not applied, and the network and file
annotations are refused.
[compatibility.md](../architecture/compatibility.md#314-graph-backed-pods)
is normative for each. A Pod that is not graph-backed and names no image is
neither a graph nor a container: it runs its command as a process of a
Linux node
([runtimes.md](../architecture/runtimes.md#the-host-process-runtime)).

Source: `modules/app/_shared/podres.rs`, `modules/app/pod_resolve/`.

## Related documentation

- [../architecture/runtimes.md](../architecture/runtimes.md): the container,
  host-process and graph-backed runtimes, and which node offers which
- [../architecture/resources.md](../architecture/resources.md): the Graph
  kind and its fields
- [../architecture/compatibility.md](../architecture/compatibility.md): each
  Pod field honoured, refused or not served
- [../architecture/volumes.md](../architecture/volumes.md): how volumes are
  bound and lent to graphs
- [registries.md](registries.md): pulling workload images and container
  images
- [bare-metal.md](bare-metal.md): a node that runs graph-backed Pods only
- [cli.md](cli.md): the `nanocloud` applet and `kubectl` against the API
