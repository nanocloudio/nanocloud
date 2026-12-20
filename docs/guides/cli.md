# The nanocloud applet

This guide covers the two ways an operator reaches a cluster: the `nanocloud`
applet, whose verbs give a terse, store-shaped view of the cluster and the
operations Kubernetes has no verb for, and `kubectl` against the API. It
shows how to reach a node, each of the applet's verbs with an example and
its output, how to join a cluster, how to recover a stopped node with
`--offline`, and what `kubectl` does against nanocloud.

The examples assume a running control plane whose API is at
`127.0.0.1:7443`, as [running.md](running.md) leaves one, and a Deployment
`default/web` of three replicas.

## Running the applet

`nanocloud` is a Fluxor applet. On a node installed from the Debian package,
`/usr/bin/nanocloud` runs it:

```bash
nanocloud status
```

Anywhere the applet is installed in the local Fluxor store, `fluxor exec`
runs it, and every argument after `--` goes to the applet:

```bash
fluxor exec nanocloud -- status
```

The two are the same command. The rest of this guide writes `nanocloud`.
`nanocloud help`, or the applet with no verb, lists every verb with a line
on each.

A verb that succeeds exits 0. One that fails prints a line starting
`error:` on standard output and exits 1, such as
`error: unknown resource 'pod'` for a resource name the applet does not
know.

Source: `modules/app/nanocloud_cli/`, `packaging/debian/build.sh`.

## Reach a node

Every verb talks to a running node's API over TLS, and every verb but
`join` does so as the identity its kubeconfig names. Two flags, written
after the verb, say where:

- `--node <host>:<port>`: the API to reach. Default `127.0.0.1:7443`.
- `--kubeconfig <file>`: the credential and the authority to trust. Default
  `~/.kube/config`. `join`, which has no credential yet, takes no
  kubeconfig.

```bash
nanocloud status --node 192.168.1.20:7443 --kubeconfig ~/clusters/lab/kubeconfig
```

The applet trusts the API only if its certificate chains to the authority
the kubeconfig carries, and presents the kubeconfig's token. Its requests
take the same path as any client's: authorised by RBAC, admitted, and
written through the store's log. A kubeconfig from `nanocloud join` is
`kube-system/admin`, bound to `cluster-admin`; one with fewer grants is
refused what it does not hold, with the 403 the API answers.

Source: `modules/app/nanocloud_cli/`.

## Join a cluster

A control plane logs a single-use join secret, beside the digest of its
authority's key, every 20 seconds until the secret is spent:

```text
[join] secret=6d1f0b9a83c24e57a0e9b3c1d47f2a68 ca-sha256=3f9c2e71a8d04b65c1e9f7a23b8d5c04e6a1f92d7b3c8e05a4d6f1b29c7e3a80
```

`join` trades the secret for credentials:

```bash
nanocloud join --node 192.168.1.20:7443 \
  6d1f0b9a83c24e57a0e9b3c1d47f2a68 \
  3f9c2e71a8d04b65c1e9f7a23b8d5c04e6a1f92d7b3c8e05a4d6f1b29c7e3a80 \
  --out ~/clusters/lab
```

```text
authority 3f9c2e71…7e3a80 matches
wrote /home/ops/clusters/lab/kubeconfig
wrote /home/ops/clusters/lab/ca.der
```

It reads the chain the API presents and takes its authority, and goes on
only if the authority's public key hashes to `<ca-sha256>`. It then asks
for the credentials with the secret as its bearer token, over a connection
verified by that authority. The control plane answers once and forgets the
secret in the same store step, so a secret cannot be traded twice. An
authority that does not match ends the command before the secret is sent:

```text
the API's authority does not match ca-sha256 (presented 3c7e05a1…e8d244); not joining
```

On a match, it writes into the `--out` directory:

- `kubeconfig`: the admin token, the API's address and the authority, which
  it alone trusts.
- `ca.der`: the authority's certificate, DER.
- `node-<id>.token`: one per slot the control plane declares, every replica
  but the founding one, the credential a joining replica certifies its link
  keys with. A single node declares none.
  [cluster.md](cluster.md) puts one on a worker.

[security.md](../architecture/security.md#joining-a-node) says what the
control plane mints and what each credential may do.

Source: `modules/app/node_pki/` (JOIN).

## Read the cluster

### status

Counts of the objects that make up a running workload:

```bash
nanocloud status
```

```text
nanocloud status
  nodes:        1
  deployments:  1
  replicasets:  1
  pods:         3
```

### get

With a resource, `get` lists the names of its objects, one per line, across
every namespace. With a `<namespace>/<name>` as well (a bare `<name>` for a
cluster-scoped resource), it prints that object's key and its stored JSON,
separated by a tab:

```bash
nanocloud get pods
nanocloud get pods default/web-6c8d9f7b54-0
```

```text
web-6c8d9f7b54-0
web-6c8d9f7b54-1
web-6c8d9f7b54-2
default/web-6c8d9f7b54-0	{"apiVersion":"v1","kind":"Pod","metadata":{"name":"web-6c8d9f7b54-0","namespace":"default","uid":"5b0e6f3a-2c1d-4e8f-9a7b-1c2d3e4f5a6b",…},"spec":{…},"status":{"phase":"Running",…}}
```

A resource with no objects prints `(none)`. The resource names the applet
knows:

| Name | Resource |
|---|---|
| `pods` | Pods |
| `deployments`, `replicasets`, `daemonsets`, `statefulsets`, `jobs` | the workload controllers' objects |
| `nodes`, `namespaces` | cluster-scoped: no namespace in the name |
| `services`, `endpoints`, `endpointslices` | Services and their endpoints |
| `configmaps`, `secrets`, `serviceaccounts` | configuration and identity |
| `events` | Events |
| `pvcs` or `persistentvolumeclaims`, `volumesnapshots` | claims and snapshots |
| `networkpolicies` or `netpol` | NetworkPolicies |
| `devices` | `nanocloud.io/v1` Devices |
| `zonesummaries` | `nanocloud.io/v1` ZoneSummaries |

### describe

The object with labelled headers above its JSON:

```bash
nanocloud describe pods default/web-6c8d9f7b54-0
```

```text
Name:       web-6c8d9f7b54-0
Namespace:  default
Resource:   pods

{"apiVersion":"v1","kind":"Pod","metadata":{"name":"web-6c8d9f7b54-0","namespace":"default",…},"spec":{…},"status":{…}}
```

A cluster-scoped object's namespace reads `(cluster)`.

### diagnostics

Whether the store answers, its voters, learners and leader, and whether a
node has registered, then a count for each resource:

```bash
nanocloud diagnostics
```

```text
nanocloud diagnostics
  control-plane store: reachable
  store members:       voters=0 learners=- leader=0
  nodes ready:         yes
  ---- object counts ----
  nodes             1
  namespaces        2
  deployments       1
  replicasets       1
  daemonsets        0
  statefulsets      0
  jobs              0
  pods              3
  services          2
  endpoints         2
  configmaps        0
  secrets           0
  serviceaccounts   3
  networkpolicies   0
  volumesnapshots   0
  events            14
```

### watch

The resource's names, printed again under a header each time the set
changes, until you press Ctrl-C:

```bash
nanocloud watch pods
```

```text
---- pods ----
web-6c8d9f7b54-0
web-6c8d9f7b54-1
web-6c8d9f7b54-2
---- pods ----
web-6c8d9f7b54-0
web-6c8d9f7b54-1
web-6c8d9f7b54-2
web-6c8d9f7b54-3
```

It prints the set of names, not the changes to each object. `kubectl get
--watch` follows each object's changes.

Source: `modules/app/nanocloud_cli/`.

## Change objects

### create

Creates the object from a JSON body, and refuses if it exists, as
`kubectl create` does:

```bash
nanocloud create configmaps default/settings '{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"settings","namespace":"default"},"data":{"mode":"fast"}}'
```

```text
configmaps "default/settings" created
```

Created again, it prints `configmaps "default/settings" already exists`
and exits 1. Of two `create`s of one name, only one succeeds. The body must
be a JSON object.

### apply

Creates the object, or replaces it whole if it exists, from a JSON body:

```bash
nanocloud apply deployments default/web '{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"web","namespace":"default"},"spec":{"replicas":3,"selector":{"matchLabels":{"app":"web"}},"template":{"metadata":{"labels":{"app":"web"}},"spec":{"containers":[{"name":"web","image":"nginx:1.27"}]}}}}'
```

```text
deployments "default/web" created
```

Applied again, it prints `configured`. The body must be a JSON object;
anything else is refused with `error: body must be a JSON object`. The
write is admitted as `kubectl apply`'s replace is, so defaults are applied
and a field admission refuses is refused here too.

### delete

```bash
nanocloud delete pods default/web-6c8d9f7b54-2
```

```text
pods "default/web-6c8d9f7b54-2" deleted
```

A Pod's deletion is graceful, as `kubectl delete` is: its containers get
their termination grace period, and its controller replaces it.

### scale

Sets `spec.replicas`:

```bash
nanocloud scale deployments default/web 5
```

```text
deployments "default/web" scaled to 5 replicas
```

An object with no `spec` is refused with `error: object has no spec`.

### pause and resume

Kubernetes has no verb to pause a Pod, and nanocloud's is the annotation
`nanocloud.io/paused: "true"` ([node.md](../architecture/node.md#pause)).
`pause` sets it on a Pod and `resume` removes it:

```bash
nanocloud pause default/web-6c8d9f7b54-0
nanocloud resume default/web-6c8d9f7b54-0
```

```text
pod "default/web-6c8d9f7b54-0" paused
pod "default/web-6c8d9f7b54-0" resumed
```

Its node freezes every container of the Pod and thaws them when the
annotation goes. The Pod stays Running and is not restarted for it. Given a
sandbox id (no `/`, see [Reach a sandbox](#reach-a-sandbox)) in place of a
Pod's name, the verb freezes or thaws that one sandbox and prints
`sandbox "<id>" paused`.

### rollout status and rollout undo

`rollout status` counts the Deployment's Pods that carry its current
template:

```bash
nanocloud rollout status default/web
```

```text
deployment web: 5/5 pods at revision 6c8d9f7b54
status: complete
```

While the Pods are being replaced the last line reads
`status: progressing`. The revision is the current template's
`pod-template-hash`.

`rollout undo` returns the Deployment to its previous template:

```bash
nanocloud rollout undo default/web
```

```text
deployment web rolled back to the previous revision
```

A Deployment that has had one template answers
`error: no previous revision to roll back to`.
[controllers.md](../architecture/controllers.md) says how a Deployment rolls
from one template to the next.

Source: `modules/app/nanocloud_cli/`.

## Reach a sandbox

`logs` and `exec` name a sandbox, not a Pod. A container's sandbox id is
derived from its Pod's uid: the uid itself for the Pod's first app
container, `<uid>~c<n>` for app container n and `<uid>~i<n>` for init
container n ([node.md](../architecture/node.md#from-a-pod-to-sandboxes)).
Read the uid with `kubectl`:

```bash
ID=$(kubectl get pod web-6c8d9f7b54-0 -o jsonpath='{.metadata.uid}')
```

A graph-backed Pod has no output and no exec seam, so both verbs have
nothing to reach in one.

### logs

The sandbox's recorded output, its stdout and stderr merged: the last 1024
bytes it wrote.

```bash
nanocloud logs "$ID"
```

```text
/docker-entrypoint.sh: Configuration complete; ready for start up
10.244.0.1 - - [20/Dec/2026:10:14:02 +0000] "GET / HTTP/1.1" 200 615 "-" "curl/8.5.0" "-"
```

A sandbox with nothing recorded prints `(no logs)`. With `-f`, `logs` prints
the tail, then each new byte as the container writes it, until the
container ends or you press Ctrl-C:

```bash
nanocloud logs -f "$ID"
```

### exec

Runs a command in the sandbox and prints its output, exiting with the
command's exit code. Everything after `--` is the command:

```bash
nanocloud exec "$ID" -- printenv HOSTNAME
```

```text
web-6c8d9f7b54-0
```

With `-it`, it opens a terminal in the sandbox, relays your keystrokes to
it and its output back, and exits with the shell's code when it ends:

```bash
nanocloud exec -it "$ID" -- sh
```

A command that no node answers fails, after a while, with
`error: exec timed out (is the control-plane/node graph running?)`.

Source: `modules/app/nanocloud_cli/`.

## Network policy and volumes

### policy

The NetworkPolicies' names, then what the node reports of the packet policy
they compiled to: whether it is enforced, how many rules it holds, and the
generation applied.

```bash
nanocloud policy
```

```text
deny-all
allow-web
---- enforcement (/np-status/netpolicy) ----
enforced=1;rules=6;generation=4
```

Until a node has applied the table, the last line reads
`(not applied yet)`. [networking.md](../architecture/networking.md#networkpolicy)
says how a policy becomes rules.

### volume

The PersistentVolumeClaims, then the volumes bound to them:

```bash
nanocloud volume
```

```text
persistentvolumeclaims:
  data-db-0
bound volumes:
  pvc-3c1f0a9e
```

An empty list prints `  (none)`.

Source: `modules/app/nanocloud_cli/`.

## Credentials

### token

Mints a ServiceAccount token: `token <serviceaccount> [<namespace>]`, the
namespace `default` when omitted. It prints the JWT alone, so it can be
captured:

```bash
nanocloud token builder ci
```

```text
eyJhbGciOiJFUzI1NiIsImtpZCI6IjlhNDFkN2UzIn0.eyJhdWQiOlsibmFub2Nsb3VkIl0sImV4cCI6MTc2NjI0ODgwMCwiaWF0IjoxNzY2MjQ1MjAwLCJpc3MiOiJodHRwczovL2t1YmVybmV0ZXMuZGVmYXVsdC5zdmMiLCJrdWJlcm5ldGVzLmlvIjp7Im5hbWVzcGFjZSI6ImNpIiwic2VydmljZWFjY291bnQiOnsibmFtZSI6ImJ1aWxkZXIifX0sInN1YiI6InN5c3RlbTpzZXJ2aWNlYWNjb3VudDpjaTpidWlsZGVyIn0.Qm9Lx2…
```

The token lasts an hour, for the audience `nanocloud`, signed by the
cluster's authority ([security.md](../architecture/security.md#serviceaccount-tokens)).
It is granted what RBAC binds to the ServiceAccount, and nothing else.

### ca

Prints the cluster's authority certificate, the DER of `ca.der`, as one line
of base64url:

```bash
nanocloud ca
```

```text
MIIBkTCCATegAwIBAgIUQ2b1c3RlcmF1dGhvcml0eTAwMDAwMDAKBggqhkjOPQQDAjAWMRQwEgYDVQQDDAtuYW5vY2xvdWQtY2EwHhcNMjYxMjIwMDAwMDAwWhcNMzYxMjE4MDAwMDAwWjAWMRQwEgYDVQQDDAtuYW5vY2xvdWQtY2EwWTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAAQ…
```

Source: `modules/app/nanocloud_cli/`.

## Back up and restore

### bundle export

Writes every object of the kinds below to standard output, one per line, as
its store key, a tab, and its JSON:

```bash
nanocloud bundle export > cluster.txt
head -2 cluster.txt
```

```text
/namespaces/default	{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"default",…},"status":{"phase":"Active"}}
/namespaces/kube-system	{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"kube-system",…},"status":{"phase":"Active"}}
```

The bundle holds namespaces, nodes, Deployments, ReplicaSets, DaemonSets,
StatefulSets, Jobs, Pods, Services, Endpoints, ConfigMaps, Secrets,
ServiceAccounts, NetworkPolicies, PersistentVolumeClaims, VolumeSnapshots
and Devices. Every other kind is left out: RBAC objects, CronJobs, Graphs,
CustomResourceDefinitions and custom objects, PersistentVolumes,
HorizontalPodAutoscalers, PodDisruptionBudgets and ResourceQuotas among
them, so a restore brings back workloads and their configuration, not the
cluster's policy. It holds Secrets in the clear: keep the file as you keep
them.

### bundle apply

Reads a bundle from standard input, writes each line's object at its key,
and prints how many it wrote:

```bash
nanocloud bundle apply < cluster.txt
```

```text
applied 41 objects
```

An object that exists is replaced. The controllers then act on what was
written, as they do on any write. `nanocloud restore` is the same verb.

Source: `modules/app/nanocloud_cli/`.

## The applet's context and installation

### config

Prints the applet's effective context: where its verbs go, and the API
version its objects are read as. Run `--offline` in a stopped node's store
directory ([Recover a stopped node](#recover-a-stopped-node)), it prints:

```text
context:    offline (this node's replica of the store, in its state directory)
apiVersion: nanocloud.io/v1
```

### install and uninstall

Print how nanocloud is installed and removed, and change nothing.
Nanocloud installs as a Debian package ([installing.md](installing.md)):

```bash
nanocloud install
```

```text
nanocloud is fluxor-native and installs as a Debian package:
  install:   apt install nanocloud   (control plane = the `nanocloud` systemd unit,
                                     `fluxor run controlplane.yaml`; CLI = `fluxor exec nanocloud`)
  uninstall: apt remove nanocloud
```

`nanocloud uninstall` prints the same lines. Both ignore the flags.

Source: `modules/app/nanocloud_cli/`.

## Recover a stopped node

`--offline` opens a stopped node's replica of the store directly, without
its API. It is for a node whose service will not start, or whose API is
unreachable: read what the store holds, export it, or correct an object
that keeps the node from coming up. It needs two things the running service
has:

- the store directory, as the current directory: on an installed node,
  `/var/lib/nanocloud.io/control-plane/store`;
- the seal key, in `FLUXOR_SEAL_KEY`: on an installed node, the line in
  `/etc/nanocloud.io/seal.env`. Without it the vault's keys cannot be
  opened, and the replica has no link keys.

The service must be stopped, because one process holds a replica at a time.
Run the applet as the account that owns the store, `nanocloud`:

```bash
sudo systemctl stop nanocloud
sudo -u nanocloud env -C /var/lib/nanocloud.io/control-plane/store \
  "$(sudo cat /etc/nanocloud.io/seal.env)" \
  FLUXOR_APPLETS=/var/lib/nanocloud.io/fluxor/applets.toml \
  nanocloud bundle export --offline > cluster.txt
```

Every verb that reads or writes objects runs offline, with the output it
has online. `join`, `token`, `logs` and `exec` need the node's graph
running, and do not. A replica that cannot open its store says so after 30
seconds:

```text
error: the store did not come up (run in its state directory, the service stopped)
```

`sudo` clears the environment, so the command names the applet catalogue
the login shell's profile would have given it.

Offline, the applet is that node's replica, and its writes go through the
log like the service's: on a cluster, a write commits only while a quorum of
voters is reachable.

Source: `modules/app/nanocloud_cli/`, `packaging/debian/nanocloud-profile.sh`.

## kubectl

`kubectl` reaches the same objects through the API, on port 7443. The
kubeconfig `join` writes works as it is:

```bash
export KUBECONFIG=~/clusters/lab/kubeconfig
kubectl version
kubectl get pods
```

```text
Client Version: v1.29.2
Kustomize Version: v5.0.4-0.20230601165947-6ce0bf390ce3
Server Version: v1.29.0-nanocloud
NAME               READY   STATUS    RESTARTS   AGE
web-6c8d9f7b54-0   1/1     Running   0          12m
web-6c8d9f7b54-1   1/1     Running   0          12m
web-6c8d9f7b54-2   1/1     Running   0          12m
```

The columns are the server-side Table nanocloud renders for each kind.
Everything `kubectl` sends is a Kubernetes API request, authorised and
admitted as the applet's are. What it does with
each resource and field is [compatibility.md](../architecture/compatibility.md)'s;
three commands are worth knowing here:

- `kubectl get --watch` (`-w`) holds the request open as a watch of the
  store's change feed and prints a row each time an object is added,
  modified or deleted, starting strictly after the listing it printed
  first:

  ```bash
  kubectl get pods --watch
  ```

  ```text
  NAME               READY   STATUS    RESTARTS   AGE
  web-6c8d9f7b54-0   1/1     Running   0          12m
  web-6c8d9f7b54-1   1/1     Running   0          12m
  web-6c8d9f7b54-2   1/1     Running   0          12m
  web-6c8d9f7b54-3   0/1     Pending   0          0s
  web-6c8d9f7b54-3   0/1     Pending   0          0s
  web-6c8d9f7b54-3   1/1     Running   0          3s
  ```

  A watch asked from a revision older than the store's history is answered
  410 Expired.
  [api.md](../architecture/api.md#reads-and-watches) says how a watch is
  served.
- `kubectl logs -f` prints the first app container's recorded output, then
  streams what it writes until the container ends or you press Ctrl-C. Its
  `container`, `--previous`, `--since` and `--timestamps` options have no
  effect: it is always the Pod's first app container
  ([compatibility.md](../architecture/compatibility.md#313-subresources)).
- `kubectl exec` runs a command in the named container's sandbox over a
  WebSocket (`v5.channel.k8s.io`), with stdin, a terminal (`-it`) and
  resizing; `kubectl attach` reaches the container's own streams the same
  way:

  ```bash
  kubectl exec -it web-6c8d9f7b54-0 -- sh
  ```

Neither has anything to reach in a graph-backed Pod, which has no output or
exec seam. `kubectl port-forward` is not served.

Source: `packaging/debian/fluxor-controlplane.yaml`,
`modules/app/_chronicle/apiplane_watch.plan`.

## Related documentation

- [running.md](running.md): a cluster from a checkout, and its first
  kubeconfig
- [cluster.md](cluster.md): adding a worker with a slot's credential
- [installing.md](installing.md): the Debian package, `/usr/bin/nanocloud`
  and the seal key
- [../architecture/compatibility.md](../architecture/compatibility.md): what
  each Kubernetes resource, field and subresource does
- [../architecture/api.md](../architecture/api.md): the request path every
  verb and `kubectl` command takes
- [../architecture/security.md](../architecture/security.md): joining a
  node, ServiceAccount tokens and authorisation
- [../architecture/node.md](../architecture/node.md): sandboxes, logs, exec
  and terminals
