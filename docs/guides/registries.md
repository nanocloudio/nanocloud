# Pulling images

This guide covers how a node gets the images its Pods name: writing an
image reference, pointing the node at its registry and that registry's CA,
running images from other registries, pinning digests, choosing a pull
policy, giving credentials, reading a pull that failed, and tuning image
garbage collection. [node.md](../architecture/node.md#images) holds the
rules the node follows; this guide shows how to use them.

Run `kubectl` from any machine configured for the cluster, and the
`nanocloud` applet on a node (`nanocloud <verb>` on an installed node, or
`fluxor exec nanocloud -- <verb>`; see [cli.md](cli.md)). Editing
`node.toml` and restarting the unit happen on the node whose settings
change.

## Write an image reference

A reference is `[<registry>/]<repository>[:<tag>][@sha256:<digest>]`. Its
first path component is a registry when it holds a `.` or a `:`, or is
`localhost`. A reference without one names the node's own registry:

| Reference | Registry | Repository | Tag |
|---|---|---|---|
| `web:1.4` | the node's registry | `web` | `1.4` |
| `apps/web` | the node's registry | `apps/web` | `latest` |
| `registry.example.net:5000/apps/web:1.4` | `registry.example.net:5000` | `apps/web` | `1.4` |
| `docker.io/library/busybox:1.36` | Docker Hub | `library/busybox` | `1.36` |

A repository is written in full: nothing adds `library/` to it. A reference
that does not parse (an upper-case repository, a malformed tag, a digest
that is not sha256) triggers no pull.

Source: `modules/app/_shared/pathmod.rs`.

## Point the node at its registry

Three params in `/etc/nanocloud.io/node.toml` name the node's registry:

- `registry`: the registry a bare reference means, `registry.nanocloud.io:5000`
  by default;
- `registry_addr`: where that registry is dialled, when its name does not
  resolve from the node; it defaults to `registry`'s value;
- `registry_ca`: the registry's CA certificate, DER. Without it every pull
  over TLS is refused.

A node whose registry is `registry.example.net:5000`, reached at
10.0.0.5, with its CA converted from PEM:

```bash
openssl x509 -in registry-ca.pem -outform der -out registry-ca.der
sudo install -D -m 0640 -g nanocloud registry-ca.der /etc/nanocloud.io/certs/registry-ca.der
sudoedit /etc/nanocloud.io/node.toml
```

```toml
registry = "registry.example.net:5000"
registry_addr = "10.0.0.5:5000"
registry_ca = "/etc/nanocloud.io/certs/registry-ca.der"
```

```bash
sudo systemctl restart nanocloud
```

Fluxor checks every value against its declaration before the node starts,
so a misspelt or ill-typed param is named and nothing runs.
On a bare-metal node the same params are provision keys,
`nanocloud.registry`, `nanocloud.registry_addr` and `nanocloud.registry_ca`
([bare-metal.md](bare-metal.md)).

A node with no registry CA still runs and still runs Pods whose images it
has cached, and graph-backed Pods that name a Graph. A Pod that needs a
pull says why it waits:

```bash
kubectl run web --image=web:1.4
kubectl get pod web -o jsonpath='{.status.containerStatuses[0].state.waiting}{"\n"}'
```

```text
pod/web created
{"message":"Failed to pull image \"web:1.4\": the node has no registry CA","reason":"ErrImagePull"}
```

Source: `packaging/debian/nanocloud-graph.sh`,
`modules/app/_chronicle/pod_image.plan`.

## Run images from another registry

A reference naming another registry is asked of that registry, by its own
name. Over TLS, though, the node authenticates only its own registry, by its
CA and its name, so another registry's handshake fails:

```bash
kubectl run tools --image=docker.io/library/busybox:1.36 -- sleep 3600
kubectl get pod tools -o jsonpath='{.status.containerStatuses[0].state.waiting}{"\n"}'
```

```text
pod/tools created
{"message":"Failed to pull image \"docker.io/library/busybox:1.36\": the registry could not be reached","reason":"ErrImagePull"}
```

To run an image published elsewhere, copy it into the node's registry, with
every architecture it carries, using an OCI copy tool such as
`skopeo copy --all --preserve-digests` or `crane copy`, and name the copy:

```bash
skopeo copy --all --preserve-digests docker://docker.io/library/busybox:1.36 \
  docker://registry.example.net:5000/library/busybox:1.36
kubectl delete pod tools
kubectl run tools --image=library/busybox:1.36 -- sleep 3600
```

The copy keeps its manifest digests, so a reference pinned by digest names
the same image in either registry.

Source: `modules/app/http_fetch/`, `modules/app/_chronicle/image.plan`.

## Pin a digest and match the architecture

A Pod runs the digest its tag resolved to for its whole life
([node.md](../architecture/node.md#tags-digests-and-platforms)), and
`imageID` shows it:

```bash
kubectl get pod web -o jsonpath='{.status.containerStatuses[0].imageID}{"\n"}'
```

```text
sha256:3f9a1c0d7e2b4a6895c1d0e3f7a2b6c4d8e1f0a3b5c7d9e2f4a6b8c0d1e3f5a7
```

Naming that digest pins it for every Pod, whatever the tag does next:

```yaml
      image: web@sha256:3f9a1c0d7e2b4a6895c1d0e3f7a2b6c4d8e1f0a3b5c7d9e2f4a6b8c0d1e3f5a7
```

A multi-architecture tag is an index, which a node reads for `linux` and its
own `kubernetes.io/arch` label. List what each node asks for:

```bash
kubectl get nodes -o custom-columns='NAME:.metadata.name,ARCH:.metadata.labels.kubernetes\.io/arch'
```

```text
NAME     ARCH
node-a   arm64
node-b   amd64
```

An index with nothing for a node is that Pod's ErrImagePull. Publish the
missing architecture, or keep the Pod off such nodes with a `nodeSelector`
on `kubernetes.io/arch`.

Source: `modules/app/_chronicle/image.plan`,
`modules/app/_chronicle/pod_image.plan`.

## Choose a pull policy

`imagePullPolicy` takes upstream's defaults and meanings
([node.md](../architecture/node.md#tags-digests-and-platforms)). `Never`
suits a node that may not reach a registry: a `Never` Pod whose image is
not cached waits, and runs once the image is there:

```bash
kubectl run offline --image=web:2.0 --image-pull-policy=Never
kubectl get pod offline
kubectl get pod offline -o jsonpath='{.status.containerStatuses[0].state.waiting.message}{"\n"}'
```

```text
pod/offline created
NAME      READY   STATUS              RESTARTS   AGE
offline   0/1     ErrImageNeverPull   0          3s
Container image "web:2.0" is not present with pull policy of Never
```

Source: `modules/app/_chronicle/pod_image.plan`.

## Give credentials

A registry that asks for credentials is offered the Pod's, its
ServiceAccount's and then the node's own, in the order
[node.md](../architecture/node.md#credentials) gives.

A Pod's credentials are a `kubernetes.io/dockerconfigjson` Secret, whose
entry names the registry by host name and port:

```bash
kubectl create secret docker-registry regcred \
  --docker-server=registry.example.net:5000 \
  --docker-username=ci-bot --docker-password='s3cret'
```

```text
secret/regcred created
```

Name it in the Pod:

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: private
spec:
  imagePullSecrets:
    - name: regcred
  containers:
    - name: app
      image: apps/private:3.1
```

Or attach it to a ServiceAccount, and every Pod that runs under that
account and names no secrets of its own uses it. A Pod that names no
ServiceAccount runs under `default`:

```bash
kubectl patch serviceaccount default -p '{"imagePullSecrets":[{"name":"regcred"}]}'
```

```text
serviceaccount/default patched
```

The node's own credentials serve every Pod on every node that brings none.
They are a store record, `/registry-auth/<registry host>`, whose value is
`user:password`. It is not an API object, so `kubectl` neither writes nor
reads it. Write it with the applet's `bundle apply`, which takes
`<key>`, a tab and `<value>` per line:

```bash
printf '/registry-auth/registry.example.net\tci-bot:s3cret\n' | nanocloud bundle apply
```

```text
applied 1 objects
```

An image already on a node is not authorised again, so a Pod that must be
refused an image it cannot pull itself states `imagePullPolicy: Always`
([node.md](../architecture/node.md#credentials)).

Source: `modules/app/_shared/regcred.rs`,
`modules/app/_chronicle/image_auth.plan`.

## Read a failed pull

A Pod whose pull fails stays Pending, waiting as `ErrImagePull` and then
`ImagePullBackOff` while the node asks again, and resolves by itself once a
retry serves ([node.md](../architecture/node.md#retries)), so fixing the
cause is enough:

```bash
kubectl get pod private
kubectl get pod private -o jsonpath='{.status.containerStatuses[0].state.waiting}{"\n"}'
```

```text
NAME      READY   STATUS             RESTARTS   AGE
private   0/1     ImagePullBackOff   0          47s
{"message":"Back-off pulling image \"apps/private:3.1\": the registry refused the credentials (status 401)","reason":"ImagePullBackOff"}
```

The node also records each failure as a Warning event on the Pod, with how
many times it has been asked:

```bash
kubectl get events -o custom-columns='OBJECT:.involvedObject.name,REASON:.reason,COUNT:.count,MESSAGE:.message'
```

```text
OBJECT    REASON             COUNT   MESSAGE
private   ErrImagePull       1       Failed to pull image "apps/private:3.1": the registry refused the credentials (status 401)
private   ImagePullBackOff   3       Back-off pulling image "apps/private:3.1": the registry refused the credentials (status 401)
```

The text after the reference says what went wrong, with the registry's
status when it answered:

| The message says | What to check |
|---|---|
| the node has no registry CA | `registry_ca` in `node.toml` |
| the registry could not be reached | `registry_addr`, the network, and whether the registry is the node's own (TLS to any other fails) |
| not found in the registry (status 404) | the repository and tag, and which registry a bare reference means |
| the registry refused the credentials (status 401 or 403) | the Pod's or ServiceAccount's Secret, its registry key, and the node's `/registry-auth/` record |
| the registry failed to answer (status 5xx) | the registry itself |
| no matching manifest for linux/… | the architectures the tag's index carries |
| the answer was not what was asked | a proxy or registry answering with something other than the image |

An image whose content the node will not unpack (zstd layers, a path that
climbs out of the root, owners past 65,536 ids) is said on the Pod once and
not retried; [node.md](../architecture/node.md#assembly) lists the cases.

Source: `modules/app/_chronicle/image_back.plan`,
`modules/app/_chronicle/pod_image.plan`,
`modules/app/_chronicle/image_asm.plan`.

## Tune image garbage collection

Each node removes unused images, least recently used first, by the limits
in one store record, `/config/image`, which every node reads.
[node.md](../architecture/node.md#garbage-collection) gives its keys, their
defaults and what a collection removes. The record is `key=value` pairs
joined by `;`, and a key left out takes its default. To keep up to 40
images, collect down to 30, spare anything used in the last ten minutes,
and remove anything unused for a week:

```bash
printf '/config/image\tgc_high=40;gc_low=30;gc_min=600000;gc_max=604800000\n' | nanocloud bundle apply
```

```text
applied 1 objects
```

Collection runs on each node's next pass, with no restart.

Source: `modules/app/_chronicle/image_gc.plan`,
`packaging/debian/fluxor-imagepull.yaml`.

## Related documentation

- [../architecture/node.md](../architecture/node.md#images): how a node
  resolves, pulls, assembles and collects images
- [../architecture/compatibility.md](../architecture/compatibility.md#31-images):
  the image fields of a Pod, honoured, refused or not served
- [graph-pods.md](graph-pods.md): building, pushing and running a workload
  image
- [installing.md](installing.md): `node.toml` and the Debian package
- [cli.md](cli.md): the `nanocloud` applet's verbs
- [../architecture/security.md](../architecture/security.md): the cluster's
  authority, Secrets and ServiceAccounts
