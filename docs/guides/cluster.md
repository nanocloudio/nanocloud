# Adding a worker

This guide grows the cluster of one that [installing.md](installing.md)
leaves into a cluster of several machines: it gives the control plane a
worker slot, trades the join secret for the slot's credential, starts a
worker with it and watches the worker register. It then covers control-plane
voters and removing a node. [security.md](../architecture/security.md)
says why the cluster trusts a worker, and
[store.md](../architecture/store.md#replicas-voters-and-learners) what a
voter and a learner are.

The examples use two machines on one network, both with the package
installed: the control plane `node-a` at 192.168.1.20 and the worker-to-be
`node-b` at 192.168.1.21. Each command says which machine it runs on.

<p align="center">
  <img src="../diagrams/node-join.svg"
       alt="The control plane logs a join secret and its authority's digest. nanocloud join checks the digest, spends the secret with a POST to the API, and writes a kubeconfig, ca.der and a node-id.token per worker slot, which are placed in /etc/nanocloud.io/pki on the worker. The worker's node_pki patches its slot's Devices with each link key's public key; the control plane's device.plan chain has the authority certify it and writes the certificate to the Device's status, which node_pki reads back and hands to tls. tls presents it on the peer link, the voters' peer_router binds the slot, and the worker receives the log as a learner."
       width="920">
</p>

## Give the control plane a worker slot

Every replica of the store has an id from 0 to 4. Replica 0 founds the
cluster, the ids from 1 to `voters` − 1 are voters that join and are
promoted, and each worker takes one of the ids after them. The control
plane's `peers` names every replica the cluster will have, and its join
carries a credential for each slot but replica 0.

On `node-a`, give its own entry its address on the network, so the worker
can reach it, and add the worker's slot, id 1:

```bash
sudoedit /etc/nanocloud.io/node.toml
```

```toml
role = "plane"
node_name = "node-a"
replica_id = 0
voters = 1
peers = ["0=192.168.1.20:7450", "1=192.168.1.21:7450"]
pods = true
privilege = "user"
```

```bash
sudo systemctl restart nanocloud
```

Each machine reaches every other on its peer port (`peer_port`, 7450), and
the worker reaches the control plane's API (`api_port`, 7443).

Source: `modules/app/node_pki/manifest.toml` (WORKER SLOTS),
`packaging/debian/fluxor-replica.yaml`.

## Join

Each time the control plane starts, it mints a new join secret, deletes any
unspent one, and logs the secret beside its authority's key digest every 20
seconds until it is spent. On `node-a`, read the newest:

```bash
sudo grep '\[join\]' /var/log/nanocloud.log | tail -n 1
```

```text
[join] secret=c81d3f0a5e9b47d2a6f1084e3b7c29d5 ca-sha256=9b2e61d4a07c53f8e1d6c2b94a3f7e0518c6d2a9f4b7e3c01d58a6f92e4b7c13
```

Trade it for the credentials. Run `nanocloud join` on any machine that
reaches the API; here, on `node-a`:

```bash
nanocloud join --node 192.168.1.20:7443 \
  c81d3f0a5e9b47d2a6f1084e3b7c29d5 \
  9b2e61d4a07c53f8e1d6c2b94a3f7e0518c6d2a9f4b7e3c01d58a6f92e4b7c13 \
  --out ~/nanocloud-join
```

```text
authority 9b2e61d4…4b7c13 matches
wrote /home/pi/nanocloud-join/kubeconfig
wrote /home/pi/nanocloud-join/ca.der
wrote /home/pi/nanocloud-join/node-1.token
```

`kubeconfig` is an administrator's, `ca.der` is the cluster's authority, and
`node-1.token` is slot 1's credential. The secret buys them once: the API
answers it and deletes it in one store step, and a second `nanocloud join`
with it is refused.

### Check the digest

`nanocloud join` reads the certificate chain the API presents and trusts it
only if the authority's public key hashes to the `ca-sha256` it was given,
as kubeadm's `--discovery-token-ca-cert-hash` does. A machine between the
operator and the API cannot substitute an authority of its own, because it
cannot make one with that digest:

```text
the API's authority does not match ca-sha256 (presented 3c7e05a1…e8d244); not joining
```

The digest protects the join only if it reaches the operator by another
path than the API: read it from the control plane's own log, as above, or
its console.

Source: `modules/app/node_pki/` (JOIN),
`modules/app/_chronicle/apiplane.plan`.

## Prepare the worker

The package starts every machine it is installed on as a cluster of one,
with a store of its own. A worker's replica starts empty and learns the
cluster's log, so stop `node-b` and clear the store it formed:

```bash
sudo systemctl stop nanocloud
sudo sh -c 'rm -rf /var/lib/nanocloud.io/control-plane/store/*'
```

Copy `ca.der` and `node-1.token` to `node-b` and put them in
`/etc/nanocloud.io/pki/`, as `plane-ca.der` and `node.token`, readable by
the node's account:

```bash
scp node-a:nanocloud-join/ca.der node-a:nanocloud-join/node-1.token /tmp/
sudo install -D -m 0640 -g nanocloud /tmp/ca.der /etc/nanocloud.io/pki/plane-ca.der
sudo install -D -m 0640 -g nanocloud /tmp/node-1.token /etc/nanocloud.io/pki/node.token
rm /tmp/ca.der /tmp/node-1.token
```

The worker trusts the control plane's API by `plane-ca.der` and presents
`node.token` to it. The worker's graph names only the path, so one worker
package serves every worker and carries no credential.

Source: `modules/app/node_pki/manifest.toml` (REMOTE),
`packaging/debian/nanocloud.service`.

## Write the worker's node.toml

On `node-b`, make it a worker of slot 1:

```bash
sudoedit /etc/nanocloud.io/node.toml
```

```toml
role = "node"
node_name = "node-b"
replica_id = 1
voters = 1
peers = ["0=192.168.1.20:7450", "1=192.168.1.21:7450"]
plane_api = "192.168.1.20:7443"
privilege = "user"
```

- `role`: `node` runs the `nanocloud-node` package
- `replica_id`: the slot whose credential `node.token` is
- `voters`, `peers`: the same as the control plane's
- `plane_api`: the API the worker certifies its link keys through

Every other param keeps its meaning from
[installing.md](installing.md#edit-nodetoml).

Source: `packaging/debian/nanocloud.service`.

## Start it and watch it register

On `node-b`:

```bash
sudo systemctl start nanocloud
```

The worker's link keys are born in its vault. For each, the worker writes
the public key into its slot's Device in the namespace `nanocloud-peers`,
the control plane's `device.plan` chain has the authority certify it, and
the worker reads the certificate back from the Device's status, asking once
a second until it is there. A worker started before the control plane is
reachable waits; it does not fail. Its links then present certificates the
authority issued for its slot, the voters bind the slot to them and admit
the worker as a learner, and the worker's replica catches up from the log or
from a copy of the store's state
([store.md](../architecture/store.md#snapshots-and-catching-up)). No step on
the control plane adds it.

Once it is a learner, the worker writes its own Node object. On any
machine with the administrator's kubeconfig:

```bash
kubectl get nodes
```

```text
NAME     STATUS   AGE
node-a   Ready    47m
node-b   Ready    31s
```

The scheduler places Pods on `node-b` once it is ready
([node.md](../architecture/node.md#registration-and-the-lease)).

Source: `modules/app/node_pki/manifest.toml` (REMOTE),
`modules/app/_chronicle/device.plan`, `modules/app/_chronicle/node_lease.plan`.

## What a slot credential can do

A slot's credential may read and patch that slot's two Devices and their
status, and nothing else: it cannot read another slot's Devices or any other
object, so a leaked `node.token` lets its holder certify keys for that one
slot. [security.md](../architecture/security.md#joining-a-node) has the
Role the join declares for it.

The credential is a ServiceAccount token that lasts 30 days, and the worker
presents it each time it renews its link certificates. Give the worker a new
one from a fresh join before then: restart the control plane, join with the
new secret, and replace `node.token`.

Source: `modules/app/node_pki/manifest.toml` (WORKER SLOTS).

## Add control-plane voters

The voters are the replicas 0 to `voters` − 1. A write commits once a
majority of the current voter set has it on disk
([store.md](../architecture/store.md#replicas-voters-and-learners)), so one
voter tolerates no failure, three tolerate one, and five tolerate two.
Replica 0 forms the cluster alone, and
each other voter joins exactly as a worker does, with its slot's credential,
then is promoted: once it has caught up with the log, the store adds it to
the voter set, and the cluster's authority is wrapped for its vault, so it
certifies keys and mints tokens too.
[security.md](../architecture/security.md#one-authority-every-voter) says how
the authority moves and what a voter must prove to receive it.

To grow `node-a` to three voters with one worker, declare them all on
`node-a` and restart it, so its next join carries a credential for each slot:

```toml
role = "plane"
node_name = "node-a"
replica_id = 0
voters = 3
peers = ["0=192.168.1.20:7450", "1=192.168.1.22:7450", "2=192.168.1.23:7450", "3=192.168.1.21:7450"]
pods = true
privilege = "user"
```

Join again with the secret `node-a` logs after the restart. The join now
carries a credential for each of the three slots:

```text
authority 9b2e61d4…4b7c13 matches
wrote /home/pi/nanocloud-join/kubeconfig
wrote /home/pi/nanocloud-join/ca.der
wrote /home/pi/nanocloud-join/node-1.token
wrote /home/pi/nanocloud-join/node-2.token
wrote /home/pi/nanocloud-join/node-3.token
```

The worker that held id 1 above moves to id 3. On `node-b`, stop the node,
clear the store it learned as slot 1, replace its credential with
`node-3.token`, and give it its new place:

```bash
sudo systemctl stop nanocloud
sudo sh -c 'rm -rf /var/lib/nanocloud.io/control-plane/store/*'
scp node-a:nanocloud-join/node-3.token /tmp/
sudo install -D -m 0640 -g nanocloud /tmp/node-3.token /etc/nanocloud.io/pki/node.token
rm /tmp/node-3.token
sudoedit /etc/nanocloud.io/node.toml
```

```toml
role = "node"
node_name = "node-b"
replica_id = 3
voters = 3
peers = ["0=192.168.1.20:7450", "1=192.168.1.22:7450", "2=192.168.1.23:7450", "3=192.168.1.21:7450"]
plane_api = "192.168.1.20:7443"
privilege = "user"
```

```bash
sudo systemctl start nanocloud
```

The slot-1 credential `node-b` held before stays valid until it expires, 30
days after the join that minted it, and certifies keys for slot 1, which
`node-c` now takes: keep no copy of it.

Then prepare `node-c` and `node-d` as in
[Prepare the worker](#prepare-the-worker), with `node-1.token` and
`node-2.token` from the new join, and the node.toml of a control-plane
replica that joins. On `node-c`:

```toml
role = "plane"
node_name = "node-c"
replica_id = 1
voters = 3
peers = ["0=192.168.1.20:7450", "1=192.168.1.22:7450", "2=192.168.1.23:7450", "3=192.168.1.21:7450"]
plane_api = "192.168.1.20:7443"
pods = true
privilege = "user"
```

Start it, and watch the store take it as a learner and then promote it:

```bash
nanocloud diagnostics | head -3
```

```text
nanocloud diagnostics
  control-plane store: reachable
  store members:       voters=0,1 learners=3 leader=0
```

With `node-d` promoted as well the cluster commits with any two of its three
voters, and any of the three issues certificates.

Source: `packaging/debian/fluxor-replica.yaml`.

## Remove a node

Move the node's Pods elsewhere, as upstream's `kubectl drain` does: it
cordons the node and evicts each Pod, honouring PodDisruptionBudgets:

```bash
kubectl drain node-b --ignore-daemonsets
```

```text
node/node-b cordoned
evicting pod default/web-6f8c9d7b54-1
pod/web-6f8c9d7b54-1 evicted
node/node-b drained
```

On `node-b`, stop the node and keep it stopped:

```bash
sudo systemctl disable --now nanocloud
```

Then delete its Node object. A running node writes its Node back on its
next renewal, which is why it is stopped first:

```bash
kubectl delete node node-b
```

```text
node "node-b" deleted
```

The slot's credential stays valid until it expires. To revoke it, remove the
slot from the control plane's `peers` and restart the control plane, so its
next join declares no binding for it, then delete the binding:

```bash
kubectl -n nanocloud-peers delete rolebinding node-bootstrap-1
```

```text
rolebinding.rbac.authorization.k8s.io "node-bootstrap-1" deleted
```

The grants it gave are pruned with it
([security.md](../architecture/security.md#authorisation)). A stopped
learner does not count towards the quorum, so the voters commit as before.

Source: `modules/app/node_pki/manifest.toml` (WORKER SLOTS),
`modules/app/_chronicle/node_lease.plan`.

## Related documentation

- [installing.md](installing.md): building and installing the package, and
  the full `node.toml`
- [running.md](running.md): a three-voter cluster on one machine from a
  checkout
- [cli.md](cli.md): `nanocloud join` and the applet's other verbs
- [bare-metal.md](bare-metal.md): a bare-metal node, whose params are
  provision keys
- [../architecture/security.md](../architecture/security.md): the cluster's
  authority, peer trust and the join
- [../architecture/store.md](../architecture/store.md): voters, learners and
  how a replica catches up
