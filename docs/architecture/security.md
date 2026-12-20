# Security

This document describes how a nanocloud cluster decides whom to trust and
how it keeps workloads apart: the two roots every credential descends from,
how nodes trust each other and how a node joins, what the API accepts as a
credential, how authorisation refuses escalation, and the privilege profiles
a Linux node runs under. [api.md](api.md) owns the request path itself, and
[devices.md](devices.md) the certificates a customer's Device holds.

## Two roots

A Linux node holds two secrets, and every key and credential the cluster
issues descends from them. A board has no seal key, and keeps its keys as
its `seal` param says (below).

| Root | What it is | Where it lives |
|---|---|---|
| the seal key | a 32-byte symmetric key the key vault seals its records under | generated once when the package is installed, in `/etc/nanocloud.io/seal.env` as `FLUXOR_SEAL_KEY`, mode 0600 |
| `nanocloud.ca` | the cluster's signing key: it issues every certificate and signs every ServiceAccount token | generated inside the founding voter's key vault, held by every voter's vault, kept at rest as that node's `seal` says, and moved only wrapped for another voter's attested composition ([One authority, every voter](#one-authority-every-voter)) |

The seal key is never rotated by the package: a new one orphans every
sealed key, and with them every certificate and token already issued.

How a node's vault keeps its keys at rest is the node's `seal` param:

| `seal` | The vault's keys at rest | Where it applies |
|---|---|---|
| `key` | sealed under `FLUXOR_SEAL_KEY` from `/etc/nanocloud.io/seal.env` | a Linux node, the default there |
| `hardware` | sealed under a device key in the board's OTP memory | a board whose OTP holds such a key |
| `none` | readable on the node's disk: whoever reads the disk holds the cluster's authority | any node; the only choice on a catalogue `pi5` board |

A node set to `key` with no seal key is refused at start. A node given
`hardware` without a device key boots with its vault left out, and every
module that needs a key with it. A board's `nanocloud.seal`, `none` or
`hardware`, is required and has no default.

The key vault is a Fluxor contract. A module asks it for a key by label and
signs by handle; no module reads a private key. The certificate endpoint and
the token mint, kagi's `certificate_endpoint` and `token_mint`, each open
`nanocloud.ca` by that label, so one root signs both certificates and
tokens.

Source: `packaging/debian/postinst` (`gen_seal_key`),
`packaging/debian/nanocloud.service`, `packaging/debian/fluxor-sa-token.yaml`,
`modules/app/node_pki/manifest.toml`.

## The cluster's authority

The cluster's authority signs under `nanocloud.ca` and issues everything a
node or a client presents:

<p align="center">
  <img src="../diagrams/trust.svg"
       alt="The key vault holds the seal key from install and the nanocloud.ca key born inside it. kagi's certificate_endpoint and token_mint both sign under nanocloud.ca. The certificate endpoint issues the API certificate, the peer link certificates and Device certificates; the token mint signs ServiceAccount tokens. A request's credential, a client certificate or a bearer token, is verified against the same authority or, for a certificate, the node's client CA; the request then passes the authority-epoch fence, is authorised against the grant index, admitted, and written to the store's replicated log."
       width="920">
</p>

The control plane runs its own certificate authority: kagi's
`certificate_endpoint`, under the vault key `nanocloud.ca` and the issuer
name `nanocloud-ca`. Every key the API and the peer links use is born in
that node's vault and certified by it, and a node image carries none. A
namespace broker's server key is the exception: `device_broker` draws it
itself and keeps it in the broker's Secret
([devices.md](devices.md#limits)).

| Key | Vault label | Certified as |
|---|---|---|
| the API's TLS key | `nanocloud.api` | `CN=kubernetes`, DNS name `kubernetes.default.svc.cluster.local`, and the node's IPv4 address as an iPAddress SAN |
| a store link's server end | `nanocloud.peer.server` | `spiffe://<trust domain>/device/nanocloud-peers/replica-<id>.server` |
| a store link's client end | `nanocloud.peer.client` | `spiffe://<trust domain>/device/nanocloud-peers/replica-<id>.client` |

`node_pki` is the module between a `tls` instance and the authority. `tls`
asks it for a certificate for the vault key it holds, `node_pki` asks the
authority for one, and hands the chain back. `tls` asks again near the
certificate's expiry and renews at two thirds of its lifetime, so a node
never presents a stale certificate.

Source: `modules/app/node_pki/`, `packaging/debian/fluxor-controlplane.yaml`
(`certificate_endpoint`, `tls`).

## One authority, every voter

A cluster has one authority, and every voter holds it. Certificates and
tokens are then issued wherever a voter is up, so issuing is exactly as
available as the store: a cluster that can commit a write can certify a key.

Replica 0 is the founding voter. It forms the store's group alone, as its
only voter, and its vault generates `nanocloud.ca`. Every other replica,
voter or worker, joins the same way, by its slot's credential: it certifies
its link keys through the API, its slot binds, and the group admits it as a
learner ([Peer trust](#peer-trust)). A replica whose id is below `voters` is
then promoted to a voter once it has caught up with the log
([store.md](store.md#replicas-voters-and-learners)). A cluster that declares
three voters therefore commits from its first write with one, and with two
of three once both others are promoted.

A promoted voter receives the authority from a vault that holds it, and the
key is never in the clear on the way:

1. The new voter's vault is asked to attest its running composition, and
   answers with a record of every loaded module's digest, every module's
   parameter digest and every graph edge, signed by the vault and bound to
   a fresh challenge and to this boot.
2. The source asks kagi's `transfer_grant` for a grant, and is given one
   only for a replica that is a voter in the committed configuration, whose
   link certificate names its slot, whose attested modules are the blobs
   the source's own composition loads, and whose attested custody meets the
   authority's policy.
   The grant names the destination, its composition digest and a fresh
   nonce, lasts 30 seconds, and is written to the store create-if-absent,
   so the replicated log decides one grant per nonce on every node at once.
3. The source consumes the grant, a compare-and-swap from `ISSUED` to
   `CONSUMED` in the store, and only then asks its vault to wrap
   `nanocloud.ca` for the destination vault, bound to the attested
   composition digest. A second consume of the same grant is refused.
4. The destination vault unwraps the key only if its own composition digest
   is the one the key was wrapped for, and from then on keeps it at rest as
   its own node's `seal` says.

A replica whose vault cannot prove the policy's custody is promoted as a
voter of the store and is given no authority: it votes, and does not issue.
A replica removed from the voter set is demoted to a learner the same way,
and the authority it held is rotated: a new `nanocloud.ca`
is issued alongside the old one, every voter takes it by the same transfer,
the old one stops signing, and it remains a verification key until the
last certificate and token it signed expires.

Source: `modules/app/node_pki/`, `packaging/debian/fluxor-replica.yaml`,
`packaging/debian/fluxor-controlplane.yaml` (`certificate_endpoint`).

### Why not a threshold authority

A threshold scheme, where no single vault holds the whole key and any
quorum of voters signs together, would survive one compromised voter. The
key vault offers no threshold signing. The only split it offers is recovery
shares of a symmetric key, and combining them rebuilds the whole key in one
vault for as long as it is in use. Splitting `nanocloud.ca` that way
would gain nothing over wrapping it, and would put the whole key in a
caller's handle each time a certificate is signed. An attested transfer
keeps the key inside vaults whose code the founding voter has verified, and
a removed voter is answered by rotation.

### Why not one issuing voter

Keeping `nanocloud.ca` in the founding voter alone would make every link
renewal, worker join and token wait on one machine, while the store it
certifies keeps committing without it. Certificates renew at two thirds of
their life, so an issuer down for longer than a third of a certificate's
life takes peer links down with it. Every voter holding the authority ties
issuing to the quorum the cluster already depends on.

## Peer trust

The store's replicas talk over mutually authenticated TLS. Both ends present
a certificate from the cluster's authority, and each checks that the other's
chains to it and that its SPIFFE identity starts with
`spiffe://<trust domain>/device/nanocloud-peers/replica-`. The peer router
binds a replica slot to the principal that presents it, so a link is
admitted by who certified its key, not by a list of keys.

On a voter that holds the authority, `node_pki` certifies both link ends
directly. A replica that does not, a worker or a voter not yet promoted,
certifies its link ends through the API. Each slot has two Devices in the
namespace `nanocloud-peers`, `replica-<id>.server` and
`replica-<id>.client`. The worker patches each with its link end's public
key, the control plane's `device.plan` chain has the authority certify it,
and the worker reads the certificate back from the Device's status. Naming a
key certifies it only in `nanocloud-peers`; anywhere else a Device proves
its key by a claim token and a signing request
([devices.md](devices.md)). Write access to Devices in `nanocloud-peers` is
therefore write access to store membership: grant it to no one but the
cluster's administrators.

The control plane admits a joining replica as a learner of the store once
that slot's principal binds: only a credential that may write the slot's
Devices, its join credential or an administrator's, can have had its key
certified. No operator step adds it.

Source: `packaging/debian/nanocloud-compose.sh`,
`modules/app/_chronicle/device.plan`, `modules/app/node_pki/manifest.toml`.

## Joining a node

Once the authority has answered and the API is serving under it, the
control plane mints the operator's first credential and a secret that
releases it:

1. It declares what the credentials mean, each object written only if
   absent: the namespaces `default` and `kube-system`, the ClusterRole
   `cluster-admin` bound to the ServiceAccount `kube-system/admin`, and the
   objects of each slot: every replica in `peers` but the founding voter,
   whether it will be a voter or a worker.
2. It asks the ServiceAccount mint for an admin token, and for each slot a
   token for `kube-system/node-bootstrap-<id>`. Each lasts 30 days.
3. It stores them under a 128-bit secret drawn from the CSPRNG, with the
   authority's certificate.
4. It logs the secret beside the authority's key digest, every 20 seconds
   until the secret is spent:

   ```text
   [join] secret=<32 hex> ca-sha256=<sha256 of the authority's SPKI DER, hex>
   ```

`POST /apis/nanocloud.io/v1/join` with the secret as the bearer credential
answers the record and deletes it in one store step, so the secret buys the
credentials once. The operator checks the authority the API presents against
the logged digest before trusting it, as kubeadm's
`--discovery-token-ca-cert-hash` does. `nanocloud join --node <host:port>
<secret> <ca-sha256>` performs the exchange and writes a kubeconfig, the
authority's certificate and each slot's credential.

A slot's credential may `get` and `patch` that slot's two Devices and their
status, and nothing else. It lets a joining replica certify its own link
keys and read the answers; it cannot read another slot's Devices or any
other object. A joining replica reads its credential from a file where it
runs, so one graph serves every replica and carries no credential.

Source: `modules/app/node_pki/` (JOIN, WORKER SLOTS, REMOTE),
`modules/app/_chronicle/apiplane.plan`,
`modules/app/_chronicle/apiplane_admit.plan`.

## TLS at the edge

The API terminates TLS 1.3 in Fluxor's `tls`, in front of wave's `http`.
Bearer tokens and client certificates share the listener: a certificate is
asked for and not required (`verify_peer: 2`), so a client without one is
served as a bearer client.

A client certificate is accepted when it chains to an anchor and carries the
`clientAuth` extended key usage:

- the cluster's own authority, the issuer of the API's certificate, always;
- a client CA bundle, when the node has one: DER, one or more certificates
  end to end, at `/etc/nanocloud.io/certs/client-ca.der`. A management
  plane's CA is the usual one ([management.md](management.md)). The bundle
  is read at run time, and an absent bundle accepts no certificate of its
  own.

A certificate that chains to neither fails the handshake. One that chains
authenticates as the RBAC User `peer:<hex>`, the SHA-256 of the leaf's raw
public key, so a binding names the key, not anything the issuer wrote in
the subject. It is granted nothing until a RoleBinding or
ClusterRoleBinding names it.

Source: `packaging/debian/fluxor-controlplane.yaml` (`tls`),
`modules/app/_chronicle/apiplane.plan` (`d_ident`).

## ServiceAccount tokens

ServiceAccount tokens are minted by kagi's `token_mint`, asked through the
`kagi_mint` connector, and signed under `nanocloud.ca`. A token is an ES256
JWS with issuer `https://kubernetes.default.svc` and the `kubernetes.io`
claim a Kubernetes client reads.

| Request | Lifetime | Audience |
|---|---|---|
| a TokenRequest (`kubectl create token`) | `spec.expirationSeconds`, at least 600 (shorter is 422 Invalid, as upstream); an hour when absent | its first `spec.audiences` entry, else `nanocloud` |
| a store request at `/token-req/<id>` | its `ttl=` in seconds, else an hour | its `aud=`, else `nanocloud` |
| a Pod's mounted token, or a `projected` `serviceAccountToken` source | an hour, or the source's `expirationSeconds`; renewed at 80% of its life | `nanocloud`, or the source's `audience` |

A store request is answered at `/token-resp/<id>` as `token=<JWT>`, or
`error=mint-refused`. That is how `node_pki` asks for the join's tokens, and
it removes both records once it has read them. The join record holds its
tokens until the secret is spent. A minted token is therefore present in the
store between minting and collection, readable only by the control plane's
own graph.

Every namespace has a `default` ServiceAccount, created with it, and a Pod
that names no ServiceAccount runs as that one. Unless
`automountServiceAccountToken` is false, a Pod's containers find its token,
the authority's certificate and the namespace at
`/var/run/secrets/kubernetes.io/serviceaccount`, so an in-cluster client
reaches the API as the Pod's ServiceAccount:

- `token`: `pod_resolve` asks the mint for it as a store request,
  `/token-req/<uid>~<volume>`, which the control plane's `tk_mint`
  (`kagi_mint`) answers, and `volume_files` writes the answer at
  `/token-resp/` into the volume, again each time it is renewed at 80% of
  its life. A projected `serviceAccountToken` source is asked for the same
  way. Both records are removed when the Pod's tomb ends. A container whose
  token has not been answered yet waits, as it would for a missing
  ConfigMap.
- `ca.crt`: the authority's certificate, which `node_pki` publishes at
  `/ca-cert` once the authority has answered. While none is published the
  file is empty, and it is written when one is.
- `namespace`: the Pod's namespace.

`volume_files` runs only in a Linux node's graph, so a graph-backed Pod on a
bare-metal node is given no such mount.

Verification is kagi's, through the `kagi_verify` connector, for the
audience `nanocloud`. It loads the keys it verifies with from two key sets,
`/authn-keys/sa` and `/authn-keys/node`. The packaged mint announces its
public key at `/authn-keys/sa`; a mint set to announce at
`/authn-keys/node` instead lets its tokens verify beside those of an issuer
whose key is provisioned at `/authn-keys/sa`. A token is admitted because its signature
and validity window verify, not because a record of it exists.

Source: `modules/app/_chronicle/sa_token.plan`,
`modules/app/_chronicle/apiplane_token.plan`,
`modules/app/_chronicle/tomb.plan`, `modules/app/_shared/podres.rs`,
`modules/app/volume_files/manifest.toml`,
`modules/app/kagi_mint/`, `modules/app/kagi_verify/`,
`packaging/debian/fluxor-sa-token.yaml`.

## Key custody

The control-plane graph, on a Linux node and on a board, and the
ServiceAccount token graph run `token_mint` at `posture: development`:
kagi's custody floor, under which signing keys are held in software by the
key vault rather than in a hardware key store. The keys are sealed at rest,
except on a node whose `seal` is `none` ([Two roots](#two-roots)), and leave
a vault only wrapped for an attested voter, but a process that can read the
vault's memory on a running node can use them. The authority's transfer
policy follows the same posture, so at `development` every voter's software
vault qualifies to receive `nanocloud.ca`.

Custody is where a key is used, and sealing is how it is kept at rest. A
node set to `seal: hardware` keeps its keys at rest under a device key in
OTP memory, and still signs with them in software. No shape offers a
hardware custody path for `nanocloud.ca`.

Source: `packaging/debian/fluxor-controlplane.yaml` (`token_mint`),
`packaging/debian/fluxor-sa-token.yaml`.

## Authorisation

Authorisation is deny by default. The RBAC chains expand Roles,
ClusterRoles and their bindings into a grant index, and a request is
admitted only when a grant covers its namespace, verb and resource; a
deleted binding's grants are pruned. [api.md](api.md) describes the index
and the probe.

A subject allowed to write RBAC objects may still grant only what it holds,
as upstream enforces. The escalation check runs on every create, replace and
patch of these kinds, a patch judged on its result:

| Kind | The writer must hold | Or |
|---|---|---|
| Role, ClusterRole | every permission its rules grant, in the Role's namespace or cluster-wide | `escalate` on that role, by name |
| ClusterRole with an `aggregationRule` | full authority: `*` on everything and every non-resource URL | none |
| RoleBinding, ClusterRoleBinding | the role its `roleRef` names, in the binding's namespace or cluster-wide | `bind` on that role, by name |
| ManagementBinding | its `spec.rules` and the binding's own two permissions, cluster-wide | both `escalate` and `bind` on `nanocloud-management:<name>` |

"Held" is decided by the grant index the request was authorised with, with
the same wildcards. A role that does not exist answers 404, a refusal 403
naming the first permission not held, and a check that could not run is a
refusal, never an admission.

Every mutating request then crosses admission, which applies defaults,
checks required fields and refuses what a quota or a disruption budget
forbids, before anything reaches the store ([api.md](api.md)).

Source: `modules/app/_shared/rbac_cover.rs`,
`modules/app/_chronicle/apiplane_esc.plan`,
`modules/app/_chronicle/rbac_*.plan`.

## Privilege profiles

A Linux node runs in one of two privilege profiles, chosen in the node's
configuration and applied by `dpkg-reconfigure nanocloud`, which creates the
profile's accounts, links its unit drop-in and hands the node's state to
them. A bare-metal node runs no Linux accounts, and the profiles do not
apply to it.

| | `user` | `rooted` |
|---|---|---|
| started as | the system account `nanocloud`, never root | root, which the runtime splits at once |
| accounts | `nanocloud`: runtime, providers and secret holders | `nanocloud` (runtime), `nanocloud-provider` (net, volume and workload providers), `nanocloud-secret` (secret holders) |
| workload ids | one slice of 65,536 from `nanocloud`'s subuid and subgid range, mapped through newuidmap and newgidmap | 64 slices of 65,536 from 2,000,000, `nanocloud-provider`'s range, one per sandbox slot |
| capabilities | `CAP_NET_BIND_SERVICE` only, for ports below 1024 | root's, dropped as each identity starts |
| suits | a single-operator node | a multi-tenant node |

No account logs in or has a home. In `user` every directory the node uses
is its own, mode 0700. The runtime and the secret holders share a uid there,
kept apart only by the holders being non-dumpable and running from an
unreadable copy: a runtime compromise can reach them, which is why `user`
suits one operator. `rooted` gives the secret holders a uid of their own,
and the runtime refuses to start with any two of its three identities equal.

Workloads are confined by user namespaces in both. A `user` node refuses,
when the sandbox is created and with a message naming the
`network.nanocloud.io/` declaration that replaces it:

- `capabilities.add` of `NET_ADMIN`, `NET_RAW`, `MKNOD` or `SYS_ADMIN`, which
  its capability ceiling leaves out;
- `hostNetwork: true`.

`rooted` allows both, within its capability ceiling.

On a `user` node the volume provider has no mount privilege
(`CAP_SYS_ADMIN`), so:

- Secret and projected volumes are written to disk, under the node's 0700
  mount root, rather than to a memory filesystem;
- a `medium: Memory` emptyDir cannot be mounted, and its container waits;
- an encrypted volume's mount answers `denied`
  ([volumes.md](volumes.md#the-claim-and-the-mount)).

The unit refuses to start as an identity the node's configuration does not
name: a `rooted` profile started as another user, or a `user` profile
started as root, stops with a message to run `dpkg-reconfigure nanocloud`.

Source: `packaging/debian/privilege-user.conf`,
`packaging/debian/privilege-rooted.conf`,
`packaging/debian/nanocloud-layout.sh`, `modules/app/workload_effect/`
(`admit`), `modules/app/volume_files/`, `modules/app/mount_effect/`.

## Why not pinned peer keys

A cluster could trust its peers by a list of their keys: each node generates
a key file, and every other node is given its certificate. That puts key
files on disk, makes adding a node an operator step on every existing node,
and gives a bare-metal node a file system it may not have. Under the
cluster's own authority, a link key is born in the vault that uses it, a
node's membership is the principal its certificate names, and the join
credential is the only thing an operator carries. The authority is also
the root the API, ServiceAccount tokens and Devices already need, so peer
trust adds no second root.

## Related documentation

- [api.md](api.md): the request path, the grant index and admission
- [store.md](store.md): voters, learners and the replicated log the peer
  links carry
- [management.md](management.md): a management plane's credential, its
  authority epochs and customers' client certificates
- [devices.md](devices.md): Device claim tokens and the device signer
- [runtimes.md](runtimes.md): what a sandbox is on each node shape
