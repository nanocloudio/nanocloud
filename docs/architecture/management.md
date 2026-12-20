# Management

This document describes a nanocloud cluster's side of running under a
management plane: the ManagementBinding that records one, how the management
plane enrols and what credential it holds, how the cluster fences a writer
whose authority has moved on, and how the management plane's customers reach
the cluster with kubectl. [security.md](security.md) owns the trust roots
and the escalation check this builds on.

A cluster runs on its own, or under a management plane: a controller that
places clusters, owns their policy and acts in them through their public
API. The management plane is an ordinary API client. Nothing in the request
path depends on it, the cluster's state stays the cluster's, and a cluster
keeps running its accepted workloads when the management plane cannot be
reached.

## The bootstrap envelope

A management plane that creates a cluster hands it a short-lived bootstrap
envelope: the cluster's UID, the management plane's endpoints and public
certificate chain, a one-time enrolment grant, and the authority epoch it
acts under. The envelope carries nothing secret beyond the grant: no root
key, no private signing key and no administrator credential.

Nanocloud does not read the envelope. The installer that boots the cluster
from it computes its digest and states it, with the rest, in the binding
below. Both sides then hold the same UID and digest, and enrolment proves
that they do.

Source: `modules/app/_chronicle/management.plan`.

## The ManagementBinding

The cluster records one management plane as one ManagementBinding,
`nanocloud.io/v1`, cluster-scoped:

```yaml
apiVersion: nanocloud.io/v1
kind: ManagementBinding
metadata:
  name: fabric-a
spec:
  clusterUID: 5f0c2a8e-3d41-4b7a-9c1e-8a2b6d4f0e17
  envelopeDigest: sha256:9b7e…
  grant: g7Qm2xV9pL4sT8wZ…
  authorityEpoch: 3
  authority:
    name: fabric-a
    issuer: https://fabric-a.example
    certificate: <base64 DER chain>
  rules:
    - apiGroups: [""]
      resources: ["configmaps"]
      verbs: ["get", "list", "create", "patch", "delete"]
```

- `clusterUID`: the cluster's UID as the envelope names it.
- `envelopeDigest`: the envelope's digest, as the installer computed it.
- `grant`: the envelope's one-time enrolment grant.
- `authorityEpoch`: the epoch the envelope carries; 0 when absent.
- `authority`: the management plane's public identity, recorded as given.
  No chain reads it.
- `rules`: what the management plane's credential may do in this cluster.

The cluster's administrator writes the binding through the API, or the
installer writes it offline before the service first starts, with
`nanocloud bundle apply` and one `/managementbindings.nanocloud.io/<name>`
line whose JSON carries its own `metadata.uid` (the API would otherwise
stamp one). A binding without a `metadata.uid` is offered nothing. The
management plane never writes it, since it holds no credential until it
enrols. `spec.grant` is readable by whoever may read ManagementBindings,
the cluster's administrators, as kubeadm's bootstrap-token Secrets are.

Source: `modules/app/_chronicle/management.plan`,
`modules/app/nanocloud_cli/`.

## What a binding derives

The `mb_` chains derive the binding's objects and keys, each step reading
before it writes:

| Derived | What it is |
|---|---|
| Namespace `nanocloud-management` | created if absent |
| ServiceAccount `nanocloud-management/<binding>` | the management plane's identity in the cluster |
| ClusterRole `nanocloud-management:<binding>` | `get` on its own ManagementBinding and `create` on its own `managementbindings/epoch`, both by name, then `spec.rules` spliced from the stored binding; rewritten when they change |
| ClusterRoleBinding `nanocloud-management:<binding>` | the role bound to the ServiceAccount |
| `/authority-epochs/system:serviceaccount:nanocloud-management:<binding>/<epoch>` | `spec.authorityEpoch`, committed create-only |
| `/enrollment-offers/<binding>/<grant>/<clusterUID>/<envelopeDigest>` | the enrolment offer, made once per grant ever |

The ServiceAccount, ClusterRole and ClusterRoleBinding are owned by the
binding. The offer is made only when the grant has never had one: the
grant's offers, live or spent, are counted first, and the offer is created
when there are none. A crash before that write leaves no offer and the next
pass makes it; a crash after it leaves the offer. An enrolment leaves the
offer spent, so however often the binding is read again, a spent grant is
never offered again.

When the binding changes, its offers are checked against it. An offer for a
grant, cluster UID or digest the binding does not state, or of a binding
being deleted or gone, is withdrawn and left spent like an enrolled one. A
new grant therefore supersedes the earlier one, and the earlier grant stated
again later is not offered again. When the binding is deleted, its
ClusterRoleBinding, ClusterRole and ServiceAccount are collected by their
ownerReference, which revokes everything the management plane could do.

A deleted binding leaves its committed epochs and its spent offers. A
credential the cluster minted names a subject,
`system:serviceaccount:nanocloud-management:<binding>`, not the binding
object, and stays valid until it expires. A binding made again under the
same name derives the ClusterRoleBinding for that subject again; the kept
epochs refuse the predecessor's credentials, and the kept offers keep a
spent grant from enrolling. A binding made again under the same name must
state an `authorityEpoch` greater than the greatest its predecessor
committed, and a grant of its own.

A binding is offered nothing when its grant, cluster UID or digest is empty
or holds `/`, since each is a part of the offer's key, or when its name holds
`/`, `"` or `\`, since the name is spliced into JSON.

Writing a ManagementBinding through the API is writing its ClusterRole and
ClusterRoleBinding at once, so it takes the escalation rule for both
([security.md](security.md#authorisation)). An offline `nanocloud bundle
apply` writes the store directly and is not an API write.

Source: `modules/app/_chronicle/management.plan`,
`modules/app/_chronicle/management_sweep.plan`,
`modules/app/_chronicle/apiplane_esc.plan`.

## Enrolment

The management plane enrols with one request:

```http
POST /apis/nanocloud.io/v1/managementbindings/<binding>/enroll
Authorization: Bearer <grant>
Content-Type: application/json

{"apiVersion":"nanocloud.io/v1","kind":"Enrollment",
 "spec":{"clusterUID":"<cluster UID>","envelopeDigest":"sha256:<hex>"}}
```

The bearer credential is the grant, not a token, and it is never handed to
the token verifier. The request names exactly one offer key: the binding,
the grant, the cluster UID and the digest. The cluster claims that key in
one store step, conditional on the revision it read, so the offer is
answered and left spent at once, and every later claim of it finds nothing.
The management plane proves the UID and digest by naming them, and the
cluster's 201 proves that it holds the same pair, since it answered from an
offer keyed by exactly those values.

| Answer | When |
|---|---|
| 201, an `authentication.k8s.io/v1` TokenRequest for `nanocloud-management/<binding>`, audience `nanocloud`, an hour | the offer was there, and the grant is spent |
| 403 "enrollment refused: …" | a wrong grant, cluster UID or digest, a spent grant, another cluster UID after enrolment, or no such binding, all answered alike |
| 503 | the store could not decide; the grant is not spent, and the same request is the remedy |

The body is read inline, at most 512 bytes. A restart does not repeat
enrolment: the management plane keeps its credential and renews it. A lost
credential needs a new grant, written by the cluster's administrator.

Source: `modules/app/_chronicle/apiplane_admit.plan` (ENROLL),
`modules/app/_chronicle/apiplane.plan`, `modules/app/_chronicle/kube.rd`,
`modules/app/_chronicle/apiplane_reply.plan`.

## Authority epochs

A management plane acts under an authority epoch: a number its own consensus
advances whenever authority over the cluster moves, as on a new leader, a
failover or a restored backup. A writer that has lost authority and has not
noticed must not change the cluster. The management plane fences its own
writes; the cluster fences them too, so a stale writer is stopped even when
it skips its own fence.

Every write (POST, PUT, PATCH, DELETE) by a ManagementBinding's credential
names its epoch:

```http
Nanocloud-Authority-Epoch: <decimal, at most 18 digits>
```

The `fence` stage, between authentication and authorisation, compares it
with the epochs the cluster has committed for that credential:

| Write | Answer |
|---|---|
| no header | 403 Forbidden, naming the header |
| not a decimal number of at most 18 digits | 400 BadRequest |
| behind an epoch the cluster has committed | 409 Conflict, "stale authority epoch N: this cluster has committed epoch M" |
| equal to the newest committed epoch, or newer | admitted, to authorisation and admission as any request |
| the committed epochs cannot be read | 503 |

Reads are not fenced. A caller with no committed epoch, any identity that is
not a ManagementBinding's, is not fenced, and its header is ignored. A newer
header commits nothing.

Committed epochs are keys, one per epoch, and the committed epoch is the
greatest of them: a set that only grows, so two advances in flight cannot
take it back, and nothing lowers it. Two writers commit an epoch:

- the `mb_` chain, from the binding's `spec.authorityEpoch`, whenever the
  binding is written: by the installer, or by an administrator's edit;
- the binding's epoch path, below, which the management plane calls.

An edit that states a lower `spec.authorityEpoch` commits that lower epoch
beside the greater one, which still decides.

Source: `modules/app/_chronicle/apiplane_fence.plan`,
`modules/app/_chronicle/management.plan` (`d_epoch`).

## Renewing the credential

```http
POST /apis/nanocloud.io/v1/managementbindings/<binding>/epoch
Authorization: Bearer <the binding's token>
Nanocloud-Authority-Epoch: <E>

{}
```

The request commits `E` for the binding and answers 201 with a fresh
TokenRequest for its ServiceAccount, so the management plane renews its
credential under the epoch it holds, before the token expires. The path is
fenced by that binding's own committed epochs whoever calls it: an `E`
behind them is the 409 above, and an `E` equal to the newest is idempotent.
Only the binding's own credential, by
its ClusterRole's resource-named rule, or an administrator holding
`create` on `managementbindings/epoch` may call it, so one binding cannot
move another's epoch.

The management plane's side of the contract follows:

1. Make the envelope and boot the cluster with it; the installer writes the
   ManagementBinding.
2. Enrol with the grant, the cluster UID and the envelope digest, and keep
   the token.
3. Send `Nanocloud-Authority-Epoch` with its current epoch on every write.
   A 409 from the fence means its authority is stale: stop, re-read its own
   state, and do not retry under the same epoch.
4. When its epoch advances, post the new one to the epoch path before any
   write under it, and use the token it answers.
5. Renew by posting the current epoch to the same path.

Source: `modules/app/_chronicle/apiplane.plan` (the epoch path),
`modules/app/_chronicle/apiplane_fence.plan`.

## Customers' kubectl

A management plane that issues its customers' certificates can send their
kubectl straight to the cluster. The node's client CA bundle holds the
management plane's CA, and the API accepts a certificate that chains to it
beside bearer tokens on the same listener
([security.md](security.md#tls-at-the-edge)).

- A verified certificate authenticates as the User `peer:<hex>`, the
  SHA-256 of the leaf's raw public key, so the binding names the key and
  nothing the issuer wrote.
- Access is one RoleBinding or ClusterRoleBinding per credential, subject
  `{kind: User, name: peer:<hex>}`, written through the API like any other.
  The management plane needs `bind`, or the permissions it grants, to write
  it.
- Revocation is deleting the binding: the grant index drops its grants, and
  the next request is 403. A cluster the management plane cannot reach keeps
  serving the key until the management plane can reach it, or until the
  certificate expires.

Source: `packaging/debian/fluxor-controlplane.yaml` (`tls`),
`modules/app/_chronicle/apiplane.plan` (`d_ident`).

## Limits

- A deleted binding's committed epochs and spent offers are kept: a few
  bytes per binding name ever used.
- Superseding a grant is eventually consistent: until the sweep has run on
  the binding's change, the earlier, unspent offer can still enrol.
- `spec.rules` is the administrator's grant to the management plane. Rules
  that let it write ManagementBindings or RBAC objects do not let it widen
  its own: what it writes may grant only what it holds, unless it is also
  granted `escalate` and `bind`.

## Related documentation

- [security.md](security.md): the cluster's authority, client certificates
  and the escalation check
- [api.md](api.md): the request path the fence and enrolment sit on
- [resources.md](resources.md): the `nanocloud.io/v1` kinds, the
  ManagementBinding among them
