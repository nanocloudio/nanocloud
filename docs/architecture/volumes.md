# Volumes

This document describes how a Pod's volumes reach its containers: the
directories a node makes for a Pod, the claims it binds, and the encrypted
volume behind a PersistentVolumeClaim, from provisioning to crypto-erase.
[compatibility.md](compatibility.md) is normative for which volume fields
are honoured and which are refused; this document says how the honoured ones
work.

Every volume a container mounts becomes a bind row in the store, and a
sandbox starts only once it has one row for each volume it names. Where the
directory behind a row comes from is the difference between the kinds: the
Pod's own directory on its node, a directory a PersistentVolume names, or the
mount point of an encrypted volume attached to that node.

## How a volume reaches a container

`pod_resolve` turns each `volumeMount` into an entry in the Pod's node
record, `/pod-specs/<uid>`, by the kubelet's rules (`_shared/podres.rs`). The
volume chain reads the entries and writes one bind row per volume:

```text
/volume-binds/<uid>/<i> = <directory>:<mountPath>[:ro]
```

The chain's program (`volume.plan`) sorts each entry three ways:

- `<ns>/<claim>`: a PersistentVolumeClaim, read from its claim record,
  `/volumes/<ns>/<claim>`, which carries `path=<directory>` once the claim
  is bound;
- `/<path>`: a hostPath, which is its own directory and needs no read;
- `@…`: a volume of the Pod's own (emptyDir, ConfigMap, Secret, downward
  API, projected, a rendered file), which `volume_files` makes and answers
  with its directory.

A claim with no `path` yields no row, so the sandbox waits: its start counts
the rows against the volumes named. A Pod's volumes do not change after it
is created, so a row outlives only its Pod, and the chain prunes the rows of
a Pod whose record is gone. The workload connector mounts each row through
the `workload` contract's bind option; a graph-backed Pod has its rows lent
to it through the node's workload file layer, so a claim keeps its state for
a graph as it does for a process (see [runtimes.md](runtimes.md)).

The chain is woken by a change under `/volumes/`, `/configmaps/` or
`/secrets/`, so a claim that becomes bound, or a ConfigMap or Secret that
changes, prepares its volumes again.

Source: `modules/app/_chronicle/volume.plan`, `modules/app/_shared/podres.rs`,
`packaging/debian/fluxor-podlifecycle.yaml`.

## A Pod's own volumes

`volume_files` makes each volume a Pod brings rather than claims: a
directory of the Pod's own on its node,
`<mount root>/pods/<pod uid>/volumes/<volume>`, made once for the Pod
(whichever container asks first) and bound into every container that mounts
it. It decides nothing about Kubernetes; the spec it reads was resolved on
the control plane. It acts only through the volume provider's `host_mount`
contract (projections, modes, group ownership, removal) and spawns no tool.
A directory whose contents are what it last wrote is not written again.

| Volume | What the container sees |
|---|---|
| `emptyDir` | an empty directory, mode 0777, kept across the Pod's container restarts and removed with the Pod |
| `emptyDir`, `medium: Memory` | the same on a memory filesystem, bounded by `sizeLimit`, else by the Pod's memory limit when every container states one, else by the runtime's default |
| `configMap`, `secret` | each key a file (or only `items`, each at its `path`), mode `defaultMode` or the item's `mode`, 0644 unless stated, read-only |
| `downwardAPI` | `fieldRef` values, the labels and annotations maps, and `resourceFieldRef` values as files, read-only |
| `projected` | ConfigMap, Secret and downward-API sources in one directory, read-only |

A ConfigMap, Secret, downward-API or projected volume is written as one
projection in upstream's AtomicWriter layout: the files in a
`..<timestamp>` directory, `..data` naming it, and each top-level name a
link through `..data`. An update swaps `..data`, so a running container sees
the old set or the new one, never a mix. The workload provider follows a
link only while it stays beneath the volume. A Secret's projection, and
every projected volume, is on a memory filesystem; a downward-API volume is
on disk. A volume provider without `CAP_SYS_ADMIN` cannot mount a memory
filesystem: it writes the projection to disk and logs that once, and a
memory-backed emptyDir is not offered.

A ConfigMap or Secret that is missing and not `optional` (or an item whose
key is missing) prepares nothing, and the container waits until it exists.
A memory-backed emptyDir is bounded at 1 GiB on a node; a larger one is
refused when the Pod is resolved.

Every 30 s `volume_files` sweeps its root for Pods whose node record is gone
and removes each one's directory. Removal unmounts a Secret's memory
filesystem first and never crosses into a mounted volume.

`volume_files`, `mount_effect` and `volume_host` run on Linux nodes. Each
acts through the `host_mount` contract, which the Linux volume provider,
`linux_volume`, serves.

Source: `modules/app/volume_files/`, `modules/app/_shared/podres.rs`.

### fsGroup

With the Pod's `fsGroup` set, an emptyDir, a claim the Pod may write, and a
ConfigMap, Secret or projected volume are given that group before they are
bound: group-owned, setgid, with group read, write and search on writable
volumes and `0440` added on read-only ones. `fsGroupChangePolicy: Always`
walks the tree every time it is prepared; `OnRootMismatch` walks it only when
its root does not already match. A claim directory outside the mount root
is not given the group (`volume_files` logs that once), and its Pod does
not start ([Static PersistentVolumes](#static-persistentvolumes)). A volume
that could not be given its mode or group is not offered, and its container
waits.

The same groups are the container process's supplementary groups; see
[compatibility.md](compatibility.md).

Source: `modules/app/volume_files/manifest.toml` (`GROUP_TREE`),
`modules/app/_shared/podres.rs`.

### hostPath

A hostPath volume is its own directory, bound as it is. Two rules limit it:

- A namespace whose Pod Security label `pod-security.kubernetes.io/enforce`
  is `baseline` or `restricted` refuses it when the Pod is resolved, and the
  container is not run. It is the only Pod Security check nanocloud applies.
- The workload provider binds only from the places it mounts: the mount
  root, `/var/lib/nanocloud.io/mounts`, and the tree root image trees are
  built under, `/var/lib/nanocloud.io/image/trees`, which the privilege
  profile gives the runtime as `--mount-root` and `--tree-root`. Any other
  path fails the container's start.

Source: `modules/app/_shared/podres.rs` (`pr_host_path_forbidden`),
`packaging/debian/privilege-rooted.conf`,
`packaging/debian/privilege-user.conf`.

### A Pod's own storage

Every Pod's workload is a Fluxor owner of its own, with a storage root of
its own, keyed by the Pod's UID. The node's workload file layer keeps it on
the node's disk, so it survives a power cut, but it is ephemeral in
Kubernetes' sense: it is removed when the owner is released, and a Pod
deleted or rescheduled has a new UID and starts empty. The container's
`ephemeral-storage` limit is what the owner may hold in it. Data that must
outlive a Pod belongs in a PersistentVolumeClaim.

Source: `modules/app/workload_effect/mod.rs` (`STORAGE_OWN_ROOT`),
`packaging/debian/fluxor-podlifecycle.yaml` (`owner_fs`).

## Claims

A PersistentVolumeClaim reaches a Pod through its claim record,
`/volumes/<ns>/<claim>`, which has two forms:

| Form | Written by | Meaning |
|---|---|---|
| `path=<directory>;pv=<volume>` | `volume_static.plan`, for a statically provisioned PersistentVolume | bind this directory |
| `device=<dev>;fs=<type>[;mkfs=1]` | the attach chain of an encrypted volume, alone | mount this published block device, then bind its mount point |

`volume.plan` reads `path` alone, so the bind step never learns whether a
claim is a directory or an encrypted device. A device claim gains its `path`
only once the claim chain has mounted it ([The claim and the
mount](#the-claim-and-the-mount)).

A StatefulSet's `volumeClaimTemplates` give each ordinal its own claim,
`<template>-<pod>`, created once and kept across the Pod's recreations.

Source: `modules/app/_chronicle/volume_claim.plan`,
`modules/app/_shared/podres.rs` (`pr_sts_claim`).

### Static PersistentVolumes

`volume_static.plan` binds a pre-bound pair as upstream's binder does: a
PersistentVolume that names its claim (`spec.claimRef`), or a claim that
names its volume (`spec.volumeName`) when the volume names no other claim. A
volume whose source is a directory on the node, `hostPath` or `local`,
becomes the claim's record, `path=<dir>;pv=<volume>`, and the claim's status
says Bound. The directory must be beneath the mount root,
`/var/lib/nanocloud.io/mounts`, since the workload provider binds only from
the places it mounts ([hostPath](#hostpath)): a volume naming another path
still binds, and its Pods fail to start. The record is written and never
withdrawn by this chain: a volume deleted from under a claim leaves the
claim bound to it, as upstream leaves a claim Bound to a volume that is gone
until the claim is deleted.

Source: `modules/app/_chronicle/volume_static.plan`,
`packaging/debian/fluxor-controlplane.yaml`.

## Encrypted volumes

An encrypted volume is a loam volume whose blocks `crypt_block` seals under
a volume key that exists only inside a node. The key is generated in the
provisioning node's key vault, split into recovery shares and destroyed
there; afterwards it is rebuilt only inside the `crypt_block` of the node a
Pod runs on, from a share set kagi releases for that one attachment. A claim
whose StorageClass names the provisioner `encrypted.loam.nanocloud.io` gets
one.

Nanocloud provisions the volume, attaches it to the node a consuming Pod
runs on, keeps the attachment alive and takes it away again. It also
changes which node may attach it, rotates its key, snapshots it and restores
it into a clone, recovers it through the recovery authority, and erases it.
Each of these is a chain over one store record per claim, and every side
effect is a typed request and a typed answer. Chronicle carries phases,
identifiers, fence tokens and deadlines. It never carries block data, key
material, recovery shares or an attachment's share set.

<p align="center">
  <img src="../diagrams/volume-lifecycle.svg"
       alt="Five lifecycle stages in order, provision, attach, renew, detach and erase, each of which writes its next step to the store before acting and records the typed outcome after. Each stage sends typed effects to the control plane's effectors (the kagi and loam connectors) or to the node's (volume_host, which runs the volume subgraph of loam_volume, crypt_block and nbd_serve, and mount_effect, both through the Linux volume provider). A volume_relay on each side carries effects between control plane and node through the store."
       width="920">
</p>

The chains, one program each:

| Program | What it holds |
|---|---|
| `volume_provision.plan` | PVC and StorageClass to a provision record, and the provision steps |
| `volume_attach.plan` | the attach steps and renewal |
| `volume_attach_epoch.plan` | an attachment's second key epoch during a rotation, and the clone device guard |
| `volume_detach.plan` | ordered teardown: detach, crypto-erase, and the cleanup of every failed or expired attach |
| `volume_claim.plan` | the device claim and the mount effect |
| `volume_grant.plan` | grant rotation, device replacement and revocation |
| `volume_rotate.plan` | data-key rotation, `vt_prepare` and `vt_migrate` |
| `volume_snapshot.plan` | snapshot, retention and restore into a clone |
| `volume_recovery.plan` | recovery-authority use, `vr_recover` and `vr_unwind` |
| `volume_delete.plan` | secure deletion (`ve_step`) and retention expiry (`ve_retain`) |
| `volume_effect.plan` | the seam of provision, attach and detach: `act` (phase to request) and `record` (outcome to record) |
| `volume_key_effect.plan` | the seam of grant, rotation, the second epoch and crypto-erase |
| `volume_data_effect.plan` | the seam of snapshot, recovery and deletion |
| `volume_route.plan` | which chain an effect's outcome belongs to |
| `volume_records.plan` | the record effects: the store writes the chains ask for |

Source: `modules/app/_chronicle/volume_*.plan`.

### Records

| Record | Opened by | Holds |
|---|---|---|
| `/volume-provisions/<ns>/<pvc>` | `vp_open`, when the class's provisioner is `encrypted.loam.nanocloud.io` | the class policy `custody fs tier lifetime size access`; `device`, the first consumer's node; results `vol set grant vek`; `reason` |
| `/volume-attachments/<ns>/<pvc>` | `VOLUME_PERSIST`, or `CLONE_PERSIST` for a clone | the identity `vol fs grant access set fresh`; the scheduler's `desired device`; `fence lease_exp exp inst dev ready`; `reason note`; `erase`; `retain` |
| `/volume-keys/<ns>/<pvc>` | `VOLUME_PERSIST` (`kvol=<vol>;epoch=1`), `CLONE_PERSIST`, rotation's `KEY_EPOCHS` | `kvol`, the kagi key resource; `epoch`, the epoch the volume is sealed under; `next`, the epoch a rotation is introducing |
| `/volumes/<ns>/<pvc>` | `CLAIM_PUT`, in the attach chain | the device claim and the mount state |
| `/volume-grants/<ns>/<pvc>` | an operator | `op` (rotate, replace or revoke), `custody tier lifetime`, `new`, `evict`, `actor` |
| `/volume-rotations/<ns>/<pvc>` | an operator, or `ROTATION_REQUEST` from an eviction | `why actor`, `from to set vek`, progress `cstate cursor`, `pins` |
| `/volume-snapshots/<ns>/<pvc>/<snap>` | an operator, or the VolumeSnapshot controller | `desired retain restore restored`, `root elo ehi kvol clone` |
| `/volume-recoveries/<ns>/<pvc>` | an operator | `actor approver device ttl`, `ticket inst fence ready custodians` |
| `/volume-deletions/<ns>/<pvc>` | an operator, the PersistentVolume's reclaim, or `ve_retain` | `why actor pins erased` |
| `/volume-audit/<ns>/<pvc>/<ms>-<cid>` | `AUDIT` | `event actor approver device at` |

`device` names a node by its kagi device identity. Every lifecycle record
except the claim and the audit entry also carries `phase out at tries wake
reason note`.

Source: `modules/app/_chronicle/volume_records.plan`,
`modules/app/_chronicle/volume_attach.plan`.

### Write-ahead steps

Every step is write-ahead. The chain's step decision MERGEs the next `phase`
into its own record, clears `out`, and stamps `at` and `wake`. Only the
store's acceptance of that MERGE lets `act` issue the phase's effect, and
nothing else issues one. `record` writes the answer back as
`out=<phase>:<code>` with that phase's results, so the record always says
which step is in flight, which one answered, and how.

A result field is written only by the phase that produces it, so a stale
answer from an earlier phase cannot plant a handle the record never asked
for. Every effect is idempotent for (claim, phase), so a level-triggered
re-emission or a re-drive never doubles one. An unanswered step is asked
again after 30 s, at most five times, and the record then takes
`reason=exhausted:<phase>`. The source wakes the chain at `wake`, so a
deadline needs no clock of the chain's own.

Source: `modules/app/_chronicle/volume_effect.plan`.

### Provision

A claim's StorageClass gives the policy:

| StorageClass field | Meaning |
|---|---|
| `provisioner` | `encrypted.loam.nanocloud.io`; any other class is not this chain's |
| `parameters.custody` | `possession` or `hardware`: the custody kagi's grant demands of a node |
| `parameters.fsType` | `ext4` or `xfs` |
| `parameters.minTier` | the minimum device tier of the grant |
| `parameters.lifetimeSeconds` | the attachment handle's lifetime, 1 s to 24 h |

The size is the claim's `spec.resources.requests.storage`, and its access
mode must be `ReadWriteOnce` or `ReadWriteOncePod`. Anything else fails the
record with `policy_invalid` before a step runs.

| Step | Effect | Result |
|---|---|---|
| `p_create` | `LOAM_CREATE` | the loam volume, `vol` |
| `p_authorise` | `KAGI_CREATE` | kagi authorises the key policy at epoch 1 |
| `p_split` | `VAULT_SPLIT` | the provisioning vault generates the volume key and seals one recovery share to each of three custodians |
| `p_recordset` | `KAGI_RECORD_SET` | kagi records the recovery set, `set` |
| `p_vekdrop` | `VAULT_DESTROY` | the provisioning vault destroys its handle; from here only two custodians together can rebuild the key |
| (wait) | none | WaitForFirstConsumer: until `device` names the node the claim's first consumer was scheduled to |
| `p_grant` | `KAGI_GRANT` | the grant to that node's device, `grant` |
| `p_persist` | `VOLUME_PERSIST` | the volume's identity opens its attachment record |
| `p_bind` | `PV_BIND` | the PersistentVolume `pvc-<ns>-<pvc>`, bound to the claim |

The scheduler writes `device` when it binds the claim's first consumer. No
step creates a durable recipient envelope for any node: a node receives the
key only as a fresh two-share set, once per attachment. If a later step fails
while the provisioning vault still holds the key, `p_vekdrop` runs first and
is retried until it answers; the record then goes to `failed` with its
reason.

Source: `modules/app/_chronicle/volume_provision.plan`.

### Attach

The attach chain owns an attachment record while `desired=attached` and no
`reason` is set. The scheduler writes `desired` and `device`: attached on the
node a Pod mounting the claim is bound to, detached once none is. Every kagi
release and renewal names the key record's epoch and key resource. A clone
never moves its source's grant: scheduled to a device other than the one the
grant names, it is refused `shared_key_device` before anything is acquired.

| Phase | Effect | Success |
|---|---|---|
| (start) | none | `device` and `vol` present, and access single-writer; otherwise `reason=access_mode` |
| `granting` | `KAGI_REPLACE` | only when the grant names another device |
| `leasing` | `LEASE_ACQUIRE` | loam's writer lease, `fence` and `lease_exp`; another holder answers `held` |
| `instantiating` | `GRAPH_START` | `inst`: the volume subgraph under that fence, quiesced, with nothing consuming it yet |
| `recipient` | `RECIPIENT` | `crypt_block` announced a fresh recipient key |
| `releasing` | `KAGI_RELEASE` | kagi's release against the node's proof over recipient, volume, fence and nonce; `exp` is the handle's expiry |
| `unlocking` | `BUNDLE_DELIVER` | the share set on `crypt_block`'s shares input; `ready` once it rebuilt the key |
| `e_recipient`, `e_releasing`, `e_unlocking` | `CB_RECIPIENT`, `KAGI_RELEASE`, `CB_BUNDLE` | only with `next` set: the second epoch's key, so the instance holds every key its units use before anything is published |
| `publishing` | `NBD_START` | `nbd_serve` over `crypt_block`, attached as `dev` |
| `claiming` | `CLAIM_PUT` | the claim `device=<dev>;fs=<fs>[;mkfs=1]` |
| `mounting` | the mount effect | `mounted`; any failed mount state becomes `reason=mount:<state>` |
| `renew_lease` | `LEASE_RENEW` | the lease confirmed before serving |
| `attached` | none | served, and renewing |
| `renew_grant` | `KAGI_RENEW` | the same device and fence, proven again |

The volume subgraph is staged by `volume_host` as a workload under an owner
of its own: `tls`, `loam_volume`, `crypt_block` in attach mode (`format`
only while the volume is `fresh`) and `nbd_serve`. `loam_volume` dials
loam's admin gate under the node's certificate, presents the node's loam
capability, and holds the lease the chain acquired, at its fence. The share
set kagi's release carries stays inside `volume_host` and is spent on
`crypt_block`; it never leaves the node. A share set for another recipient
or volume is answered `eacces`, and one for an epoch the instance has
already retired `stale`.

Source: `modules/app/_chronicle/volume_attach.plan`,
`modules/app/_chronicle/volume_attach_epoch.plan`,
`modules/app/volume_host/`, `modules/app/_shared/volume_graph.rs`.

### Renewal

Renewal runs over two deadlines. The lease is renewed 20 s before
`lease_exp`, and the grant is proven again 60 s before `exp`. Lease renewal
comes first, so a kagi outage cannot starve it. A service that is
unavailable is retried every 5 s on whatever grace is left. The attachment
is forced into teardown when:

| Condition | Reason |
|---|---|
| `lease_exp` less than 3 s away | `lease_expiring`: the device is quiesced while the lease is still this node's |
| the lease passed to another holder | `lease_lost` |
| `exp` reached | `attachment_expired` |
| kagi refuses the renewal | `grant_revoked`, final |
| kagi answers that the lease fence changed, the attachment expired, or a newer attachment superseded it | `renew_grant:fence_changed`, `:expired` or `:conflict`: detach, then attach again |
| the claim is not mounted | `mount_lost` |

Source: `modules/app/_chronicle/volume_attach.plan`.

### The claim and the mount

The claim chain mounts a device claim and adds what it learned to the claim
record:

| Field | Value |
|---|---|
| `mount` | `mounting`, `mounted`, `fsck_failed`, `format_failed`, `mount_failed`, `denied`, `invalid`, `refused`, `unmount`, `unmounting`, `unmounted` or `busy` |
| `dir` | where it is mounted, `<mount root>/<ns>/<pvc>` |
| `path` | the same directory, present only while mounted |
| `code`, `at` | the last exit status, and when the state was entered |

It checks a claim in this order:

| Claim | Result |
|---|---|
| no `device`, no `fs` | a path claim, left to `volume.plan` |
| `fs` without `device` | `invalid` |
| `fs` other than `ext4` or `xfs` | `invalid` |
| `device` other than the `dev` the attachment record published | `refused`, looked at again once they match |
| `device` with a `path` it did not get from the mount effect | `invalid` |
| otherwise | mounted |

`vc_claim` records the next state as a REPLACE conditional on the revision
it read, so a stale emission cannot recreate a claim detach has withdrawn.
`vc_act` issues the request only once the store took that write. The
actuator, `mount_effect`, answers raw facts, and `vc_done` maps them:

| Request | `mount_effect` runs | Raw result | Typed outcome |
|---|---|---|---|
| `MOUNT` | nothing, without the mount privilege or for a device the provider's policy refuses | `priv = 0` | `denied` |
| `MOUNT` | with `mkfs=1`, `MKFS` of the filesystem; over an existing signature it checks instead | `mkfs` above 0 | `format_failed` |
| `MOUNT` | otherwise `FSCK` | `fsck` 4 or above | `fsck_failed` |
| `MOUNT` | then a `nodev,nosuid` mount at `<mount root>/<claim>` | `code` not 0, or no `dir` | `mount_failed` |
| `MOUNT` | all of it | mounted | `mounted`, with `dir` and `path` in the same write and `mkfs` cleared |
| `UNMOUNT` | an unmount of the claim's directory, when it is a mount point | `was = 0` | `unmounted` |
| `UNMOUNT` | the same | `priv = 0` or `code` not 0 | `busy` |

fsck statuses 0, 1 and 2 are a clean or repaired filesystem and the mount
goes on. A mount, check or make runs across steps and is asked again rather
than waited on, for up to 15 minutes.

The device operations are the Linux volume provider's: it holds the
privilege to mount, runs the device tools itself by path on a device beneath
`/dev`, and refuses (`DENIED`) a network block device the node graph does not
declare a node volume. Two rules stand in front of the actuator:

- A device reaches it only when the attachment record for the same claim
  published exactly that device, so nothing but the attach chain can point it
  at a block device.
- An unmount it could not perform is `busy`, never `unmounted`, so detach
  never goes past a filesystem that may still be mounted.

Source: `modules/app/_chronicle/volume_claim.plan`,
`modules/app/mount_effect/`.

### Detach

The detach chain owns an attachment record whenever `desired` is not
`attached` or a `reason` is set, which is exactly when attach does not, so
the two never both write one record. It waits for an in-flight mount step
to answer, and for an in-flight attach step up to the step timeout. It then
releases only what the record says is held, one step at a time, in this
order:

| Order | Phase | Effect | Held when |
|---|---|---|---|
| 1 | `d_unmount` | `UNMOUNT_REQ`: the mount effect withdraws `path`, then unmounts | a claim the mount effect has not settled as unmounted |
| 2 | `d_flush` | `FLUSH`: `nbd_serve`, `crypt_block`'s journal and the loam commit | `ready` |
| 3 | `d_unclaim` | `CLAIM_DELETE` | the claim exists |
| 4 | `d_unpublish` | `NBD_STOP` | `dev` |
| 5 | `d_erase` | `CB_ERASE`: `crypt_block`'s crypto-erase, every key destroyed and its superblocks zeroed | `erase=1` and `inst` |
| 6 | `d_destroy` | `GRAPH_DESTROY`: the instance, and with it `crypt_block`'s key handles | `inst` |
| 7 | `d_release` | `LEASE_RELEASE` | `fence` |

The record then ends `detached` when that was asked, `idle` for a retryable
reason (attached again after 5 s), and `failed` otherwise. Releasing the
writer lease before the device is quiesced would allow two writers, and
destroying the handles before the flush would make recovery ambiguous. Two
steps can fail without blocking the order:

- A flush that fails five times is recorded (`note=flush_failed`) and passed.
  The committed root is intact, and what was staged since the last commit is
  lost.
- A lease loam cannot be reached to release is recorded
  (`note=lease_lapses`) and lapses at its TTL.

An unmount is never passed. While it is blocked the record carries
`note=unmount_blocked` and the unmount is asked again every 5 s; the lease is
not renewed meanwhile, and `loam_volume` refuses every write once it lapses.

These reasons are retryable: `leasing:held`, `lease_lost`, `lease_expiring`,
`attachment_expired`, `renew_grant:fence_changed`, `renew_grant:expired`,
`renew_grant:conflict`, `device_replaced`, and `exhausted:` followed by
`granting`, `leasing`, `instantiating`, `recipient`, `releasing`,
`unlocking`, `publishing`, `claiming`, `e_recipient`, `e_releasing` or
`e_unlocking`. Every other reason ends `failed`, including
`exhausted:mounting`, `exhausted:renew_lease` and `exhausted:renew_grant`,
and is left for an operator. A volume being deleted (`reason=deleting`)
always ends `failed` with its reason kept, so nothing attaches it again.

Source: `modules/app/_chronicle/volume_detach.plan`.

### Grant rotation and device replacement

None of these rewrites data: the volume key stays, and only which node may
be issued a fresh share set changes.

| `op` | Steps |
|---|---|
| rotate | `g_rotate`, `KAGI_ROTATE_GRANT`: the same device under a new policy; the live attachment carries on and its next renewal is decided under the new policy |
| replace | `g_wait` until the scheduler stops asking for the old device; `g_detach`, `ATT_DETACH` (`device_replaced`), only if attached there; `g_quiesce` until nothing is attached; `g_replace`, `KAGI_REPLACE`; `g_grant`, `ATT_GRANT`, so attach does not move it back |
| revoke | `g_revoke`, `KAGI_REVOKE`, first: no share set or renewal is issued from here; then `g_detach` (`grant_revoked`, final) and `g_quiesce` |
| `evict=1` | then `g_evict`, `ROTATION_REQUEST`: a node that may have kept key material is evicted only by a new key |

Revocation cannot reach back into a node that already holds a handle, so it
is kagi first and the detach order after. A clone shares its source's key
resource and grant, so it is refused `shared_key`: the source's grant is the
one to change.

Source: `modules/app/_chronicle/volume_grant.plan`.

### Data-key rotation

One record runs the rotation's persisted state machine. `vt_prepare` owns
the phases up to PREPARED and `vt_migrate` the rest, and the two never both
write.

| Phase | Effect | State |
|---|---|---|
| `r_kagi` | `KAGI_ROTATE_KEY`: epoch `to`, while kagi keeps admitting `from` | |
| `r_split` | `VAULT_SPLIT`: the provisioning vault makes the `to` key and seals a share to each custodian | |
| `r_recordset` | `KAGI_RECORD_SET`: the new recovery set | |
| `r_vekdrop` | `VAULT_DESTROY` | PREPARED |
| `r_mark` | `KEY_EPOCHS` `next=to`, before `crypt_block` hears of `to` | |
| `r_wait` | none, until attached: the migration runs in the attached `crypt_block` | |
| `r_probe` | `CB_STATUS` every 5 s: the state toward `to` and the cursor, recorded as `cstate cursor` | |
| `r_recipient`, `r_release`, `r_deliver` | `CB_RECIPIENT`, `KAGI_RELEASE`, `CB_BUNDLE`, when the probe says `none` | ACTIVE, MIGRATING and RETIRING, run by `crypt_block` resumably |
| `r_steady` | `KEY_EPOCHS` `epoch=to`, `next` cleared: attachments need and renew only `to` | steady |
| `r_pins`, `r_pinned` | `EPOCH_PINS`: retained snapshots and live clones that need `from`; while any, rescanned every 30 s | |
| `r_retire` | `KAGI_RETIRE_EPOCH`: `from`'s custody set destroyed, audited | RETIRED |

Retirement needs two proofs: `crypt_block`'s that no live unit needs `from`,
and this chain's that no retained snapshot or clone does. Destroying a key a
snapshot still needs would be data loss, not crypto-erasure.

`next` is recorded before `crypt_block` sees the new epoch and cleared only
after it is steady. Any attachment in between, including the re-attach after
a node crash at any rotation state, takes both keys before it publishes, and
`crypt_block` resumes from its superblock. A crash after steady but before
`r_steady` delivers `from` first; `crypt_block` answers `stale`, and `to`
follows.

Before kagi rotates, a refusal ends the record with nothing held. After it,
a failure is retried and never abandoned: a lost answer is re-driven, a
failed split is split again, and a set kagi will not record costs the new key
and a fresh split. A key the provisioning vault holds when the record fails
is destroyed first. A clone cannot rotate its shared key (`shared_key`), a
rotation waits for the previous one to retire (`rotation_in_progress`), and
a volume whose identity is deleted ends its rotation (`volume_deleted`).

Source: `modules/app/_chronicle/volume_rotate.plan`.

### Snapshot and restore

One record per snapshot, keyed `<ns>/<pvc>/<snap>`, reads its volume's
records at the key's parent.

| Phase | Effect | What happens |
|---|---|---|
| (open) | none | the pin, write-ahead: `elo..ehi` is set to the key record's epochs (both, during a rotation) before anything is captured |
| `s_flush` | `FLUSH` | only if attached, so the committed root holds what was acknowledged |
| `s_capture` | `LOAM_SNAPSHOT` | one bind of the committed root under the snapshot root; the answer carries the snapshot's manifest, `root` |
| `retained` | none | held until `desired=deleted` or `retain` passes |
| `s_clone`, `s_identity` | `LOAM_RESTORE`, `CLONE_PERSIST` | with `restore=<ns>/<pvc>`: a clone (no bytes move), with the source's identity and a key record `kvol=<source>`, `epoch=elo`, `next=ehi` |
| `s_drop` | `LOAM_SNAP_DELETE` | the pin is released only once loam answers |

`LOAM_SNAPSHOT` answers the manifest alone, not the epochs the root's units
use: loam cannot read them without the key. The pin therefore stays at the
key record's epochs, which is conservative: a blank answer never releases an
epoch the snapshot may need. The attach chain attaches a clone under exactly
`elo..ehi`.

A retained snapshot keeps every epoch in `elo..ehi` from being retired and
its volume's keys from being erased. A clone shares its source's key
resource, so it pins the same way until it is deleted. A volume being
deleted takes no new snapshot. Snapshots are crash-consistent: the
filesystem is not frozen.

Source: `modules/app/_chronicle/volume_snapshot.plan`,
`modules/app/_chronicle/volume_data_effect.plan`,
`modules/app/loam_effect/manifest.toml`.

### The recovery authority

Recovery rebuilds a volume key on a fresh node when the grant path cannot,
under stronger admission than an attach. Before anything runs, the record
must name an `actor` and a different `approver`; the volume itself, not a
clone; no rotation in flight, since a ticket names one epoch; nothing
attached; a `device` other than the one the grant names; and a `ttl` of 1 to
3600 s.

| Phase | Effect |
|---|---|
| `rc_audit` | `AUDIT`: the authorisation, recorded first |
| `rc_ticket` | `KAGI_RECOVERY_AUTHORISE`: one ticket for this epoch and device |
| `rc_lease`, `rc_start`, `rc_recipient` | the lease, a quiesced instance on the recovering node and its recipient, held by the owner `rc:<claim>` |
| `rc_recover` | `KAGI_RECOVER`: kagi spends the ticket and two custodians unwrap their shares to that recipient; fewer than two is `rc_recover:custodians` |
| `rc_unlock` | `BUNDLE_DELIVER`: `crypt_block` rebuilds the key and verifies the superblock under it |
| `rc_regrant` | `KAGI_REGRANT`: the grant names the recovered node in place of the one it named, or is granted afresh when it was revoked |
| `vr_unwind` | `rc_flush`, `rc_destroy` and `rc_release` in the detach order, then `rc_grant` (`ATT_GRANT`) on success: the ordinary attach serves the volume from there |

No single custodian, record, control plane or kagi can rebuild the key: two
custodians wrap to a recipient only the recovering node's instance holds.
Any refusal unwinds the same way and ends `failed`, and a spent ticket is
never accepted again.

Source: `modules/app/_chronicle/volume_recovery.plan`.

### Secure deletion and retention

| Phase | Effect |
|---|---|
| `x_pins`, `x_blocked` | `EPOCH_PINS`: a retained snapshot or live clone that needs the keys holds the deletion, rescanned every 30 s (`note=snapshot_retained`) |
| `x_quiesce`, `x_wait` | `ATT_DETACH` with `reason=deleting` and `erase=1`: detach runs its order with `d_erase` before the instance goes; then wait until nothing is held |
| `x_kagi` | `KAGI_ERASE`: every epoch retired and every recovery set destroyed as of the epoch the pin scan covered, and the grant revoked (not for a clone) |
| `x_loam` | `LOAM_DELETE`: the volume unbound under a lease; loam reclaims its storage |
| `x_forget` | `VOLUME_FORGET`: the identity, the key record and the PersistentVolume |

Nothing is destroyed before the device is quiesced, keys go before
ciphertext, and keys go only when nothing needs them, so a crash part-way
has already left nothing readable. Once begun, a deletion is never
abandoned: every step is asked again until it answers. `erased=keys` claims
crypto-erasure; a clone's deletion is `erased=shared_key`, because its keys
are its source's.

`ve_retain` reads each attachment's own `retain` deadline and creates a
deletion (`why=retention`) for an unattached volume past it. A snapshot's
retention is the snapshot chain's.

Source: `modules/app/_chronicle/volume_delete.plan`.

### Placement across nodes

The volumes stack is part of the node graphs. On the control plane it runs
provision, grant, rotation, snapshot, recovery, deletion and retention,
with kagi's storage-key service, its custodians, and the kagi and loam
connectors. On a Linux node that runs Pods it runs attach, the second epoch,
detach and the claim chain over the attachments whose `device` is that
node's own kagi device identity, with `volume_host`, `mount_effect` and a
`loam_effect` for the node's own leases (a loam lease belongs to the
certificate that took it, so the node that writes must hold its own).

An effect only the other side can answer is relayed through the store by
`volume_relay`, one instance on each side:

| Direction | Effects | Request key |
|---|---|---|
| control plane to node | `volume_host`'s: the instance, recipient, share set, NBD, flush, `crypt_block` control, and kagi release, renew and recover under the node's device key | `/~node/<node>/volume-ops/<id>`, which the node's store names `/volume-ops/<id>` |
| node to control plane | `kagi_storage_effect`'s: grants, keys, epochs, and the vault's split and destroy | `/volume-asks/<id>` |

A request is `req=<the effect record, hex>`. The side it is addressed to
runs it through its own effectors and appends `;out=<the outcome record,
hex>` while the request stands; the issuing relay answers its chain with that
outcome and withdraws the request. A request unanswered for the relay's
timeout is withdrawn unanswered, and the chain's own phase timeout re-drives
it, which is safe because every effect is idempotent for (claim, phase). A
request goes to the node its effect names (the device argument of
`GRAPH_START`, `KAGI_RELEASE`, `KAGI_RENEW` and `KAGI_RECOVER`), else the
device its carry names, else the claim attachment's `device`; one that names
no node is dropped for the chain's timeout to answer.

Source: `modules/app/volume_relay/`, `modules/app/_shared/volume_relay.rs`.

### The typed-effect seam

A request is one Chronicle record:
`1 cid · 2 op · 3 key (the claim) · 4..8 a1..a5 · 9 n1 · 10 n2 · 254 carry`.

The seam of provision, attach and detach (`volume_effect.plan`):

| op | Effect | Arguments |
|---|---|---|
| 1, 2, 3 | `LEASE_ACQUIRE`, `LEASE_RENEW`, `LEASE_RELEASE` | vol; fence |
| 10 | `GRAPH_START` | vol, fresh, a5 `recovery`; fence |
| 11, 12, 13 | `RECIPIENT`, `BUNDLE_DELIVER`, `NBD_START` | inst |
| 14, 15, 16 | `FLUSH`, `NBD_STOP`, `GRAPH_DESTROY` | inst, and dev for `NBD_STOP` |
| 20, 21 | `KAGI_GRANT`, `KAGI_REPLACE` | vol, device, custody, tier, lifetime; old device, new device, vol |
| 22, 23 | `KAGI_RELEASE`, `KAGI_RENEW` | inst, vol, device, epoch, key resource; fence |
| 24, 25 | `KAGI_CREATE`, `KAGI_RECORD_SET` | vol, tenant, custody, tier, lifetime; vol |
| 30, 31, 32 | `LOAM_CREATE`, `VAULT_SPLIT`, `VAULT_DESTROY` | tenant, pvc, size; vol; vol |
| 40, 41, 42 | `CLAIM_PUT`, `CLAIM_DELETE`, `UNMOUNT_REQ` | dev, fs, fresh; none; none |
| 43, 44 | `VOLUME_PERSIST`, `PV_BIND` | vol, fs, device, access, set; tenant, pvc, vol, size, access |

The seams of the other chains (`volume_key_effect.plan`,
`volume_data_effect.plan`):

| op | Effect | Arguments and result |
|---|---|---|
| 60, 61 | `KAGI_ROTATE_GRANT`, `KAGI_REVOKE` | vol, device, custody, actor, tier, lifetime; vol, actor |
| 62, 63, 64 | `ATT_DETACH`, `ATT_GRANT`, `ROTATION_REQUEST` | reason, erase; device; why, actor |
| 65 | `KAGI_ROTATE_KEY` | vol, from, actor, answering r1, the new epoch |
| 66 | `KEY_EPOCHS` | epoch, next |
| 67, 68, 69 | `CB_STATUS`, `CB_RECIPIENT`, `CB_BUNDLE` | inst, epoch; `CB_STATUS` answers r1, the state, and n, the cursor |
| 70, 71, 72 | `EPOCH_PINS`, `KAGI_RETIRE_EPOCH`, `CB_ERASE` | key resource, epoch (`0` for any), claim, answering n; vol, epoch, actor; inst |
| 73, 74, 75, 76 | `LOAM_SNAPSHOT`, `LOAM_RESTORE`, `CLONE_PERSIST`, `LOAM_SNAP_DELETE` | vol, snapshot, answering r1, the manifest; manifest, target, answering r1, the clone; clone, key resource, elo, ehi, snapshot; snapshot |
| 77, 78, 79, 80 | `AUDIT`, `KAGI_RECOVERY_AUTHORISE`, `KAGI_RECOVER`, `KAGI_REGRANT` | event, actor, approver, device; vol, epoch, device, actor, ttl, answering r1, the ticket; inst, vol, device, epoch, ticket, fence, answering n, the custodians; vol, device, actor, the device the grant names |
| 81, 82, 83 | `KAGI_ERASE`, `LOAM_DELETE`, `VOLUME_FORGET` | vol, actor, the epoch the pin scan covered; vol; none |

`VAULT_SPLIT`, `VAULT_DESTROY` and `KAGI_RECORD_SET` take the epoch as a2.
Lease and graph requests whose a5 is `recovery` are held by the owner
`rc:<claim>`.

The outcome is `1 cid · 2 op · 3 key · 4 code · 5 fence · 6 lease_exp · 7 exp
· 8 inst · 9 dev · 10 vol · 11 set · 12 grant · 13 n · 14 r1 · 15 r2 · 16 r3
· 254 carry`, every field present. `lease_exp` and `exp` are on the node's
monotonic clock. The codes are `ok`, `ready`, `held`, `lost`, `refused`,
`eacces`, `stale`, `custodians`, `fence_changed`, `expired`, `conflict`,
`failed` and `unavailable`.

Each effector answers its own ops and drops the rest unanswered, so every
effect can go to every effector:

| Effector | Ops | Where |
|---|---|---|
| `loam_effect` | 1 to 3, 30, 73, 74, 76, 82 | both sides: a node's leases, the control plane's creates, snapshots and deletes |
| `kagi_storage_effect` | 20, 21, 24, 25, 31, 32, 60, 61, 65, 71, 78, 80, 81 | the control plane, wired to kagi's storage-key service inside its graph |
| `volume_host` | 10 to 16, 22, 23, 67 to 69, 72, 79 | a Linux node that runs Pods |
| the records chain | 40 to 44, 62 to 64, 66, 70, 75, 77, 83 | beside the chains whose records it writes |

Every effector answers every request it takes, with all sixteen fields. An
effect that fails holds nothing new, because the effector undoes its own
partial work before answering. Each effector runs one effect at a time, and
one unanswered for its timeout is answered `unavailable`. The recipient key
and the share set never leave `volume_host`.

Source: `modules/app/_chronicle/volume_effect.plan`,
`modules/app/_chronicle/volume_key_effect.plan`,
`modules/app/_chronicle/volume_data_effect.plan`,
`modules/app/loam_effect/manifest.toml`,
`modules/app/kagi_storage_effect/manifest.toml`,
`modules/app/volume_host/manifest.toml`.

### Graph shape

Each lifecycle chain is the same sequence of stages:

- `<x>_src`: a `store_source` over the chain's record prefix, flat, with
  `now` and `due: wake`, reading related records by the same key;
- the step decision, a `decision` running the chain's program (attach has
  three, `va_attach`, `va_epoch` and `va_detach`; rotation two; recovery
  two);
- `<x>_store`: a `store_effect` that makes the step's MERGE;
- `<x>_act`: a `decision` that turns the store's acceptance into the effect,
  onto the effect bus every effector reads;
- `<x>_route`: a `decision` (`volume_route.plan`) that passes an outcome
  whose phase is one of the chain's, and drops every other;
- `<x>_record`: a `decision` that turns the outcome into the record's MERGE;
- `<x>_out`: a `store_effect` that makes it.

The effectors are shared, and each answers on one output, so an outcome
must reach the one chain that asked: a phase names exactly one chain and one
seam, so exactly one route passes each outcome. The attach source reads
`/volume-attachments/` with `related: "/volumes/:mount,device;/volume-keys/:kvol,epoch,next"`
and `where: "device=<this node's device>"`, and its step feeds two seams,
`va_vx_act` and `va_vk_act`, each with its own route and record. A
snapshot's related records are at its key's parent
(`/volume-attachments/^1`), and rotation reads the attachment's `fence#` as
an integer.

The record effects are a chain on the effect bus, not an effector module:
`vw_s1`, `vw_s2` and `vw_s3`, three `store_effect` stages, then `vw_answer`,
a `decision` that answers the outcome. Each stage's program builds its store
call from the record before it. A merge is conditional on the revision the
stage before read, so it never recreates a record another chain removed.
`EPOCH_PINS` is two filtered counts whose predicates run over each snapshot
and key record; a child that cannot be read or decided fails the count
rather than shortening it. `AUDIT` keys its record by the wall clock
`store_effect` hands the stage and the effect's cid.

The claim chain is `vc_src` (a `store_source` over `/volumes/`, related
`/volume-attachments/:dev`), `vc_claim`, `vc_store`, `vc_act`,
`mount_effect`, `vc_done` and `vc_out`.

Source: `packaging/debian/fluxor-volumes.yaml`,
`modules/app/_chronicle/volume_route.plan`,
`modules/app/_chronicle/volume_records.plan`.

### Limits

| Name | Value |
|---|---|
| step timeout, retries | 30 s, 5 |
| teardown and renewal retry | 5 s |
| lease renewed ahead, grace | 20 s, 3 s |
| loam lease asked for | 30 s |
| grant renewed ahead | 60 s |
| mount, check or make | 15 min |
| attachment lifetime | 1 s to 86 400 s |
| rotation progress probe | 5 s |
| pin rescan, rotation and deletion | 30 s |
| recovery ticket | 1 s to 3600 s |
| recovery shares, needed to rebuild | 3, 2 |
| memory-backed emptyDir | 1 GiB |
| node volume devices | `/dev/nbd0` to `/dev/nbd3` |

Source: `modules/app/_chronicle/volume_*.plan`,
`modules/app/loam_effect/manifest.toml`, `modules/app/_shared/podres.rs`,
`packaging/debian/fluxor-volumes.yaml`.

## Why the key never crosses the store

A chain could carry a wrapped key or a share set in its record and hand it
to the node that attaches. It does not, because the store is replicated:
every voter and every learner holds every record, and a record lives on in
snapshots and log segments after it is replaced. Anything written there is
on every node of the cluster for as long as the log keeps it. A share set in
a record would make every node a holder of the volume's key, and erasing the
key would need every copy of the log erased with it.

So the line falls at the seam. A record holds the phase, the identifiers,
the fence and the deadline; the share set travels from kagi to
`volume_host` on one exchange, under the node's proof over its recipient,
the volume, the fence and a nonce, and is spent on `crypt_block` on the same
node. The relay between control plane and node carries effect and outcome
records, which hold the same fields and nothing more.

## Related documentation

- [model.md](model.md): programs, connectors and contracts, and the store
- [compatibility.md](compatibility.md): which volume fields are honoured or
  refused
- [node.md](node.md): the Pod lifecycle a volume's bind rows gate
- [runtimes.md](runtimes.md): how a container and a graph-backed Pod mount
  their volumes
- [security.md](security.md): the node's keys, vault and trust roots
- [store.md](store.md): revisions, conditional writes and replication
- [connectors.md](connectors.md): every connector and the contract behind it
