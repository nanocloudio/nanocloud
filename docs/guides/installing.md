# Installing on Linux

This guide takes a Linux machine from a nanocloud checkout to a running
node: build the Debian package, install it, read the cluster of one it
starts, configure the node through `node.toml`, choose its privilege
profile, and upgrade, remove or purge it. [cluster.md](cluster.md) adds
workers and voters to the node this guide installs.

Run the build commands from the root of a nanocloud checkout, with a Fluxor
checkout beside it at `../fluxor` and a Rust toolchain to build it, and run
the rest on the machine the package is installed on, with `kubectl`. The
package is built for, and installs on, 64-bit Arm Linux with systemd 254 or
later.

## Build the package

Build the `fluxor` command from the Fluxor checkout and install it. The
project's dependencies, the projects `fluxor.toml` lists under
`[dependencies]`, are resolved from the local Fluxor store, so publish each
of the others there with `make publish` in its checkout, after the projects
it depends on. Then pin what the store holds and materialise it in the
checkout, build nanocloud's modules, and stage the package:

```bash
make -C ../fluxor install
fluxor update && fluxor sync
make build
packaging/debian/build.sh
```

```text
...
Package created: /srv/nanocloud/target/debian/nanocloud_0.0.1_arm64.deb
```

`build.sh` takes the `fluxor` command from the fluxor checkout's release
build (`FLUXOR_DIR` names a checkout elsewhere), and the runtime, its
providers and every module from this checkout's synced tree. Every program
the graphs carry is compiled here, once: a node runs the bytes the package
holds and compiles nothing. The version is `fluxor.toml`'s.

Source: `packaging/debian/build.sh`, `Makefile`.

## Install it

The package depends on `uidmap`, `passwd`, `ca-certificates` and systemd,
and recommends `nbd-client`, which encrypted volumes use, and ALSA's
library (`libasound2`), which Fluxor's audio playback provider links.
`tools/install_deb.sh` installs the newest package under `target/debian`
with `dpkg -i` and restarts the service if it is running:

```bash
sudo apt-get install -y uidmap nbd-client
tools/install_deb.sh
```

```text
Installing /srv/nanocloud/target/debian/nanocloud_0.0.1_arm64.deb
(Reading database ... 81234 files and directories currently installed.)
Preparing to unpack .../nanocloud_0.0.1_arm64.deb ...
Unpacking nanocloud (0.0.1) ...
Setting up nanocloud (0.0.1) ...
Restarting nanocloud service
```

On another machine, copy the `.deb` across and install it with
`sudo dpkg -i nanocloud_0.0.1_arm64.deb`.

Source: `tools/install_deb.sh`, `packaging/debian/postinst`.

## What it installs

| Path or name | What it is |
|---|---|
| `/usr/bin/fluxor` | the fluxor command |
| `/usr/lib/nanocloud/fluxor/` | fluxor's Linux runtime, its providers and every module, the project root `fluxor run` resolves them from |
| `nanocloud-plane`, `nanocloud-node` | the two workload packages: a control-plane replica and a worker |
| `nanocloud` | the operator applet, installed into the system's applet catalogue |
| `/usr/bin/nanocloud` | a link to `fluxor` that runs the applet: `nanocloud <verb>` is `fluxor exec nanocloud -- <verb>` |
| `/etc/profile.d/nanocloud.sh` | points a login shell at the applet catalogue |
| `/lib/systemd/system/nanocloud.service` | the unit that runs the node |
| `/etc/systemd/system/nanocloud.service.d/privilege.conf` | a link to the privilege profile's drop-in, `/usr/lib/nanocloud/privilege-<profile>.conf` |
| `/etc/nanocloud.io/node.toml` | the node's params, written once at the first install and never replaced |
| `/etc/nanocloud.io/seal.env` | `FLUXOR_SEAL_KEY`, the key the vault seals its records under, written once, mode 0600 |
| `/var/lib/nanocloud.io/` | the node's state: its replica of the store and its key vault under `control-plane/store/`, the image cache, Pods' storage and mounts |
| `/var/log/nanocloud.log` | the node's log, rotated monthly by `/etc/logrotate.d/nanocloud` |
| the `nanocloud` account | the node's identity; a `rooted` node also has `nanocloud-provider` and `nanocloud-secret` |

The seal key is the node's one secret. Under the default `seal`, `key`,
every other key, the cluster's authority `nanocloud.ca` among them, is born
in the vault and stored only sealed under it, so the package writes no
other key or certificate file.
[security.md](../architecture/security.md#two-roots) has why the seal key is
never rotated.

The unit runs `fluxor run nanocloud-plane --params
/etc/nanocloud.io/node.toml`, or `nanocloud-node` when `node.toml` says
`role = "node"`, in `/var/lib/nanocloud.io/control-plane/store`, as the
privilege profile's identity.

Source: `packaging/debian/build.sh`, `packaging/debian/nanocloud.service`,
`packaging/debian/postinst`, `packaging/debian/nanocloud-profile.sh`.

## The cluster of one

A fresh install is a cluster of one: the control plane, replica 0, the only
voter of its store, and its own node, which registers itself and runs the
Pods scheduled onto it. The package writes this `node.toml` and starts it:

```bash
cat /etc/nanocloud.io/node.toml
```

```toml
# This node's params. Each is a param of nanocloud-plane or nanocloud-node;
# fluxor refuses an unknown, missing or ill-typed value before anything
# starts. Change the privilege profile with dpkg-reconfigure nanocloud.
role = "plane"
node_name = "node-a"
replica_id = 0
voters = 1
peers = ["0=127.0.0.1:7450"]
pods = true
privilege = "user"
```

Once its authority has answered and its API is serving, the control plane
logs a single-use join secret beside its authority's key digest, every 20
seconds until the secret is spent:

```bash
sudo grep '\[join\]' /var/log/nanocloud.log | tail -n 1
```

```text
[join] secret=4f0c9a7e21d84b6f93a05e1c7d2b8f60 ca-sha256=9b2e61d4a07c53f8e1d6c2b94a3f7e0518c6d2a9f4b7e3c01d58a6f92e4b7c13
```

Trade the secret for an administrator's kubeconfig. `nanocloud join`
trusts the API only if the authority it presents has that digest.
`/usr/bin/nanocloud` finds the applet through the catalogue a login shell
is pointed at, so in the shell the install ran from, start a new login
shell first:

```bash
nanocloud join --node 127.0.0.1:7443 \
  4f0c9a7e21d84b6f93a05e1c7d2b8f60 \
  9b2e61d4a07c53f8e1d6c2b94a3f7e0518c6d2a9f4b7e3c01d58a6f92e4b7c13 \
  --out ~/nanocloud-join
install -D -m 0600 ~/nanocloud-join/kubeconfig ~/.kube/config
```

```text
authority 9b2e61d4…4b7c13 matches
wrote /home/pi/nanocloud-join/kubeconfig
wrote /home/pi/nanocloud-join/ca.der
```

Every online verb reads `~/.kube/config` unless given `--kubeconfig`. The
admin token lasts 30 days; for a new kubeconfig, restart the node, which
logs a new secret, and join again. Then list the node:

```bash
kubectl get nodes
```

```text
NAME     STATUS   AGE
node-a   Ready    2m
```

The node is the Node object it writes and renews itself
([node.md](../architecture/node.md#registration-and-the-lease)).
[security.md](../architecture/security.md#joining-a-node) has what the join
declares and mints, and [cli.md](cli.md) the applet's other verbs.

Source: `modules/app/node_pki/` (JOIN), `packaging/debian/postinst`.

## Edit node.toml

Every value the node takes is a typed param in `node.toml`. Fluxor checks the
file against the package's declarations when the node starts, and refuses an
unknown, missing or ill-typed value, naming it, before anything runs. Edit
the file and restart the node:

```bash
sudoedit /etc/nanocloud.io/node.toml
sudo systemctl restart nanocloud
```

| Param | Type | Default | Described in |
|---|---|---|---|
| `role` | `plane` or `node` | `plane` | read only by the unit, to pick `nanocloud-plane` or `nanocloud-node` |
| `node_name` | string | the machine's host name | [node.md](../architecture/node.md#registration-and-the-lease) |
| `replica_id` | int | 0 | [cluster.md](cluster.md) |
| `voters` | int | 1 | [store.md](../architecture/store.md#replicas-voters-and-learners) |
| `peers` | list of `"<id>=<host>:<port>"` | `["0=127.0.0.1:7450"]` | [cluster.md](cluster.md) |
| `peer_port` | int | 7450 | [security.md](../architecture/security.md#peer-trust) |
| `api_port` | int | 7443 | [api.md](../architecture/api.md) |
| `pods` | bool | true | [node.md](../architecture/node.md) |
| `plane_api` | string `<host>:<port>` | none | [cluster.md](cluster.md#write-the-workers-nodetoml) |
| `pki_dir` | path | `/etc/nanocloud.io/pki` | [cluster.md](cluster.md#prepare-the-worker) |
| `privilege` | `user` or `rooted` | `user` | [security.md](../architecture/security.md#privilege-profiles) |
| `seal` | `key`, `hardware` or `none` | `key`: the vault seals under `FLUXOR_SEAL_KEY` from `/etc/nanocloud.io/seal.env` | [security.md](../architecture/security.md#two-roots) |
| `registry` | string | `registry.nanocloud.io:5000` | [node.md](../architecture/node.md#references-and-registries) |
| `registry_addr` | string | the value of `registry` | [registries.md](registries.md) |
| `registry_ca` | file (DER) | none | [node.md](../architecture/node.md#references-and-registries) |
| `client_ca` | file (DER) | none | [security.md](../architecture/security.md#tls-at-the-edge) |
| `cluster_cidr` | string | `10.244.0.0/16` | [networking.md](../architecture/networking.md#pod-addressing) |
| `dns_service_ip` | string | `10.96.0.10` | [networking.md](../architecture/networking.md#cluster-dns) |
| `dns_port` | int | 53 | [networking.md](../architecture/networking.md#cluster-dns) |
| `dns_upstream` | string | the node's resolver | [networking.md](../architecture/networking.md#cluster-dns) |
| `node_ports` | string | `30000-32767` | [networking.md](../architecture/networking.md#nodeport-and-loadbalancer) |
| `lb_pool` | string `<a.b.c.d>/<n>` | none | [networking.md](../architecture/networking.md#nodeport-and-loadbalancer) |
| `device_address` | string | the node's address | [devices.md](../architecture/devices.md#the-claim) |

A file param names a file the node's account can read. To give the node its
registry's CA, for example:

```bash
sudo install -D -m 0640 -g nanocloud registry-ca.der /etc/nanocloud.io/certs/registry-ca.der
echo 'registry_ca = "/etc/nanocloud.io/certs/registry-ca.der"' | sudo tee -a /etc/nanocloud.io/node.toml
sudo systemctl restart nanocloud
```

A node with no registry CA still runs, and each pull over TLS is refused
with a reason on the Pod; [registries.md](registries.md) covers registries
in full. `replica_id`, `voters` and `peers` say who the node is in its
store's group: change them only as [cluster.md](cluster.md) describes.

Source: `packaging/debian/nanocloud.service`, `packaging/debian/postinst`.

## Choose the privilege profile

A Linux node runs in one of two privilege profiles, `user` (the default)
or `rooted`. [security.md](../architecture/security.md#privilege-profiles)
defines what each runs as, what it lets a workload do, and which kind of
node it suits. The profile is the `privilege` param. To change it, edit the
param and apply it:

```bash
sudo sed -i 's/^privilege = .*/privilege = "rooted"/' /etc/nanocloud.io/node.toml
sudo dpkg-reconfigure nanocloud
```

`dpkg-reconfigure` stops the node, creates the profile's accounts and their
subordinate id ranges, hands the node's state under `/var/lib/nanocloud.io`
to the new identities, links the profile's drop-in as the unit's
`privilege.conf`, and starts the node again. Check which drop-in is linked:

```bash
readlink /etc/systemd/system/nanocloud.service.d/privilege.conf
```

```text
/usr/lib/nanocloud/privilege-rooted.conf
```

The unit refuses to start as an identity the param does not name, so an
edit to `privilege` without `dpkg-reconfigure` stops the node with a message
saying to run it.

Source: `packaging/debian/postinst`, `packaging/debian/nanocloud-layout.sh`,
`packaging/debian/privilege-user.conf`,
`packaging/debian/privilege-rooted.conf`.

## Start, stop and read the logs

The package enables the unit and starts it. Stop, start and inspect it with
`systemctl`:

```bash
sudo systemctl stop nanocloud
sudo systemctl start nanocloud
systemctl is-active nanocloud
```

```text
active
```

The journal holds the unit's own record of each start and stop:

```bash
journalctl -u nanocloud -n 2 --no-pager
```

```text
Dec 20 10:02:11 node-a systemd[1]: Starting nanocloud.service - Nanocloud node: the control plane or a worker (fluxor graph)...
Dec 20 10:02:11 node-a systemd[1]: Started nanocloud.service - Nanocloud node: the control plane or a worker (fluxor graph).
```

The node's own log, everything its graph says, goes to
`/var/log/nanocloud.log`, readable by root and the `adm` group:

```bash
sudo tail -f /var/log/nanocloud.log
```

A node that stops unexpectedly is restarted by systemd after 5 seconds. A
restart loses nothing: the store and the vault are on disk, and the node's
chains read where they were from the store.

Source: `packaging/debian/nanocloud.service`,
`packaging/debian/nanocloud.logrotate`.

## Upgrade

Build the new package and install it over the old one:

```bash
packaging/debian/build.sh
tools/install_deb.sh
```

```text
Installing /srv/nanocloud/target/debian/nanocloud_0.0.1_arm64.deb
(Reading database ... 81876 files and directories currently installed.)
Preparing to unpack .../nanocloud_0.0.1_arm64.deb ...
Unpacking nanocloud (0.0.1) over (0.0.1) ...
Setting up nanocloud (0.0.1) ...
Restarting nanocloud service
```

An upgrade keeps `node.toml`, `seal.env`, the store and the vault, so the
node comes back as the same replica under the same authority, with every
credential it issued still valid. It relinks the privilege profile's
drop-in, so a changed drop-in takes effect with the upgrade. A package
built against another fluxor ABI changes the node's
`nanocloud.io/fluxor-abi` label
([node.md](../architecture/node.md#labels-address-and-capacity)).

Source: `packaging/debian/postinst`, `tools/install_deb.sh`.

## Remove or purge

Removing the package stops and disables the unit and removes its drop-in.
It leaves `/etc/nanocloud.io`, the node's state and its accounts, so
installing the package again brings the same node back:

```bash
sudo dpkg -r nanocloud
```

Purging also removes `/etc/default/nanocloud`, the applet catalogue and the
node's accounts:

```bash
sudo dpkg -P nanocloud
```

A purge keeps the seal key, `node.toml` and the store. To forget the node
entirely, remove them by hand:

```bash
sudo rm -rf /etc/nanocloud.io /var/lib/nanocloud.io /var/log/nanocloud.log
```

Without its seal key the vault cannot open its records, so a store kept
after `seal.env` is gone belongs to an authority no node can sign for again.

Source: `packaging/debian/prerm`, `packaging/debian/postrm`.

## Related documentation

- [cluster.md](cluster.md): adding workers and control-plane voters
- [running.md](running.md): running nanocloud from a checkout, with no
  package
- [cli.md](cli.md): the `nanocloud` applet's verbs
- [registries.md](registries.md): the node's registry, its CA and
  credentials
- [../architecture/security.md](../architecture/security.md): the seal key,
  the authority and the privilege profiles
- [../architecture/node.md](../architecture/node.md): what the node does once
  it runs
