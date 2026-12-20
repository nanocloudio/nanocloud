# Running on a Raspberry Pi 5

This guide takes a Raspberry Pi 5 with no operating system to a running
nanocloud control plane: write a board graph that includes the
`nanocloud_plane` stack, build it into a firmware image for the `pi5`
target, write the board's values into the image with `fluxor provision`,
boot it from the network or an SD card, and reach it with `nanocloud join`
and `kubectl`. The board boots Fluxor's kernel straight into the node graph.
It is a single-node cluster: the control plane, and also the node that runs
its Pods.

Run every command from the root of a nanocloud checkout, on a Linux machine
on the same network as the board. The `fluxor` command finds the project's
modules and the `nanocloud_plane` stack from there.

## What you need

- A Raspberry Pi 5, the `pi5` board in Fluxor's catalogue.
- An NVMe drive on an M.2 HAT on the board's PCIe connector. The store, its
  log, the key vault and the image blob cache all live on it.
- Wired Ethernet. The board takes its address by DHCP; give it a
  reservation, since the API's certificate names that address and clients
  dial it.
- A way to boot it: a TFTP server the board's bootloader netboots from, or an
  SD card.
- A machine to collect the board's network log: anything that can listen on
  a UDP port. A UART adapter on GPIO 14 and 15, at 115200 baud, carries the
  same log.
- `kubectl`, and the `nanocloud` applet ([cli.md](cli.md)).

Build and install the `fluxor` command, publish the other dependencies,
pin them and build nanocloud's modules, as
[running.md](running.md#build) does:

```bash
make -C ../fluxor install
fluxor update && fluxor sync
make build
```

## Prepare the disk

The node keeps everything on one FAT32 volume on the NVMe drive. FAT32 is a
format any desktop system can mount and check, so the disk is prepared on an
ordinary machine. With the drive attached as `/dev/sdX` (check the name with
`lsblk` first: the commands below erase it):

```bash
sudo parted --script /dev/sdX mklabel gpt mkpart nanocloud fat32 1MiB 100%
sudo mkfs.vfat -F 32 -n NANOCLOUD /dev/sdX1
```

```text
mkfs.fat 4.2 (2021-01-31)
```

Put the drive back on the board's HAT. The node lays out its store
directory, its log and the vault's file on the volume at first boot.

## Write the board graph

The board graph is the `nanocloud_plane` stack and what the board itself
provides: its network, its log transport and its disk. Replace `dst_ip` with
the address of the machine that collects the log:

```bash
mkdir -p /tmp/nanocloud-pi5
cat > /tmp/nanocloud-pi5/plane.yaml <<'EOF'
target: pi5

platform:
  net: {}
  debug:
    to: net
    dst_ip: "192.168.1.10"
  storage:
    media: nvme

include:
  - stack: nanocloud_plane
    as: plane
EOF
```

- `net`: the board's Ethernet controller and Fluxor's `ip`, which takes the
  address by DHCP;
- `debug`: the kernel's log over UDP to `dst_ip`, port 6666, beside the
  UART;
- `storage`: the NVMe drive and the `fat32` provider over it, which every
  module of the graph reaches as its file system;
- `nanocloud_plane`: the control plane, and with its `pods` param true (the
  default) the node half too.

The include binds no params. Every param of the stack that the include
leaves unbound is, in a node image, the provision key `nanocloud.<param>`,
and a param with a default keeps it as the key's default. The same graph
therefore serves every board; what makes one board itself is its
provisioning record, written in the next step. The params, their types and
their defaults are the ones a Linux node's `node.toml` takes
([installing.md](installing.md#edit-nodetoml)), except that `role` and
`privilege` apply only to a Linux node and `nanocloud.seal` has no default.

## Build the image

`fluxor build` composes the graph for the `pi5` target and writes a firmware
image: Fluxor's kernel with the node image (the modules and the compiled
graph) appended. Every Chronicle program the graph carries is compiled here,
so the board never compiles ([model.md](../architecture/model.md#built-once)).

```bash
fluxor build /tmp/nanocloud-pi5/plane.yaml --output /tmp/nanocloud-pi5/plane.img
```

`fluxor inspect /tmp/nanocloud-pi5/plane.img` lists every provision key the
image names, the params each one feeds, whether it has a default, and the
largest record the image takes.

## Give the board its values

`fluxor provision` checks a record against the image and writes it as the
image's trailer, outside what the image's signature covers. One image built
once can be provisioned for any number of boards. This board is named
`pi5-a`, its vault seals with `none` (below), and every other param keeps
its default:

```bash
fluxor provision --image /tmp/nanocloud-pi5/plane.img \
  --set nanocloud.node_name=pi5-a \
  --set nanocloud.seal=none \
  -o /tmp/nanocloud-pi5/kernel_2712.img
```

```text
provision /tmp/nanocloud-pi5/kernel_2712.img: 2 key(s) (nanocloud.node_name, nanocloud.seal), with the image
```

`--set` gives one key, `--values` a JSON file of them, and `--set-file` a
value read from a file, which suits a certificate. The command refuses a
key the image does not name, a value its param cannot take, and a required
key left out, naming each.

`nanocloud.seal` states how the board's key vault seals its keys. A board
has no seal key file, so `key` does not apply, and the param has no
default: the choice is explicit for each board.

- `none`: the keys are kept readable on the NVMe drive. Whoever reads the
  drive holds the cluster's authority. This is the only choice on a
  catalogue `pi5` board.
- `hardware`: the keys are sealed under a device key in the board's OTP
  memory. Programming OTP is irreversible and outside this guide.

A board given `hardware` without a device key boots with its vault left out,
and every module that needs a key with it; the boot record names what is
missing. [security.md](../architecture/security.md#two-roots) compares the
three modes.

## Boot the board

To netboot, put the image in the TFTP root beside Raspberry Pi's own boot
files, the files of the `boot/` directory of Raspberry Pi's firmware
release, `bcm2712-rpi-5-b.dtb` among them, with a `config.txt` that names
it. A TFTP root such as `/srv/tftp` is usually owned by root:

```bash
sudo cp /tmp/nanocloud-pi5/kernel_2712.img /srv/tftp/
sudo tee /srv/tftp/config.txt > /dev/null <<'EOF'
arm_64bit=1
kernel=kernel_2712.img
enable_uart=1
pciex4_reset=0
dtparam=pciex1
EOF
```

The board's bootloader must be set to boot from the network; Raspberry Pi's
documentation covers its boot order. Nothing is written to the board.

To boot from an SD card instead, copy the same two files to the card's boot
partition. `fluxor flash` builds a graph and writes it to
`/boot/firmware/kernel8.img` on the machine it runs on, with no provisioning
record, so for a provisioned image copy the file.

Start the log collector, then power the board on:

```bash
nc -ul 6666
```

The node mounts its disk, opens its vault, creates its authority, has the
authority certify the API's key and starts serving. It then logs a
single-use join secret beside its authority's key digest, every 20 seconds
until the secret is spent:

```text
[join] secret=6f3a9c0e1b7d42a58e0c9f13d2b6a470 ca-sha256=c41d8e2f07b9a35e61f0d4c28a7b93e5f2016dc4ab8e7930c5d2f41e6a0b8c37
```

A module whose provisioned value is missing or malformed is left out with
the modules that depend on it, and the rest of the graph still boots, so the
network log says what the board lacks: a `[provision] missing` or
`[provision] malformed` line naming the key, and a `[boot] left_out` line
for each module left out, repeated on every heartbeat.

## Join it

`nanocloud join` dials the board's API, trusts it only if its authority's
key digest matches the one the board logged, and trades the secret for a
kubeconfig and the authority's certificate. The board's address is the one
its DHCP reservation gives it:

```bash
fluxor exec nanocloud -- join --node 192.168.1.9:7443 \
  6f3a9c0e1b7d42a58e0c9f13d2b6a470 \
  c41d8e2f07b9a35e61f0d4c28a7b93e5f2016dc4ab8e7930c5d2f41e6a0b8c37 \
  --out pi5-a
```

```text
authority c41d8e2f…8c37 matches
wrote pi5-a/kubeconfig
wrote pi5-a/ca.der
```

The secret buys the credentials once; the board stops logging it. A cluster
with worker slots also gets a `node-<id>.token` for each one. The admin
credential lasts 30 days, and the way the exchange and its credentials work
is in [security.md](../architecture/security.md#joining-a-node).

Source: `modules/app/node_pki/` (JOIN).

## Use kubectl

```bash
export KUBECONFIG=$PWD/pi5-a/kubeconfig
kubectl get nodes
```

```text
NAME    STATUS   AGE
pi5-a   Ready    3m
```

The board registered its own Node and renews it every 10 seconds. Its
address and capacity come from the board itself
([node.md](../architecture/node.md#labels-address-and-capacity)).

Source: `modules/app/_chronicle/node_lease.plan`.

## Run a Pod on it

A bare-metal node has no Linux, so it offers no container and no
host-process runtime: it runs graph-backed Pods (`runtimeClassName:
fluxor`) only, from a Graph object or a pulled workload image
([runtimes.md](../architecture/runtimes.md#which-node-offers-which-runtime)).
The scheduler places only graph-backed Pods on it, so on this single-node
cluster a Pod that names a container image stays Pending.
[graph-pods.md](graph-pods.md) takes a graph-backed Pod from a Graph object
to Running, and its steps are the same against this board.

A workload image is pulled from a registry; [registries.md](registries.md)
covers pointing the node at one. The board has no tree provider and pulls
workload images only.

## Power loss and restart

The board needs no step after a power cut. It boots the same image, reads
the same record, and picks up from its disk:

- the store restores its last snapshot from the NVMe drive and replays only
  the log after it ([store.md](../architecture/store.md#snapshots-and-catching-up));
- the vault reopens its keys from the drive, so the authority is the one it
  had, and the kubeconfig `nanocloud join` wrote stays valid;
- the node renews its Node at once, since its clock is behind its last
  heartbeat;
- a sandbox recorded under the previous boot is gone, so the node creates it
  again, and its Pod reports Pending until it runs
  ([node.md](../architecture/node.md#sandboxes-and-the-workload-contract)).

The board's clock reads 0 until its time protocol answers. Moments recorded
before then show as `null` and are rewritten once the clock is trusted
([node.md](../architecture/node.md#time-before-the-clock-is-trusted)).

Source: `modules/app/_chronicle/sandbox.plan`,
`modules/app/_chronicle/node_lease.plan`.

## Limits

- Graph-backed Pods only: no container and no host-process runtime.
- A node port, a held load-balancer address or a host port does not reach a
  backend: the board translates only traffic that starts on the node, and
  the `proxy` table's status says `inbound=unsupported`
  ([networking.md](../architecture/networking.md#from-rows-to-the-packet-policy)).
  A ClusterIP reaches its backends from the node's own Pods.
- On a catalogue `pi5` board the vault's keys are readable on the NVMe drive,
  and every signing key is held in software
  ([security.md](../architecture/security.md#key-custody)).
- The privilege profiles are Linux's and do not apply to the board
  ([security.md](../architecture/security.md#privilege-profiles)).

Source: `modules/app/net_apply/`.

## Related documentation

- [cluster.md](cluster.md): adding workers and voters to a cluster
- [graph-pods.md](graph-pods.md): running a graph-backed Pod
- [installing.md](installing.md): the Linux node, and the params `node.toml`
  takes
- [../architecture/runtimes.md](../architecture/runtimes.md): the three Pod
  runtimes, and which node offers which
- [../architecture/security.md](../architecture/security.md): the cluster's
  authority, peer trust and joining
- [../architecture/store.md](../architecture/store.md): replication,
  snapshots and catching up
- [../architecture/networking.md](../architecture/networking.md): Services,
  NetworkPolicy and the packet policy on each node shape
