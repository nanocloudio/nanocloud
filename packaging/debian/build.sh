#!/usr/bin/env bash
# Build the nanocloud Debian package — a fluxor-only artifact. There is NO host
# binary: nanocloud IS the fluxor CLI + runtime plus the nanocloud PIC fmods and
# the graphs that compose them. `/usr/bin/nanocloud` is a busybox-style symlink
# to `fluxor`, so `nanocloud <cmd>` runs the `nanocloud_cli` applet fmod
# (`fluxor exec nanocloud -- <cmd>`); the node runs its graph — the control
# plane or a worker, rendered per node — as `fluxor run` under systemd.
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(cd "${SCRIPT_DIR}/../.." && pwd)
TARGET_DIR="${REPO_ROOT}/target/debian"

detect_arch() {
    if command -v dpkg >/dev/null 2>&1; then dpkg --print-architecture; return; fi
    case "$(uname -m)" in
        x86_64) echo amd64 ;; aarch64) echo arm64 ;; armv7l) echo armhf ;; *) echo unknown ;;
    esac
}

# Version from fluxor.toml (there is no Cargo.toml).
VERSION=$(grep '^version' "${REPO_ROOT}/fluxor.toml" | head -n1 | cut -d '"' -f2)
ARCH=$(detect_arch)
[[ "${ARCH}" != "unknown" ]] || { echo "Unsupported architecture: $(uname -m)" >&2; exit 1; }

STAGING_ROOT="${TARGET_DIR}/nanocloud_${VERSION}_${ARCH}"
DEBIAN_DIR="${STAGING_ROOT}/DEBIAN"
FXROOT="${STAGING_ROOT}/usr/lib/nanocloud/fluxor"
MODULE_ABI=aarch64
FLUXOR_TARGET=aarch64-unknown-linux-gnu

rm -rf "${STAGING_ROOT}"
mkdir -p "${DEBIAN_DIR}"

# ── fluxor CLI (sibling checkout — bootstrap-only) + synced-tree artefacts ──
# The runtime binary and the foundation fmods come from THIS project's tree,
# materialised by `fluxor sync` (standards/fluxor-modules.md) — never
# from the fluxor checkout or ~/.fluxor/registry. The checkout is still the
# source of the CLI binary and the project scaffolding (fluxor.toml, stacks,
# targets, module manifests) staged below.
FLUXOR_DIR="${FLUXOR_DIR:-${REPO_ROOT}/../fluxor}"
FLUXOR_CLI="${FLUXOR_DIR}/target/${FLUXOR_TARGET}/release/fluxor"
FLUXOR_RUNTIME="${REPO_ROOT}/target/${FLUXOR_TARGET}/release/fluxor-linux"
# The host providers the runtime starts beside itself, found beside it: every
# one fluxor publishes, so any graph the node is given finds the provider its
# host modules name — the network (`linux_net`: sockets, routes, policy,
# workload addresses), the workloads (`linux_workload`: host-process
# workloads and their sessions), the volumes (`linux_volume`: mounts, NBD
# attach, mkfs/fsck and the volume files), PKCS#11 key custody, the window,
# audio playback, GPU, terminal, input-event and raw-ethernet providers. A
# provider runs only when a graph instantiates its module. The playback
# provider links ALSA's library (Recommends: below), the others libc alone;
# the volume provider runs nbd-client from /usr/sbin for encrypted volumes.
FLUXOR_PROVIDERS=(fluxor-provider-net fluxor-provider-workload fluxor-provider-volume
    fluxor-provider-hsm fluxor-provider-window fluxor-provider-playback
    fluxor-provider-gpu fluxor-provider-terminal fluxor-provider-evdev fluxor-provider-eth)
NANO_MODULES="${REPO_ROOT}/target/fluxor/${MODULE_ABI}/modules"
FLUXOR_MODULES="${NANO_MODULES}"

for p in "${FLUXOR_PROVIDERS[@]}"; do
    f="${REPO_ROOT}/target/${FLUXOR_TARGET}/release/$p"
    [[ -e "$f" ]] || { echo "missing artifact: $f (run 'fluxor sync' here)" >&2; exit 1; }
done
for f in "${FLUXOR_CLI}" "${FLUXOR_RUNTIME}" "${FLUXOR_DIR}/fluxor.toml" \
         "${FLUXOR_DIR}/stacks" "${FLUXOR_DIR}/targets" "${NANO_MODULES}/store_effect.fmod"; do
    [[ -e "$f" ]] || { echo "missing artifact: $f" >&2
        echo "  build the fluxor release CLI, then 'fluxor sync' and 'fluxor modules build --target ${MODULE_ABI}' here" >&2; exit 1; }
done

echo "==> Staging fluxor CLI + runtime + host providers"
install -Dm755 "${FLUXOR_CLI}"     "${STAGING_ROOT}/usr/bin/fluxor"
install -Dm755 "${FLUXOR_RUNTIME}" "${FXROOT}/target/${FLUXOR_TARGET}/release/fluxor-linux"
strip --strip-debug "${STAGING_ROOT}/usr/bin/fluxor" \
    "${FXROOT}/target/${FLUXOR_TARGET}/release/fluxor-linux" 2>/dev/null || true
for p in "${FLUXOR_PROVIDERS[@]}"; do
    install -Dm755 "${REPO_ROOT}/target/${FLUXOR_TARGET}/release/$p" \
        "${FXROOT}/target/${FLUXOR_TARGET}/release/$p"
    strip --strip-debug "${FXROOT}/target/${FLUXOR_TARGET}/release/$p" 2>/dev/null || true
done

# `nanocloud` is a busybox multi-call symlink to fluxor: argv[0]=nanocloud →
# `fluxor exec nanocloud` (the nanocloud_cli applet fmod).
ln -sf fluxor "${STAGING_ROOT}/usr/bin/nanocloud"
# The net provider by a fixed name, for what calls it outside `fluxor run`:
# the unit's post-stop reclaim (the privilege profile's
# `ExecStopPost=/usr/bin/fluxor-provider-net reclaim`) names no target triple.
ln -sf "../lib/nanocloud/fluxor/target/${FLUXOR_TARGET}/release/fluxor-provider-net" \
    "${STAGING_ROOT}/usr/bin/fluxor-provider-net"

# The toolchains behind the graphs' build steps: the stack each name in
# fluxor.toml's [uses.stacks] binds, whose one module carries its name
# (chronicle_compile, rd_asm). They ran when the graphs were lowered, on this
# machine; a node runs what they made and never one of them.
TOOLCHAINS=" $(sed -n '/^\[uses\.stacks\]/,/^\[/s/^[a-z_][a-z_0-9]* *= *"\([a-z_0-9]*\)".*/\1/p' "${REPO_ROOT}/fluxor.toml" | tr '\n' ' ')"
is_toolchain() { [[ "${TOOLCHAINS}" == *" $1 "* ]]; }
for t in ${TOOLCHAINS}; do
    [[ -f "${FLUXOR_MODULES}/${t}.fmod" ]] || { echo "no toolchain module ${t}.fmod: is [uses.stacks] stale?" >&2; exit 1; }
done

echo "==> Staging the fluxor project (palette fmods + scaffolding)"
mkdir -p "${FXROOT}/target/fluxor/${MODULE_ABI}/modules"
for f in "${FLUXOR_MODULES}"/*.fmod; do
    is_toolchain "$(basename "$f" .fmod)" || cp "$f" "${FXROOT}/target/fluxor/${MODULE_ABI}/modules/"
done
install -Dm644 "${FLUXOR_DIR}/fluxor.toml" "${FXROOT}/fluxor.toml"
cp -r "${FLUXOR_DIR}/stacks" "${FLUXOR_DIR}/targets" "${FXROOT}/"
(cd "${FLUXOR_DIR}" && find modules -name manifest.toml -exec install -Dm644 {} "${FXROOT}/{}" \;)

echo "==> Staging nanocloud fmods (the apiserver, pipeline, reconcilers, CLI)"
for MODDIR in "${REPO_ROOT}"/modules/app/*/; do
    NAME=$(basename "${MODDIR}")
    # Shared include-only dirs (e.g. _shared/json.rs) carry no manifest and are
    # not modules — skip anything without a manifest.toml.
    [[ -f "${MODDIR}manifest.toml" ]] || continue
    is_toolchain "${NAME}" && continue
    FMOD="${NANO_MODULES}/${NAME}.fmod"
    [[ -f "${FMOD}" ]] || { echo "nanocloud module missing: ${FMOD}" >&2
        echo "  run: fluxor modules build --target ${MODULE_ABI}" >&2; exit 1; }
    install -Dm644 "${FMOD}" "${FXROOT}/target/fluxor/${MODULE_ABI}/modules/${NAME}.fmod"
    install -Dm644 "${MODDIR}manifest.toml" "${FXROOT}/modules/app/${NAME}/manifest.toml"
done

echo "==> Lowering the graphs (every program built once, here)"
# The graphs give each program as a build step over its source (a .plan, a
# .rd listing). The package carries them LOWERED: each step replaced by the
# bytes it builds and nothing else changed, so a node runs those bytes and
# never compiles (scripts/support/lower_graphs.py).
python3 -B "${REPO_ROOT}/scripts/support/lower_graphs.py" "${REPO_ROOT}" "${REPO_ROOT}/target/nanocloud/graphs" \
    "${SCRIPT_DIR}"/fluxor-*.yaml "${REPO_ROOT}"/packaging/rig/*.yaml
GRAPHS="${REPO_ROOT}/target/nanocloud/graphs/debian"
if grep -l '^ *build: "@' "${GRAPHS}"/fluxor-*.yaml; then
    echo "a lowered graph still carries a build step" >&2; exit 1
fi

echo "==> Staging graphs + service files"
# The control-plane graph the systemd service runs (apiserver + reconcilers).
install -Dm644 "${GRAPHS}/fluxor-controlplane.yaml" "${STAGING_ROOT}/etc/nanocloud.io/fluxor/controlplane.yaml"
# A worker's graph, and the store's replica both splice in: templates the
# unit renders per node at each start (nanocloud-graph.sh), with the cluster
# admin helper beside it.
install -Dm644 "${GRAPHS}/fluxor-worker.yaml" "${STAGING_ROOT}/etc/nanocloud.io/fluxor/worker.yaml"
install -Dm644 "${GRAPHS}/fluxor-replica.yaml" "${STAGING_ROOT}/etc/nanocloud.io/fluxor/replica.yaml"
install -Dm644 "${GRAPHS}/fluxor-podlifecycle.yaml" "${STAGING_ROOT}/etc/nanocloud.io/fluxor/kubelet.yaml"
# The node's image pull, spliced beside the kubelet with this node's registry
# (its CA by path, from cluster.env — never a certificate in the package).
install -Dm644 "${GRAPHS}/fluxor-imagepull.yaml" "${STAGING_ROOT}/etc/nanocloud.io/fluxor/image.yaml"
# The Service plane, spliced into the control plane (endpoints, the cluster
# DNS, the proxy's and NetworkPolicy's chains), and each node's enforcement of
# it (the proxy's and NetworkPolicy's net_apply), spliced beside the kubelet.
install -Dm644 "${GRAPHS}/fluxor-endpoints.yaml" "${STAGING_ROOT}/etc/nanocloud.io/fluxor/endpoints.yaml"
install -Dm644 "${GRAPHS}/fluxor-dns.yaml" "${STAGING_ROOT}/etc/nanocloud.io/fluxor/dns.yaml"
install -Dm644 "${GRAPHS}/fluxor-proxy.yaml" "${STAGING_ROOT}/etc/nanocloud.io/fluxor/proxy.yaml"
install -Dm644 "${GRAPHS}/fluxor-netpolicy.yaml" "${STAGING_ROOT}/etc/nanocloud.io/fluxor/netpolicy.yaml"
install -Dm755 "${SCRIPT_DIR}/nanocloud-graph.sh" "${STAGING_ROOT}/usr/lib/nanocloud/nanocloud-graph.sh"
install -Dm755 "${SCRIPT_DIR}/nanocloud-cluster.sh" "${STAGING_ROOT}/usr/sbin/nanocloud-cluster"
# The node graph (dataplane workload substrate).
install -Dm644 "${GRAPHS}/fluxor-node.yaml" "${STAGING_ROOT}/etc/nanocloud.io/fluxor/node.yaml"
install -Dm644 "${SCRIPT_DIR}/nanocloud.service" "${STAGING_ROOT}/lib/systemd/system/nanocloud.service"
# The privilege profiles: each a drop-in for the unit (its identity,
# capabilities and ExecStart), postinst linking the one cluster.env names;
# and the state layout both postinst and the unit's start step write.
install -Dm644 "${SCRIPT_DIR}/privilege-user.conf" "${STAGING_ROOT}/usr/lib/nanocloud/privilege-user.conf"
install -Dm644 "${SCRIPT_DIR}/privilege-rooted.conf" "${STAGING_ROOT}/usr/lib/nanocloud/privilege-rooted.conf"
install -Dm755 "${SCRIPT_DIR}/nanocloud-layout.sh" "${STAGING_ROOT}/usr/lib/nanocloud/nanocloud-layout.sh"
install -Dm644 "${SCRIPT_DIR}/nanocloud.default" "${STAGING_ROOT}/etc/default/nanocloud"

# The `nanocloud` CLI applet package source (postinst runs `fluxor install`) + the
# profile snippet that points interactive shells at the system applet registry.
install -Dm644 "${SCRIPT_DIR}/fluxor-cli-app.fluxor.toml" "${STAGING_ROOT}/usr/share/nanocloud/fluxor/cli/app.fluxor.toml"
# The applet's graph is a template (this node's replica): postinst renders
# linux.yaml from it before installing the applet.
install -Dm644 "${GRAPHS}/fluxor-cli.yaml"           "${STAGING_ROOT}/usr/share/nanocloud/fluxor/cli/linux.yaml.in"
install -Dm644 "${SCRIPT_DIR}/nanocloud-profile.sh"       "${STAGING_ROOT}/etc/profile.d/nanocloud.sh"

# The fluxor ABI this package's runtime and modules are built against: the
# node's `nanocloud.io/fluxor-abi` label (nanocloud-graph.sh).
mkdir -p "${STAGING_ROOT}/usr/share/nanocloud"
sh "${REPO_ROOT}/scripts/fluxor-abi.sh" "${REPO_ROOT}" >"${STAGING_ROOT}/usr/share/nanocloud/fluxor-abi"

echo "==> Staging maintainer scripts"
install -Dm755 "${SCRIPT_DIR}/postinst" "${DEBIAN_DIR}/postinst"
install -Dm755 "${SCRIPT_DIR}/prerm"    "${DEBIAN_DIR}/prerm"
install -Dm755 "${SCRIPT_DIR}/postrm"   "${DEBIAN_DIR}/postrm"
install -Dm644 "${SCRIPT_DIR}/conffiles" "${DEBIAN_DIR}/conffiles"
install -Dm644 "${SCRIPT_DIR}/nanocloud.logrotate" "${STAGING_ROOT}/etc/logrotate.d/nanocloud"
install -Dm644 "${SCRIPT_DIR}/60-nanocloud-nbd.rules" "${STAGING_ROOT}/lib/udev/rules.d/60-nanocloud-nbd.rules"

# uidmap: newuidmap and newgidmap, through which a `user` node maps its
# workloads' ids from its subuid and subgid range.
INSTALLED_SIZE=$(du -sk "${STAGING_ROOT}" | cut -f1)
cat >"${DEBIAN_DIR}/control" <<EOF
Package: nanocloud
Version: ${VERSION}
Section: admin
Priority: optional
Architecture: ${ARCH}
Maintainer: Nanocloud Authors <support@nanocloud.io>
Depends: systemd (>= 254), ca-certificates, passwd, uidmap
Recommends: libasound2t64 | libasound2, nbd-client
Installed-Size: ${INSTALLED_SIZE}
Description: Nanocloud — a fluxor-native Kubernetes control plane
 Nanocloud is a Kubernetes control plane composed entirely of fluxor PIC
 modules: the apiserver, the request pipeline, and every reconciler run as
 cooperating fmods in a single fluxor runtime. This package installs the
 fluxor CLI + runtime, the nanocloud modules and graphs, and a systemd unit
 that runs the control-plane graph.
EOF

OUTPUT_DEB="${TARGET_DIR}/nanocloud_${VERSION}_${ARCH}.deb"
echo "==> Building Debian package at ${OUTPUT_DEB}"
dpkg-deb --build --root-owner-group "${STAGING_ROOT}" "${OUTPUT_DEB}"
echo "Package created: ${OUTPUT_DEB}"
