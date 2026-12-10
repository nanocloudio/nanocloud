#!/bin/sh
# The node's identities and the layout of its state, keyed by its privilege
# mode: NANOCLOUD_PRIVILEGE in /etc/nanocloud.io/cluster.env.
#
#   nanocloud-layout.sh mode                 print the configured privilege
#                                            mode (nothing when unset)
#   nanocloud-layout.sh accounts <mode>      make the mode's system accounts
#                                            and their subuid/subgid ranges
#                                            (as root; postinst)
#   nanocloud-layout.sh reown <mode>         hand what another mode's (or an
#                                            older install's) accounts own to
#                                            this mode's (as root, the node
#                                            stopped; postinst)
#   nanocloud-layout.sh install <mode>       write the layout and hand the
#                                            runtime's state to its owner
#                                            (as root; postinst)
#   nanocloud-layout.sh start                the unit's start step: write the
#                                            layout as the node started
#
# postinst and the unit both write the layout here, so the two cannot drift.
#
# The two modes:
#
#   user    one account, `nanocloud`, never root. The runtime, the host
#           providers and the secret holders all run as it, so every
#           directory the node uses is its own and closed to others (0700).
#           Its subuid and subgid range (one slice of 65536) is the workload
#           provider's id range. The runtime and the secret holders share a
#           uid: this suits a single-operator node, not a multi-tenant one.
#   rooted  started as root, which the runtime splits at once across three
#           accounts: `nanocloud` (the runtime, `--service-user`),
#           `nanocloud-provider` (the net, volume and workload providers,
#           `--provider-user`) and `nanocloud-secret` (the secret holders,
#           `--secret-provider-user`). None of them logs in.
#           `nanocloud-provider`'s subuid and subgid range is the workload
#           provider's id range: 64 slices of 65536, one per sandbox slot
#           workload_effect seats (MAX_SB 64), 64 x 65536 = 4194304 ids from
#           2000000, the last 6194303. The provider reads the count in whole
#           slices and gives slot i the ids from 2000000 + i x 65536.
#
# In `start`, the mode is how the unit started the node: root is `rooted`,
# any other user is `user` and is the node's account, as the runtime
# decides it. A start that disagrees with cluster.env is refused: the
# profile was changed without `dpkg-reconfigure nanocloud`.
#
# NANOCLOUD_STATE_ROOT (default /var/lib/nanocloud.io), NANOCLOUD_RUN_DIR
# (default /run/nanocloud) and NANOCLOUD_CLUSTER_ENV (default
# /etc/nanocloud.io/cluster.env) override the paths.
set -eu

STATE="${NANOCLOUD_STATE_ROOT:-/var/lib/nanocloud.io}"
RUN="${NANOCLOUD_RUN_DIR:-/run/nanocloud}"
ENV_FILE="${NANOCLOUD_CLUSTER_ENV:-/etc/nanocloud.io/cluster.env}"

# The store holds Secrets, minted tokens and (in vault.img) the sealed keys,
# and the store writes its files 0644: the DIRECTORY is what keeps them from
# every other local user, so it is 0700 and the runtime's on every start (an
# upgrade from a 0755 store is closed too). Not a service-wide UMask: pod
# processes inherit the service's umask, and a container's files are not
# ours to restrict. lattice/ holds the replicated store inside it.
STORE="$STATE/control-plane/store"
LATTICE="$STORE/lattice"
# Each Pod's own storage (its files and its store), rooted by its identity
# (the graph's `owner_fs` `root`): the runtime's.
OWNERS="$STATE/owners"
# The image cache: blobs the pull writes (the runtime's, through its `fs`),
# and trees/, the tree root (`--tree-root`): where fluxor's image_unpack has
# the volume provider build each image's root and publish it whole, and the
# workload provider mounts it from. The providers' alone, closed to others
# (the provider refuses a tree root others may reach), and mounted nosuid,
# nodev, so nothing an image ships is setuid on the host or a device: in
# `rooted` the tree root is a nosuid, nodev mount of its own (`start`); in
# `user` the workload provider attaches each tree nosuid, nodev itself.
IMAGE="$STATE/image"
BLOBS="$IMAGE/blobs"
TREES="$IMAGE/trees"
# The mount root (`--mount-root`): each Pod's volumes, one directory per Pod,
# which the volume provider mounts beneath and the workload provider binds
# into its containers. In `rooted` it is root's, and the workload provider
# (no file capability) traverses it by its group.
MOUNTS="$STATE/mounts"
# The runtime's instance state (`--state-dir`): it holds the instance lock
# for the runtime's life, and the instance tag every host object the node
# makes is named by is a digest of this path, so a restart's boot reclaim
# finds its previous life's objects. The runtime's, and the net provider's,
# which keeps its host state there.
INSTANCE="$STATE/instance"

fail() { echo "nanocloud-layout: $*" >&2; exit 1; }

# The image trees are never inside a root a workload's volumes or storage
# live under: in `user` the image layers and the volumes' projections share
# an owner, and the volume provider tells its own files from a workload's by
# owner, so a tree reachable as a volume could be forged through.
case "$TREES/" in "$MOUNTS"/*|"$OWNERS"/*) fail "the tree root $TREES lies inside a volume root" ;; esac
case "$MOUNTS/" in "$TREES"/*) fail "the mount root $MOUNTS lies inside the tree root" ;; esac

# The configured mode: the last NANOCLOUD_PRIVILEGE= in cluster.env, or
# nothing when it has none.
configured_mode() {
    [ -r "$ENV_FILE" ] || return 0
    m="$(sed -n 's/^[[:space:]]*NANOCLOUD_PRIVILEGE=//p' "$ENV_FILE" | tail -n 1 | tr -d "\"' \t")"
    case "$m" in
        ""|user|rooted) printf '%s' "$m" ;;
        *) fail "$ENV_FILE: NANOCLOUD_PRIVILEGE=$m is neither user nor rooted" ;;
    esac
}

check_mode() {
    case "${1:-}" in user|rooted) ;; *) fail "the privilege mode is user or rooted, not '${1:-}'" ;; esac
}

need_root() { [ "$(id -u)" = 0 ] || fail "$1 runs as root"; }

# ── accounts ──────────────────────────────────────────────────────────────

make_account() {
    id -u "$1" >/dev/null 2>&1 && return 0
    useradd --system --user-group --no-create-home --home-dir /nonexistent \
        --shell /usr/sbin/nologin "$1" \
        || fail "cannot create the user $1; the node will not start"
}

# drop_ranges <user>: remove every subuid and subgid range the user holds.
drop_ranges() {
    id -u "$1" >/dev/null 2>&1 || return 0
    for kind in uid gid; do
        grep "^$1:" "/etc/sub$kind" 2>/dev/null | while IFS=: read -r _ start count; do
            usermod "--del-sub${kind}s" "$start-$((start + count - 1))" "$1"
        done
    done
}

# set_range <user> <start> <count>: the user's one subuid and subgid range;
# any other range of the user's is replaced.
set_range() {
    for kind in uid gid; do
        F="/etc/sub$kind"
        if grep -qx "$1:$2:$3" "$F" 2>/dev/null && [ "$(grep -c "^$1:" "$F")" = 1 ]; then
            continue
        fi
        grep "^$1:" "$F" 2>/dev/null | while IFS=: read -r _ start count; do
            usermod "--del-sub${kind}s" "$start-$((start + count - 1))" "$1"
        done
        usermod "--add-sub${kind}s" "$2-$(($2 + $3 - 1))" "$1"
    done
}

accounts() {
    need_root accounts
    case "$1" in
        user)
            make_account nanocloud
            # A `rooted` profile's range would overlap this one: one owner
            # for every id.
            drop_ranges nanocloud-provider
            set_range nanocloud 2000000 65536
            ;;
        rooted)
            make_account nanocloud
            make_account nanocloud-provider
            make_account nanocloud-secret
            # The runtime holds no ids of the workloads': a `user` profile's
            # range is the provider's now.
            drop_ranges nanocloud
            set_range nanocloud-provider 2000000 4194304
            ;;
    esac
}

# ── re-owning ─────────────────────────────────────────────────────────────

# map_owner <from> <to> <dir>...: what <from> owns (as user, and as group)
# beneath the dirs becomes <to>'s. Never across a mount (a volume's own
# filesystem is its workload's), never through a link (-execdir names each
# entry relative to its own directory, and chown -h changes a link itself).
map_owner() {
    from="$1" to="$2"; shift 2
    id -u "$from" >/dev/null 2>&1 || return 0
    for d in "$@"; do
        [ -d "$d" ] || continue
        find "$d" -xdev -user "$from" -execdir chown -h "$to" {} +
        find "$d" -xdev -group "$from" -execdir chgrp -h "$to" {} +
    done
}

reown() {
    need_root reown
    [ -d "$STATE" ] || return 0
    case "$1" in
        user)
            for from in fluxor fluxor-provider fluxor-secret nanocloud-provider nanocloud-secret; do
                map_owner "$from" nanocloud "$STATE"
            done
            ;;
        rooted)
            map_owner fluxor nanocloud "$STATE"
            map_owner fluxor-provider nanocloud-provider "$STATE"
            map_owner fluxor-secret nanocloud-secret "$STATE"
            # What a `user` node's providers built and mounted, as the one
            # account, is the providers' here.
            map_owner nanocloud nanocloud-provider "$TREES" "$MOUNTS"
            ;;
    esac
}

# ── the layout ────────────────────────────────────────────────────────────

# anchor <dir>: a root-owned directory the node's own hang from (as root
# only). Being root's, the node's account cannot replace what is in it.
anchor() {
    [ -L "$1" ] && fail "$1 is a symbolic link, not the node's directory"
    [ -d "$1" ] || mkdir -p "$1"
    chown root:root "$1"
    chmod 0755 "$1"
}

# place <mode> <owner> <group> <dir>: one of the node's directories. As root
# it is made, owned and moded; as the node's account (a `user` node's start)
# it is made where its parent is the account's own, and moded where the
# account owns it: anything else is postinst's to fix.
place() {
    [ -L "$4" ] && fail "$4 is a symbolic link, not the node's directory"
    if [ "$(id -u)" = 0 ]; then
        [ -d "$4" ] || mkdir "$4"
        chown -h "$2:$3" "$4"
    else
        [ -d "$4" ] || mkdir "$4" 2>/dev/null \
            || fail "$4 is missing and $(id -un) cannot make it: run dpkg-reconfigure nanocloud"
        [ "$(stat -c %U "$4")" = "$2" ] \
            || fail "$4 is $(stat -c %U:%G "$4")'s, not $2's: run dpkg-reconfigure nanocloud"
    fi
    chmod "$1" "$4"
}

# layout <mode> <node user>
layout() {
    if [ "$(id -u)" = 0 ]; then
        anchor "$STATE"
        anchor "$STATE/control-plane"
    fi
    case "$1" in
        user)
            # One account: every directory is its own, and closed to others.
            u="$2"; g="$(id -gn "$u")"
            place 0700 "$u" "$g" "$STORE"
            place 0700 "$u" "$g" "$LATTICE"
            place 0700 "$u" "$g" "$OWNERS"
            place 0700 "$u" "$g" "$IMAGE"
            place 0700 "$u" "$g" "$BLOBS"
            place 0700 "$u" "$g" "$TREES"
            place 0700 "$u" "$g" "$MOUNTS"
            place 0700 "$u" "$g" "$INSTANCE"
            ;;
        rooted)
            place 0700 nanocloud nanocloud "$STORE"
            place 0700 nanocloud nanocloud "$LATTICE"
            place 0700 nanocloud nanocloud "$OWNERS"
            # The image directory: the runtime's, traversed by the providers
            # to the tree root.
            place 0750 nanocloud nanocloud-provider "$IMAGE"
            place 0750 nanocloud nanocloud "$BLOBS"
            place 0700 nanocloud-provider nanocloud-provider "$TREES"
            place 0750 root nanocloud-provider "$MOUNTS"
            place 0770 nanocloud nanocloud-provider "$INSTANCE"
            ;;
    esac
}

install_layout() {
    need_root install
    layout "$1" nanocloud
    # What the runtime itself reads and writes is handed to it whole: the
    # store (lattice/, the vault's vault.img), each Pod's own files, the
    # image cache's blobs and the instance state. Never the tree root or the
    # mount root, whose entries are the workloads' own ids.
    chown -hR nanocloud:nanocloud "$STORE" "$OWNERS" "$BLOBS"
    if [ "$1" = user ]; then
        chown -hR nanocloud:nanocloud "$INSTANCE"
    else
        chown -hR nanocloud:nanocloud-provider "$INSTANCE"
    fi
    # The script-assembled rootfs/ of an earlier release is not a source
    # root: removed.
    rm -rf "$IMAGE/rootfs"
}

start() {
    if [ "$(id -u)" = 0 ]; then running=rooted; else running=user; fi
    configured="$(configured_mode)"
    [ "${configured:-user}" = "$running" ] \
        || fail "$ENV_FILE says NANOCLOUD_PRIVILEGE=${configured:-user}, but the node was started as $(id -un) (a $running node): run dpkg-reconfigure nanocloud to apply the profile"
    layout "$running" "$(id -un)"
    if [ "$running" = rooted ]; then
        mountpoint -q "$TREES" || mount --bind "$TREES" "$TREES"
        mount -o remount,bind,nosuid,nodev "$TREES"
        # The rendered graph's directory (RuntimeDirectory=, root's): the
        # runtime reads it by its group.
        [ -d "$RUN" ] && chgrp nanocloud "$RUN"
    fi
    return 0
}

case "${1:-}" in
    mode) configured_mode ;;
    accounts) check_mode "${2:-}"; accounts "$2" ;;
    reown) check_mode "${2:-}"; reown "$2" ;;
    install) check_mode "${2:-}"; install_layout "$2" ;;
    start) start ;;
    *) fail "usage: nanocloud-layout.sh mode | accounts <mode> | reown <mode> | install <mode> | start" ;;
esac
