#!/usr/bin/env bash
# Live E2E for the INSTALLED control plane's store, as nanocloud.service runs it.
#
# The claim under test: the shipped unit runs the control-plane graph on the
# lattice store in its state directory, never on fluxor's host store — and a
# node upgraded from the host store keeps its objects: the host store.log it
# still has is imported into lattice once, at the first start, and not again.
#
# The unit's own WorkingDirectory and Environment= lines are read from
# packaging/debian/nanocloud.service, and its ExecStart runtime flags from the
# `user` privilege profile's drop-in (packaging/debian/privilege-user.conf,
# what a fresh install runs; with /var/lib/nanocloud.io mapped into a temp
# dir), so the test runs what the package installs, not a copy of it. It runs
# them as this user, as a `user` node runs as its one account; the `rooted`
# profile's ExecStart is held to the same flags but for the identities and
# the capability ceiling.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
. "$ROOT/scripts/fluxor-env.sh"
UNIT="$ROOT/packaging/debian/nanocloud.service"
USER_CONF="$ROOT/packaging/debian/privilege-user.conf"
ROOTED_CONF="$ROOT/packaging/debian/privilege-rooted.conf"
GRAPH="$NC_GRAPHS/debian/fluxor-controlplane.yaml"
PORT=7443

command -v fluxor >/dev/null || { echo "FAIL: fluxor CLI not on PATH"; exit 1; }
command -v openssl >/dev/null || { echo "FAIL: openssl not found"; exit 1; }

D="$(mktemp -d /tmp/nc-unit-XXXXXX)"
RUNTIME_PID=""
cleanup() {
  if [ -n "$RUNTIME_PID" ]; then kill "$RUNTIME_PID" 2>/dev/null || true; wait "$RUNTIME_PID" 2>/dev/null || true; fi
  if [ -n "${KEEP:-}" ]; then echo "kept: $D"; else sudo -n rm -rf "$D" 2>/dev/null || rm -rf "$D"; fi
}
trap cleanup EXIT
fail() { echo "FAIL: $1"; tail -30 "$D/run.log" 2>/dev/null || true; exit 1; }

echo "== 1. the unit's store settings =="
# The runtime's settings are its flags; a variable it no longer reads would be
# a setting silently dropped.
grep -En "^Environment=$NC_RETIRED_RUNTIME_ENV" "$UNIT" \
  && fail "the unit sets a variable the runtime no longer reads: its settings are runtime flags"
unit_val() { sed -n "s#^$1=##p" "$UNIT" | head -1; }
# A directive with its continuation lines joined, as systemd reads it.
unit_line() { awk -v k="$1=" 'index($0,k)==1{l=substr($0,length(k)+1); while (l ~ /\\$/ && (getline n) > 0) {sub(/\\$/,"",l); sub(/^[ \t]+/,"",n); l=l n}; print l; exit}' "${2:-$UNIT}"; }
WD="$(unit_val WorkingDirectory)"
case "$WD" in
  /var/lib/nanocloud.io/*) ;;
  *) fail "WorkingDirectory is $WD, not the state directory: the lattice store would not live with the node's state" ;;
esac
map() { printf '%s' "${1//\/var\/lib\/nanocloud.io/$D/var}"; }
STORE="$(map "$WD")"
declare -a ENVV=()
while IFS= read -r kv; do
  k="${kv%%=*}"; v="${kv#*=}"
  case "$k" in
    FLUXOR_PROJECT_ROOT) v="$ROOT" ;;   # the package installs the tree there
    *) v="$(map "$v")" ;;
  esac
  ENVV+=("$k=$v")
done < <(sed -n 's#^Environment=##p' "$UNIT")
# ExecStart: `fluxor run` of the rendered graph, then the runtime's flags.
# The unit has none of its own: a profile's drop-in supplies it.
[ -z "$(unit_line ExecStart)" ] || fail "the unit runs an ExecStart of its own, whatever the privilege profile"
read -r -a EXEC <<<"$(unit_line ExecStart "$USER_CONF")"
[ "${EXEC[*]:0:5}" = "/usr/bin/fluxor run /run/nanocloud/graph.yaml --params /run/nanocloud/node.params" ] \
  || fail "the unit does not run its role's graph with the values it wrote: ${EXEC[*]}"
declare -a RFLAGS=()
for f in "${EXEC[@]:5}"; do
  case "$f" in
    --runtime-flag=--*=*) RFLAGS+=("$(map "$f")") ;;
    *) fail "ExecStart carries '$f', not a runtime flag" ;;
  esac
done
rflag() { local f; for f in "${RFLAGS[@]}"; do case "$f" in --runtime-flag=--$1=*) printf '%s' "${f#*--$1=}"; return 0 ;; esac; done; }
printf '   %s\n' "WorkingDirectory=$WD" "${ENVV[@]}" "${RFLAGS[@]}"
# A `user` node names no identities: the runtime runs as the one it was
# started as. `rooted` names all three and otherwise runs the same flags,
# its ceiling adding the capabilities admission refuses a `user` node.
read -r -a REXEC <<<"$(unit_line ExecStart "$ROOTED_CONF")"
ceiling() { tr ',' '\n' <<<"${1#*--workload-cap-ceiling=}" | sort; }
UCEIL="" RCEIL=""; declare -a UREST=() RREST=() RIDS=()
for f in "${EXEC[@]}"; do
  case "$f" in
    *--service-user=*|*--provider-user=*|*--secret-provider-user=*) fail "the user profile names an identity: $f" ;;
    *--workload-cap-ceiling=*) UCEIL="$(ceiling "$f")" ;;
    *) UREST+=("$f") ;;
  esac
done
for f in "${REXEC[@]}"; do
  case "$f" in
    *--service-user=*|*--provider-user=*|*--secret-provider-user=*) RIDS+=("$f") ;;
    *--workload-cap-ceiling=*) RCEIL="$(ceiling "$f")" ;;
    *) RREST+=("$f") ;;
  esac
done
[ "${RIDS[*]}" = "--runtime-flag=--service-user=nanocloud --runtime-flag=--provider-user=nanocloud-provider --runtime-flag=--secret-provider-user=nanocloud-secret" ] \
  || fail "the rooted profile does not split root across the nanocloud accounts: ${RIDS[*]}"
[ "${UREST[*]}" = "${RREST[*]}" ] || fail "the profiles' ExecStart differ beyond identities and ceiling: '${UREST[*]}' vs '${RREST[*]}'"
# shellcheck disable=SC2086 # one capability per word
[ "$RCEIL" = "$(printf '%s\n' $UCEIL MKNOD NET_ADMIN NET_RAW SYS_ADMIN | sort)" ] \
  || fail "the rooted ceiling is not the user ceiling with MKNOD, NET_ADMIN, NET_RAW and SYS_ADMIN"
[ "$RCEIL" = "$(ceiling "$NC_CAP_CEILING")" ] || fail "fluxor-env.sh's NC_CAP_CEILING is not the rooted profile's ceiling"
echo "   rooted: the same flags, with the three accounts and MKNOD, NET_ADMIN, NET_RAW, SYS_ADMIN in the ceiling"
# ExecStartPre: the directories the unit makes.
mkdir -p "$STORE/lattice"
chmod 0700 "$STORE" "$STORE/lattice"

echo "== 2. an upgraded node: its host store.log holds an object =="
python3 - "$STORE/store.log" <<'PY'
import struct, sys
key = b"/configmaps/default/kept"
val = b'{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"kept","namespace":"default"},"data":{"from":"host store"}}'
with open(sys.argv[1], "ab") as f:
    f.write(struct.pack("<QBHI", 1, 1, len(key), len(val)) + key + val)
PY

echo "== 3. the shipped graph, rendered as the unit renders it, with a test certificate =="
grep -q '^ExecStartPre=/usr/lib/nanocloud/nanocloud-graph.sh --params /run/nanocloud/node.params /usr/share/nanocloud/roles /run/nanocloud/graph.yaml$' "$UNIT" \
  || fail "the unit does not give this node's values for its role's graph before it runs"
# This node as postinst provisions it: the control plane, replica 0 of a
# one-voter group, its peer PKI; and a reader for the test.
nc_controlplane_graph "$STORE" "$D/controlplane.yaml" || fail "the control plane did not render"
# The vault keeps its records in the directory the graph runs in.
grep -q '^    path: "vault.img"$' "$D/controlplane.yaml" \
  || fail "the vault's records are not in the unit's WorkingDirectory"

EXTRA=()   # more runtime flags for a start (step 6: a private host registry)
start() { # start <log>: `fluxor run` as ExecStart, in the unit's environment
  env -C "$STORE" "${ENVV[@]}" FLUXOR_LOG=warn \
    FLUXOR_SEAL_KEY="$(printf '%064x' 7)" \
    fluxor run "$D/controlplane.yaml" "${RFLAGS[@]}" "${EXTRA[@]}" >"$1" 2>&1 &
  RUNTIME_PID=$!
  for _ in $(seq 600); do
    python3 -c "import socket;socket.create_connection(('127.0.0.1',$PORT),timeout=0.2).close()" 2>/dev/null && return 0
    kill -0 "$RUNTIME_PID" 2>/dev/null || fail "the graph exited before binding :$PORT"
    sleep 0.2
  done
  fail "the graph never bound :$PORT"
}
stop() { kill "$RUNTIME_PID" 2>/dev/null || true; wait "$RUNTIME_PID" 2>/dev/null || true; RUNTIME_PID=""; }

echo "== 4. first start: the host log is imported into lattice =="
start "$D/run.log"
nc_store_ready "$STORE" || fail "the store never answered"
for _ in $(seq 40); do
  grep -q '\[kvw\] store.log imported' "$D/run.log" && break
  sleep 0.25
done
grep -q '\[kvw\] store.log imported' "$D/run.log" || fail "the host store.log was not imported"
grep -q '\[kvw\] store provider=1' "$D/run.log" || fail "the lattice store is not the provider"
echo "   imported through the group's log; lattice serves the storage contracts; no host store"
got="$(nc_store_get "$STORE" /configmaps/default/kept)"
stop
case "$got" in *'"from":"host store"'*) ;; *) fail "the imported object is not in lattice: '$got'" ;; esac
echo "   /configmaps/default/kept is in the lattice store"

echo "== 5. restart: the store is kept, and the log is not imported again =="
start "$D/run2.log"
nc_store_ready "$STORE" || fail "the store never answered after the restart"
for _ in $(seq 40); do
  got="$(nc_store_get "$STORE" /configmaps/default/kept)"
  [ -n "$got" ] && break
  sleep 0.25
done
if grep -q '\[kvw\] store.log imported' "$D/run2.log"; then fail "the host log was imported a second time"; fi
stop
case "$got" in *'"from":"host store"'*) ;; *) fail "the object did not survive the restart: '$got'" ;; esac
[ -f "$STORE/store.log" ] || fail "the host log was removed (it is the record of what was imported)"
echo "   kept across the restart, the host log imported once"

echo "== 6. the instance: a state directory of its own, reclaimed after stop =="
# The runtime's state directory (its `--state-dir` flag, the layout's
# instance/): the instance lock lives there and the instance's tag is a
# digest of it, so a restart is the same instance. And once the runtime is
# gone, ExecStopPost collects what it left on the host through the net
# provider the package links into /usr/bin (it made what is collected): as
# the node's account in `user`, privileged (`+`) in `rooted`.
SD=/var/lib/nanocloud.io/instance
SDIR="$(rflag state-dir)"
[ "$SDIR" = "$(map "$SD")" ] || fail "--state-dir ($SDIR) is not the layout's instance directory ($SD)"
grep -qx 'INSTANCE="$STATE/instance"' "$ROOT/packaging/debian/nanocloud-layout.sh" \
  || fail "the layout does not make the instance directory"
[ -f "$SDIR/instance.lock" ] || fail "the runtime did not hold its instance lock in $SDIR"
# The reclaim names the runtime's state directory: the instance tag is its digest.
grep -qx "ExecStopPost=-/usr/bin/fluxor-provider-net reclaim --state-dir $SD" "$USER_CONF" \
  || fail "the user profile does not reclaim its instance, as its account, after stop"
grep -qx "ExecStopPost=-+/usr/bin/fluxor-provider-net reclaim --state-dir $SD" "$ROOTED_CONF" \
  || fail "the rooted profile does not reclaim its instance, privileged, after stop"
grep -q '"${STAGING_ROOT}/usr/bin/fluxor-provider-net"' "$ROOT/packaging/debian/build.sh" \
  || fail "the package does not install /usr/bin/fluxor-provider-net, which ExecStopPost runs"
RT="$(dirname "$(nc_fluxor_runtime "$ROOT")")/fluxor-provider-net"
[ -x "$RT" ] || fail "no net provider to reclaim with: $RT"
reclaim() { # reclaim [privileged]: the unit's ExecStopPost, in its environment
  local pre=()
  # Privileged as `rooted`'s `+` runs it, in a throwaway network namespace: the host's
  # own packet-policy tables are never touched.
  [ "${1:-}" = privileged ] && pre=(sudo -n unshare -n)
  "${pre[@]}" env "${ENVV[@]}" FLUXOR_LOG=warn "$RT" reclaim --state-dir "$SDIR" --run-dir "$D/run"
}
mkdir -p "$D/run"
EXTRA=(--runtime-flag=--run-dir="$D/run")
start "$D/run3.log"
rc=0; out="$(reclaim 2>&1)" || rc=$?
[ "$rc" = 2 ] || fail "reclaim of a live instance exited $rc, not 2: $out"
echo "   live: $(printf '%s\n' "$out" | grep '^reclaim:')"
stop
# Whether the reclaim can finish is whether it may list its packet-policy
# tables: CAP_NET_ADMIN over the network namespace it runs in — asked of
# this process (CapEff bit 12), not of `id -u`. Without it the reclaim stays
# pending (exit 1), which is why `rooted` runs it with `+`; with it (root on
# the host, or root in a user namespace that owns its own network namespace,
# as `unshare -Urn` gives) the stopped instance is reclaimed (exit 0).
CAPEFF="$(awk '/^CapEff:/ {print $2}' /proc/self/status)"
rc=0; out="$(reclaim 2>&1)" || rc=$?
if (( 0x${CAPEFF:-0} & (1 << 12) )); then
  [ "$rc" = 0 ] || fail "a reclaim holding CAP_NET_ADMIN after stop exited $rc, not 0: $out"
  case "$out" in *"reclaimed"*) ;; *) fail "reclaim after stop named no instance: $out" ;; esac
  echo "   stopped, with CAP_NET_ADMIN here (uid $(id -u), CapEff $CAPEFF): $(printf '%s\n' "$out" | grep '^reclaim:')"
  echo "   (the reclaim was privileged already: the sudo leg is not needed)"
else
  [ "$rc" = 1 ] || fail "an unprivileged reclaim after stop exited $rc, not 1 (pending): $out"
  echo "   stopped, unprivileged: $(printf '%s\n' "$out" | grep '^reclaim:')"
  if sudo -n true 2>/dev/null; then
    # A privileged reclaim refuses a host registry another user owns; this
    # test's runtime ran as its user. Hand the registry to root, so the
    # privileged leg reclaims what it finds.
    sudo -n chown -R root:root "$D/run"
    sudo -n chmod 0755 "$D/run"
    rc=0; out="$(reclaim privileged 2>&1)" || rc=$?
    [ "$rc" = 0 ] || fail "a privileged reclaim after stop exited $rc, not 0: $out"
    case "$out" in *"reclaimed"*) ;; *) fail "reclaim after stop named no instance: $out" ;; esac
    echo "   stopped, privileged: $(printf '%s\n' "$out" | grep '^reclaim:')"
  else
    echo "   SKIP the privileged reclaim: no CAP_NET_ADMIN here (CapEff ${CAPEFF:-?}) and no passwordless sudo"
  fi
fi

echo "== E2E green: the installed control plane keeps its store in lattice, and an upgraded node's objects come with it =="
