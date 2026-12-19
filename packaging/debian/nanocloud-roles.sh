#!/usr/bin/env bash
# Compose every role graph the package carries: each template (the control
# plane, a worker, the CLI applet) with each combination of the features it
# has a part for, once per role key (nanocloud-compose.sh), and per template
# its markers, from which a node computes its own key (nanocloud-graph.sh).
#
#   nanocloud-roles.sh <lowered graphs dir> <roles dir>
#
# The package build runs it (build.sh), and so do the tests of the installed
# shape, so they stage exactly the package's roles.
set -euo pipefail

GRAPHS="$1"
ROLES="$2"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
mkdir -p "${ROLES}"
for T in controlplane worker cli; do
    SRC="${GRAPHS}/fluxor-${T}.yaml"
    [[ -r "${SRC}" ]] || { echo "nanocloud-roles: no template ${SRC}" >&2; exit 1; }
    grep -o '__KUBELET_MODULES__\|__SERVICES_MODULES__\|__API_IDENTITY__' "${SRC}" | sort -u >"${ROLES}/${T}.markers" || true
    ROLE=plane
    [[ "${T}" == worker ]] && ROLE=node
    for PODS in 0 1; do for TRUST in pins authority; do for NP in 0 1; do
    for PULL in tls plain none; do for CCA in 0 1; do
        FEATURES=(NANOCLOUD_ROLE="${ROLE}" NANOCLOUD_PODS="${PODS}" NANOCLOUD_PEER_TRUST="${TRUST}"
                  NANOCLOUD_NETPOLICY="${NP}" NANOCLOUD_IMAGE_PULL="${PULL}" NANOCLOUD_API_CLIENT_CA="${CCA}")
        KEY="$(env "${FEATURES[@]}" sh "${HERE}/nanocloud-compose.sh" --key "${SRC}")"
        [[ -f "${ROLES}/${KEY}.yaml" ]] && continue
        env "${FEATURES[@]}" sh "${HERE}/nanocloud-compose.sh" "${SRC}" "${ROLES}/${KEY}.yaml"
        # The same key from the markers alone, as a node computes it.
        [[ "$(env "${FEATURES[@]}" sh "${HERE}/nanocloud-compose.sh" --key "${ROLES}/${T}.markers")" == "${KEY}" ]] \
            || { echo "nanocloud-roles: role ${KEY}: its markers give another key" >&2; exit 1; }
    done; done; done; done; done
done
chmod 644 "${ROLES}"/*
