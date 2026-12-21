// Whether a Pod needs its node to make volumes, and whether a node makes
// them: the one rule the scheduler (sched.rs, a filter) and pod_resolve
// (podres.rs, a refusal) apply, so the two never disagree. `include!`d
// after json.rs.
//
// A node makes volumes when its graph composes the volume chain (a
// `volume_files` module and the writer of /volume-binds/, the binds a
// sandbox waits for). It says so in its Node's labels, `nanocloud.io/volumes:
// "true"` — nanocloud-graph.sh derives the label from the graph the node runs
// and its lease writes it. A node that says nothing makes none.
//
// A Pod needs volumes when its node would bind any for it:
//   - a container's `volumeMounts` (a graph-backed Pod's one container, the
//     subgraph; every container and init container of any other Pod);
//   - a container of an image, outside a graph-backed Pod: its resolv.conf
//     is a bind the volume chain makes;
//   - rendered files (a `files.nanocloud.io/<container>` annotation), each a
//     volume of its own;
//   - `automountServiceAccountToken: true` on the Pod itself: the token
//     asked for by name.
// The ServiceAccount token a Pod is given without asking (no
// `automountServiceAccountToken` on the Pod) is the node's own projection,
// made where the node makes volumes and left out where it makes none.

/// The label a node that makes volumes carries.
pub const PV_LABEL: &[u8] = b"nanocloud.io/volumes";

/// Member `k` of the object `b`, raw (a string with its quotes).
fn pv_member<'a>(b: &'a [u8], k: &[u8]) -> Option<&'a [u8]> {
    let i = j_obj_get(b, 0, k)?;
    let e = j_skip(b, i);
    b.get(i..e)
}

/// Element `n` of the array `b`, raw.
fn pv_elem(b: &[u8], n: usize) -> Option<&[u8]> {
    let i = j_arr_get(b, 0, n)?;
    let e = j_skip(b, i);
    b.get(i..e)
}

/// A raw value's scalar: a string's content, a literal's bytes; empty for
/// an object, an array or no value.
fn pv_scalar(v: Option<&[u8]>) -> &[u8] {
    match v {
        Some(r) if !matches!(r.first(), Some(b'{') | Some(b'[')) => j_scalar(r, 0),
        _ => &[],
    }
}

/// A raw value that is an array with at least one element.
fn pv_nonempty(v: Option<&[u8]>) -> bool {
    match v {
        Some(r) => r.first() == Some(&b'[') && pv_elem(r, 0).is_some(),
        None => false,
    }
}

/// Whether the containers of list `list` bind volumes: one with mounts, or,
/// outside a graph-backed Pod, one of an image. A graph-backed Pod is its
/// first container only.
fn pv_ctrs_need(pspec: &[u8], list: &[u8], graph: bool) -> bool {
    let Some(l) = pv_member(pspec, list) else {
        return false;
    };
    let mut n = 0usize;
    while let Some(c) = pv_elem(l, n) {
        if pv_nonempty(pv_member(c, b"volumeMounts")) {
            return true;
        }
        if !graph && !pv_scalar(pv_member(c, b"image")).is_empty() {
            return true;
        }
        if graph {
            return false;
        }
        n += 1;
    }
    false
}

/// Whether the object `b` has a member whose name starts with `prefix`.
fn pv_has_prefixed(b: &[u8], prefix: &[u8]) -> bool {
    let mut j = j_ws(b, 0);
    if b.get(j) != Some(&b'{') {
        return false;
    }
    j += 1;
    loop {
        j = j_ws(b, j);
        if b.get(j) != Some(&b'"') {
            return false;
        }
        let ks = j + 1;
        let mut ke = ks;
        while ke < b.len() && b.get(ke) != Some(&b'"') {
            ke += 1;
        }
        if b.get(ks..ke).is_some_and(|k| k.starts_with(prefix)) {
            return true;
        }
        j = j_ws(b, ke + 1);
        if b.get(j) != Some(&b':') {
            return false;
        }
        j = j_ws(b, j_skip(b, j_ws(b, j + 1)));
        if b.get(j) != Some(&b',') {
            return false;
        }
        j += 1;
    }
}

/// Whether the Pod `pod` (the object whole) needs its node to make volumes.
pub fn pv_needs(pod: &[u8]) -> bool {
    let pspec = pv_member(pod, b"spec").unwrap_or(b"{}");
    let ann = pv_member(pod, b"metadata").and_then(|m| pv_member(m, b"annotations"));
    if ann.is_some_and(|a| pv_has_prefixed(a, b"files.nanocloud.io/")) {
        return true;
    }
    if pv_scalar(pv_member(pspec, b"automountServiceAccountToken")) == b"true" {
        return true;
    }
    let graph = pv_scalar(pv_member(pspec, b"runtimeClassName")) == b"fluxor";
    pv_ctrs_need(pspec, b"containers", graph)
        || (!graph && pv_ctrs_need(pspec, b"initContainers", false))
}

/// Whether a node with these labels (its Node's `metadata.labels`) makes
/// volumes.
pub fn pv_makes(labels: &[u8]) -> bool {
    pv_scalar(pv_member(labels, PV_LABEL)) == b"true"
}
