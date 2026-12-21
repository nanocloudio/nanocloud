// A Deployment's rollout facts: what its ReplicaSets hold, summed, beside
// the Deployment's strategy resolved to numbers. `include!`d by store_source
// for its `rollout` param; the store reads (listing a Deployment's
// ReplicaSets, reading each whole) are the source's, and this file is pure.
//
// A Deployment's step is one decision per ReplicaSet (deployment.plan), and
// a per-record decision cannot sum a set or rank it. The sums and ranks are
// facts about the set, so they are taken here, once per Deployment, and
// every record of the Deployment carries them:
//
//   the Deployment   replicas (1 when absent), maxSurge and maxUnavailable
//                    as counts (an int, or a percentage of replicas: surge
//                    rounded up, unavailable down; 25% each when absent; a
//                    surge and unavailable of 0 each is unavailable 1, as
//                    upstream), Recreate, paused, revisionHistoryLimit (10),
//                    progressDeadlineSeconds (600), minReadySeconds (0)
//   each ReplicaSet  whether it runs the current template (its
//                    pod-template-hash is the Deployment's), its replicas,
//                    Pods, ready and available Pods, revision and
//                    minReadySeconds; for an old one, the replicas of the
//                    old ones older than it (the scale-down order is oldest
//                    revision first), and, when it is scaled to zero with no
//                    Pods left, its rank among such counted from the newest
//   the set          the new ReplicaSet's replicas, available and Pods, the
//                    old ones' sums, every ReplicaSet's ready Pods, the
//                    highest revision, how many hold replicas, and a digest
//                    of the rollout's progress
//
// A Deployment whose template has no ReplicaSet yet gets one more entry,
// `have` false, named by the template's hash: the ReplicaSet to create. So
// every Deployment has exactly one entry with `new` set, and a status
// decision reads the Deployment from it.

/// ReplicaSets one Deployment's facts hold. A Deployment keeps
/// `revisionHistoryLimit` old ones (10 by default) beside its new one; one
/// past this many is not seen, and neither stepped nor collected.
pub const RO_MAX: usize = 64;
/// The longest ReplicaSet name suffix after `<deployment>-` (a template
/// hash is 8 hex digits).
pub const RO_SEG: usize = 40;

#[derive(Clone, Copy)]
pub struct RoRs {
    pub seg: [u8; RO_SEG],
    pub sl: u8,
    /// Runs the Deployment's current template.
    pub new: bool,
    /// Exists (false: the new ReplicaSet, to create).
    pub have: bool,
    pub rep: i64,
    pub av: i64,
    pub pods: i64,
    pub ready: i64,
    pub rev: i64,
    pub mr: i64,
    pub before: i64,
    pub zrank: i64,
}

impl Default for RoRs {
    fn default() -> Self {
        Self::new()
    }
}

impl RoRs {
    pub const fn new() -> RoRs {
        RoRs {
            seg: [0; RO_SEG],
            sl: 0,
            new: false,
            have: false,
            rep: 0,
            av: 0,
            pods: 0,
            ready: 0,
            rev: 0,
            mr: 0,
            before: 0,
            zrank: -1,
        }
    }
    pub fn seg(&self) -> &[u8] {
        self.seg.get(..self.sl as usize).unwrap_or(&[])
    }
}

pub struct RoSet {
    pub n: usize,
    pub rs: [RoRs; RO_MAX],
    pub want: i64,
    pub surge: i64,
    pub unav: i64,
    pub recreate: i64,
    pub paused: i64,
    pub limit: i64,
    pub deadline: i64,
    pub minready: i64,
    pub n_rep: i64,
    pub n_av: i64,
    pub n_pods: i64,
    pub o_rep: i64,
    pub o_av: i64,
    pub o_pods: i64,
    pub ready: i64,
    pub maxrev: i64,
    pub active: i64,
    pub prog: [u8; 8],
    /// The template's hash, as the source's `hash` digests it.
    pub hash: [u8; 8],
}

impl Default for RoSet {
    fn default() -> Self {
        Self::new()
    }
}

impl RoSet {
    pub const fn new() -> RoSet {
        RoSet {
            n: 0,
            rs: [RoRs::new(); RO_MAX],
            want: 0,
            surge: 0,
            unav: 0,
            recreate: 0,
            paused: 0,
            limit: 0,
            deadline: 0,
            minready: 0,
            n_rep: 0,
            n_av: 0,
            n_pods: 0,
            o_rep: 0,
            o_av: 0,
            o_pods: 0,
            ready: 0,
            maxrev: 0,
            active: 0,
            prog: [b'0'; 8],
            hash: [b'0'; 8],
        }
    }
}

/// The scalar at the dotted `path` of `doc`, or None.
fn ro_at<'a>(doc: &'a [u8], path: &'a [u8]) -> Option<&'a [u8]> {
    let mut segs: [&[u8]; 6] = [&[]; 6];
    let n = ro_split(path, &mut segs);
    j_path(doc, segs.get(..n).unwrap_or(&[]))
}

/// Dotted path segments, a double-quoted segment one key (an annotation's
/// name carries dots).
fn ro_split<'a>(spec: &'a [u8], segs: &mut [&'a [u8]; 6]) -> usize {
    let mut n = 0usize;
    let mut i = 0usize;
    while i <= spec.len() && n < segs.len() {
        let (seg, next) = if spec.get(i) == Some(&b'"') {
            let rest = spec.get(i + 1..).unwrap_or(&[]);
            let close = rest.iter().position(|&b| b == b'"').unwrap_or(rest.len());
            (rest.get(..close).unwrap_or(&[]), i + close + 3)
        } else {
            let rest = spec.get(i..).unwrap_or(&[]);
            let dot = rest.iter().position(|&b| b == b'.').unwrap_or(rest.len());
            (rest.get(..dot).unwrap_or(&[]), i + dot + 1)
        };
        if let Some(slot) = segs.get_mut(n) {
            *slot = seg;
        }
        n += 1;
        if next > spec.len() {
            break;
        }
        i = next;
    }
    n
}

/// A non-negative decimal, or None when `raw` is not one.
fn ro_dec(raw: &[u8]) -> Option<i64> {
    if raw.is_empty() || raw.len() > 18 {
        return None;
    }
    let mut v = 0i64;
    for &c in raw {
        if !c.is_ascii_digit() {
            return None;
        }
        v = v * 10 + i64::from(c - b'0');
    }
    Some(v)
}

/// The integer at `path`, `dflt` when absent or not one.
fn ro_int(doc: &[u8], path: &[u8], dflt: i64) -> i64 {
    ro_at(doc, path).and_then(ro_dec).unwrap_or(dflt)
}

/// An int-or-percentage of `total`, as upstream resolves maxSurge (`up`)
/// and maxUnavailable; `dflt_pct` percent when absent or not one.
fn ro_scaled(raw: Option<&[u8]>, total: i64, up: bool, dflt_pct: i64) -> i64 {
    let pct = |p: i64| -> i64 {
        let x = p.saturating_mul(total);
        if up {
            (x + 99) / 100
        } else {
            x / 100
        }
    };
    match raw {
        Some(r) if r.last() == Some(&b'%') => match ro_dec(r.get(..r.len() - 1).unwrap_or(&[])) {
            Some(p) => pct(p),
            None => pct(dflt_pct),
        },
        Some(r) => ro_dec(r).unwrap_or_else(|| pct(dflt_pct)),
        None => pct(dflt_pct),
    }
}

/// Begin a Deployment's facts: its spec resolved, no ReplicaSets yet.
/// `hash` is the template's digest (8 hex digits).
pub fn ro_begin(set: &mut RoSet, dep: &[u8], hash: &[u8; 8]) {
    set.n = 0;
    set.hash = *hash;
    let want = ro_int(dep, b"spec.replicas", 1);
    set.want = want;
    set.recreate = i64::from(ro_at(dep, b"spec.strategy.type") == Some(&b"Recreate"[..]));
    set.paused = i64::from(ro_at(dep, b"spec.paused") == Some(&b"true"[..]));
    set.limit = ro_int(dep, b"spec.revisionHistoryLimit", 10);
    set.deadline = ro_int(dep, b"spec.progressDeadlineSeconds", 600);
    set.minready = ro_int(dep, b"spec.minReadySeconds", 0);
    if set.recreate != 0 {
        set.surge = 0;
        set.unav = want;
    } else {
        set.surge = ro_scaled(
            ro_at(dep, b"spec.strategy.rollingUpdate.maxSurge"),
            want,
            true,
            25,
        );
        set.unav = ro_scaled(
            ro_at(dep, b"spec.strategy.rollingUpdate.maxUnavailable"),
            want,
            false,
            25,
        );
        if set.surge == 0 && set.unav == 0 {
            set.unav = 1;
        }
    }
}

/// Whether the ReplicaSet `rs` is the Deployment `name`'s: its first owner
/// reference names a Deployment of that name (an owner is found by kind and
/// name, as garbage collection finds it).
pub fn ro_owned(rs: &[u8], name: &[u8]) -> bool {
    ro_at(rs, b"metadata.ownerReferences.0.kind") == Some(&b"Deployment"[..])
        && ro_at(rs, b"metadata.ownerReferences.0.name") == Some(name)
}

/// Add the ReplicaSet `<deployment>-<seg>` whose document is `rs`.
pub fn ro_add(set: &mut RoSet, seg: &[u8], rs: &[u8]) {
    if set.n >= RO_MAX || seg.len() > RO_SEG {
        return;
    }
    let Some(e) = set.rs.get_mut(set.n) else {
        return;
    };
    *e = RoRs::new();
    for (d, &c) in e.seg.iter_mut().zip(seg.iter()) {
        *d = c;
    }
    e.sl = seg.len() as u8;
    e.have = true;
    e.new = ro_at(rs, b"metadata.labels.pod-template-hash") == Some(&set.hash[..]);
    e.rep = ro_int(rs, b"spec.replicas", 1);
    e.av = ro_int(rs, b"status.availableReplicas", 0);
    e.pods = ro_int(rs, b"status.replicas", 0);
    e.ready = ro_int(rs, b"status.readyReplicas", 0);
    e.rev = ro_int(
        rs,
        b"metadata.annotations.\"deployment.kubernetes.io/revision\"",
        0,
    );
    e.mr = ro_int(rs, b"spec.minReadySeconds", 0);
    set.n += 1;
}

/// Whether entry `a` comes before entry `b` in revision order (ties by name).
fn ro_older(a: &RoRs, b: &RoRs) -> bool {
    if a.rev != b.rev {
        return a.rev < b.rev;
    }
    a.seg() < b.seg()
}

/// The set's facts, once every ReplicaSet is added: the new ReplicaSet's
/// entry made when there is none, the sums, the order and the ranks.
pub fn ro_finish(set: &mut RoSet) {
    let mut has_new = false;
    for e in set.rs.iter().take(set.n) {
        has_new |= e.new;
    }
    if !has_new && set.n < RO_MAX {
        if let Some(e) = set.rs.get_mut(set.n) {
            *e = RoRs::new();
            for (d, &c) in e.seg.iter_mut().zip(set.hash.iter()) {
                *d = c;
            }
            e.sl = 8;
            e.new = true;
            e.rep = 0;
            set.n += 1;
        }
    }
    let (mut n_rep, mut n_av, mut n_pods) = (0i64, 0i64, 0i64);
    let (mut o_rep, mut o_av, mut o_pods) = (0i64, 0i64, 0i64);
    let (mut ready, mut maxrev, mut active) = (0i64, 0i64, 0i64);
    for e in set.rs.iter().take(set.n) {
        if e.new {
            n_rep += e.rep;
            n_av += e.av;
            n_pods += e.pods;
        } else {
            o_rep += e.rep;
            o_av += e.av;
            o_pods += e.pods;
        }
        ready += e.ready;
        if e.rev > maxrev {
            maxrev = e.rev;
        }
        if e.have && e.rep > 0 {
            active += 1;
        }
    }
    set.n_rep = n_rep;
    set.n_av = n_av;
    set.n_pods = n_pods;
    set.o_rep = o_rep;
    set.o_av = o_av;
    set.o_pods = o_pods;
    set.ready = ready;
    set.maxrev = maxrev;
    set.active = active;
    let n = set.n;
    let mut i = 0usize;
    while i < n {
        let Some(&me) = set.rs.get(i) else {
            break;
        };
        let mut before = 0i64;
        let mut zrank = -1i64;
        let idle = !me.new && me.have && me.rep == 0 && me.pods == 0;
        if idle {
            zrank = 0;
        }
        for (j, o) in set.rs.iter().take(n).enumerate() {
            if j == i || o.new || !o.have {
                continue;
            }
            if ro_older(o, &me) {
                before += o.rep;
            } else if idle && o.rep == 0 && o.pods == 0 {
                // Newer and also idle: one more kept ahead of this one.
                zrank += 1;
            }
        }
        if let Some(e) = set.rs.get_mut(i) {
            e.before = if me.new { 0 } else { before };
            e.zrank = zrank;
        }
        i += 1;
    }
    // The progress digest: what changes as a rollout moves — the template,
    // and the new and old ReplicaSets' replicas, available and Pods.
    let mut h: u32 = 0x811c_9dc5;
    let mut mix = |b: u8| {
        h ^= u32::from(b);
        h = h.wrapping_mul(0x0100_0193);
    };
    for &c in set.hash.iter() {
        mix(c);
    }
    for v in [n_rep, n_av, n_pods, o_rep, o_av, o_pods] {
        mix(b':');
        for k in 0..8 {
            mix((v >> (k * 8)) as u8);
        }
    }
    let mut x = h;
    let mut k = 8usize;
    while k > 0 {
        k -= 1;
        let d = (x & 0xf) as u8;
        if let Some(slot) = set.prog.get_mut(k) {
            *slot = if d < 10 { b'0' + d } else { b'a' + d - 10 };
        }
        x >>= 4;
    }
}
