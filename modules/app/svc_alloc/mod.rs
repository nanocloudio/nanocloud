//! NodePort and LoadBalancer allocation, claimed in the store.
//!
//! See `manifest.toml` for what is allocated and the order of the actions.
//! The store is the allocator's only memory: a claim key per port and per
//! address, created under the ABSENT precondition, so a restart (or a second
//! control plane) cannot hand out what is already held.

#![no_std]

use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;
pub mod json {
    include!("../_shared/json.rs");
}
pub use json::*;
pub mod store {
    use super::*;
    include!("../_shared/store.rs");
}
pub use store::write;
pub use store::*;
pub mod wake {
    use super::*;
    include!("../_shared/wake.rs");
}
use wake::Wake;

const OBJ_PUT: u32 = abi::registry::storage_object::PUT;
const OBJ_GET: u32 = abi::registry::storage_object::GET;
const OBJ_RANGE_GET: u32 = abi::registry::storage_object::RANGE_GET;
const OBJ_DELETE: u32 = abi::registry::storage_object::DELETE;
const OBJ_CLOSE: u32 = abi::registry::storage_object::CLOSE;
const NS_LIST: u32 = abi::registry::storage_namespace::LIST;
const MAX_KEY: usize = 256;

const MAX_PARAM: usize = 32;
/// A Service object, read whole.
const DOC: usize = 16 * 1024;
/// Room for what allocation adds to it.
const OUT: usize = DOC + 1024;
/// Candidates probed per step before the search resumes on the next.
const PROBES: u32 = 256;
/// Ports of one Service this allocator fills.
const MAX_PORTS: usize = 16;

const SERVICES: &[u8] = b"/services/";
const NP_CLAIMS: &[u8] = b"/ipam/nodeport/";
const LB_CLAIMS: &[u8] = b"/ipam/lb/";
/// The address a LoadBalancer Service was given, by Service:
/// `/lb-addr/<ns>/<name>` = `ip=<a.b.c.d>` — this module's, and what the
/// proxy and node_routes read. Its status says it too (`status.loadBalancer`,
/// written here: the cluster is its own load balancer for the Services of no
/// loadBalancerClass; a class names an external controller, which writes
/// its own).
const LB_ADDRS: &[u8] = b"/lb-addr/";
const NODES: &[u8] = b"/nodes/";
/// A node's Pod CIDR is held by `/ipam/podcidr/<index>`: its position in the
/// cluster CIDR, counted in node-sized blocks.
const CIDR_CLAIMS: &[u8] = b"/ipam/podcidr/";
/// The cluster CIDR's default (NANOCLOUD_CLUSTER_CIDR), and a node's share
/// of it: upstream's 10.244.0.0/16 cut into /24s.
const CLUSTER_NET: u32 = 0x0AF4_0000;
const CLUSTER_LEN: u8 = 16;
const NODE_PREFIX: u8 = 24;

/// What one pass did.
enum Pass {
    /// Nothing is owed.
    Idle,
    /// It acted (or must look again): run another pass next step.
    Again,
    /// The store refused a read for good, or a listing failed: asked again
    /// at once it answers the same, so the pass is run again `POLL_MS`
    /// later — the change that rang is still owed a pass, and its ring is
    /// not repeated. Nothing was written on what it read.
    Failed,
}

#[repr(C)]
struct State {
    syscalls: *const SyscallTable,
    /// The two store subscriptions' handles (`store_subscribe`), or -1.
    subs: [StoreSub; 2],
    subscribed: u32,
    /// A pass is owed: set by a ring, a refused subscription's poll or a
    /// failed pass's retry, cleared only when a pass runs.
    dirty: u32,

    lo: u16,
    hi: u16,
    pool_net: u32,
    pool_size: u32,
    port_cursor: u16,
    ip_cursor: u32,
    ports_txt: [u8; MAX_PARAM],
    ports_len: u8,
    pool_txt: [u8; MAX_PARAM],
    pool_len: u8,
    cl_txt: [u8; MAX_PARAM],
    cl_len: u8,
    np_txt: [u8; 8],
    np_len: u8,
    /// The cluster CIDR and the size of a node's block of it (0: Pod CIDRs
    /// are not allocated here).
    cluster_net: u32,
    cluster_len: u8,
    node_plen: u8,
    cidr_cursor: u32,

    /// A write the store answered IN_PROGRESS: asked again, byte-identical,
    /// before anything else.
    owed: u8,
    owed_pre: u8,
    owed_del: u8,
    owed_rev: u64,
    owed_key: [u8; MAX_KEY],
    owed_klen: u16,
    owed_vlen: u32,

    doc: [u8; DOC],
    out: [u8; OUT],
    nag: ReadNag,

    allocated: u32,
    released: u32,
    dup_said: u8,
    /// A subscription was refused for good: passes run every POLL_MS.
    poll: u8,
    /// A pass failed: it runs again POLL_MS after `poll_ms`.
    retry: u8,
    poll_ms: u64,
}

/// How often a module whose subscription the store refused looks again, and
/// how long after a failed pass it runs one again.
const POLL_MS: u64 = 2000;

mod params_def {
    use super::ptr_copy;
    use super::State;
    use super::MAX_PARAM;

    fluxor_rt::define_params! {
        State;

        1, node_ports, str, 0
            => |s, d, len| {
                let n = if len > MAX_PARAM { 0 } else { len };
                s.ports_len = n as u8;
                if n > 0 { ptr_copy(s.ports_txt.as_mut_ptr(), d, n); }
            };

        2, lb_pool, str, 0
            => |s, d, len| {
                let n = if len > MAX_PARAM { 0 } else { len };
                s.pool_len = n as u8;
                if n > 0 { ptr_copy(s.pool_txt.as_mut_ptr(), d, n); }
            };

        3, cluster_cidr, str, 0
            => |s, d, len| {
                let n = if len > MAX_PARAM { 0 } else { len };
                s.cl_len = n as u8;
                if n > 0 { ptr_copy(s.cl_txt.as_mut_ptr(), d, n); }
            };

        4, node_prefix, str, 0
            => |s, d, len| {
                let n = if len > 8 { 0 } else { len };
                s.np_len = n as u8;
                if n > 0 { ptr_copy(s.np_txt.as_mut_ptr(), d, n); }
            };
    }
}

#[inline(always)]
unsafe fn ptr_copy(dst: *mut u8, src: *const u8, n: usize) {
    core::ptr::copy_nonoverlapping(src, dst, n);
}

fn parse_num(b: &[u8]) -> Option<u32> {
    if b.is_empty() || b.len() > 10 {
        return None;
    }
    let mut v = 0u64;
    for &c in b {
        if !c.is_ascii_digit() {
            return None;
        }
        v = v * 10 + (c - b'0') as u64;
    }
    (v <= u32::MAX as u64).then_some(v as u32)
}

fn parse_ip4(b: &[u8]) -> Option<u32> {
    let mut out = 0u32;
    let mut n = 0;
    for part in b.split(|&c| c == b'.') {
        let v = parse_num(part)?;
        if v > 255 || n == 4 {
            return None;
        }
        out = (out << 8) | v;
        n += 1;
    }
    (n == 4).then_some(out)
}

/// Decimal of `v` into `out` at `at`.
fn put_dec(out: &mut [u8], at: usize, v: u64) -> Option<usize> {
    let mut tmp = [0u8; 20];
    let mut i = tmp.len();
    let mut u = v;
    loop {
        i -= 1;
        tmp[i] = b'0' + (u % 10) as u8;
        u /= 10;
        if u == 0 {
            break;
        }
    }
    put(out, at, &tmp[i..])
}

fn put(dst: &mut [u8], at: usize, src: &[u8]) -> Option<usize> {
    let end = at.checked_add(src.len())?;
    let d = dst.get_mut(at..end)?;
    for (o, &i) in d.iter_mut().zip(src.iter()) {
        *o = i;
    }
    Some(end)
}

/// `a.b.c.d` of `a` into `out` at `at`.
fn put_ip(out: &mut [u8], mut at: usize, a: u32) -> Option<usize> {
    for (i, o) in a.to_be_bytes().iter().enumerate() {
        if i > 0 {
            at = put(out, at, b".")?;
        }
        at = put_dec(out, at, *o as u64)?;
    }
    Some(at)
}

/// The claim key `<prefix><n>` into `k`; its length.
fn claim_key(k: &mut [u8; MAX_KEY], prefix: &[u8], n: u64) -> usize {
    put(k, 0, prefix)
        .and_then(|p| put_dec(k, p, n))
        .unwrap_or(0)
}

/// What a Service is to this allocator.
struct Svc {
    /// NodePort or LoadBalancer: owed node ports.
    node: bool,
    /// LoadBalancer of no loadBalancerClass: given an address of the pool,
    /// and its status is this module's. A class names another controller.
    lb: bool,
    /// Its `status.loadBalancer` names an ingress.
    status_set: bool,
    /// Its ports' nodePorts, 0 where none.
    ports: [u16; MAX_PORTS],
    nports: usize,
    /// Its load-balancer address (0: none): its `/lb-addr/` record's, or
    /// (adopted from a cluster that wrote it there) its status's.
    lb_ip: u32,
    /// `status.loadBalancer.ingress[0].ip` as it stands.
    status_ip: u32,
    /// Its address is recorded at `/lb-addr/`.
    recorded: bool,
}

fn read_svc(doc: &[u8]) -> Svc {
    let t = j_get2(doc, b"spec", b"type").unwrap_or(&[]);
    let class = j_get2(doc, b"spec", b"loadBalancerClass").unwrap_or(&[]);
    let typed_lb = t == b"LoadBalancer";
    let mut s = Svc {
        node: typed_lb || t == b"NodePort",
        lb: typed_lb && class.is_empty(),
        status_set: false,
        ports: [0; MAX_PORTS],
        nports: 0,
        lb_ip: 0,
        status_ip: 0,
        recorded: false,
    };
    if let Some(ports) = j_sub2(doc, b"spec", b"ports") {
        while s.nports < MAX_PORTS {
            let Some(el) = j_idx(ports, s.nports) else {
                break;
            };
            s.ports[s.nports] = j_get1(el, b"nodePort")
                .and_then(parse_num)
                .filter(|&p| p > 0 && p <= 65535)
                .unwrap_or(0) as u16;
            s.nports += 1;
        }
    }
    if let Some(ing) = j_sub2(doc, b"status", b"loadBalancer").and_then(|l| j_sub1(l, b"ingress")) {
        s.status_ip = j_idx(ing, 0)
            .and_then(|e| j_get1(e, b"ip"))
            .and_then(parse_ip4)
            .unwrap_or(0);
        s.status_set = j_idx(ing, 0).is_some();
    }
    s
}

/// `status.loadBalancer` as this module states it: the address recorded
/// for the Service, `{}` while it has none. Its length in `out`.
fn lb_status_json(out: &mut [u8], svc: &Svc) -> Option<usize> {
    if svc.recorded && svc.lb_ip != 0 {
        put(out, 0, b"{\"ingress\":[{\"ip\":\"")
            .and_then(|e| put_ip(out, e, svc.lb_ip))
            .and_then(|e| put(out, e, b"\"}]}"))
    } else {
        put(out, 0, b"{}")
    }
}

/// Whether the raw JSON `have` says `want` (whitespace aside: neither holds
/// a string with a blank in it).
fn same_json(have: &[u8], want: &[u8]) -> bool {
    let mut w = want.iter();
    for &c in have.iter() {
        if j_is_ws(c) {
            continue;
        }
        if w.next() != Some(&c) {
            return false;
        }
    }
    w.next().is_none()
}

/// `/lb-addr/<owner>` into `k`; its length.
fn addr_key(k: &mut [u8; MAX_KEY], owner: &[u8]) -> usize {
    put(k, 0, LB_ADDRS)
        .and_then(|p| put(k, p, owner))
        .unwrap_or(0)
}

/// The Service's load-balancer address: its `/lb-addr/` record, else the
/// address its status already names (a cluster that wrote it there, before
/// the address was recorded here), which is then recorded and claimed.
unsafe fn resolve_lb(store: &Store, owner: &[u8], svc: &mut Svc) {
    if !svc.lb {
        return;
    }
    let mut k = [0u8; MAX_KEY];
    let kl = addr_key(&mut k, owner);
    let mut v = [0u8; 64];
    match get_value(store, &k[..kl], &mut v) {
        Some(n) => {
            svc.lb_ip = v[..n].strip_prefix(b"ip=").and_then(parse_ip4).unwrap_or(0);
            svc.recorded = true;
        }
        None => svc.lb_ip = svc.status_ip,
    }
}

/// Ask (or ask again) the owed write.
unsafe fn ask_owed(s: &mut State) {
    let sys = &*s.syscalls;
    let store = Store::plain(sys, &s.nag);
    let key = &s.owed_key[..s.owed_klen as usize];
    let a = if s.owed_del != 0 {
        delete_cond(&store, key, s.owed_pre, s.owed_rev)
    } else {
        put_cond(
            &store,
            key,
            &s.out[..s.owed_vlen as usize],
            s.owed_pre,
            s.owed_rev,
        )
    };
    s.owed = (a == WriteAnswer::Pending) as u8;
}

/// Write `key` (`s.out[..vlen]`, or a delete) under `pre`/`rev`, owed until
/// the store decides.
unsafe fn act(s: &mut State, key: &[u8], vlen: usize, del: bool, pre: u8, rev: u64) {
    let kl = key.len().min(MAX_KEY);
    s.owed_key[..kl].copy_from_slice(&key[..kl]);
    s.owed_klen = kl as u16;
    s.owed_vlen = vlen as u32;
    s.owed_del = del as u8;
    s.owed_pre = pre;
    s.owed_rev = rev;
    ask_owed(s);
}

/// Claim what a Service holds and nobody has claimed. True when it acted.
unsafe fn claim_held(s: &mut State, store: &Store, owner: &[u8], svc: &Svc) -> bool {
    let mut k = [0u8; MAX_KEY];
    let mut cur = [0u8; MAX_KEY];
    let mut held = [0u64; MAX_PORTS + 1];
    let mut nh = 0usize;
    for &p in svc.ports[..svc.nports].iter() {
        if svc.node && p != 0 {
            held[nh] = p as u64;
            nh += 1;
        }
    }
    for &n in held[..nh].iter() {
        let kl = claim_key(&mut k, NP_CLAIMS, n);
        if kl == 0 {
            continue;
        }
        match get_value(store, &k[..kl], &mut cur) {
            Some(cl) => {
                if &cur[..cl] != owner && s.dup_said == 0 {
                    s.dup_said = 1;
                    let m = b"[svc_alloc] a nodePort two Services name is held by the first";
                    dev_log(&*s.syscalls, 1, m.as_ptr(), m.len());
                }
            }
            None if store.stopped() => return false,
            None => {
                let Some(vl) = put(&mut s.out, 0, owner) else {
                    continue;
                };
                act(s, &k[..kl], vl, false, PRE_ABSENT, 0);
                return true;
            }
        }
    }
    if svc.lb && svc.lb_ip != 0 && !svc.recorded {
        // An address its status names and nothing recorded: recorded now,
        // under ABSENT (claimed by the next pass, as an allocation is).
        let kl = addr_key(&mut k, owner);
        let Some(vl) = put(&mut s.out, 0, b"ip=").and_then(|e| put_ip(&mut s.out, e, svc.lb_ip))
        else {
            return false;
        };
        act(s, &k[..kl], vl, false, PRE_ABSENT, 0);
        return true;
    }
    if svc.lb && svc.lb_ip != 0 {
        let kl = claim_key(&mut k, LB_CLAIMS, svc.lb_ip as u64);
        if get_value(store, &k[..kl], &mut cur).is_none() && !store.stopped() {
            let Some(vl) = put(&mut s.out, 0, owner) else {
                return false;
            };
            act(s, &k[..kl], vl, false, PRE_ABSENT, 0);
            return true;
        }
    }
    false
}

/// Release one claim under `prefix` whose owner no longer holds it. True
/// when it acted.
unsafe fn release(s: &mut State, store: &Store, prefix: &[u8], lb: bool) -> bool {
    let mut walk = ListWalk::new(prefix);
    while let Some(key) = walk.next(store) {
        let mut k = [0u8; MAX_KEY];
        let kl = key.len().min(MAX_KEY);
        k[..kl].copy_from_slice(&key[..kl]);
        let Some(n) = k.get(prefix.len()..kl).and_then(parse_num) else {
            continue;
        };
        let mut owner = [0u8; MAX_KEY];
        let Some(ol) = get_value(store, &k[..kl], &mut owner) else {
            continue;
        };
        let mut sk = [0u8; MAX_KEY];
        let Some(skl) = put(&mut sk, 0, SERVICES).and_then(|p| put(&mut sk, p, &owner[..ol]))
        else {
            continue;
        };
        let holds = match get_value(store, &sk[..skl], &mut s.doc) {
            Some(dl) => {
                let mut svc = read_svc(&s.doc[..dl]);
                resolve_lb(store, &owner[..ol], &mut svc);
                if lb {
                    svc.lb && svc.lb_ip == n
                } else {
                    svc.node && !svc.ports[..svc.nports].iter().all(|&p| p as u32 != n)
                }
            }
            None => false,
        };
        if store.stopped() {
            return false;
        }
        if !holds {
            act(s, &k[..kl], 0, true, PRE_ANY, 0);
            s.released = s.released.wrapping_add(1);
            return true;
        }
    }
    false
}

/// Release one `/lb-addr/` record whose Service is gone, or no longer a
/// LoadBalancer Service of this pool. True when it acted.
unsafe fn release_addrs(s: &mut State, store: &Store) -> bool {
    let mut walk = ListWalk::new(LB_ADDRS);
    while let Some(key) = walk.next(store) {
        let mut k = [0u8; MAX_KEY];
        let kl = key.len().min(MAX_KEY);
        k[..kl].copy_from_slice(&key[..kl]);
        let mut sk = [0u8; MAX_KEY];
        let Some(skl) =
            put(&mut sk, 0, SERVICES).and_then(|p| put(&mut sk, p, &k[LB_ADDRS.len()..kl]))
        else {
            continue;
        };
        let holds = match get_value(store, &sk[..skl], &mut s.doc) {
            Some(dl) => read_svc(&s.doc[..dl]).lb,
            None => false,
        };
        if store.stopped() {
            return false;
        }
        if !holds {
            act(s, &k[..kl], 0, true, PRE_ANY, 0);
            s.released = s.released.wrapping_add(1);
            return true;
        }
    }
    false
}

/// The next free claim of `prefix` at or after `cursor` in `[lo, lo+span)`,
/// not in `taken`; the cursor advanced past it. None: none free within this
/// step's probes (`*budget` spent), or the store has not answered (or
/// refused).
unsafe fn free_one(
    store: &Store,
    prefix: &[u8],
    lo: u32,
    span: u32,
    cursor: &mut u32,
    taken: &[u32],
    budget: &mut u32,
) -> Option<u32> {
    let mut k = [0u8; MAX_KEY];
    while *budget > 0 {
        *budget -= 1;
        let c = lo + cursor.checked_rem(span)?;
        *cursor = (*cursor + 1).checked_rem(span)?;
        if !taken.iter().all(|&t| t != c) {
            continue;
        }
        let kl = claim_key(&mut k, prefix, c as u64);
        if exists(store, &k[..kl]) {
            continue;
        }
        if store.stopped() {
            return None;
        }
        return Some(c);
    }
    None
}

/// Give the Service at `key` what it is owed, written back conditional on the
/// revision read. True when it acted or must look again.
unsafe fn allocate(s: &mut State, store: &Store, key: &[u8]) -> bool {
    let Some((dl, rev)) = get_value_rev(store, key, &mut s.doc) else {
        return store.waiting();
    };
    let mut svc = read_svc(&s.doc[..dl]);
    let mut ob = [0u8; MAX_KEY];
    let owner_len = key.len().saturating_sub(SERVICES.len()).min(MAX_KEY);
    ob[..owner_len].copy_from_slice(&key[SERVICES.len()..SERVICES.len() + owner_len]);
    resolve_lb(store, &ob[..owner_len], &mut svc);
    let mut budget = PROBES;
    // Node ports first: one per port that has none.
    let mut picks = [0u32; MAX_PORTS];
    let mut taken = [0u32; MAX_PORTS];
    let mut nt = 0usize;
    for &p in svc.ports[..svc.nports].iter() {
        if p != 0 {
            taken[nt] = p as u32;
            nt += 1;
        }
    }
    if svc.node && s.hi >= s.lo {
        let span = (s.hi - s.lo) as u32 + 1;
        for (pick, &have) in picks.iter_mut().zip(svc.ports[..svc.nports].iter()) {
            if have != 0 {
                continue;
            }
            let mut cur = s.port_cursor as u32;
            let got = free_one(
                store,
                NP_CLAIMS,
                s.lo as u32,
                span,
                &mut cur,
                &taken[..nt],
                &mut budget,
            );
            s.port_cursor = cur as u16;
            match got {
                Some(p) => {
                    *pick = p;
                    if nt < taken.len() {
                        taken[nt] = p;
                        nt += 1;
                    }
                }
                // None free this step: the search resumes on the next.
                None => return store.refusal().is_none(),
            }
        }
    }
    let mut lb_ip = 0u32;
    // An address only once the ports are written: picked in the same pass,
    // it would be passed over (the cursor past it) when the ports' write
    // goes first.
    if svc.lb && svc.lb_ip == 0 && s.pool_size > 0 && picks.iter().all(|&p| p == 0) {
        let mut cur = s.ip_cursor;
        let got = free_one(
            store,
            LB_CLAIMS,
            s.pool_net,
            s.pool_size,
            &mut cur,
            &[],
            &mut budget,
        );
        s.ip_cursor = cur;
        match got {
            Some(a) => lb_ip = a,
            None => return store.refusal().is_none(),
        }
    }
    if picks.iter().all(|&p| p == 0) && lb_ip == 0 {
        return false;
    }
    if picks.iter().all(|&p| p == 0) {
        // The address alone: recorded by Service, claimed by the next pass,
        // and said in its status by the pass after (`status_pass`).
        let mut k = [0u8; MAX_KEY];
        let kl = addr_key(&mut k, &ob[..owner_len]);
        let Some(vl) = put(&mut s.out, 0, b"ip=").and_then(|e| put_ip(&mut s.out, e, lb_ip)) else {
            return false;
        };
        act(s, &k[..kl], vl, false, PRE_ABSENT, 0);
        s.allocated = s.allocated.wrapping_add(1);
        return true;
    }
    // The object with each pick in its port, rewritten in place; an address
    // owed too is the next pass's (one action a step).
    let doc = &s.doc[..dl];
    let mut ol = 0usize;
    let mut from = 0usize;
    let ports_at = j_obj_get(doc, 0, b"spec").and_then(|sp| j_obj_get(doc, sp, b"ports"));
    if let Some(pa) = ports_at {
        for (i, &p) in picks.iter().enumerate() {
            if p == 0 {
                continue;
            }
            let Some(es) = j_arr_get(doc, pa, i) else {
                continue;
            };
            if doc[es] != b'{' {
                continue;
            }
            let after = j_ws(doc, es + 1);
            let empty = doc.get(after) == Some(&b'}');
            let Some(e) = put(&mut s.out, ol, &doc[from..=es])
                .and_then(|e| put(&mut s.out, e, b"\"nodePort\":"))
                .and_then(|e| put_dec(&mut s.out, e, p as u64))
                .and_then(|e| {
                    if empty {
                        Some(e)
                    } else {
                        put(&mut s.out, e, b",")
                    }
                })
            else {
                return false;
            };
            ol = e;
            from = es + 1;
        }
    }
    let Some(e) = put(&mut s.out, ol, &doc[from..]) else {
        return false;
    };
    ol = e;
    act(s, key, ol, false, PRE_ETAG, rev);
    s.allocated = s.allocated.wrapping_add(1);
    true
}

/// A Node's `spec.podCIDR` as its block index in the cluster CIDR; None
/// when it has none, or one that is not a block of it.
fn node_block(s: &State, doc: &[u8]) -> Option<u32> {
    let c = j_get2(doc, b"spec", b"podCIDR")?;
    let slash = c.iter().position(|&b| b == b'/')?;
    let a = parse_ip4(c.get(..slash)?)?;
    let n = parse_num(c.get(slash + 1..)?)?;
    let cmask = if s.cluster_len == 0 {
        0
    } else {
        u32::MAX << (32 - s.cluster_len as u32)
    };
    let host = 32 - s.node_plen as u32;
    if n != s.node_plen as u32 || a & cmask != s.cluster_net || a & ((1u32 << host) - 1) != 0 {
        return None;
    }
    Some((a - s.cluster_net) >> host)
}

/// Block `idx` as `"<a.b.c.d>/<n>"` (quoted, a JSON string) into `out`.
fn block_json(s: &State, idx: u32, out: &mut [u8]) -> Option<usize> {
    let a = s.cluster_net + (idx << (32 - s.node_plen as u32));
    let e = put(out, 0, b"\"")?;
    let e = put_ip(out, e, a)?;
    let e = put(out, e, b"/")?;
    let e = put_dec(out, e, s.node_plen as u64)?;
    put(out, e, b"\"")
}

/// Every Node's Pod CIDR, carved from the cluster CIDR as upstream's node
/// IPAM controller carves it (`--allocate-node-cidrs`): a block a Node holds
/// and nobody has claimed is claimed for it; a claim whose Node is gone, or
/// holds another block, is released; the first Node with none is given its
/// own claim's block back (a renewal that did not carry it), else the
/// lowest free block at or after the cursor — `spec.podCIDR` and
/// `spec.podCIDRs`, written conditional on the revision read, and claimed by
/// the next pass. True when it acted (or must look again).
unsafe fn nodes_pass(s: &mut State, store: &Store) -> Pass {
    if s.cluster_len == 0 {
        return Pass::Idle;
    }
    let span = 1u32 << (s.node_plen - s.cluster_len) as u32;
    let mut owed = [0u8; MAX_KEY];
    let mut owed_len = 0usize;
    let mut k = [0u8; MAX_KEY];
    let mut cur = [0u8; MAX_KEY];
    let mut walk = ListWalk::new(NODES);
    while let Some(key) = walk.next(store) {
        let kl = key.len().min(MAX_KEY);
        for (d, &c) in k.iter_mut().zip(key.iter().take(kl)) {
            *d = c;
        }
        let Some(dl) = get_value(store, k.get(..kl).unwrap_or(&[]), &mut s.doc) else {
            continue;
        };
        let name_at = NODES.len();
        let Some(idx) = node_block(s, s.doc.get(..dl).unwrap_or(&[])) else {
            if owed_len == 0 {
                owed_len = kl;
                for (d, &c) in owed.iter_mut().zip(k.iter().take(kl)) {
                    *d = c;
                }
            }
            continue;
        };
        let mut ck = [0u8; MAX_KEY];
        let ckl = claim_key(&mut ck, CIDR_CLAIMS, idx as u64);
        let name = k.get(name_at..kl).unwrap_or(&[]);
        match get_value(store, ck.get(..ckl).unwrap_or(&[]), &mut cur) {
            Some(cl) => {
                if cur.get(..cl) != Some(name) && s.dup_said & 2 == 0 {
                    s.dup_said |= 2;
                    let m = b"[svc_alloc] a podCIDR two Nodes name is held by the first";
                    dev_log(&*s.syscalls, 1, m.as_ptr(), m.len());
                }
            }
            None if store.stopped() => break,
            None => {
                let Some(vl) = put(&mut s.out, 0, name) else {
                    continue;
                };
                let mut kb = [0u8; MAX_KEY];
                for (d, &c) in kb.iter_mut().zip(ck.iter().take(ckl)) {
                    *d = c;
                }
                act(s, kb.get(..ckl).unwrap_or(&[]), vl, false, PRE_ABSENT, 0);
                return Pass::Again;
            }
        }
    }
    if store.refusal().is_some() || walk.failed {
        return Pass::Failed;
    }
    if store.waiting() {
        return Pass::Again;
    }
    // release, and find the owed Node's own claim
    let owed_name_len = owed_len.saturating_sub(NODES.len());
    let mut mine: Option<u32> = None;
    let mut walk = ListWalk::new(CIDR_CLAIMS);
    while let Some(key) = walk.next(store) {
        let kl = key.len().min(MAX_KEY);
        for (d, &c) in k.iter_mut().zip(key.iter().take(kl)) {
            *d = c;
        }
        let Some(idx) = k.get(CIDR_CLAIMS.len()..kl).and_then(parse_num) else {
            continue;
        };
        let Some(ol) = get_value(store, k.get(..kl).unwrap_or(&[]), &mut cur) else {
            continue;
        };
        let owner = cur.get(..ol).unwrap_or(&[]);
        if owed_len > 0 && Some(owner) == owed.get(NODES.len()..owed_len) && owed_name_len > 0 {
            mine = Some(idx);
        }
        let mut nk = [0u8; MAX_KEY];
        let Some(nkl) = put(&mut nk, 0, NODES).and_then(|p| put(&mut nk, p, owner)) else {
            continue;
        };
        let holds = match get_value(store, nk.get(..nkl).unwrap_or(&[]), &mut s.doc) {
            // A Node with no block (a renewal that did not carry it) keeps
            // its claim: it is given the same block back.
            Some(dl) => match node_block(s, s.doc.get(..dl).unwrap_or(&[])) {
                Some(b) => b == idx,
                None => true,
            },
            None => false,
        };
        if store.stopped() {
            return Pass::Again;
        }
        if !holds {
            let mut kb = [0u8; MAX_KEY];
            for (d, &c) in kb.iter_mut().zip(k.iter().take(kl)) {
                *d = c;
            }
            act(s, kb.get(..kl).unwrap_or(&[]), 0, true, PRE_ANY, 0);
            s.released = s.released.wrapping_add(1);
            return Pass::Again;
        }
    }
    if store.refusal().is_some() || walk.failed {
        return Pass::Failed;
    }
    if store.waiting() {
        return Pass::Again;
    }
    if owed_len == 0 {
        return Pass::Idle;
    }
    // allocate
    let idx = match mine {
        Some(i) => i,
        None => {
            let mut budget = PROBES;
            let mut c = s.cidr_cursor;
            let got = free_one(store, CIDR_CLAIMS, 0, span, &mut c, &[], &mut budget);
            s.cidr_cursor = c;
            match got {
                Some(i) => i,
                None if store.refusal().is_some() => return Pass::Failed,
                None if store.waiting() || budget == 0 => return Pass::Again,
                None => {
                    if s.dup_said & 4 == 0 {
                        s.dup_said |= 4;
                        let m = b"[svc_alloc] ERROR the cluster CIDR has no free podCIDR left - a Node stays without one";
                        dev_log(&*s.syscalls, 1, m.as_ptr(), m.len());
                    }
                    return Pass::Idle;
                }
            }
        }
    };
    let Some((dl, rev)) = get_value_rev(store, owed.get(..owed_len).unwrap_or(&[]), &mut s.doc)
    else {
        return if store.waiting() {
            Pass::Again
        } else {
            Pass::Idle
        };
    };
    let mut v = [0u8; 48];
    let Some(vl) = block_json(s, idx, &mut v) else {
        return Pass::Idle;
    };
    let mut va = [0u8; 52];
    let Some(val) = put(&mut va, 0, b"[")
        .and_then(|e| put(&mut va, e, v.get(..vl).unwrap_or(&[])))
        .and_then(|e| put(&mut va, e, b"]"))
    else {
        return Pass::Idle;
    };
    let n1 = j_set2(
        s.doc.get(..dl).unwrap_or(&[]),
        b"spec",
        b"podCIDR",
        v.get(..vl).unwrap_or(&[]),
        &mut s.out,
    );
    if n1 == 0 || n1 >= OUT {
        return Pass::Idle;
    }
    let n2 = j_set2(
        s.out.get(..n1).unwrap_or(&[]),
        b"spec",
        b"podCIDRs",
        va.get(..val).unwrap_or(&[]),
        &mut s.doc,
    );
    if n2 == 0 || n2 >= DOC {
        return Pass::Idle;
    }
    let Some(ol) = put(&mut s.out, 0, s.doc.get(..n2).unwrap_or(&[])) else {
        return Pass::Idle;
    };
    act(
        s,
        owed.get(..owed_len).unwrap_or(&[]),
        ol,
        false,
        PRE_ETAG,
        rev,
    );
    s.allocated = s.allocated.wrapping_add(1);
    Pass::Again
}

/// The status of the first Service whose `status.loadBalancer` is not what
/// this module says: a LoadBalancer Service of no class its
/// recorded address (`{}` while it has none); one that is no longer a
/// LoadBalancer Service (and names no class) `{}`. A Service of any class is
/// another controller's and never touched. Written conditional on the
/// revision read. True when it acted or must look again.
unsafe fn status_pass(s: &mut State, store: &Store) -> bool {
    let mut walk = ListWalk::new(SERVICES);
    while let Some(key) = walk.next(store) {
        let mut k = [0u8; MAX_KEY];
        let kl = key.len().min(MAX_KEY);
        k[..kl].copy_from_slice(&key[..kl]);
        let Some((dl, rev)) = get_value_rev(store, &k[..kl], &mut s.doc) else {
            if store.stopped() {
                return store.waiting();
            }
            continue;
        };
        let doc = &s.doc[..dl];
        let mut svc = read_svc(doc);
        let classless = j_get2(doc, b"spec", b"loadBalancerClass").is_none_or(|c| c.is_empty());
        // Ours: a LoadBalancer of no class, or a Service of no class that
        // still names an ingress it no longer has.
        let stale = classless && svc.status_set;
        if !(svc.lb || stale) {
            continue;
        }
        if svc.lb {
            resolve_lb(store, &k[SERVICES.len()..kl], &mut svc);
            if store.stopped() {
                return store.waiting();
            }
        }
        let mut want = [0u8; 64];
        let Some(wl) = (if svc.lb {
            lb_status_json(&mut want, &svc)
        } else {
            put(&mut want, 0, b"{}")
        }) else {
            continue;
        };
        let have = j_sub2(&s.doc[..dl], b"status", b"loadBalancer").unwrap_or(b"{}");
        if same_json(have, &want[..wl]) {
            continue;
        }
        let ol = j_set2(
            &s.doc[..dl],
            b"status",
            b"loadBalancer",
            &want[..wl],
            &mut s.out,
        );
        if ol == 0 || ol >= s.out.len() {
            continue;
        }
        act(s, &k[..kl], ol, false, PRE_ETAG, rev);
        return true;
    }
    false
}

/// One pass, and whether a store read of it answered "not yet" (the store
/// then steps this module when it can answer).
unsafe fn pass(s: &mut State) -> (Pass, bool) {
    let sys = &*s.syscalls;
    let store = Store::plain(sys, &s.nag);
    let p = pass_in(s, &store);
    (p, store.waiting())
}

/// One pass over `store`: the first action owed, in the manifest's order.
unsafe fn pass_in(s: &mut State, store: &Store) -> Pass {
    // claim, and find the first Service owed something
    let mut owed = [0u8; MAX_KEY];
    let mut owed_len = 0usize;
    let mut walk = ListWalk::new(SERVICES);
    while let Some(key) = walk.next(store) {
        let mut k = [0u8; MAX_KEY];
        let kl = key.len().min(MAX_KEY);
        k[..kl].copy_from_slice(&key[..kl]);
        let Some(dl) = get_value(store, &k[..kl], &mut s.doc) else {
            continue;
        };
        let mut svc = read_svc(&s.doc[..dl]);
        if !svc.node {
            continue;
        }
        let owner = &k[SERVICES.len()..kl];
        resolve_lb(store, owner, &mut svc);
        let mut ow = [0u8; MAX_KEY];
        ow[..owner.len()].copy_from_slice(owner);
        if claim_held(s, store, &ow[..owner.len()], &svc) {
            return Pass::Again;
        }
        let owes = !svc.ports[..svc.nports].iter().all(|&p| p != 0)
            || (svc.lb && svc.lb_ip == 0 && s.pool_size > 0);
        if owes && owed_len == 0 {
            owed[..kl].copy_from_slice(&k[..kl]);
            owed_len = kl;
        }
    }
    if store.refusal().is_some() || walk.failed {
        return Pass::Failed;
    }
    if store.waiting() {
        return Pass::Again;
    }
    // release
    if release(s, store, NP_CLAIMS, false)
        || release(s, store, LB_CLAIMS, true)
        || release_addrs(s, store)
    {
        return Pass::Again;
    }
    if store.refusal().is_some() {
        return Pass::Failed;
    }
    if store.waiting() {
        return Pass::Again;
    }
    // allocate
    if owed_len > 0 && allocate(s, store, &owed[..owed_len]) {
        return Pass::Again;
    }
    if store.refusal().is_some() {
        return Pass::Failed;
    }
    if store.waiting() {
        return Pass::Again;
    }
    // the status of the Services whose load balancer this is
    if status_pass(s, store) {
        return Pass::Again;
    }
    if store.refusal().is_some() {
        return Pass::Failed;
    }
    if store.waiting() {
        return Pass::Again;
    }
    // the Nodes' Pod CIDRs
    nodes_pass(s, store)
}

// ---- module ABI ----

fluxor_rt::module_facts! { state: State }

/// # Safety
/// Kernel module-ABI entry point: `state`/`syscalls` are the loader-owned
/// instance arena and syscall table; `params` is the config TLV blob (may be
/// null when `params_len == 0`). All are valid for the lifetime the loader
/// guarantees; never called concurrently.
#[no_mangle]
#[link_section = ".text.module_new"]
pub unsafe extern "C" fn module_new(
    _in_chan: i32,
    _out_chan: i32,
    _ctrl_chan: i32,
    params: *const u8,
    params_len: usize,
    state: *mut u8,
    state_size: usize,
    syscalls: *const c_void,
) -> i32 {
    unsafe {
        if syscalls.is_null() || state.is_null() {
            return -1;
        }
        if state_size < core::mem::size_of::<State>() {
            return -2;
        }
        let s = &mut *(state as *mut State);
        s.syscalls = syscalls as *const SyscallTable;
        s.subs = [StoreSub::NONE; 2];
        s.subscribed = 0;
        s.dirty = 1;
        s.ports_len = 0;
        s.pool_len = 0;
        s.cl_len = 0;
        s.np_len = 0;
        s.cidr_cursor = 0;
        s.poll = 0;
        s.retry = 0;
        s.poll_ms = 0;
        s.owed = 0;
        s.port_cursor = 0;
        s.ip_cursor = 0;
        s.allocated = 0;
        s.released = 0;
        s.dup_said = 0;
        params_def::set_defaults(s);
        params_def::parse_tlv(s, params, params_len);
        let sys = &*s.syscalls;
        // node_ports: `<lo>-<hi>`, default upstream's 30000-32767.
        s.lo = 30000;
        s.hi = 32767;
        let pt = &s.ports_txt[..s.ports_len as usize];
        if !pt.is_empty() {
            let dash = pt.iter().position(|&c| c == b'-');
            let range = dash.and_then(|d| Some((parse_num(&pt[..d])?, parse_num(&pt[d + 1..])?)));
            match range {
                Some((lo, hi)) if lo > 0 && lo <= hi && hi <= 65535 => {
                    s.lo = lo as u16;
                    s.hi = hi as u16;
                }
                _ => {
                    let m = b"[svc_alloc] FAULT: `node_ports` is not <lo>-<hi>";
                    dev_log(sys, 1, m.as_ptr(), m.len());
                    return -3;
                }
            }
        }
        // lb_pool: `<a.b.c.d>/<n>`, its hosts (network and broadcast
        // excepted; a /31 or /32 is every address it names).
        s.pool_net = 0;
        s.pool_size = 0;
        let pl = &s.pool_txt[..s.pool_len as usize];
        if !pl.is_empty() {
            let slash = pl.iter().position(|&c| c == b'/');
            let cidr = slash.and_then(|i| Some((parse_ip4(&pl[..i])?, parse_num(&pl[i + 1..])?)));
            match cidr {
                Some((a, n)) if n <= 32 => {
                    let mask = if n == 0 { 0 } else { u32::MAX << (32 - n) };
                    let net = a & mask;
                    let all = (!mask).wrapping_add(1);
                    if n >= 31 {
                        s.pool_net = net;
                        s.pool_size = if n == 32 { 1 } else { 2 };
                    } else {
                        s.pool_net = net + 1;
                        s.pool_size = all - 2;
                    }
                }
                _ => {
                    let m = b"[svc_alloc] FAULT: `lb_pool` is not <a.b.c.d>/<n>";
                    dev_log(sys, 1, m.as_ptr(), m.len());
                    return -3;
                }
            }
        }
        // cluster_cidr: `<a.b.c.d>/<n>` (default 10.244.0.0/16), cut into
        // node_prefix-sized blocks (default /24); `none` allocates none.
        let cl = s.cl_txt.get(..s.cl_len as usize).unwrap_or(&[]);
        let np = s.np_txt.get(..s.np_len as usize).unwrap_or(&[]);
        let cidr = if cl.is_empty() {
            Some((CLUSTER_NET, CLUSTER_LEN as u32))
        } else if cl == b"none" {
            Some((0, 0))
        } else {
            let slash = cl.iter().position(|&c| c == b'/');
            slash.and_then(|i| Some((parse_ip4(cl.get(..i)?)?, parse_num(cl.get(i + 1..)?)?)))
        };
        let plen = if np.is_empty() {
            Some(NODE_PREFIX as u32)
        } else {
            parse_num(np)
        };
        match (cidr, plen) {
            (Some((_, 0)), _) => {
                s.cluster_net = 0;
                s.cluster_len = 0;
                s.node_plen = 0;
            }
            // At most 2^16 blocks, each with room for a gateway and Pods.
            (Some((a, n)), Some(p)) if n >= 8 && n < p && p <= 29 && p - n <= 16 => {
                s.cluster_net = a & (u32::MAX << (32 - n));
                s.cluster_len = n as u8;
                s.node_plen = p as u8;
            }
            _ => {
                let m = b"[svc_alloc] FAULT: `cluster_cidr` is not <a.b.c.d>/<n> holding `node_prefix` blocks (n >= 8, at most 2^16 blocks of /29 or larger)";
                dev_log(sys, 1, m.as_ptr(), m.len());
                return -3;
            }
        }
        0
    }
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    unsafe {
        if state.is_null() {
            return StepReturn::Continue;
        }
        let s = &mut *(state as *mut State);
        if s.syscalls.is_null() {
            return StepReturn::Continue;
        }
        let sys = &*s.syscalls;
        // /services/, then /nodes/ (where Pod CIDRs are allocated).
        while s.subscribed < 2 {
            let prefix = if s.subscribed == 0 { SERVICES } else { NODES };
            if s.subscribed == 1 && s.cluster_len == 0 {
                s.subscribed = 2;
                break;
            }
            let rc = store_subscribe(sys, prefix, 0);
            if not_yet(rc) {
                // The store steps this module when it can take it.
                return StepReturn::Continue;
            }
            // Refused (the store's capacity spent, said at ERROR): a change
            // under it never wakes this module, so it looks again every
            // POLL_MS instead of never.
            if rc < 0 {
                s.poll = 1;
            }
            if let (Some(h), true) = (s.subs.get_mut(s.subscribed as usize), rc >= 0) {
                *h = StoreSub::new(rc, prefix);
            }
            s.subscribed += 1;
        }
        if s.poll != 0 || s.retry != 0 {
            let now = dev_millis(sys);
            if now.wrapping_sub(s.poll_ms) >= POLL_MS {
                s.poll_ms = now;
                s.retry = 0;
                s.dirty = 1;
            }
        }
        if store_rang(sys, &mut s.subs) > 0 {
            s.dirty = 1;
        }
        if s.owed != 0 {
            ask_owed(s);
            if s.owed != 0 {
                return StepReturn::Continue;
            }
            s.dirty = 1;
        }
        let mut wake = Wake::new(dev_millis(sys));
        if s.dirty != 0 {
            s.dirty = 0;
            match pass(s) {
                (Pass::Again, waited) => {
                    s.dirty = 1;
                    // A pass that acted, or stopped for its probe budget, is
                    // run again next step; one waiting on the store, or on
                    // the write it owes, is stepped when the store answers.
                    if !waited && s.owed == 0 {
                        wake.again();
                    }
                }
                (Pass::Failed, _) => {
                    // Still owed: run again POLL_MS from now, not on a next
                    // change that may never come.
                    let m = b"[svc_alloc] ERROR a pass FAILED (the store refused a read, or a listing failed) - run again in POLL_MS";
                    dev_log(sys, 1, m.as_ptr(), m.len());
                    s.retry = 1;
                    s.poll_ms = dev_millis(sys);
                }
                (Pass::Idle, _) => {}
            }
        }
        if s.poll != 0 || s.retry != 0 {
            wake.at(s.poll_ms.saturating_add(POLL_MS));
        }
        wake.arm(sys);
        StepReturn::Continue
    }
}
