//! Rows under a store prefix → one `net.policy` table.
//!
//! See `manifest.toml` for the row grammar and the rationale. The chains
//! decide; this encodes their rows as rule records, replaces the table whole,
//! and writes down whether the platform enforces it.

#![no_std]

use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;
pub mod store {
    use super::*;
    include!("../_shared/store.rs");
}
pub use store::write;
pub use store::*;
pub mod field {
    include!("../_shared/field.rs");
}
pub use field::*;
pub mod wake {
    use super::*;
    include!("../_shared/wake.rs");
}
use wake::Wake;

use abi::contracts::net::policy as wire;

const OBJ_PUT: u32 = abi::registry::storage_object::PUT;
const OBJ_GET: u32 = abi::registry::storage_object::GET;
const OBJ_RANGE_GET: u32 = abi::registry::storage_object::RANGE_GET;
const OBJ_DELETE: u32 = abi::registry::storage_object::DELETE;
const OBJ_CLOSE: u32 = abi::registry::storage_object::CLOSE;
const NS_LIST: u32 = abi::registry::storage_namespace::LIST;
const MAX_KEY: usize = 256;
const MAX_VALUE: usize = 2048;

/// The table this module builds: the provider's own per-table bound on the
/// host profile, so a table that fits here fits there.
const TABLE: usize = 8192;
const MAX_PARAM: usize = 96;
/// Milliseconds between re-applies while a failure stands (nft missing, a
/// refused table): retried, not spun.
const RETRY_MS: u64 = 1000;
/// Milliseconds between reads of an applied table's state while it is not
/// yet in force (`enforced=pending`): an enforcer reports what it applied
/// when it has, and nothing pushes that here.
const POLL_MS: u64 = 100;
/// The most prefixes `prefix` lists (`,`-separated): one subscription each.
const MAX_PREFIXES: usize = 2;
const MAX_NODE_NAME: usize = 64;

#[repr(C)]
struct State {
    syscalls: *const SyscallTable,
    /// Each prefix's store subscription handle (`store_subscribe`), or -1.
    subs: [StoreSub; MAX_PREFIXES],
    resolved: u32,
    subscribed: u32,
    /// An apply is owed: set by a ring (and at start), cleared only when
    /// one runs; a failed one is owed again at `retry_at`.
    dirty: u32,
    /// When a failed apply is run again (`dev_millis`; 0: none owed).
    retry_at: u64,

    prefix: [u8; MAX_PARAM],
    prefix_len: u16,
    table: [u8; wire::MAX_TABLE_NAME],
    table_len: u16,
    status_key: [u8; MAX_PARAM],
    status_key_len: u16,
    node_addr: [u8; 16],
    node_addr_len: u8,
    /// This node's name (`node_name`): a row whose backend runs here is
    /// node-local, for the traffic policies that keep to such backends.
    node_name: [u8; MAX_NODE_NAME],
    node_name_len: u8,
    /// The status record owed to the store: written, and asked again each
    /// step until the store has decided it.
    status_val: [u8; 128],
    status_len: u8,
    status_owed: u8,

    /// FNV-1a of the last table APPLIED, so an unchanged row set does not
    /// re-render the platform's policy on every store change.
    applied_hash: u64,
    applied_any: u32,
    /// The last applied table, as its status says it: rules, generation, and
    /// what the provider could not honour (`NOTE_*`).
    last_rules: u32,
    last_gen: u64,
    last_notes: u8,
    /// When its state is next read while it is not in force (`dev_millis`;
    /// 0: in force, or nothing applied).
    poll_at: u64,
    /// The provider's CAPS once it has answered ([`provider_caps`]).
    caps: u32,
    caps_known: u8,

    applied: u32,
    refused: u32,
    skipped: u32,
    /// This module's refused store reads, said rate-limited (`ReadNag`).
    nag: ReadNag,
}

mod params_def {
    use super::ptr_copy;
    use super::State;
    use super::MAX_PARAM;

    fluxor_rt::define_params! {
        State;

        1, prefix, str, 0
            => |s, d, len| {
                let n = if len > MAX_PARAM { 0 } else { len };
                s.prefix_len = n as u16;
                if n > 0 { ptr_copy(s.prefix.as_mut_ptr(), d, n); }
            };

        2, table, str, 0
            => |s, d, len| {
                let n = if len > super::wire::MAX_TABLE_NAME { 0 } else { len };
                s.table_len = n as u16;
                if n > 0 { ptr_copy(s.table.as_mut_ptr(), d, n); }
            };

        3, status_key, str, 0
            => |s, d, len| {
                let n = if len > MAX_PARAM { 0 } else { len };
                s.status_key_len = n as u16;
                if n > 0 { ptr_copy(s.status_key.as_mut_ptr(), d, n); }
            };

        4, node_address, str, 0
            => |s, d, len| {
                let n = if len > 16 { 0 } else { len };
                s.node_addr_len = n as u8;
                if n > 0 { ptr_copy(s.node_addr.as_mut_ptr(), d, n); }
            };

        5, node_name, str, 0
            => |s, d, len| {
                let n = if len > super::MAX_NODE_NAME { 0 } else { len };
                s.node_name_len = n as u8;
                if n > 0 { ptr_copy(s.node_name.as_mut_ptr(), d, n); }
            };
    }
}

#[inline(always)]
unsafe fn ptr_copy(dst: *mut u8, src: *const u8, n: usize) {
    core::ptr::copy_nonoverlapping(src, dst, n);
}

fn fnv(b: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &c in b {
        h ^= c as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

fn parse_u32(b: &[u8]) -> Option<u32> {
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
        let v = parse_u32(part)?;
        if v > 255 || n == 4 {
            return None;
        }
        out = (out << 8) | v;
        n += 1;
    }
    (n == 4).then_some(out)
}

/// `a.b.c.d` (a /32) or `a.b.c.d/n`.
fn parse_cidr(b: &[u8]) -> Option<(u32, u8)> {
    match b.iter().position(|&c| c == b'/') {
        Some(i) => {
            let p = parse_u32(&b[i + 1..])?;
            (p <= 32).then_some(())?;
            Some((parse_ip4(&b[..i])?, p as u8))
        }
        None => Some((parse_ip4(b)?, 32)),
    }
}

/// The most CIDRs one peer's `cidr except …` becomes. Each exception inside
/// the peer's range splits it into at most 32 pieces; past this bound the
/// peer is refused — allows nothing — rather than rendered wider than written.
const MAX_PIECES: usize = 64;

/// `base` less every range in `excepts` (a `+`-joined list), as the CIDRs
/// that cover exactly what is left — the ipBlock `except` of a NetworkPolicy
/// peer, expressed with allows alone. `None` when an exception does not parse
/// or the result exceeds `MAX_PIECES`; the peer then allows nothing.
fn cidr_minus(base: (u32, u8), excepts: &[u8], out: &mut [(u32, u8); MAX_PIECES]) -> Option<usize> {
    fn mask(len: u8) -> u32 {
        if len == 0 {
            0
        } else {
            u32::MAX << (32 - len as u32)
        }
    }
    let mut n = 1usize;
    out[0] = (base.0 & mask(base.1), base.1);
    if excepts.is_empty() || excepts == b"-" {
        return Some(n);
    }
    for e in excepts.split(|&c| c == b'+') {
        let (ea, el) = parse_cidr(e)?;
        let ea = ea & mask(el);
        let mut next = [(0u32, 0u8); MAX_PIECES];
        let mut m = 0usize;
        for &(ca, cl) in out.iter().take(n) {
            let inside_e = cl >= el && (ca & mask(el)) == ea; // e covers c
            let e_inside = el > cl && (ea & mask(cl)) == ca; // c strictly covers e
            if inside_e {
                continue;
            }
            if !e_inside {
                *next.get_mut(m)? = (ca, cl);
                m += 1;
                continue;
            }
            // c less e: the sibling of every prefix on the path from c to e.
            for l in cl..el {
                let bit = 1u32 << (31 - l as u32);
                let sib = ((ea & mask(l + 1)) ^ bit, l + 1);
                *next.get_mut(m)? = sib;
                m += 1;
            }
        }
        *out = next;
        n = m;
    }
    Some(n)
}

/// A port: a number 1..=65535. A named port (`http`) cannot be resolved
/// here and is None — the entry allows nothing rather than everything.
fn parse_port(b: &[u8]) -> Option<u16> {
    let v = parse_u32(b)?;
    (1..=65535).contains(&v).then_some(v as u16)
}

/// The port a Pod names `name`: its `containerPort` in `nums`, aligned with
/// `names` (`spec.containers.0.ports[].name` / `.containerPort`).
fn named_port(names: &[u8], nums: &[u8], name: &[u8]) -> Option<u16> {
    let i = names.split(|&c| c == b',').position(|n| n == name)?;
    parse_port(nth(nums, i))
}

/// Kubernetes' protocol names; absent means TCP. SCTP has no rule here.
fn parse_proto(b: &[u8]) -> Option<u8> {
    match b {
        b"" | b"-" | b"TCP" => Some(wire::rule::PROTO_TCP),
        b"UDP" => Some(wire::rule::PROTO_UDP),
        _ => None,
    }
}

/// The `i`-th entry of a `,` list, or `""` past its end.
fn nth(list: &[u8], i: usize) -> &[u8] {
    list.split(|&c| c == b',').nth(i).unwrap_or(&[])
}

fn count(list: &[u8]) -> usize {
    if list.is_empty() {
        0
    } else {
        list.split(|&c| c == b',').count()
    }
}

struct Out<'a> {
    buf: &'a mut [u8],
    len: usize,
    rules: u32,
    full: bool,
}

impl Out<'_> {
    fn push(&mut self, rec: &[u8]) {
        let end = self.len + rec.len();
        match self.buf.get_mut(self.len..end) {
            Some(d) => {
                for (o, &i) in d.iter_mut().zip(rec.iter()) {
                    *o = i;
                }
                self.len = end;
                self.rules += 1;
            }
            None => self.full = true,
        }
    }
}

fn dir_of(b: &[u8]) -> Option<u8> {
    match b {
        b"in" => Some(wire::rule::DIR_INGRESS),
        b"out" => Some(wire::rule::DIR_EGRESS),
        _ => None,
    }
}

/// What the provider realizes of DNAT, read from its CAPS before a table is
/// built, and what this node is: the flags each record carries, and which
/// backends a node-local traffic policy keeps.
struct Node<'a> {
    /// This node's address: its node ports' and host ports' target.
    addr: Option<u32>,
    /// This node's name, matched against a row's `node=`.
    name: &'a [u8],
    /// `scope = local` on every record: the provider translates only
    /// traffic originated on this node (`DNAT_LOCAL` without `DNAT`).
    local_only: bool,
    /// `translate_source` other than never is realized.
    xlate: bool,
}

/// What a table holds that the provider cannot honour, said in its status.
const NOTE_INBOUND: u8 = 1 << 0;
const NOTE_XLATE: u8 = 1 << 1;

/// The flags byte of one DNAT record: `xlate` (`XLATE_*`) where the provider
/// realizes source translation, `scope = local` where it translates only
/// locally originated traffic. `inbound`: the record translates traffic
/// arriving from outside (a node port, a load-balancer address, a host port),
/// which a local-only provider cannot honour — noted, never dropped silently.
fn dnat_flags(n: &Node, xlate: u8, inbound: bool, notes: &mut u8) -> u8 {
    let mut f = xlate;
    if !n.xlate && xlate != wire::rule::XLATE_NEVER {
        f = wire::rule::XLATE_NEVER;
        *notes |= NOTE_XLATE;
    }
    if n.local_only {
        f |= wire::rule::DNAT_SCOPE_LOCAL;
        if inbound {
            *notes |= NOTE_INBOUND;
        }
    }
    f
}

/// One DNAT record: `(proto, addr, port)` to `be` (`addr:port`), or to no
/// backend at all (`None`: the address rejects, as a Service with no
/// endpoints does — the records for one address merge, so this one adds
/// nothing beside one that names a backend).
/// `[proto][vip:4][vport:2][n][flags][backend:4 port:2]×n`.
fn dnat(out: &mut Out, proto: u8, addr: u32, port: u16, be: Option<(u32, u16)>, flags: u8) {
    const HEAD: usize = wire::rule::DNAT_HEAD;
    let n = be.is_some() as usize;
    let mut r = [0u8; 2 + HEAD + wire::rule::DNAT_BACKEND];
    let a = addr.to_be_bytes();
    let p = port.to_be_bytes();
    r[0] = wire::rule::DNAT;
    r[1] = (HEAD + n * wire::rule::DNAT_BACKEND) as u8;
    r[2] = proto;
    r[3] = a[0];
    r[4] = a[1];
    r[5] = a[2];
    r[6] = a[3];
    r[7] = p[0];
    r[8] = p[1];
    r[9] = n as u8;
    r[10] = flags;
    if let Some((b, bp)) = be {
        let b = b.to_be_bytes();
        let bp = bp.to_be_bytes();
        r[11] = b[0];
        r[12] = b[1];
        r[13] = b[2];
        r[14] = b[3];
        r[15] = bp[0];
        r[16] = bp[1];
    }
    out.push(
        r.get(..2 + HEAD + n * wire::rule::DNAT_BACKEND)
            .unwrap_or(&[]),
    );
}

/// Encode one row for this node (`n`); what it holds that the provider
/// cannot honour is added to `notes`.
fn encode(row: &[u8], out: &mut Out, n: &Node, notes: &mut u8) -> bool {
    let get = |t: &[u8]| field(row, t).unwrap_or(&[]);
    match get(b"kind=") {
        k @ (b"allow" | b"drop") => {
            let kind = if k == b"allow" {
                wire::rule::ALLOW
            } else {
                wire::rule::DROP
            };
            let (Some(dir), Some((subj, sp))) = (dir_of(get(b"dir=")), parse_cidr(get(b"subj=")))
            else {
                return false;
            };
            let (peers, ports, protos) = (get(b"peers="), get(b"ports="), get(b"protos="));
            let excepts = get(b"except=");
            let np = count(peers).max(1);
            let nq = count(ports).max(1);
            for i in 0..np {
                let base = if peers.is_empty() {
                    (0, 0)
                } else {
                    match parse_cidr(nth(peers, i)) {
                        Some(v) => v,
                        None => continue, // a peer nothing here can name
                    }
                };
                // The peer less its exceptions, as the pieces that remain.
                let mut pieces = [(0u32, 0u8); MAX_PIECES];
                let ex = if excepts.is_empty() {
                    &[][..]
                } else {
                    nth(excepts, i)
                };
                let Some(npc) = cidr_minus(base, ex, &mut pieces) else {
                    continue; // an exception that cannot be honoured allows nothing
                };
                for &(peer, pp) in pieces.iter().take(npc) {
                    for j in 0..nq {
                        let (proto, port) = if ports.is_empty() {
                            (wire::rule::PROTO_ANY, 0)
                        } else {
                            match (parse_proto(nth(protos, j)), parse_port(nth(ports, j))) {
                                (Some(pr), Some(po)) => (pr, po),
                                _ => continue,
                            }
                        };
                        let mut r = [0u8; 2 + wire::rule::FILTER_BODY];
                        r[0] = kind;
                        r[1] = wire::rule::FILTER_BODY as u8;
                        r[2] = dir;
                        r[3] = proto;
                        r[4..8].copy_from_slice(&subj.to_be_bytes());
                        r[8] = sp;
                        r[9..13].copy_from_slice(&peer.to_be_bytes());
                        r[13] = pp;
                        r[14..16].copy_from_slice(&port.to_be_bytes());
                        r[16..18].copy_from_slice(&port.to_be_bytes());
                        out.push(&r);
                    }
                }
            }
            true
        }
        b"isolate" => {
            let (Some(dir), Some((subj, sp))) = (dir_of(get(b"dir=")), parse_cidr(get(b"subj=")))
            else {
                return false;
            };
            let mut r = [0u8; 2 + wire::rule::ISOLATE_BODY];
            r[0] = wire::rule::ISOLATE;
            r[1] = wire::rule::ISOLATE_BODY as u8;
            r[2] = dir;
            r[3..7].copy_from_slice(&subj.to_be_bytes());
            r[7] = sp;
            out.push(&r);
            true
        }
        b"dnat" => {
            let (Some(vip), Some(be)) = (parse_ip4(get(b"vip=")), parse_ip4(get(b"backend=")))
            else {
                return false;
            };
            // Whether the backend runs on this node: what a `Local` traffic
            // policy keeps (`internalTrafficPolicy` for the Service's own
            // address, `externalTrafficPolicy` for its node ports and its
            // load-balancer address). A backend elsewhere still adds its
            // address with no backend, so an address none of whose backends
            // is here rejects rather than reaching the node itself.
            let here = !n.name.is_empty() && get(b"node=") == n.name;
            let int_local = get(b"itp=") == b"Local";
            let ext_local = get(b"etp=") == b"Local";
            // ClusterIP: a client that is its own backend comes back through
            // the node (hairpin). NodePort and LoadBalancer: `Cluster`
            // translates the source, so the reply returns through this node
            // whichever node the backend is on; `Local` keeps the client's
            // address, its backends all here.
            let cf = dnat_flags(n, wire::rule::XLATE_HAIRPIN, false, notes);
            let ef = dnat_flags(
                n,
                if ext_local {
                    wire::rule::XLATE_NEVER
                } else {
                    wire::rule::XLATE_ALWAYS
                },
                true,
                notes,
            );
            let (vports, tports, protos) = (get(b"vports="), get(b"tports="), get(b"protos="));
            for i in 0..count(vports) {
                let (Some(proto), Some(vport)) =
                    (parse_proto(nth(protos, i)), parse_port(nth(vports, i)))
                else {
                    continue;
                };
                let tp = nth(tports, i);
                let tport = if tp.is_empty() || tp == b"-" {
                    vport
                } else {
                    // A number, or a name the backend's Pod gives a port
                    // (its `pnames`/`pnums`); a name it does not have
                    // leads nowhere on this backend.
                    match parse_port(tp).or_else(|| named_port(get(b"pnames="), get(b"pnums="), tp))
                    {
                        Some(p) => p,
                        None => continue,
                    }
                };
                let to = Some((be, tport));
                dnat(
                    out,
                    proto,
                    vip,
                    vport,
                    if int_local && !here { None } else { to },
                    cf,
                );
                // The node's own address at the port's nodePort, and the
                // load-balancer address at the port: the same backend.
                let ext = if ext_local && !here { None } else { to };
                let np = nth(get(b"nports="), i);
                if let (Some(node), Some(np)) = (n.addr, parse_port(np)) {
                    dnat(out, proto, node, np, ext, ef);
                }
                if let Some(lb) = parse_ip4(get(b"lbip=")) {
                    dnat(out, proto, lb, vport, ext, ef);
                }
            }
            true
        }
        b"hostport" => {
            // A Pod's container ports that name a hostPort, on the node the
            // Pod runs on: that node's address (or the port's hostIP) at the
            // hostPort leads to the Pod's address at the containerPort.
            if n.name.is_empty() || get(b"node=") != n.name {
                return true; // another node's Pod: nothing here
            }
            let Some(be) = parse_ip4(get(b"backend=")) else {
                return false;
            };
            let (hports, tports, protos, hips) = (
                get(b"hports="),
                get(b"tports="),
                get(b"protos="),
                get(b"hostips="),
            );
            let f = dnat_flags(n, wire::rule::XLATE_HAIRPIN, true, notes);
            for i in 0..count(hports) {
                let (Some(proto), Some(hp), Some(tp)) = (
                    parse_proto(nth(protos, i)),
                    parse_port(nth(hports, i)),
                    parse_port(nth(tports, i)),
                ) else {
                    continue; // no hostPort on this port (`-`), or no port
                };
                let at = match parse_ip4(nth(hips, i)) {
                    Some(a) if a != 0 => Some(a),
                    _ => n.addr,
                };
                let Some(at) = at else { continue };
                if at == be && hp == tp {
                    continue; // a Pod on the node's own network: already there
                }
                dnat(out, proto, at, hp, Some((be, tp)), f);
            }
            true
        }
        _ => false,
    }
}

/// Decimal of `v` appended at `at`.
fn put_dec(out: &mut [u8], at: usize, v: u64) -> usize {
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
    append(out, at, &tmp[i..])
}

/// Write the status record, put-if-changed.
unsafe fn status(s: &mut State, sys: &SyscallTable, text: &[u8]) {
    if s.status_key_len == 0 || text.len() > s.status_val.len() {
        return;
    }
    let key = &s.status_key[..s.status_key_len as usize];
    let mut cur = [0u8; 128];
    if let Some(n) = get_value(&Store::plain(sys, &s.nag), key, &mut cur) {
        if &cur[..n] == text {
            return;
        }
    }
    s.status_val[..text.len()].copy_from_slice(text);
    s.status_len = text.len() as u8;
    s.status_owed = 1;
    ask_status(s, sys);
}

/// Ask for the owed status write; it stays owed until the store decides.
unsafe fn ask_status(s: &mut State, sys: &SyscallTable) {
    let key = &s.status_key[..s.status_key_len as usize];
    let val = &s.status_val[..s.status_len as usize];
    if put_value(&Store::plain(sys, &s.nag), key, val) != WriteAnswer::Pending {
        s.status_owed = 0;
    }
}

/// What an [`apply`] came to.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Applied {
    /// The platform took the table (or it was unchanged).
    Taken,
    /// Not this time: asked again after `RETRY_MS`.
    Retry,
    /// The store refused a read for good: asked again at once it answers
    /// the same, so the old table stands, the status says so, and it is
    /// asked again after `RETRY_MS` — the change that rang is still owed
    /// an apply, and its ring is not repeated.
    Failed,
    /// The provider has not answered yet (`RETRY`), or still holds an
    /// earlier call of this module's (`BUSY`): asked again next step.
    Again,
}

/// The provider's CAPS, asked until it answers and then kept: `None` while
/// it has not answered (`RETRY`) or holds another call of this module's
/// (`BUSY`) — a host provider answers on a later step, and takes one call
/// of a contract from a caller at a time. A provider that refuses CAPS
/// enforces nothing: 0.
unsafe fn provider_caps(s: &mut State, sys: &SyscallTable) -> Option<u32> {
    if s.caps_known != 0 {
        return Some(s.caps);
    }
    let mut caps = [0u8; 4];
    let rc = (sys.provider_call)(
        -1,
        wire::CAPS,
        caps.as_mut_ptr(),
        caps.len(),
        core::ptr::null_mut(),
        0,
    );
    if rc == answer::RETRY || rc == answer::BUSY {
        return None;
    }
    s.caps = if rc == 0 { u32::from_le_bytes(caps) } else { 0 };
    s.caps_known = 1;
    Some(s.caps)
}

/// This module's table's state flags (`wire::state::*`), read back from the
/// provider: `None` when it did not answer this time (`RETRY`, no table).
unsafe fn table_flags(s: &State, sys: &SyscallTable) -> Option<u32> {
    let name_len = (s.table_len as usize).min(wire::MAX_TABLE_NAME);
    let mut arg = [0u8; wire::name::ARG_MAX];
    let n = wire::name::encode(&s.table[..name_len], &mut arg)?;
    let len = wire::name::arg_len(n - 1);
    // No rules are asked for (no `data`): the state alone, which READ writes
    // whatever the rules' size (`SHORT_BUFFER` then).
    let r = (sys.provider_call)(
        -1,
        wire::READ,
        arg.as_mut_ptr(),
        len,
        core::ptr::null_mut(),
        0,
    );
    if r < 0 && r != -34 {
        return None; // RETRY (a writer kept it moving), NOT_FOUND, …
    }
    let st = &arg;
    let f = wire::state::FLAGS;
    Some(u32::from_le_bytes([st[f], st[f + 1], st[f + 2], st[f + 3]]))
}

/// The status of the table last applied, from its state now:
/// `enforced=1` (the table's enforcer applied exactly this generation),
/// `pending` (an enforcer is bound, or the provider can enforce, and has not
/// yet applied it), or `0` (the provider records it and nothing enforces
/// it). Arms the poll while it is not in force.
unsafe fn say_applied(s: &mut State, sys: &SyscallTable) {
    let flags = table_flags(s, sys);
    let caps = provider_caps(s, sys).unwrap_or(0);
    let word: &[u8] = match flags {
        Some(f) if f & wire::state::ENFORCED != 0 => b"enforced=1;rules=",
        Some(f) if f & wire::state::BOUND != 0 => b"enforced=pending;rules=",
        _ if caps & wire::caps::ENFORCED != 0 => b"enforced=pending;rules=",
        // No answer this time, or none it could give: as it stands, nothing
        // enforces the table; read again.
        _ => b"enforced=0;rules=",
    };
    s.poll_at = if matches!(flags, Some(f) if f & wire::state::ENFORCED != 0) {
        0
    } else {
        dev_millis(sys).saturating_add(POLL_MS)
    };
    let mut st = [0u8; 128];
    let q = append(&mut st, 0, word);
    let q = put_dec(&mut st, q, s.last_rules as u64);
    let q = append(&mut st, q, b";generation=");
    let mut q = put_dec(&mut st, q, s.last_gen);
    if s.last_notes & NOTE_INBOUND != 0 {
        // Node ports, load-balancer addresses and host ports this provider
        // translates for the node's own traffic only.
        q = append(&mut st, q, b";inbound=unsupported");
    }
    if s.last_notes & NOTE_XLATE != 0 {
        q = append(&mut st, q, b";translate=unsupported");
    }
    status(s, sys, &st[..q]);
}

/// Rebuild the table from the rows and apply it.
unsafe fn apply(s: &mut State, sys: &SyscallTable) -> Applied {
    let mut rules = [0u8; TABLE];
    let mut out = Out {
        buf: &mut rules,
        len: 0,
        rules: 0,
        full: false,
    };
    // What the provider enforces shapes the rules: asked first, and nothing
    // is replaced until it has answered.
    let Some(caps) = provider_caps(s, sys) else {
        return Applied::Again;
    };
    let store = Store::plain(sys, &s.nag);
    let mut skipped = 0u32;
    let nl = (s.node_name_len as usize).min(MAX_NODE_NAME);
    let mut name = [0u8; MAX_NODE_NAME];
    for (d, &c) in name.iter_mut().zip(s.node_name[..nl].iter()) {
        *d = c;
    }
    let node = Node {
        addr: parse_ip4(&s.node_addr[..s.node_addr_len as usize]),
        name: &name[..nl],
        local_only: caps & wire::caps::DNAT == 0 && caps & wire::caps::DNAT_LOCAL != 0,
        xlate: caps & wire::caps::SOURCE_TRANSLATE != 0,
    };
    let mut notes = 0u8;
    let pl = (s.prefix_len as usize).min(MAX_PARAM);
    let mut prefixes = [0u8; MAX_PARAM];
    for (d, &c) in prefixes.iter_mut().zip(s.prefix[..pl].iter()) {
        *d = c;
    }
    let mut listed = true;
    for prefix in prefixes[..pl].split(|&c| c == b',').take(MAX_PREFIXES) {
        if prefix.is_empty() {
            continue;
        }
        let mut walk = ListWalk::new(prefix);
        while let Some(key) = walk.next(&store) {
            let mut k = [0u8; MAX_KEY];
            let kl = key.len().min(MAX_KEY);
            for (d, &c) in k.iter_mut().zip(key[..kl].iter()) {
                *d = c;
            }
            let mut row = [0u8; MAX_VALUE];
            let Some(n) = get_value(&store, &k[..kl], &mut row) else {
                continue;
            };
            if !encode(&row[..n], &mut out, &node, &mut notes) {
                skipped += 1;
            }
            if out.full {
                break;
            }
        }
        listed &= !walk.failed;
        if out.full || store.waiting() || store.refusal().is_some() {
            break;
        }
    }
    if store.waiting() {
        // A row or a page was not answered yet (`RETRY`): what was read is
        // not the table, so the old one stands and this is asked again.
        return Applied::Retry;
    }
    s.skipped = s.skipped.wrapping_add(skipped);
    let mut st = [0u8; 128];
    if let Some(rc) = store.refusal() {
        // A row or a page refused for good (said by the read): what was read
        // is not the table, and asking again answers the same.
        let p = append(&mut st, 0, b"error=store-refused;rc=-");
        let p = put_dec(&mut st, p, u64::from(rc.unsigned_abs()));
        let p = append(&mut st, p, b";rules=0");
        status(s, sys, &st[..p]);
        return Applied::Failed;
    }
    if !listed {
        // Could not list: the old table stands, and this is retried.
        let p = append(&mut st, 0, b"error=list;rules=0");
        status(s, sys, &st[..p]);
        return Applied::Retry;
    }
    if out.full {
        let p = append(&mut st, 0, b"error=table-full;rules=");
        let p = put_dec(&mut st, p, out.rules as u64);
        status(s, sys, &st[..p]);
        return Applied::Retry;
    }
    let (len, n_rules) = (out.len, out.rules);
    let h = fnv(rules.get(..len).unwrap_or(&[]));
    if s.applied_any != 0 && h == s.applied_hash {
        return Applied::Taken;
    }

    let name_len = (s.table_len as usize).min(wire::MAX_TABLE_NAME);
    let mut arg = [0u8; wire::name::ARG_MAX];
    let Some(n) = wire::name::encode(&s.table[..name_len], &mut arg) else {
        return Applied::Failed;
    };
    let alen = wire::name::arg_len(n - 1);
    let r = (sys.provider_call)(
        -1,
        wire::REPLACE,
        arg.as_mut_ptr(),
        alen,
        rules.as_ptr() as *mut u8,
        len,
    );
    let gen = u64::from_le_bytes([
        arg[0], arg[1], arg[2], arg[3], arg[4], arg[5], arg[6], arg[7],
    ]);
    if r == answer::RETRY || r == answer::BUSY {
        // Not answered yet, or the provider still holds this module's earlier
        // call (one of a contract at a time; it lets go of one nobody asks
        // again): asked again next step, with the table as it then is.
        return Applied::Again;
    }
    if r != 0 {
        s.refused = s.refused.wrapping_add(1);
        let q = append(&mut st, 0, b"error=");
        let q = put_dec(&mut st, q, r.unsigned_abs() as u64);
        let q = append(&mut st, q, b";rules=");
        let q = put_dec(&mut st, q, n_rules as u64);
        status(s, sys, &st[..q]);
        return Applied::Retry;
    }
    s.applied = s.applied.wrapping_add(1);
    s.applied_hash = h;
    s.applied_any = 1;
    s.last_rules = n_rules;
    s.last_gen = gen;
    s.last_notes = notes;
    // Whether THIS table is in force, asked rather than assumed: its
    // enforcer reports the generation it applied, and until it equals this
    // one the table is pending.
    say_applied(s, sys);
    Applied::Taken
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
        s.subs = [StoreSub::NONE; MAX_PREFIXES];
        s.resolved = 0;
        s.subscribed = 0;
        s.dirty = 1;
        s.retry_at = 0;
        s.prefix_len = 0;
        s.table_len = 0;
        s.status_key_len = 0;
        s.node_addr_len = 0;
        s.node_name_len = 0;
        s.applied_hash = 0;
        s.applied_any = 0;
        s.last_rules = 0;
        s.last_gen = 0;
        s.last_notes = 0;
        s.poll_at = 0;
        s.caps = 0;
        s.caps_known = 0;
        s.applied = 0;
        s.refused = 0;
        s.skipped = 0;
        params_def::set_defaults(s);
        params_def::parse_tlv(s, params, params_len);
        if s.prefix_len == 0 || s.table_len == 0 {
            let sys = &*s.syscalls;
            let m = b"[net_apply] FAULT: `prefix` and `table` are required";
            dev_log(sys, 1, m.as_ptr(), m.len());
            return -3;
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
        // One subscription per prefix, in order: `subscribed` counts those
        // made, and one not made yet is asked again next step.
        if (s.subscribed as usize) < MAX_PREFIXES + 1 {
            let pl = (s.prefix_len as usize).min(MAX_PARAM);
            let mut p = [0u8; MAX_PARAM];
            for (d, &c) in p.iter_mut().zip(s.prefix[..pl].iter()) {
                *d = c;
            }
            let mut i = 0u32;
            for one in p[..pl].split(|&c| c == b',').take(MAX_PREFIXES) {
                if one.is_empty() {
                    continue;
                }
                if i >= s.subscribed {
                    let rc = store_subscribe(sys, one, 0);
                    if not_yet(rc) {
                        // Not yet: no subscription was made; asked again when
                        // the store can take it.
                        return StepReturn::Continue;
                    }
                    if let (Some(h), true) = (s.subs.get_mut(i as usize), rc >= 0) {
                        *h = StoreSub::new(rc, one);
                    }
                    s.subscribed = i + 1;
                }
                i += 1;
            }
            s.subscribed = MAX_PREFIXES as u32 + 1;
        }
        if store_rang(sys, &mut s.subs) > 0 {
            s.dirty = 1;
        }
        if s.status_owed != 0 {
            ask_status(s, sys);
        }
        let now = dev_millis(sys);
        if s.retry_at != 0 && now >= s.retry_at {
            s.retry_at = 0;
            s.dirty = 1;
        }
        if s.dirty != 0 && s.retry_at == 0 {
            s.dirty = 0;
            match apply(s, sys) {
                Applied::Retry | Applied::Failed => s.retry_at = now.saturating_add(RETRY_MS),
                Applied::Again => s.dirty = 1,
                _ => {}
            }
        } else if s.poll_at != 0 && s.status_owed == 0 && now >= s.poll_at {
            // Applied, not yet in force: its state read again until it is.
            s.poll_at = 0;
            say_applied(s, sys);
        }
        arm_wake(s, sys, now);
        StepReturn::Continue
    }
}

/// Arm the next step on the clock: the re-apply of a failed table, and the
/// next read of an applied table's state while it is not in force. A ring
/// on a watched prefix, and a provider or store that answered "not yet",
/// step the module by themselves.
///
/// # Safety
///
/// `sys` is the live syscall table.
unsafe fn arm_wake(s: &State, sys: &SyscallTable, now: u64) {
    let mut wake = Wake::new(now);
    if s.retry_at != 0 {
        wake.at(s.retry_at);
    }
    if s.poll_at != 0 && s.status_owed == 0 {
        wake.at(s.poll_at);
    }
    wake.arm(sys);
}
