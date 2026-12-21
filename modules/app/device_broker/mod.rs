//! A namespace's MQTT broker for its customer Devices: a port, a server
//! certificate under the cluster CA, and Quantum's `quantum-tenant-broker` run
//! as a graph pod.
//!
//! See `manifest.toml` for what is written where and why.

#![no_std]

use core::convert::TryInto;
use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;
use fluxor_sdk::crypto::p256::*;
use fluxor_sdk::crypto::sha256::*;
pub mod store {
    use super::*;
    include!("../_shared/store.rs");
}
pub use store::write;
pub use store::*;
pub mod json {
    include!("../_shared/json.rs");
}
pub use json::*;
pub mod exchange_call {
    use super::*;
    include!("../_shared/exchange_call.rs");
}
pub use exchange_call::*;
pub mod wake {
    use super::*;
    include!("../_shared/wake.rs");
}
use wake::Wake;
include!("../_shared/pkcs10.rs");

#[path = "../../../target/fluxor/kagi-common/b64.rs"]
pub mod b64;

const OBJ_PUT: u32 = abi::registry::storage_object::PUT;
const OBJ_GET: u32 = abi::registry::storage_object::GET;
const OBJ_RANGE_GET: u32 = abi::registry::storage_object::RANGE_GET;
const OBJ_DELETE: u32 = abi::registry::storage_object::DELETE;
const OBJ_CLOSE: u32 = abi::registry::storage_object::CLOSE;
const NS_LIST: u32 = abi::registry::storage_namespace::LIST;
const MAX_KEY: usize = 160;

const BUF: usize = 8192;
/// A Pod, a Secret or a value being built, whole.
const DOC_MAX: usize = 8192;
/// The record at /device-brokers/<ns>: the CA's PEM and a few names.
const REC_MAX: usize = 3072;
/// A Kubernetes name (a DNS label).
const NAME_MAX: usize = 63;
const PARAM_MAX: usize = 128;
/// A certificate, DER.
const CERT_MAX: usize = 2048;
/// A certificate, PEM.
const PEM_MAX: usize = 3072;

const DEVICES: &[u8] = b"/devices.nanocloud.io/";
/// `/device-brokers/<ns>`: the contract device_pki reads.
const BROKERS: &[u8] = b"/device-brokers/";
/// `/device-broker-ports/<port>` = the namespace that holds it: a create
/// only one claimant wins, so two namespaces never share a port.
const PORTS: &[u8] = b"/device-broker-ports/";
/// A node's own link-end Devices: not a customer's, and no broker's.
const PEERS_NS: &[u8] = b"nanocloud-peers";
/// Where the broker's credentials are lent in its pod.
const MOUNT: &[u8] = b"/run/broker";
const A_NOT_AFTER: &[u8] = b"nanocloud.io/device-broker-not-after";
const A_LIFETIME: &[u8] = b"nanocloud.io/device-broker-lifetime";
const A_HOST: &[u8] = b"nanocloud.io/device-broker-host";
const A_TD: &[u8] = b"nanocloud.io/device-broker-trust-domain";
/// The names the certificate carries (`mqtt.<td>`, then `broker_host` when
/// it is an address): a Secret issued for others is issued again.
const A_SANS: &[u8] = b"nanocloud.io/device-broker-sans";
/// The environment variable the broker image binds its listen port to: the
/// Pod's, and the port its container states (its endpoint grant).
const PORT_ENV: &[u8] = b"LISTEN_PORT";
const A_SPEC: &[u8] = b"nanocloud.io/device-broker-spec";

const SWEEP_MS: u64 = 1000;
/// Namespaces one pass brings whole before it lets the step go; the next
/// pass goes on after the last one.
const NS_PER_PASS: u32 = 32;
/// How long after a refused or failed certification it is asked again.
const RETRY_MS: u64 = 2000;
/// How often "no port left" is said, at most.
const SAY_MS: u64 = 60_000;

/// The certification of one namespace's key.
const S_IDLE: u8 = 0;
/// The authority has been asked and has not answered.
const S_ASKED: u8 = 1;
/// The authority answered a certificate for the key: the Secret is owed.
const S_ANSWERED: u8 = 2;

#[repr(C)]
struct State {
    syscalls: *const SyscallTable,
    response_in: i32,
    request_out: i32,
    nag: ReadNag,
    call: Call,

    trust_domain: [u8; PARAM_MAX],
    trust_domain_len: u8,
    broker_host: [u8; PARAM_MAX],
    broker_host_len: u8,
    broker_ports: [u8; PARAM_MAX],
    broker_ports_len: u8,
    broker_image: [u8; PARAM_MAX],
    broker_image_len: u8,
    broker_namespace: [u8; PARAM_MAX],
    broker_namespace_len: u8,
    broker_node: [u8; PARAM_MAX],
    broker_node_len: u8,
    cert_lifetime_s: u32,
    port_lo: u16,
    port_hi: u16,
    /// Where the next port search starts.
    port_hint: u16,

    sweep_at: u64,
    full_said_at: u64,
    /// The sweep stopped on a store read or write not answered yet: the
    /// store steps the module when it answers.
    waiting: u8,
    /// The answer a write was refused with that no drain can change (a
    /// record larger than the ring); 0 while none was. The step fails with
    /// it.
    refused: i32,
    unset_said: u8,
    /// The last namespace a pass that stopped short brought whole: the next
    /// pass goes on after it.
    resume: [u8; NAME_MAX],
    resume_len: u8,

    /// The key being certified, for `sign_ns`, and what the authority
    /// answered for it.
    sign: u8,
    sign_ns: [u8; NAME_MAX],
    sign_ns_len: u8,
    key: [u8; 32],
    point: [u8; 65],
    leaf: [u8; CERT_MAX],
    leaf_len: u16,
    ca: [u8; CERT_MAX],
    ca_len: u16,
    issued_s: u32,
    issued_at: u64,

    /// A Pod uid drawn for `uid_ns` and not yet written: kept until its
    /// write is decided, so a pending write is asked again byte for byte.
    uid: [u8; 36],
    uid_ns: [u8; NAME_MAX],
    uid_ns_len: u8,
    uid_at: u64,

    /// The write the store has taken and not yet decided: asked again from
    /// these same buffers, byte for byte, until it is, and no other write is
    /// asked before (storage.object's pending rule).
    owed: u8,
    owed_put: u8,
    owed_pre: u8,
    owed_rev: u64,
    owed_key: [u8; MAX_KEY],
    owed_key_len: u8,
    owed_val: [u8; DOC_MAX],
    owed_len: u16,

    allocated: u32,
    issued: u32,
    started: u32,
    ready: u32,

    doc: [u8; DOC_MAX],
    doc2: [u8; DOC_MAX],
    val: [u8; DOC_MAX],
}

mod params_def {
    use super::p_u32;
    use super::State;
    use super::PARAM_MAX;

    unsafe fn set(dst: &mut [u8; PARAM_MAX], dlen: &mut u8, d: *const u8, len: usize) {
        let n = if len > PARAM_MAX { 0 } else { len };
        if n > 0 {
            core::ptr::copy_nonoverlapping(d, dst.as_mut_ptr(), n);
        }
        *dlen = n as u8;
    }

    fluxor_rt::define_params! {
        State;

        1, trust_domain, str, 0
            => |s, d, len| { set(&mut s.trust_domain, &mut s.trust_domain_len, d, len); };
        2, broker_host, str, 0
            => |s, d, len| { set(&mut s.broker_host, &mut s.broker_host_len, d, len); };
        3, broker_ports, str, 0
            => |s, d, len| { set(&mut s.broker_ports, &mut s.broker_ports_len, d, len); };
        4, broker_image, str, 0
            => |s, d, len| { set(&mut s.broker_image, &mut s.broker_image_len, d, len); };
        5, broker_namespace, str, 0
            => |s, d, len| { set(&mut s.broker_namespace, &mut s.broker_namespace_len, d, len); };
        6, broker_node, str, 0
            => |s, d, len| { set(&mut s.broker_node, &mut s.broker_node_len, d, len); };
        7, cert_lifetime_s, u32, 7776000
            => |s, d, len| { s.cert_lifetime_s = p_u32(d, len, 0, 7776000); };
    }
}

// ── small byte helpers ─────────────────────────────────────────────────────

fn put(out: &mut [u8], at: usize, src: &[u8]) -> Option<usize> {
    let end = at.checked_add(src.len())?;
    out.get_mut(at..end)?.copy_from_slice(src);
    Some(end)
}

/// Copy what fits of `src` into `dst`.
fn cp(dst: &mut [u8], src: &[u8]) {
    let n = dst.len().min(src.len());
    dst[..n].copy_from_slice(&src[..n]);
}

fn hex_into(src: &[u8], out: &mut [u8]) -> usize {
    const H: &[u8; 16] = b"0123456789abcdef";
    let mut n = 0;
    for &b in src {
        if n + 2 > out.len() {
            break;
        }
        out[n] = H[(b >> 4) as usize];
        out[n + 1] = H[(b & 15) as usize];
        n += 2;
    }
    n
}

fn dec_u64(mut v: u64, out: &mut [u8; 20]) -> usize {
    let mut t = [0u8; 20];
    let mut n = 0;
    loop {
        t[n] = b'0' + (v % 10) as u8;
        n += 1;
        v /= 10;
        if v == 0 {
            break;
        }
    }
    for i in 0..n {
        out[i] = t[n - 1 - i];
    }
    n
}

fn parse_u64(b: &[u8]) -> Option<u64> {
    if b.is_empty() || b.len() > 19 {
        return None;
    }
    let mut v = 0u64;
    for &c in b {
        if !c.is_ascii_digit() {
            return None;
        }
        v = v * 10 + u64::from(c - b'0');
    }
    Some(v)
}

/// A member's scalar (a string's bytes, unquoted), or empty. One per depth:
/// a path built of literals would be a table of pointers, which a
/// position-independent module cannot hold.
fn js1<'a>(doc: &'a [u8], a: &[u8]) -> &'a [u8] {
    j_get1(doc, a).unwrap_or(b"")
}
fn js2<'a>(doc: &'a [u8], a: &[u8], b: &[u8]) -> &'a [u8] {
    j_get2(doc, a, b).unwrap_or(b"")
}
fn js3<'a>(doc: &'a [u8], a: &[u8], b: &[u8], c: &[u8]) -> &'a [u8] {
    j_get3(doc, a, b, c).unwrap_or(b"")
}

fn name_ok(v: &[u8]) -> bool {
    !v.is_empty()
        && v.len() <= NAME_MAX
        && v.iter()
            .all(|&c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
}

/// Bytes laid end to end into a buffer; `None` once one does not fit.
struct W<'a> {
    buf: &'a mut [u8],
    at: usize,
    ok: bool,
}

impl<'a> W<'a> {
    fn new(buf: &'a mut [u8]) -> Self {
        W {
            buf,
            at: 0,
            ok: true,
        }
    }
    fn s(&mut self, b: &[u8]) -> &mut Self {
        if self.ok {
            match put(self.buf, self.at, b) {
                Some(n) => self.at = n,
                None => self.ok = false,
            }
        }
        self
    }
    fn n(&mut self, v: u64) -> &mut Self {
        let mut d = [0u8; 20];
        let n = dec_u64(v, &mut d);
        self.s(&d[..n])
    }
    /// `b` as a JSON string's content: a PEM's newlines escaped.
    fn esc(&mut self, b: &[u8]) -> &mut Self {
        for &c in b {
            match c {
                b'\n' => self.s(b"\\n"),
                b'\r' => self,
                b'"' => self.s(b"\\\""),
                b'\\' => self.s(b"\\\\"),
                _ => self.s(core::slice::from_ref(&c)),
            };
        }
        self
    }
    /// `b` in standard base64, padded: whole 3-byte groups a line at a time,
    /// so only the end is padded.
    fn b64(&mut self, b: &[u8]) -> &mut Self {
        let mut line = [0u8; 64];
        for chunk in b.chunks(48) {
            match pkcs10::b64_encode(chunk, &mut line) {
                Some(n) => {
                    self.s(&line[..n]);
                }
                None => self.ok = false,
            }
        }
        self
    }
    fn end(&self) -> Option<usize> {
        self.ok.then_some(self.at)
    }
}

/// `der` as a PEM block under `label`, appended to `w`.
fn pem_block(w: &mut W, label: &[u8], der: &[u8]) {
    let mut line = [0u8; 64];
    w.s(b"-----BEGIN ").s(label).s(b"-----\n");
    for chunk in der.chunks(48) {
        match pkcs10::b64_encode(chunk, &mut line) {
            Some(n) => {
                w.s(&line[..n]).s(b"\n");
            }
            None => w.ok = false,
        }
    }
    w.s(b"-----END ").s(label).s(b"-----\n");
}

/// A P-256 private key as SEC1's ECPrivateKey (RFC 5915), DER: what `tls`
/// reads from an `EC PRIVATE KEY` PEM block.
fn sec1_key(key: &[u8; 32], point: &[u8; 65], out: &mut [u8; 121]) {
    const HEAD: [u8; 7] = [0x30, 0x77, 0x02, 0x01, 0x01, 0x04, 0x20];
    const CURVE: [u8; 12] = [
        0xA0, 0x0A, 0x06, 0x08, 0x2A, 0x86, 0x48, 0xCE, 0x3D, 0x03, 0x01, 0x07,
    ];
    const PUB: [u8; 5] = [0xA1, 0x44, 0x03, 0x42, 0x00];
    out[..7].copy_from_slice(&HEAD);
    out[7..39].copy_from_slice(key);
    out[39..51].copy_from_slice(&CURVE);
    out[51..56].copy_from_slice(&PUB);
    out[56..121].copy_from_slice(point);
}

/// `secs` since the epoch as RFC 3339 (`YYYY-MM-DDTHH:MM:SSZ`).
fn rfc3339(secs: u64, out: &mut [u8; 20]) {
    let days = secs / 86400;
    let rem = secs % 86400;
    // Civil from days (H. Hinnant), for days on or after the epoch.
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + u64::from(m <= 2);
    let two = |v: u64, o: &mut [u8]| {
        o[0] = b'0' + (v / 10 % 10) as u8;
        o[1] = b'0' + (v % 10) as u8;
    };
    two(y / 100, &mut out[0..2]);
    two(y % 100, &mut out[2..4]);
    out[4] = b'-';
    two(m, &mut out[5..7]);
    out[7] = b'-';
    two(d, &mut out[8..10]);
    out[10] = b'T';
    two(rem / 3600, &mut out[11..13]);
    out[13] = b':';
    two(rem / 60 % 60, &mut out[14..16]);
    out[16] = b':';
    two(rem % 60, &mut out[17..19]);
    out[19] = b'Z';
}

/// Zeroes `b` in writes the compiler keeps: key material does not outlive
/// its use.
fn wipe(b: &mut [u8]) {
    for x in b.iter_mut() {
        // SAFETY: `x` is a valid, aligned, exclusive reference.
        unsafe { core::ptr::write_volatile(x, 0) };
    }
}

unsafe fn now_unix(sys: &SyscallTable) -> u64 {
    let tt = dev_trusted_unix(sys);
    u64::from_le_bytes(tt[0..8].try_into().unwrap_or([0; 8]))
}

unsafe fn say(sys: &SyscallTable, level: u8, parts: &[&[u8]]) {
    let mut m = [0u8; 256];
    let mut w = W::new(&mut m);
    for p in parts {
        w.s(p);
    }
    let n = if w.ok { w.at } else { w.buf.len() };
    dev_log(sys, level, m.as_ptr(), n);
}

// ── the module ─────────────────────────────────────────────────────────────

fluxor_rt::module_facts! { state: State }

/// # Safety
/// Kernel module-ABI entry point: `state`/`syscalls` are the loader-owned
/// instance arena and syscall table; `params` is the config TLV blob (may be
/// null when `params_len == 0`).
#[no_mangle]
#[link_section = ".text.module_new"]
pub unsafe extern "C" fn module_new(
    in_chan: i32,
    out_chan: i32,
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
        s.response_in = in_chan;
        s.request_out = out_chan;
        s.call.reset();
        s.sweep_at = 0;
        s.full_said_at = 0;
        s.waiting = 0;
        s.refused = 0;
        s.unset_said = 0;
        s.resume_len = 0;
        s.sign = S_IDLE;
        s.sign_ns_len = 0;
        s.uid_ns_len = 0;
        s.owed = 0;
        s.allocated = 0;
        s.issued = 0;
        s.started = 0;
        s.ready = 0;
        params_def::set_defaults(s);
        params_def::parse_tlv(s, params, params_len);
        if s.trust_domain_len == 0 {
            let td = b"nanocloud.local";
            cp(&mut s.trust_domain, td);
            s.trust_domain_len = td.len() as u8;
        }
        if s.broker_namespace_len == 0 {
            let ns = b"nanocloud-brokers";
            cp(&mut s.broker_namespace, ns);
            s.broker_namespace_len = ns.len() as u8;
        }
        let (lo, hi) = port_range(&s.broker_ports[..s.broker_ports_len as usize]);
        s.port_lo = lo;
        s.port_hi = hi;
        s.port_hint = lo;
        0
    }
}

/// `<lo>-<hi>` or one port; (0, 0) when it is neither.
fn port_range(v: &[u8]) -> (u16, u16) {
    let (a, b) = match v.iter().position(|&c| c == b'-') {
        Some(i) => (&v[..i], &v[i + 1..]),
        None => (v, v),
    };
    match (parse_u64(a), parse_u64(b)) {
        (Some(lo), Some(hi)) if lo >= 1 && lo <= hi && hi <= 65535 => (lo as u16, hi as u16),
        _ => (0, 0),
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
        if s.request_out >= 0 {
            flush_call(s, sys);
        }
        if s.response_in >= 0 {
            drain_answers(s, sys);
        }
        sweep(s, sys);
        if s.refused != 0 {
            return StepReturn::error(s.refused);
        }
        arm_wake(s, sys);
        StepReturn::Continue
    }
}

/// Arm the next step: the next sweep, unless the store owes this module an
/// answer (it steps the module when it gives one). The authority's answer
/// and a full channel draining step the module by themselves.
unsafe fn arm_wake(s: &State, sys: &SyscallTable) {
    let mut wake = Wake::new(dev_millis(sys));
    if s.owed == 0 && s.waiting == 0 {
        wake.at(s.sweep_at);
    }
    wake.arm(sys);
}

// ── the authority ──────────────────────────────────────────────────────────

/// Whether a write's answer placed the record; a refusal no drain can change
/// is latched in `refused`.
fn placed(s: &mut State, rc: i32) -> bool {
    if rc < 0 && rc != answer::RETRY && s.refused == 0 {
        s.refused = rc;
    }
    rc > 0
}

unsafe fn flush_call(s: &mut State, sys: &SyscallTable) {
    let mut abort = [0u8; 32];
    if let Some(n) = s.call.abort_record(&mut abort) {
        let rc = (sys.channel_write)(s.request_out, abort.as_ptr(), n);
        if placed(s, rc) {
            s.call.abort_placed();
        }
    }
    if let Some(req) = s.call.outgoing() {
        let rc = (sys.channel_write)(s.request_out, req.as_ptr(), req.len());
        if placed(s, rc) {
            s.call.sent();
        }
    }
}

unsafe fn drain_answers(s: &mut State, sys: &SyscallTable) {
    let mut rec = [0u8; BUF];
    loop {
        let poll = (sys.channel_poll)(s.response_in, POLL_IN);
        if poll <= 0 || ((poll as u32) & POLL_IN) == 0 {
            return;
        }
        let n = (sys.channel_read)(s.response_in, rec.as_mut_ptr(), BUF);
        if n <= 0 {
            return;
        }
        match s.call.take(&rec[..n as usize]) {
            CallEvent::Answered => {
                let (status, body) = s.call.answer();
                let body = core::slice::from_raw_parts(body.as_ptr(), body.len());
                certified(s, sys, status, body);
            }
            CallEvent::Failed(status) => certified(s, sys, status, &[]),
            _ => {}
        }
    }
}

/// The authority answered: a certificate for the key asked, or the
/// certification is dropped and asked again (with a new key) later.
unsafe fn certified(s: &mut State, sys: &SyscallTable, status: u16, body: &[u8]) {
    if s.sign != S_ASKED {
        return;
    }
    let leaf = if status == 200 {
        j_get1(body, b"certificate").and_then(|t| b64::decode(t, &mut s.leaf))
    } else {
        None
    };
    let ca = if leaf.is_some() {
        j_get1(body, b"ca").and_then(|t| b64::decode(t, &mut s.ca))
    } else {
        None
    };
    match (leaf, ca) {
        (Some(ll), Some(cl)) if pkcs10::contains(&s.leaf[..ll], &s.point) => {
            s.leaf_len = ll as u16;
            s.ca_len = cl as u16;
            let asked = u64::from(s.cert_lifetime_s);
            let got = parse_u64(js1(body, b"lifetime_s")).unwrap_or(asked);
            s.issued_s = got.min(u64::from(u32::MAX)) as u32;
            s.issued_at = now_unix(sys);
            s.sign = S_ANSWERED;
        }
        _ => {
            let mut d = [0u8; 20];
            let dn = dec_u64(u64::from(status), &mut d);
            let ns = core::slice::from_raw_parts(s.sign_ns.as_ptr(), s.sign_ns_len as usize);
            say(
                sys,
                1,
                &[
                    b"[device_broker] the authority did not certify the broker of ",
                    ns,
                    b": ",
                    &d[..dn],
                ],
            );
            forget_key(s);
            s.sweep_at = dev_millis(sys) + RETRY_MS;
        }
    }
}

fn forget_key(s: &mut State) {
    wipe(&mut s.key);
    s.sign = S_IDLE;
    s.sign_ns_len = 0;
}

// ── writes, under the pending rule ─────────────────────────────────────────

/// Ask the owed write, from its own buffers, so it is byte-identical on
/// every ask.
unsafe fn ask_owed(s: &mut State, sys: &SyscallTable) -> WriteAnswer {
    let key = &s.owed_key[..s.owed_key_len as usize];
    let value = if s.owed_put != 0 {
        Some(&s.owed_val[..s.owed_len as usize])
    } else {
        None
    };
    let a = write_live(sys, key, value, s.owed_pre, s.owed_rev);
    if a != WriteAnswer::Pending {
        s.owed = 0;
    }
    a
}

/// Write `key` (`val` absent: delete) under a precondition. A write owed
/// already is asked first: the same write is answered by it, another waits
/// (`Pending`) until it is decided.
unsafe fn wr(
    s: &mut State,
    sys: &SyscallTable,
    key: &[u8],
    val: Option<&[u8]>,
    pre: u8,
    rev: u64,
) -> WriteAnswer {
    if s.owed != 0 {
        let same_write = &s.owed_key[..s.owed_key_len as usize] == key
            && s.owed_pre == pre
            && s.owed_rev == rev
            && match val {
                Some(v) => s.owed_put != 0 && &s.owed_val[..s.owed_len as usize] == v,
                None => s.owed_put == 0,
            };
        let a = ask_owed(s, sys);
        if same_write || a == WriteAnswer::Pending {
            return if same_write { a } else { WriteAnswer::Pending };
        }
    }
    if key.len() > MAX_KEY || val.map_or(0, |v| v.len()) > DOC_MAX {
        return WriteAnswer::Decided(-22);
    }
    cp(&mut s.owed_key, key);
    s.owed_key_len = key.len() as u8;
    match val {
        Some(v) => {
            cp(&mut s.owed_val, v);
            s.owed_len = v.len() as u16;
            s.owed_put = 1;
        }
        None => {
            s.owed_len = 0;
            s.owed_put = 0;
        }
    }
    s.owed_pre = pre;
    s.owed_rev = rev;
    s.owed = 1;
    ask_owed(s, sys)
}

/// `val` is built in `s.val`; written from there.
unsafe fn wr_val(
    s: &mut State,
    sys: &SyscallTable,
    key: &[u8],
    len: usize,
    pre: u8,
    rev: u64,
) -> WriteAnswer {
    let v = core::slice::from_raw_parts(s.val.as_ptr(), len);
    wr(s, sys, key, Some(v), pre, rev)
}

// ── the sweep ──────────────────────────────────────────────────────────────

/// What bringing one namespace's broker whole came to.
enum Tend {
    /// Whole, or nothing more this module can do for it now.
    Done,
    /// The Device read is not a customer's: the namespace's next is read.
    Skip,
    /// A write or a call was asked, or a read is not answered yet: the
    /// pass ends here.
    Busy,
}

/// Every `SWEEP_MS`: each namespace with a customer Device has its broker
/// brought one write closer to whole.
unsafe fn sweep(s: &mut State, sys: &SyscallTable) {
    if s.owed != 0 {
        // A write the store has taken and not decided is asked again each
        // step, and nothing else is asked until it is: what the store said
        // of it is the store's to forget if it is not asked for.
        if ask_owed(s, sys) == WriteAnswer::Pending {
            return;
        }
    }
    let now = dev_millis(sys);
    if now < s.sweep_at {
        return;
    }
    s.waiting = 0;
    s.sweep_at = now + SWEEP_MS;
    if s.port_lo == 0 || s.broker_host_len == 0 || s.broker_image_len == 0 {
        if s.unset_said == 0 {
            s.unset_said = 1;
            say(
                sys,
                1,
                &[b"[device_broker] broker_host, broker_ports or broker_image unset: no namespace gets a broker"],
            );
        }
        return;
    }
    let st = Store::plain(sys, &s.nag);
    let mut walk = ListWalk::new(DEVICES);
    let mut last = [0u8; NAME_MAX];
    let mut last_len = 0usize;
    let mut whole = 0u32;
    loop {
        let mut key = [0u8; MAX_KEY];
        let kl = match walk.next(&st) {
            Some(name) => {
                if name.starts_with(DEVICES) {
                    put(&mut key, 0, name).unwrap_or(0)
                } else {
                    put(&mut key, 0, DEVICES)
                        .and_then(|p| put(&mut key, p, name))
                        .unwrap_or(0)
                }
            }
            None => {
                if walk.pending {
                    s.sweep_at = now;
                    s.waiting = 1;
                } else if !walk.failed {
                    // The whole listing was walked: the next pass starts
                    // at the beginning.
                    s.resume_len = 0;
                }
                return;
            }
        };
        if st.refusal().is_some() {
            return;
        }
        if st.waiting() {
            s.sweep_at = now;
            s.waiting = 1;
            return;
        }
        let rest = &key[DEVICES.len().min(kl)..kl];
        let Some(slash) = rest.iter().position(|&c| c == b'/') else {
            continue;
        };
        let ns = &rest[..slash];
        let bns = &s.broker_namespace[..s.broker_namespace_len as usize];
        if !name_ok(ns) || ns == PEERS_NS || ns == bns || ns == &last[..last_len] {
            continue;
        }
        if s.resume_len != 0 && ns <= &s.resume[..s.resume_len as usize] {
            continue;
        }
        match tend(s, sys, &st, ns, &key[..kl]) {
            Tend::Done => {
                cp(&mut last, ns);
                last_len = ns.len();
                whole += 1;
                if whole >= NS_PER_PASS {
                    cp(&mut s.resume, ns);
                    s.resume_len = ns.len() as u8;
                    return;
                }
            }
            Tend::Skip => {}
            Tend::Busy => {
                s.waiting = u8::from(st.waiting());
                s.sweep_at = if st.waiting() { now } else { now + 50 };
                return;
            }
        }
    }
}

/// Bring namespace `ns`'s broker one write closer to whole. `dev` is the
/// key of a Device in it, read only while the namespace has no broker yet.
unsafe fn tend(s: &mut State, sys: &SyscallTable, st: &Store, ns: &[u8], dev: &[u8]) -> Tend {
    let mut rk = [0u8; MAX_KEY];
    let rkl = put(&mut rk, 0, BROKERS)
        .and_then(|p| put(&mut rk, p, ns))
        .unwrap_or(0);
    let mut rec = [0u8; REC_MAX];
    let got = get_value_rev(st, &rk[..rkl], &mut rec);
    if st.waiting() || st.refusal().is_some() {
        return Tend::Busy;
    }
    let Some((rl, rrev)) = got else {
        // No broker yet: is this a customer's Device?
        let dl = get_value(st, dev, &mut s.doc);
        if st.waiting() {
            return Tend::Busy;
        }
        let Some(dl) = dl else {
            return Tend::Skip;
        };
        if js2(&s.doc[..dl], b"spec", b"class").is_empty() {
            return Tend::Skip;
        }
        return allocate(s, sys, st, ns);
    };
    let rec = &rec[..rl];
    let port = match parse_u64(js1(rec, b"port")) {
        Some(p) if (1..=65535).contains(&p) => p as u16,
        _ => {
            say(
                sys,
                1,
                &[
                    b"[device_broker] ",
                    &rk[..rkl],
                    b" names no port: left as it is",
                ],
            );
            return Tend::Done;
        }
    };
    let bns_len = s.broker_namespace_len as usize;
    let mut bns = [0u8; PARAM_MAX];
    cp(&mut bns, &s.broker_namespace[..bns_len]);
    let bns = &bns[..bns_len];

    // 2. The broker's certificate, current.
    let mut sk = [0u8; MAX_KEY];
    let skl = [&b"/secrets/"[..], bns, b"/", ns, b"-tls"]
        .iter()
        .try_fold(0usize, |at, p| put(&mut sk, at, p))
        .unwrap_or(0);
    let sl = get_value(st, &sk[..skl], &mut s.doc);
    if st.waiting() {
        return Tend::Busy;
    }
    let now = now_unix(sys);
    let current = match sl {
        Some(n) => cert_current(s, &s.doc[..n], now),
        None => false,
    };
    if !current {
        return certify(s, sys, ns, &sk[..skl]);
    }
    if s.sign != S_IDLE && s.sign_ns_len as usize == ns.len() && &s.sign_ns[..ns.len()] == ns {
        // Its Secret was written (decided when the write was asked again):
        // the key it holds is done with.
        s.issued = s.issued.wrapping_add(1);
        forget_key(s);
    }
    let mut ca = [0u8; PEM_MAX];
    let cal = pkcs10::b64_decode(js2(&s.doc[..sl.unwrap_or(0)], b"data", b"ca.crt"), &mut ca)
        .unwrap_or(0);

    // 3. The broker's namespace, then its Pod.
    let mut nk = [0u8; MAX_KEY];
    let nkl = put(&mut nk, 0, b"/namespaces/")
        .and_then(|p| put(&mut nk, p, bns))
        .unwrap_or(0);
    let there = exists(st, &nk[..nkl]);
    if st.waiting() {
        return Tend::Busy;
    }
    if !there {
        let mut w = W::new(&mut s.val);
        w.s(b"{\"apiVersion\":\"v1\",\"kind\":\"Namespace\",\"metadata\":{\"name\":\"")
            .s(bns)
            .s(b"\",\"labels\":{\"kubernetes.io/metadata.name\":\"")
            .s(bns)
            .s(b"\",\"app.kubernetes.io/managed-by\":\"device_broker\"}}}");
        if let Some(n) = w.end() {
            let _ = wr_val(s, sys, &nk[..nkl], n, PRE_ABSENT, 0);
        }
        return Tend::Busy;
    }
    let mut pk = [0u8; MAX_KEY];
    let pkl = [&b"/pods/"[..], bns, b"/", ns]
        .iter()
        .try_fold(0usize, |at, p| put(&mut pk, at, p))
        .unwrap_or(0);
    let pod = get_value_rev(st, &pk[..pkl], &mut s.doc2);
    if st.waiting() {
        return Tend::Busy;
    }
    let mut tag = [0u8; 16];
    pod_tag(s, ns, port, &mut tag);
    let running = match pod {
        None => {
            write_pod(s, sys, ns, port, &tag, &pk[..pkl]);
            return Tend::Busy;
        }
        Some((pl, prev)) => {
            let doc = core::slice::from_raw_parts(s.doc2.as_ptr(), pl);
            if js3(doc, b"metadata", b"annotations", A_SPEC) != tag {
                // Another image, port or trust domain: made again.
                say(
                    sys,
                    2,
                    &[
                        b"[device_broker] broker pod ",
                        &pk[..pkl],
                        b" is not current: replaced",
                    ],
                );
                let _ = wr(s, sys, &pk[..pkl], None, PRE_ETAG, prev);
                return Tend::Busy;
            }
            js2(doc, b"status", b"phase") == b"Running"
                && js2(doc, b"metadata", b"deletionTimestamp").is_empty()
        }
    };

    // 4. The record: Ready while the Pod runs.
    let Some(n) = record(s, ns, port, running, &ca[..cal]) else {
        return Tend::Done;
    };
    if &s.val[..n] == rec {
        return Tend::Done;
    }
    if let WriteAnswer::Decided(0) = wr_val(s, sys, &rk[..rkl], n, PRE_ETAG, rrev) {
        if running {
            s.ready = s.ready.wrapping_add(1);
        }
        say(
            sys,
            2,
            &[
                b"[device_broker] broker of ",
                ns,
                if running { b" Ready" } else { b" Pending" },
            ],
        );
    }
    Tend::Busy
}

/// `/device-brokers/<ns>` as it should read, into `s.val`.
fn record(s: &mut State, ns: &[u8], port: u16, ready: bool, ca: &[u8]) -> Option<usize> {
    let host = &s.broker_host[..s.broker_host_len as usize];
    let td = &s.trust_domain[..s.trust_domain_len as usize];
    let bns = &s.broker_namespace[..s.broker_namespace_len as usize];
    let mut w = W::new(&mut s.val);
    // An IPv6 address is bracketed, as an authority writes one.
    let v6 = fluxor_rt::has_byte(host, b':');
    w.s(b"{\"phase\":\"")
        .s(if ready { b"Ready" } else { b"Pending" })
        .s(b"\",\"authority\":\"")
        .s(if v6 { b"[" } else { b"" })
        .s(host)
        .s(if v6 { b"]:" } else { b":" })
        .n(u64::from(port))
        .s(b"\",\"serverName\":\"mqtt.")
        .s(td)
        .s(b"\",\"ca\":\"")
        .esc(ca)
        .s(b"\",\"port\":")
        .n(u64::from(port))
        .s(b",\"pod\":\"")
        .s(bns)
        .s(b"/")
        .s(ns)
        .s(b"\"}");
    w.end()
}

/// 1. A port for `ns`: one it already claimed, else the first one free,
///    claimed; then the record, Pending.
unsafe fn allocate(s: &mut State, sys: &SyscallTable, st: &Store, ns: &[u8]) -> Tend {
    let span = u32::from(s.port_hi - s.port_lo) + 1;
    let start = if s.port_hint < s.port_lo || s.port_hint > s.port_hi {
        s.port_lo
    } else {
        s.port_hint
    };
    for i in 0..span {
        let off = (u32::from(start - s.port_lo) + i) % span;
        let port = s.port_lo + off as u16;
        let mut pk = [0u8; MAX_KEY];
        let mut d = [0u8; 20];
        let dn = dec_u64(u64::from(port), &mut d);
        let pkl = put(&mut pk, 0, PORTS)
            .and_then(|p| put(&mut pk, p, &d[..dn]))
            .unwrap_or(0);
        let mut v = [0u8; NAME_MAX + 1];
        let got = get_value(st, &pk[..pkl], &mut v);
        if st.waiting() || st.refusal().is_some() {
            return Tend::Busy;
        }
        match got {
            Some(n) if &v[..n] == ns => {
                // Ours: the record, Pending until its Pod runs.
                let mut rk = [0u8; MAX_KEY];
                let rkl = put(&mut rk, 0, BROKERS)
                    .and_then(|p| put(&mut rk, p, ns))
                    .unwrap_or(0);
                let Some(n) = record(s, ns, port, false, b"") else {
                    return Tend::Done;
                };
                if let WriteAnswer::Decided(0) = wr_val(s, sys, &rk[..rkl], n, PRE_ABSENT, 0) {
                    s.allocated = s.allocated.wrapping_add(1);
                    s.port_hint = if port == s.port_hi {
                        s.port_lo
                    } else {
                        port + 1
                    };
                    say(
                        sys,
                        2,
                        &[
                            b"[device_broker] port ",
                            &d[..dn],
                            b" for the broker of ",
                            ns,
                        ],
                    );
                }
                return Tend::Busy;
            }
            Some(_) => {}
            None => {
                // Free: claimed with a create, which only one claimant wins;
                // the next pass reads whose it is.
                let _ = wr(s, sys, &pk[..pkl], Some(ns), PRE_ABSENT, 0);
                return Tend::Busy;
            }
        }
    }
    let now = dev_millis(sys);
    if s.full_said_at == 0 || now >= s.full_said_at + SAY_MS {
        s.full_said_at = now;
        say(
            sys,
            1,
            &[b"[device_broker] broker_ports is spent: no broker for ", ns],
        );
    }
    Tend::Done
}

/// The Secret is for this host and trust domain, whole, and not yet in the
/// last third of its lifetime.
fn cert_current(s: &State, sec: &[u8], now: u64) -> bool {
    let host = &s.broker_host[..s.broker_host_len as usize];
    let td = &s.trust_domain[..s.trust_domain_len as usize];
    let na = parse_u64(js3(sec, b"metadata", b"annotations", A_NOT_AFTER)).unwrap_or(0);
    let lt = parse_u64(js3(sec, b"metadata", b"annotations", A_LIFETIME)).unwrap_or(0);
    let mut sans = [0u8; PARAM_MAX * 2 + 8];
    let sl = san_list(s, &mut sans);
    js3(sec, b"metadata", b"annotations", A_HOST) == host
        && js3(sec, b"metadata", b"annotations", A_TD) == td
        && js3(sec, b"metadata", b"annotations", A_SANS) == &sans[..sl]
        && !js2(sec, b"data", b"tls.crt").is_empty()
        && !js2(sec, b"data", b"tls.key").is_empty()
        && !js2(sec, b"data", b"ca.crt").is_empty()
        && now + lt / 3 < na
}

/// 2. A key for `ns`'s broker, certified, written as its Secret `sk`.
unsafe fn certify(s: &mut State, sys: &SyscallTable, ns: &[u8], sk: &[u8]) -> Tend {
    let mine = s.sign_ns_len as usize == ns.len() && &s.sign_ns[..ns.len()] == ns;
    if s.sign != S_IDLE && !mine {
        // Another namespace's certification is under way: this one waits.
        return Tend::Busy;
    }
    match s.sign {
        S_ASKED => Tend::Busy,
        S_ANSWERED => {
            let Some(n) = secret(s, ns) else {
                say(
                    sys,
                    1,
                    &[
                        b"[device_broker] the broker Secret of ",
                        ns,
                        b" does not fit",
                    ],
                );
                forget_key(s);
                return Tend::Done;
            };
            match wr_val(s, sys, sk, n, PRE_ANY, 0) {
                WriteAnswer::Decided(0) => {
                    s.issued = s.issued.wrapping_add(1);
                    say(sys, 2, &[b"[device_broker] certified the broker of ", ns]);
                    forget_key(s);
                }
                WriteAnswer::Pending => {}
                _ => forget_key(s),
            }
            Tend::Busy
        }
        _ => {
            if s.request_out < 0 || !s.call.idle() {
                return Tend::Busy;
            }
            let mut rnd = [0u8; 32];
            if dev_csprng_fill(sys, rnd.as_mut_ptr(), rnd.len()) < 0 {
                return Tend::Busy;
            }
            let (k, pt) = ecdh_keygen(&rnd);
            wipe(&mut rnd);
            s.key = k;
            s.point = pt;
            cp(&mut s.sign_ns, ns);
            s.sign_ns_len = ns.len() as u8;
            let mut body = [0u8; 768];
            let Some(bl) = cert_body(s, ns, &mut body) else {
                forget_key(s);
                return Tend::Done;
            };
            let port = s.request_out;
            let b = &body[..bl];
            if s.call.begin(port, |id, out| {
                call_head(id, exh::method::POST, b"/pki/certificate", b"", b, out)
            }) {
                s.sign = S_ASKED;
                flush_call(s, sys);
            } else {
                forget_key(s);
            }
            Tend::Busy
        }
    }
}

/// Whether `h` is an IPv4 dotted quad (four decimal octets, no leading
/// zeros): an address a client dials, which it checks against an
/// iPAddress SAN and never against a name.
fn is_ipv4(h: &[u8]) -> bool {
    let mut octets = 0usize;
    for part in h.split(|&c| c == b'.') {
        if octets == 4
            || part.is_empty()
            || part.len() > 3
            || (part.len() > 1 && part[0] == b'0')
            || parse_u64(part).is_none_or(|v| v > 255)
        {
            return false;
        }
        octets += 1;
    }
    octets == 4
}

/// The names the broker's certificate carries, as its Secret records them:
/// `mqtt.<td>`, then `broker_host` when that is an IPv4 address. A board
/// checks the name (its `tls` takes the claim's `mqtt.server_name` as the
/// name to verify, and a name, never an address); a client that dials the
/// address itself checks the address.
fn san_list(s: &State, out: &mut [u8]) -> usize {
    let host = &s.broker_host[..s.broker_host_len as usize];
    let td = &s.trust_domain[..s.trust_domain_len as usize];
    let mut w = W::new(out);
    w.s(b"mqtt.").s(td);
    if is_ipv4(host) {
        w.s(b",").s(host);
    }
    w.end().unwrap_or(0)
}

/// `{"subject","tenant","device","public_key","dns","ip"?,"lifetime_s"}`
/// for the authority: `ip` is `broker_host` when that is an address (an
/// iPAddress SAN beside `DNS:mqtt.<td>`). Its SPIFFE URI is
/// `spiffe://<td>/device/<broker_namespace>/<ns>`: the endpoint composes
/// one for every leaf, and this one is under no customer's prefix (no
/// customer holds `broker_namespace`).
fn cert_body(s: &State, ns: &[u8], out: &mut [u8]) -> Option<usize> {
    let mut k = [0u8; 96];
    let kl = b64::encode(&s.point, &mut k)?;
    let td = &s.trust_domain[..s.trust_domain_len as usize];
    let bns = &s.broker_namespace[..s.broker_namespace_len as usize];
    let mut w = W::new(out);
    w.s(b"{\"subject\":\"CN=mqtt.")
        .s(td)
        .s(b"\",\"tenant\":\"")
        .s(bns)
        .s(b"\",\"device\":\"")
        .s(ns)
        .s(b"\",\"public_key\":\"")
        .s(k.get(..kl)?)
        .s(b"\",\"dns\":\"mqtt.")
        .s(td);
    let host = &s.broker_host[..s.broker_host_len as usize];
    if is_ipv4(host) {
        w.s(b"\",\"ip\":\"").s(host);
    }
    w.s(b"\",\"lifetime_s\":")
        .n(u64::from(s.cert_lifetime_s))
        .s(b"}");
    w.end()
}

/// The broker's Secret, from the answer held, into `s.val`: `tls.crt` the
/// leaf then the CA (PEM), `tls.key` the key (SEC1 PEM), `ca.crt` the CA,
/// which is also the CA a device certificate must chain to (one authority
/// signs both).
unsafe fn secret(s: &mut State, ns: &[u8]) -> Option<usize> {
    // The PEMs, laid out in `doc2`: [chain][key][ca].
    let mut sec1 = [0u8; 121];
    sec1_key(&s.key, &s.point, &mut sec1);
    let (chain, keyl, cal) = {
        let mut w = W::new(&mut s.doc2);
        pem_block(&mut w, b"CERTIFICATE", &s.leaf[..s.leaf_len as usize]);
        pem_block(&mut w, b"CERTIFICATE", &s.ca[..s.ca_len as usize]);
        let chain = w.end()?;
        pem_block(&mut w, b"EC PRIVATE KEY", &sec1);
        let keyl = w.end()? - chain;
        pem_block(&mut w, b"CERTIFICATE", &s.ca[..s.ca_len as usize]);
        let cal = w.end()? - chain - keyl;
        (chain, keyl, cal)
    };
    wipe(&mut sec1);
    let pems = core::slice::from_raw_parts(s.doc2.as_ptr(), chain + keyl + cal);
    let mut sans = [0u8; PARAM_MAX * 2 + 8];
    let sl = san_list(s, &mut sans);
    let host = &s.broker_host[..s.broker_host_len as usize];
    let td = &s.trust_domain[..s.trust_domain_len as usize];
    let bns = &s.broker_namespace[..s.broker_namespace_len as usize];
    let not_after = s.issued_at + u64::from(s.issued_s);
    let lifetime = u64::from(s.issued_s);
    let mut w = W::new(&mut s.val);
    w.s(b"{\"apiVersion\":\"v1\",\"kind\":\"Secret\",\"metadata\":{\"name\":\"")
        .s(ns)
        .s(b"-tls\",\"namespace\":\"")
        .s(bns)
        .s(b"\",\"labels\":{\"app.kubernetes.io/managed-by\":\"device_broker\",\"nanocloud.io/device-namespace\":\"")
        .s(ns)
        .s(b"\"},\"annotations\":{\"")
        .s(A_NOT_AFTER)
        .s(b"\":\"")
        .n(not_after)
        .s(b"\",\"")
        .s(A_LIFETIME)
        .s(b"\":\"")
        .n(lifetime)
        .s(b"\",\"")
        .s(A_HOST)
        .s(b"\":\"")
        .s(host)
        .s(b"\",\"")
        .s(A_TD)
        .s(b"\":\"")
        .s(td)
        .s(b"\",\"")
        .s(A_SANS)
        .s(b"\":\"")
        .s(&sans[..sl])
        .s(b"\"}},\"type\":\"kubernetes.io/tls\",\"data\":{\"tls.crt\":\"")
        .b64(&pems[..chain])
        .s(b"\",\"tls.key\":\"")
        .b64(&pems[chain..chain + keyl])
        .s(b"\",\"ca.crt\":\"")
        .b64(&pems[chain + keyl..])
        .s(b"\"}}");
    let n = w.end();
    wipe(&mut s.doc2[..chain + keyl + cal]);
    n
}

/// What the Pod is made from, hashed: a Pod whose annotation differs is
/// made again.
fn pod_tag(s: &State, ns: &[u8], port: u16, out: &mut [u8; 16]) {
    let mut b = [0u8; 512];
    let mut w = W::new(&mut b);
    w.s(b"v2|")
        .s(&s.broker_image[..s.broker_image_len as usize])
        .s(b"|")
        .n(u64::from(port))
        .s(b"|")
        .s(&s.trust_domain[..s.trust_domain_len as usize])
        .s(b"|")
        .s(ns)
        .s(b"|")
        .s(&s.broker_node[..s.broker_node_len as usize]);
    let n = w.at;
    let h = sha256(&b[..n]);
    hex_into(&h[..8], out);
}

/// 3. The broker's Pod, under a uid drawn once and kept until written.
unsafe fn write_pod(
    s: &mut State,
    sys: &SyscallTable,
    ns: &[u8],
    port: u16,
    tag: &[u8; 16],
    pk: &[u8],
) {
    let fresh = s.uid_ns_len as usize != ns.len() || &s.uid_ns[..ns.len()] != ns;
    if fresh {
        let mut r = [0u8; 16];
        if dev_csprng_fill(sys, r.as_mut_ptr(), r.len()) < 0 {
            return;
        }
        r[6] = (r[6] & 0x0F) | 0x40;
        r[8] = (r[8] & 0x3F) | 0x80;
        let mut h = [0u8; 32];
        hex_into(&r, &mut h);
        s.uid[..8].copy_from_slice(&h[..8]);
        s.uid[8] = b'-';
        s.uid[9..13].copy_from_slice(&h[8..12]);
        s.uid[13] = b'-';
        s.uid[14..18].copy_from_slice(&h[12..16]);
        s.uid[18] = b'-';
        s.uid[19..23].copy_from_slice(&h[16..20]);
        s.uid[23] = b'-';
        s.uid[24..36].copy_from_slice(&h[20..32]);
        cp(&mut s.uid_ns, ns);
        s.uid_ns_len = ns.len() as u8;
        s.uid_at = now_unix(sys);
    }
    let mut ts = [0u8; 20];
    rfc3339(s.uid_at, &mut ts);
    let mut img = [0u8; PARAM_MAX];
    let il = s.broker_image_len as usize;
    cp(&mut img, &s.broker_image[..il]);
    let uid = s.uid;
    let n = {
        let td = &s.trust_domain[..s.trust_domain_len as usize];
        let bns = &s.broker_namespace[..s.broker_namespace_len as usize];
        let node = &s.broker_node[..s.broker_node_len as usize];
        let mut nb = [0u8; PARAM_MAX];
        cp(&mut nb, node);
        let node = &nb[..node.len()];
        let mut tb = [0u8; PARAM_MAX];
        cp(&mut tb, td);
        let td = &tb[..td.len()];
        let mut bb = [0u8; PARAM_MAX];
        cp(&mut bb, bns);
        let bns = &bb[..bns.len()];
        let mut w = W::new(&mut s.val);
        w.s(b"{\"apiVersion\":\"v1\",\"kind\":\"Pod\",\"metadata\":{\"name\":\"")
            .s(ns)
            .s(b"\",\"namespace\":\"")
            .s(bns)
            .s(b"\",\"uid\":\"")
            .s(&uid)
            .s(b"\",\"creationTimestamp\":\"")
            .s(&ts)
            .s(b"\",\"labels\":{\"app.kubernetes.io/name\":\"quantum-tenant-broker\",\"app.kubernetes.io/managed-by\":\"device_broker\",\"nanocloud.io/device-namespace\":\"")
            .s(ns)
            .s(b"\"},\"annotations\":{\"")
            .s(A_SPEC)
            .s(b"\":\"")
            .s(tag)
            .s(b"\"}},\"spec\":{");
        if !node.is_empty() {
            w.s(b"\"nodeName\":\"").s(node).s(b"\",");
        }
        w.s(b"\"runtimeClassName\":\"fluxor\",\"restartPolicy\":\"Always\",\"automountServiceAccountToken\":false,\"enableServiceLinks\":false,\"containers\":[{\"name\":\"broker\",\"image\":\"")
            .s(&img[..il])
            .s(b"\",\"env\":[{\"name\":\"SERVER_CERT\",\"value\":\"")
            .s(MOUNT)
            .s(b"/tls.crt\"},{\"name\":\"SERVER_KEY\",\"value\":\"")
            .s(MOUNT)
            .s(b"/tls.key\"},{\"name\":\"CLIENT_CA\",\"value\":\"")
            .s(MOUNT)
            .s(b"/ca.crt\"},{\"name\":\"DEVICE_URI\",\"value\":\"spiffe://")
            .s(td)
            .s(b"/device/")
            .s(ns)
            .s(b"/\"},{\"name\":\"")
            .s(PORT_ENV)
            .s(b"\",\"value\":\"")
            .n(u64::from(port))
            .s(b"\"}],\"ports\":[{\"name\":\"mqtts\",\"containerPort\":")
            .n(u64::from(port))
            .s(b",\"protocol\":\"TCP\"}],\"volumeMounts\":[{\"name\":\"tls\",\"mountPath\":\"")
            .s(MOUNT)
            .s(b"\",\"readOnly\":true}]}],\"volumes\":[{\"name\":\"tls\",\"secret\":{\"secretName\":\"")
            .s(ns)
            .s(b"-tls\"}}]},\"status\":{\"phase\":\"Pending\"}}");
        w.end()
    };
    let Some(n) = n else {
        say(
            sys,
            1,
            &[b"[device_broker] the broker pod of ", ns, b" does not fit"],
        );
        return;
    };
    match wr_val(s, sys, pk, n, PRE_ABSENT, 0) {
        WriteAnswer::Pending => {}
        WriteAnswer::Decided(0) => {
            s.uid_ns_len = 0;
            s.started = s.started.wrapping_add(1);
            say(sys, 2, &[b"[device_broker] broker pod ", pk, b" created"]);
        }
        _ => s.uid_ns_len = 0,
    }
}
