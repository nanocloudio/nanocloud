//! device_enroll — a board's adoption client. See `manifest.toml` for the
//! wire; the sequence and its answers are `enroll.rs`.
#![no_std]

use core::ffi::c_void;

use abi::contracts::net::net_proto::{
    self, connected_parts, error_parts, write_connect_to, ConnectTo, Target,
    CMD_CLOSE as NET_CMD_CLOSE, CMD_CONNECT_TO as NET_CMD_CONNECT_TO, CMD_SEND as NET_CMD_SEND,
    CONNECT_TO_MAX, MSG_CLOSED as NET_MSG_CLOSED, MSG_CONNECTED as NET_MSG_CONNECTED,
    MSG_DATA as NET_MSG_DATA, MSG_ERROR as NET_MSG_ERROR, SOCK_TYPE_STREAM,
};
use abi::SyscallTable;
use fluxor_abi as abi;
use fluxor_rt::*;
use fluxor_sdk::crypto::b64::{b64_encode, b64_val};
use fluxor_sdk::crypto::sha256::sha256;

mod enroll {
    use super::{b64_encode, b64_val, sha256};
    include!("enroll.rs");
}
use enroll::{Enroll, Outcome, Why, CHAIN_MAX, CSR_MAX, REQ_MAX};
pub mod wake {
    use super::*;
    include!("../_shared/wake.rs");
}
use wake::Wake;

/// `identity_req`'s two forms (tls identity.rs).
const ID_MSG_POINT: u8 = 0x5B;
const ID_MSG_CSR: u8 = 0x5D;
/// `identity_cert`'s frame.
const ID_MSG_CERT: u8 = 0x5C;

/// One answer, headers and body. The CA's PEM is gathered here while the
/// params are read, before any answer exists.
const RESP: usize = 4096;
/// One frame off `net_in`: tls's `clear_out` writes at most 1483 bytes.
const NET_IN_FRAME: usize = 1483;
/// The request (behind a CMD_SEND's header and connection id) and, once
/// answered, the chain (behind the `identity_cert` frame header): never
/// both at once.
const WORK: usize = 3 + CHAIN_MAX;
const SEND_HDR: usize = 3 + 2;
const CSR_FRAME: usize = 3 + CSR_MAX;
const AUTHORITY_MAX: usize = 128;
/// The API's port when `authority` names none.
const DEFAULT_PORT: u16 = 443;
/// A dial or an answer not complete by then has failed.
const ATTEMPT_MS: u64 = 30_000;
/// After a chain is delivered, the requests `tls` repeats every second
/// until it takes the chain are not answered again for this long.
const SETTLE_MS: u64 = 30_000;
const NO_CONN: u16 = 0xFFFF;

const PH_IDLE: u8 = 0;
const PH_WAIT: u8 = 1;
const PH_DIALING: u8 = 2;
const PH_SENT: u8 = 3;
const PH_DELIVER: u8 = 4;

#[repr(C)]
struct State {
    syscalls: *const SyscallTable,
    net_in: i32,
    csr_in: i32,
    net_out: i32,
    cert_out: i32,
    my_tag: net_proto::RequesterTag,
    phase: u8,
    conn: u16,
    port: u16,
    peer_af: u8,
    peer_host_len: u8,
    peer_addr: [u8; 16],
    authority: [u8; AUTHORITY_MAX],
    authority_len: u8,
    /// A param did not fit or did not parse; construction refuses.
    bad: u8,
    /// `identity_request: point` was seen; said once.
    point_said: u8,
    /// When the phase acts next: dial (idle / wait) or give up (dialing /
    /// sent).
    at_ms: u64,
    /// Requests arriving before this are not answered (`SETTLE_MS`).
    settle_until: u64,
    ca_pem_len: usize,
    resp_len: usize,
    chain_len: usize,
    issued: u32,
    core: Enroll,
    csr_frame: [u8; CSR_FRAME],
    work: [u8; WORK],
    resp: [u8; RESP],
}

fluxor_rt::define_params! {
    State;

    // The cluster's API, `host[:port]` (443 when it names none): a literal, or
    // a name the network provider resolves. The name the API's certificate
    // must carry is the tls instance's `verify_hostname`.
    1, authority, str, 0
        => |s, d, len| {
            if len > AUTHORITY_MAX {
                s.bad = 1;
            } else {
                core::ptr::copy_nonoverlapping(d, s.authority.as_mut_ptr(), len);
                s.authority_len = len as u8;
            }
        };

    // The claim token `<id>.<secret>`; empty or absent once redeemed.
    2, token, str, 0
        => |s, d, len| {
            if !s.core.set_token(core::slice::from_raw_parts(d, len)) {
                s.bad = 1;
            }
        };

    // The API's authority as PEM: appended to every leaf delivered on
    // `identity_cert`. Gathered across chunks, read once all are in.
    3, ca, str_chunked, 0, max 4096
        => |s, d, len| {
            let have = s.ca_pem_len;
            if len > RESP - have {
                s.bad = 1;
            } else {
                core::ptr::copy_nonoverlapping(d, s.resp.as_mut_ptr().add(have), len);
                s.ca_pem_len = have + len;
            }
        };

    // The Host header: the API's server name. Unset, the authority.
    4, host, str, 0
        => |s, d, len| {
            if !s.core.set_host(core::slice::from_raw_parts(d, len)) {
                s.bad = 1;
            }
        };
}

fluxor_rt::module_facts! {
    state: State,
    records: [
        in 0 NET_IN_ACCEPTS_RECORD = 3 + NET_IN_FRAME,
        in 1 CSR_IN_ACCEPTS_RECORD = CSR_FRAME,
        out 0 NET_OUT_MAX_RECORD = SEND_HDR + REQ_MAX,
        out 1 CERT_OUT_MAX_RECORD = WORK,
    ],
}

unsafe fn log(s: &State, level: u8, m: &[u8]) {
    dev_log(&*s.syscalls, level, m.as_ptr(), m.len());
}

/// A log line from pieces.
unsafe fn say(s: &State, level: u8, parts: &[&[u8]]) {
    let mut line = [0u8; 160];
    let mut n = 0usize;
    for p in parts {
        for &c in *p {
            if let Some(d) = line.get_mut(n) {
                *d = c;
                n += 1;
            }
        }
    }
    dev_log(&*s.syscalls, level, line.as_ptr(), n);
}

fn adopt_authority(s: &mut State) -> bool {
    let n = s.authority_len as usize;
    if n == 0 {
        return false;
    }
    let mut copy = [0u8; AUTHORITY_MAX];
    copy[..n].copy_from_slice(&s.authority[..n]);
    let Some((target, port)) = Target::parse(&copy[..n]) else {
        return false;
    };
    s.port = port.unwrap_or(DEFAULT_PORT);
    s.peer_af = target.af();
    match target {
        Target::V4(a) => s.peer_addr[..4].copy_from_slice(&a),
        Target::V6(a) => s.peer_addr.copy_from_slice(&a),
        Target::Name(name) => s.peer_host_len = name.len() as u8,
    }
    true
}

fn dial_target(s: &State) -> Target<'_> {
    match s.peer_af {
        net_proto::AF_INET => Target::V4([
            s.peer_addr[0],
            s.peer_addr[1],
            s.peer_addr[2],
            s.peer_addr[3],
        ]),
        net_proto::AF_INET6 => Target::V6(s.peer_addr),
        _ => Target::Name(&s.authority[..s.peer_host_len as usize]),
    }
}

/// The Host header defaults to the authority as written.
fn default_host(s: &mut State) -> bool {
    if s.core.host_len > 0 {
        return true;
    }
    let n = s.authority_len as usize;
    let mut copy = [0u8; AUTHORITY_MAX];
    copy[..n].copy_from_slice(&s.authority[..n]);
    s.core.set_host(&copy[..n])
}

unsafe fn send_connect(s: &mut State) -> bool {
    let sys = &*s.syscalls;
    let mut p = [0u8; CONNECT_TO_MAX];
    let n = write_connect_to(
        &mut p,
        &ConnectTo {
            sock_type: SOCK_TYPE_STREAM,
            flags: 0,
            port: s.port,
            target: dial_target(s),
            requester_tag: s.my_tag,
        },
    );
    let mut scratch = [0u8; 3 + CONNECT_TO_MAX];
    net_write_frame(
        sys,
        s.net_out,
        NET_CMD_CONNECT_TO,
        p.as_ptr(),
        n,
        scratch.as_mut_ptr(),
        scratch.len(),
    ) > 0
}

unsafe fn send_close(s: &mut State) {
    if s.conn == NO_CONN {
        return;
    }
    let sys = &*s.syscalls;
    let p = net_proto::close(s.conn, false);
    let mut scratch = [0u8; 8];
    net_write_frame(
        sys,
        s.net_out,
        NET_CMD_CLOSE,
        p.as_ptr(),
        p.len(),
        scratch.as_mut_ptr(),
        scratch.len(),
    );
    s.conn = NO_CONN;
}

/// Close `conn`, a connection this module dialled and no longer holds.
unsafe fn close_late(s: &State, conn: u16) {
    let sys = &*s.syscalls;
    let p = net_proto::close(conn, false);
    let mut scratch = [0u8; 8];
    net_write_frame(
        sys,
        s.net_out,
        NET_CMD_CLOSE,
        p.as_ptr(),
        p.len(),
        scratch.as_mut_ptr(),
        scratch.len(),
    );
}

/// The current step's request as one CMD_SEND, built in `work`.
unsafe fn send_request(s: &mut State) -> bool {
    let Some(n) = s.core.request(&mut s.work[SEND_HDR..SEND_HDR + REQ_MAX]) else {
        return false;
    };
    let plen = 2 + n;
    let le = (plen as u16).to_le_bytes();
    let c = s.conn.to_le_bytes();
    s.work[..SEND_HDR].copy_from_slice(&[NET_CMD_SEND, le[0], le[1], c[0], c[1]]);
    let sys = &*s.syscalls;
    let total = SEND_HDR + n;
    let wrote = (sys.channel_write)(s.net_out, s.work.as_ptr(), total);
    // The bearer token was in `work`; it is not left there.
    s.work[..total].fill(0);
    wrote == total as i32
}

/// Start an attempt: dial the API.
unsafe fn begin(s: &mut State, now: u64) {
    s.resp_len = 0;
    s.conn = NO_CONN;
    s.at_ms = now + ATTEMPT_MS;
    if send_connect(s) {
        s.phase = PH_DIALING;
    } else {
        // `net_out` is full: try again after the backoff. Not through
        // `finish`, which would make a call cycle.
        let o = s.core.transport_failed();
        let delay = s.core.delay(o).unwrap_or(0);
        s.phase = PH_WAIT;
        s.at_ms = now + u64::from(delay);
    }
}

/// The attempt failed in transport.
unsafe fn fail(s: &mut State, now: u64) {
    let o = s.core.transport_failed();
    finish(s, now, o);
}

/// An attempt's outcome: deliver, go on, or wait.
unsafe fn finish(s: &mut State, now: u64, o: Outcome) {
    send_close(s);
    s.resp_len = 0;
    let say_it = s.core.should_say(o);
    match o {
        Outcome::Certified(n) => {
            s.chain_len = n;
            s.phase = PH_DELIVER;
        }
        Outcome::Next => {
            if say_it {
                say_next(s, s.core.step);
            }
            // The next step dials on this module's next step: no call
            // cycle, so the build can measure the stack.
            s.phase = PH_WAIT;
            s.at_ms = now;
        }
        Outcome::Deferred => {
            let delay = s.core.delay(o).unwrap_or(0);
            if say_it {
                let mut l = Line {
                    buf: [0; 160],
                    n: 0,
                };
                l.put(b"[enroll] ");
                l.why(Why::NotReady);
                l.put(b"; dialling again each second");
                dev_log(&*s.syscalls, 3, l.buf.as_ptr(), l.n);
            }
            s.phase = PH_WAIT;
            s.at_ms = now + u64::from(delay);
        }
        Outcome::Refused(why) | Outcome::Backoff(why) => {
            let delay = s.core.delay(o).unwrap_or(0);
            if say_it {
                let mut d = [0u8; 10];
                let k = enroll::dec(delay / 1000, &mut d);
                let mut l = Line {
                    buf: [0; 160],
                    n: 0,
                };
                let level = if matches!(o, Outcome::Refused(_)) {
                    l.put(b"[enroll] this board cannot be adopted: ");
                    2
                } else {
                    l.put(b"[enroll] ");
                    3
                };
                l.why(why);
                l.put(b"; retrying in ");
                l.put(&d[..k]);
                l.put(b" s");
                dev_log(&*s.syscalls, level, l.buf.as_ptr(), l.n);
            }
            s.phase = PH_WAIT;
            s.at_ms = now + u64::from(delay);
        }
    }
}

/// What moving on to `step` means.
unsafe fn say_next(s: &State, step: u8) {
    if step == enroll::STEP_REDEEM {
        log(
            s,
            3,
            b"[enroll] the key is not adopted yet; redeeming the claim token",
        );
    } else {
        log(
            s,
            3,
            b"[enroll] the claim was redeemed by this key before; reading its certificate back",
        );
    }
}

/// A log line built a piece at a time. Each text is written by its own
/// call, never chosen from a table of references: a module carries no
/// relocated data.
struct Line {
    buf: [u8; 160],
    n: usize,
}

impl Line {
    fn put(&mut self, b: &[u8]) {
        for &c in b {
            if let Some(d) = self.buf.get_mut(self.n) {
                *d = c;
                self.n += 1;
            }
        }
    }

    fn why(&mut self, w: Why) {
        match w {
            Why::Unauthorized => self.put(b"401: the claim token is unknown, withdrawn or expired"),
            Why::NotAdopted => {
                self.put(b"the key is not the Device's and no claim token is provisioned")
            }
            Why::Forbidden => {
                self.put(b"403: the claim token is bound to another key, or the Device was revoked")
            }
            Why::BadRequest => self.put(b"400: the API refused the request"),
            Why::Conflict => self.put(b"409 where none was expected"),
            Why::Unavailable => self.put(b"the API is unavailable"),
            Why::Unexpected => self.put(b"an unexpected answer"),
            Why::NoCertificate => self.put(b"the answer carried no usable certificate"),
            Why::Transport => self.put(b"no answer from the API"),
            Why::NotReady => self.put(b"the connection to the API cannot be opened yet"),
        }
    }
}

/// Requests from `identity_req`: the latest is kept, and an idle module
/// starts an attempt.
/// True when it read a frame.
unsafe fn pump_csr(s: &mut State, now: u64) -> bool {
    let sys = &*s.syscalls;
    let mut read = false;
    for _ in 0..8 {
        let (msg, plen) = net_read_frame(sys, s.csr_in, s.csr_frame.as_mut_ptr(), CSR_FRAME);
        if msg == 0 {
            return read;
        }
        read = true;
        if msg == ID_MSG_POINT {
            if s.point_said == 0 {
                s.point_said = 1;
                log(
                    s,
                    1,
                    b"[enroll] tls sends a bare key; set `identity_request: csr`",
                );
            }
            continue;
        }
        if msg != ID_MSG_CSR || now < s.settle_until {
            continue;
        }
        if !s.core.take_csr(&s.csr_frame[3..3 + plen]) {
            log(s, 2, b"[enroll] a request without a P-256 key was ignored");
            continue;
        }
        if s.phase == PH_IDLE {
            say(s, 3, &[b"[enroll] enrolling key ", &s.core.fp16]);
            begin(s, now);
        }
    }
    read
}

/// Frames from `tls_api`: the dial's completion and the answer's bytes,
/// read straight into the answer buffer. True when it read a frame.
unsafe fn pump_net(s: &mut State, now: u64) -> bool {
    let sys = &*s.syscalls;
    let mut read = false;
    for _ in 0..16 {
        let at = s.resp_len;
        let room = RESP - at;
        if room < 3 + NET_IN_FRAME {
            // An answer longer than this module reads.
            if s.phase == PH_SENT {
                fail(s, now);
            }
            return read;
        }
        let base = s.resp.as_mut_ptr().add(at);
        let (msg, plen) = net_read_frame(sys, s.net_in, base, room);
        if msg == 0 {
            return read;
        }
        read = true;
        let payload = core::slice::from_raw_parts(base.add(3), plen);
        let id = net_proto::conn_id_of(payload).unwrap_or(NO_CONN);
        match msg {
            NET_MSG_CONNECTED
                if s.phase == PH_DIALING
                    && matches!(connected_parts(payload), Some(c) if c.requester_tag == s.my_tag) =>
            {
                s.conn = id;
                if send_request(s) {
                    s.phase = PH_SENT;
                } else {
                    fail(s, now);
                }
            }
            NET_MSG_CONNECTED if matches!(connected_parts(payload), Some(c) if c.requester_tag == s.my_tag) =>
            {
                // A dial this module gave up on, completed late: closed, or
                // the provider would hold a session nobody claims.
                close_late(s, id);
            }
            NET_MSG_ERROR
                if s.phase == PH_DIALING
                    && matches!(error_parts(payload), Some((_, _, tag)) if tag == s.my_tag) =>
            {
                let retry = matches!(error_parts(payload),
                    Some((_, answer, _)) if i32::from(answer) == abi::answer::RETRY);
                if retry {
                    let o = s.core.deferred();
                    finish(s, now, o);
                } else {
                    fail(s, now);
                }
            }
            NET_MSG_DATA if plen > 2 && id == s.conn && s.phase == PH_SENT => {
                // The data, moved down over its frame and connection header.
                let n = plen - 2;
                core::ptr::copy(base.add(3 + 2), base, n);
                s.resp_len = at + n;
                answer_if_whole(s, now, false);
            }
            NET_MSG_CLOSED | NET_MSG_ERROR if id == s.conn && s.phase == PH_SENT => {
                s.conn = NO_CONN;
                answer_if_whole(s, now, true);
                if s.phase == PH_SENT {
                    fail(s, now);
                }
            }
            _ => {}
        }
    }
    read
}

unsafe fn answer_if_whole(s: &mut State, now: u64, closed: bool) {
    match enroll::parse_answer(&s.resp[..s.resp_len], closed) {
        Ok(None) => {}
        Ok(Some(a)) => {
            let body = &mut s.resp[a.body_at..a.body_at + a.body_len];
            let o = s.core.answer(a.status, body, &mut s.work[3..]);
            finish(s, now, o);
        }
        Err(()) => fail(s, now),
    }
}

/// The chain on `identity_cert`, retried while the channel is full (its
/// drain steps the module). `Err` when the channel can never carry it.
unsafe fn deliver(s: &mut State, now: u64) -> Result<(), i32> {
    let n = s.chain_len;
    let le = (n as u16).to_le_bytes();
    s.work[..3].copy_from_slice(&[ID_MSG_CERT, le[0], le[1]]);
    let sys = &*s.syscalls;
    let rc = (sys.channel_write)(s.cert_out, s.work.as_ptr(), 3 + n);
    if rc < 0 && rc != abi::answer::RETRY {
        return Err(rc);
    }
    if rc != (3 + n) as i32 {
        return Ok(());
    }
    s.issued = s.issued.wrapping_add(1);
    let mut d = [0u8; 10];
    let k = enroll::dec(n as u32, &mut d);
    say(
        s,
        3,
        &[
            b"[enroll] certified key ",
            &s.core.fp16,
            b": chain of ",
            &d[..k],
            b" bytes delivered",
        ],
    );
    s.phase = PH_IDLE;
    s.settle_until = now + SETTLE_MS;
    Ok(())
}

/// # Safety
/// Kernel module-ABI entry point: `state`/`syscalls` are the loader-owned
/// instance arena and syscall table; `params` the TLV blob of `params_len`.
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
    if syscalls.is_null() || state.is_null() {
        return abi::answer::INVALID;
    }
    if state_size < core::mem::size_of::<State>() {
        return abi::answer::NO_MEMORY;
    }
    core::ptr::write_bytes(state, 0, core::mem::size_of::<State>());
    let s = &mut *(state as *mut State);
    s.syscalls = syscalls as *const SyscallTable;
    let sys = &*s.syscalls;
    s.net_in = in_chan;
    s.net_out = out_chan;
    s.csr_in = dev_channel_port(sys, 0, 1);
    s.cert_out = dev_channel_port(sys, 1, 1);
    s.my_tag = dev_requester_tag(sys);
    s.conn = NO_CONN;
    s.phase = PH_IDLE;
    s.core.init();
    set_defaults(s);
    if !params.is_null() && params_len > 0 {
        parse_tlv(s, params, params_len);
    }
    let pem_len = s.ca_pem_len;
    let ca_ok = s.core.set_ca_pem(&s.resp[..pem_len]);
    s.resp[..pem_len].fill(0);
    if s.bad != 0 || !adopt_authority(s) || !default_host(s) || !ca_ok {
        log(
            s,
            1,
            b"[enroll] refusing to construct: authority (host[:port]) and ca (PEM) are required; token is <id>.<secret> or empty",
        );
        return abi::answer::INVALID;
    }
    if s.csr_in < 0 || s.cert_out < 0 {
        log(
            s,
            1,
            b"[enroll] refusing to construct: csr and cert must be wired to tls",
        );
        return abi::answer::INVALID;
    }
    let mut l = Line {
        buf: [0; 160],
        n: 0,
    };
    l.put(b"[enroll] ready: ");
    l.put(&s.authority[..s.authority_len as usize]);
    if s.core.has_token() {
        l.put(b", claim token held");
    } else {
        l.put(b", no claim token");
    }
    dev_log(sys, 3, l.buf.as_ptr(), l.n);
    0
}

/// # Safety
/// Kernel module-ABI entry point: `state` is the instance block this
/// module's `module_new` initialised.
#[no_mangle]
#[link_section = ".text.module_step"]
pub unsafe extern "C" fn module_step(state: *mut c_void) -> StepReturn {
    let s = &mut *(state as *mut State);
    if s.syscalls.is_null() {
        return StepReturn::Continue;
    }
    let now = dev_millis(&*s.syscalls);
    let phase = s.phase;
    let mut read = pump_csr(s, now);
    read |= pump_net(s, now);
    match s.phase {
        PH_WAIT if now >= s.at_ms && s.core.has_csr() => begin(s, now),
        PH_DIALING | PH_SENT if now >= s.at_ms => fail(s, now),
        PH_DELIVER => {
            if let Err(rc) = deliver(s, now) {
                return StepReturn::error(rc);
            }
        }
        _ => {}
    }
    arm_wake(s, now, read || s.phase != phase);
    StepReturn::Continue
}

/// Arm the next step: the next pass when this one read a frame or changed
/// phase (more may be waiting, and bytes left unread wake nothing), else the
/// end of the wait before the next attempt, or the attempt's own deadline.
/// Frames arriving and a full channel draining step the module by
/// themselves.
unsafe fn arm_wake(s: &State, now: u64, moved: bool) {
    let mut wake = Wake::new(now);
    if moved {
        wake.again();
    }
    match s.phase {
        PH_WAIT if s.core.has_csr() => wake.at(s.at_ms),
        PH_DIALING | PH_SENT => wake.at(s.at_ms),
        _ => {}
    }
    wake.arm(&*s.syscalls);
}
