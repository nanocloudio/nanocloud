//! A chain's image-tree effect: an image's cached layers assembled into a
//! workload root, or a root removed, by fluxor's `image_unpack` module. See
//! `manifest.toml`.

#![no_std]

use core::convert::TryInto;
use core::ffi::c_void;

use abi::contracts::storage::image_unpack as iu;
use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;
pub mod wake {
    use super::*;
    include!("../_shared/wake.rs");
}
use wake::Wake;

const TY_BYTES: u8 = 0;
const TY_I64: u8 = 1;
const CARRY_LO: u8 = 30;
const CARRY_HI: u8 = 39;
const CARRY_FIELD: u8 = 254;
const PORT_INPUT: u8 = 0;
const PORT_OUTPUT: u8 = 1;

const REC: usize = 8192;

const OP_NOOP: i64 = 0;
const OP_ASSEMBLE: i64 = 1;
const OP_REMOVE: i64 = 2;

#[repr(C)]
struct State {
    syscalls: *const SyscallTable,
    request_in: i32,
    response_out: i32,
    verdict_in: i32,
    unpack_out: i32,
    /// The second chain's pair (image GC), or -1 when unwired.
    request_in_2: i32,
    response_out_2: i32,
    /// Which pair the held request came on: 0 the first, 1 the second.
    from: u8,
    /// The pair asked first next time, so neither waits behind the other.
    turn: u8,
    resolved: u8,
    /// A request is with the module, awaiting its verdict.
    waiting: u8,
    /// The framed request, held until the channel takes it whole.
    sent: u8,
    /// The module's id of the request in flight, and the next one's.
    cid: u32,
    next_cid: u32,
    /// When the request was sent (`dev_millis`), and how long its verdict
    /// may take.
    since: u64,
    wait_ms: u32,
    /// Whether this step moved a record in or out: what is left goes in the
    /// next pass, since bytes left unread do not step the module again.
    moved: bool,
    /// The answer a write was refused with for good (a record its channel
    /// can never carry); 0 when none was. The step fails with it.
    write_refused: i32,

    held: [u8; REC],
    held_len: u16,
    reply: [u8; REC],
    reply_len: u16,
    req: [u8; iu::REQ_MAX_PAYLOAD],
    req_len: u16,
    req_type: u32,
    verdict: [u8; iu::verdict::LEN],
}

mod params_def {
    use super::p_u32;
    use super::State;

    fluxor_rt::define_params! {
        State;

        // How long a verdict may take before the request is given up (504)
        // and the next is admitted: past it the module is taken to have
        // lost the request (a restart). An image's layers unpack well
        // within it on a node.
        1, wait_ms, u32, 1_800_000
            => |s, d, len| { s.wait_ms = p_u32(d, len, 0, 1_800_000).max(1000); };
    }
}

// ---- record frames ----

fn frame_field(frame: &[u8], number: u8) -> Option<(u8, &[u8])> {
    let count = *frame.first()? as usize;
    let mut p = 1usize;
    for _ in 0..count {
        let [num, ty, l0, l1]: [u8; 4] = frame.get(p..p + 4)?.try_into().ok()?;
        let len = u16::from_le_bytes([l0, l1]) as usize;
        let body = frame.get(p + 4..p + 4 + len)?;
        if num == number {
            return Some((ty, body));
        }
        p += 4 + len;
    }
    None
}

fn frame_i64(frame: &[u8], number: u8) -> i64 {
    match frame_field(frame, number) {
        Some((TY_I64, b)) => b.try_into().map(i64::from_le_bytes).unwrap_or(0),
        _ => 0,
    }
}

fn frame_bytes(frame: &[u8], number: u8) -> &[u8] {
    match frame_field(frame, number) {
        Some((TY_BYTES, b)) => b,
        _ => &[],
    }
}

fn frame_len(data: &[u8]) -> Option<usize> {
    let count = *data.first()? as usize;
    let mut off = 1usize;
    for _ in 0..count {
        let [_, _, l0, l1]: [u8; 4] = data.get(off..off + 4)?.try_into().ok()?;
        off += 4 + u16::from_le_bytes([l0, l1]) as usize;
    }
    (off <= data.len()).then_some(off)
}

fn put(out: &mut [u8], at: usize, number: u8, ty: u8, v: &[u8]) -> Option<usize> {
    if v.len() > u16::MAX as usize {
        return None;
    }
    let l = (v.len() as u16).to_le_bytes();
    let q = append(out, at, &[number, ty, l[0], l[1]])?;
    append(out, q, v)
}

/// `src` onto `dst` at `at`: the end, or None when it does not fit.
fn append(dst: &mut [u8], at: usize, src: &[u8]) -> Option<usize> {
    let end = at.checked_add(src.len())?;
    for (d, c) in dst.get_mut(at..end)?.iter_mut().zip(src) {
        *d = *c;
    }
    Some(end)
}

// ---- the request ----

/// A tree name the protocol takes: one component, not beginning with `.`,
/// no NUL, at most `NAME_MAX` bytes.
fn tree_name(n: &[u8]) -> bool {
    !n.is_empty()
        && n.len() <= iu::NAME_MAX
        && n.first() != Some(&b'.')
        && !n.iter().any(|&c| c == b'/' || c == 0)
}

/// `[cid][name_len][name]` into `out`: its end.
fn put_name(out: &mut [u8], cid: u32, name: &[u8]) -> Option<usize> {
    let p = append(out, 0, &cid.to_le_bytes())?;
    let p = append(out, p, &[name.len() as u8])?;
    append(out, p, name)
}

/// The `,`-separated hex digests onto `out` at `at`, after a count byte:
/// the end, or None for a list the protocol does not take (not 64 hex
/// digits each, more than `LAYERS_MAX`, none).
fn put_layers(out: &mut [u8], at: usize, list: &[u8]) -> Option<usize> {
    let count_at = at;
    let mut p = at + 1;
    let mut count = 0usize;
    for d in list.split(|&c| c == b',') {
        let d = d.strip_prefix(b"sha256:").unwrap_or(d);
        if d.is_empty() {
            continue;
        }
        if d.len() != 64 || count == iu::LAYERS_MAX {
            return None;
        }
        let mut raw = [0u8; 32];
        for (i, b) in raw.iter_mut().enumerate() {
            let hi = abi::wire::hex::nibble(*d.get(2 * i)?)?;
            let lo = abi::wire::hex::nibble(*d.get(2 * i + 1)?)?;
            *b = (hi << 4) | lo;
        }
        p = append(out, p, &raw)?;
        count += 1;
    }
    if count == 0 {
        return None;
    }
    *out.get_mut(count_at)? = count as u8;
    Some(p)
}

// ---- answers ----

/// Answer the held request: its status and the verdict's fields.
unsafe fn answer_held(s: &mut State, status: i64, v: Option<&iu::verdict::Verdict>) {
    let held = core::slice::from_raw_parts(s.held.as_ptr(), s.held_len as usize);
    let out = &mut s.reply;
    let mut p = 1usize;
    let mut n = 0u8;
    let mut ok = true;
    let mut f = |out: &mut [u8; REC], num: u8, ty: u8, val: &[u8]| match put(out, p, num, ty, val) {
        Some(q) => {
            p = q;
            n += 1;
        }
        None => ok = false,
    };
    let d = v.copied().unwrap_or_default();
    f(out, 1, TY_I64, &frame_i64(held, 1).to_le_bytes());
    f(out, 2, TY_I64, &status.to_le_bytes());
    f(out, 3, TY_I64, &i64::from(d.verdict).to_le_bytes());
    f(out, 4, TY_I64, &i64::from(d.layer).to_le_bytes());
    f(out, 5, TY_I64, &i64::from(d.reason).to_le_bytes());
    f(out, 6, TY_I64, &i64::from(d.answer).to_le_bytes());
    f(out, 7, TY_I64, &i64::from(d.entries).to_le_bytes());
    f(out, 8, TY_I64, &(d.expanded as i64).to_le_bytes());
    f(out, 9, TY_I64, &i64::from(d.skipped).to_le_bytes());
    for num in (CARRY_LO..=CARRY_HI).chain(core::iter::once(CARRY_FIELD)) {
        if let Some((ty, val)) = frame_field(held, num) {
            f(out, num, ty, val);
        }
    }
    s.held_len = 0;
    s.waiting = 0;
    s.sent = 0;
    if !ok {
        s.reply_len = 0;
        return;
    }
    out[0] = n;
    s.reply_len = p as u16;
    flush_reply(s);
}

unsafe fn flush_reply(s: &mut State) {
    let sys = &*s.syscalls;
    let n = s.reply_len as usize;
    let out = if s.from == 0 {
        s.response_out
    } else {
        s.response_out_2
    };
    if out < 0 {
        s.reply_len = 0;
        return;
    }
    if n > 0 && put_record(s, sys, out, s.reply.as_ptr(), n) {
        s.reply_len = 0;
    }
}

/// The verdict's status for the chain.
fn status_of(v: u8) -> i64 {
    match v {
        iu::verdict::READY => 200,
        iu::verdict::CACHE_BAD => 409,
        iu::verdict::REFUSED => 422,
        _ => 503,
    }
}

// ---- the flow ----

/// Hand the framed request to the module, once the channel takes it whole.
unsafe fn send(s: &mut State) {
    let sys = &*s.syscalls;
    let rc = msg_write(sys, s.unpack_out, s.req_type, s.req.as_ptr(), s.req_len);
    if rc == 0 {
        s.sent = 1;
        s.moved = true;
        s.since = dev_millis(sys);
    } else if rc != answer::RETRY {
        // A request the channel will never take (past its buffer).
        answer_held(s, 400, None);
    }
}

/// Read verdicts: the one for the request in flight answers it; any other
/// (a request given up earlier) is dropped.
unsafe fn take_verdicts(s: &mut State) {
    let sys = &*s.syscalls;
    loop {
        let (ty, len) = msg_read(sys, s.verdict_in, s.verdict.as_mut_ptr(), s.verdict.len());
        if ty == 0 && len == 0 {
            break;
        }
        s.moved = true;
        if ty != iu::RESP_VERDICT || len as usize != iu::verdict::LEN {
            continue;
        }
        let Some(v) = iu::verdict::Verdict::decode(&s.verdict) else {
            continue;
        };
        if s.waiting != 0 && s.sent != 0 && v.cid == s.cid {
            answer_held(s, status_of(v.verdict), Some(&v));
            return;
        }
    }
    if s.waiting != 0 && s.sent != 0 && dev_millis(sys).wrapping_sub(s.since) > u64::from(s.wait_ms)
    {
        let m = b"[image_effect] no verdict in time: the request is given up, to be asked again";
        dev_log(sys, 2, m.as_ptr(), m.len());
        answer_held(s, 504, None);
    }
}

/// One whole record from `chan` into `held`: its length, or 0.
unsafe fn take_record(s: &mut State, chan: i32) -> i32 {
    let sys = &*s.syscalls;
    if chan < 0 {
        return 0;
    }
    let poll = (sys.channel_poll)(chan, POLL_IN);
    if poll <= 0 || ((poll as u32) & POLL_IN) == 0 {
        return 0;
    }
    let pk = (sys.channel_peek)(chan, s.held.as_mut_ptr(), REC);
    if pk == answer::INVALID {
        return (sys.channel_read)(chan, s.held.as_mut_ptr(), REC);
    }
    if pk <= 0 {
        return 0;
    }
    match frame_len(s.held.get(..pk as usize).unwrap_or(&[])) {
        Some(fl) => (sys.channel_read)(chan, s.held.as_mut_ptr(), fl),
        None if (pk as usize) < REC => 0,
        None => {
            // A record past the buffer: dropped whole.
            (sys.channel_read)(chan, s.held.as_mut_ptr(), REC);
            0
        }
    }
}

/// Take the next record, from either pair in turn, and send its request.
unsafe fn admit(s: &mut State) {
    let first = s.turn;
    let mut n = 0;
    for k in 0..2u8 {
        let pair = first ^ k;
        let chan = if pair == 0 {
            s.request_in
        } else {
            s.request_in_2
        };
        n = take_record(s, chan);
        if n > 0 {
            s.from = pair;
            s.turn = pair ^ 1;
            break;
        }
    }
    if n <= 0 {
        return;
    }
    s.moved = true;
    s.held_len = n as u16;
    let held = core::slice::from_raw_parts(s.held.as_ptr(), s.held_len as usize);
    let op = frame_i64(held, 2);
    if op == OP_NOOP {
        answer_held(s, 204, None);
        return;
    }
    let name = frame_bytes(held, 3);
    if (op != OP_ASSEMBLE && op != OP_REMOVE) || !tree_name(name) {
        answer_held(s, 400, None);
        return;
    }
    if s.unpack_out < 0 || s.verdict_in < 0 {
        // No image_unpack on this node: nothing to ask, and asking again
        // answers the same.
        answer_held(s, 501, None);
        return;
    }
    let cid = s.next_cid;
    s.next_cid = s.next_cid.wrapping_add(1);
    let mut req = [0u8; iu::REQ_MAX_PAYLOAD];
    let framed = put_name(&mut req, cid, name).and_then(|p| {
        if op == OP_ASSEMBLE {
            put_layers(&mut req, p, frame_bytes(held, 4))
        } else {
            Some(p)
        }
    });
    let Some(len) = framed else {
        answer_held(s, 400, None);
        return;
    };
    s.req[..len].copy_from_slice(&req[..len]);
    s.req_len = len as u16;
    s.req_type = if op == OP_ASSEMBLE {
        iu::REQ_ASSEMBLE
    } else {
        iu::REQ_REMOVE
    };
    s.cid = cid;
    s.waiting = 1;
    s.sent = 0;
    send(s);
}

// ---- module ABI ----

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
    if syscalls.is_null() || state.is_null() {
        return answer::INVALID;
    }
    if state_size < core::mem::size_of::<State>() {
        return answer::NO_MEMORY;
    }
    let s = &mut *(state as *mut State);
    s.syscalls = syscalls as *const SyscallTable;
    s.request_in = in_chan;
    s.response_out = out_chan;
    s.verdict_in = -1;
    s.unpack_out = -1;
    s.request_in_2 = -1;
    s.response_out_2 = -1;
    s.from = 0;
    s.turn = 0;
    s.resolved = 0;
    s.waiting = 0;
    s.sent = 0;
    s.held_len = 0;
    s.reply_len = 0;
    s.moved = false;
    s.write_refused = 0;
    // The module's ids start where a restart of this connector cannot meet
    // a verdict for an earlier life's request by chance.
    s.next_cid = dev_millis(&*s.syscalls) as u32;
    params_def::parse_tlv(s, params, params_len);
    0
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    unsafe {
        if state.is_null() {
            return StepReturn::Continue;
        }
        let s = &mut *(state as *mut State);
        if s.syscalls.is_null() || s.request_in < 0 || s.response_out < 0 {
            return StepReturn::Continue;
        }
        let sys = &*s.syscalls;
        s.moved = false;
        step_body(s);
        if s.write_refused != 0 {
            return StepReturn::error(s.write_refused);
        }
        arm_wake(s, sys);
        StepReturn::Continue
    }
}

unsafe fn step_body(s: &mut State) {
    if s.resolved == 0 {
        let sys = &*s.syscalls;
        s.verdict_in = dev_channel_port(sys, PORT_INPUT, 1);
        s.unpack_out = dev_channel_port(sys, PORT_OUTPUT, 1);
        s.request_in_2 = dev_channel_port(sys, PORT_INPUT, 2);
        s.response_out_2 = dev_channel_port(sys, PORT_OUTPUT, 2);
        s.resolved = 1;
    }
    if s.reply_len != 0 {
        flush_reply(s);
        return;
    }
    if s.waiting != 0 && s.sent == 0 {
        send(s);
    }
    if s.verdict_in >= 0 {
        take_verdicts(s);
    }
    if s.waiting == 0 && s.reply_len == 0 {
        admit(s);
    }
}

/// Arm the next step: the deadline of the verdict awaited, and the next pass
/// when this one moved a record. A request or a verdict arriving and a full
/// output draining step the module by themselves.
unsafe fn arm_wake(s: &State, sys: &SyscallTable) {
    let now = dev_millis(sys);
    let mut wake = Wake::new(now);
    if s.waiting != 0 && s.sent != 0 {
        // Given up once strictly past the window (`take_verdicts`).
        wake.at(s
            .since
            .saturating_add(u64::from(s.wait_ms))
            .saturating_add(1));
    }
    if s.moved {
        wake.again();
    }
    wake.arm(sys);
}

/// Write one record to `chan`: true when it went out. A record the channel
/// can never carry is recorded in `write_refused`, which fails the step.
unsafe fn put_record(
    s: &mut State,
    sys: &SyscallTable,
    chan: i32,
    rec: *const u8,
    len: usize,
) -> bool {
    let rc = (sys.channel_write)(chan, rec, len);
    if rc > 0 {
        s.moved = true;
        return true;
    }
    if rc < 0 && rc != abi::kernel_abi::answer::RETRY && s.write_refused == 0 {
        s.write_refused = rc;
    }
    false
}
