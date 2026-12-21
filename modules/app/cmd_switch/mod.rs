//! cmd_switch — `on`/`off` commands drive an output and are answered with
//! the state. See `manifest.toml` for the wire.
#![no_std]

use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;
use fluxor_rt::*;

/// One command frame (`cmd`'s `accepts_record`).
const CMD_MAX: usize = 192;
const TOPIC_MAX: usize = 64;
/// FMP header: `[type:u32 LE][len:u16 LE]`.
const FMP_HDR: usize = 6;

#[repr(C)]
struct State {
    syscalls: *const SyscallTable,
    cmd_in: i32,
    state_out: i32,
    led_out: i32,
    /// The switch: 0 off, 1 on.
    on: u8,
    /// A state report is owed (the channel was full).
    owed: u8,
    /// An LED write is owed.
    led_owed: u8,
    topic: [u8; TOPIC_MAX],
    topic_len: u8,
    bad: u8,
    buf: [u8; CMD_MAX],
}

fluxor_rt::define_params! {
    State;

    // The relative topic the state is published on.
    1, topic, str, 0
        => |s, d, len| {
            if len == 0 || len > TOPIC_MAX {
                s.bad = 1;
            } else {
                core::ptr::copy_nonoverlapping(d, s.topic.as_mut_ptr(), len);
                s.topic_len = len as u8;
            }
        };
}

fluxor_rt::module_facts! {
    state: State,
    records: [
        in 0 CMD_ACCEPTS_RECORD = CMD_MAX,
        out 0 STATE_MAX_RECORD = 1 + TOPIC_MAX + 3,
        out 1 LED_MAX_RECORD = FMP_HDR,
    ],
}

/// `Some(true)` for `on`, `Some(false)` for `off`, case and surrounding
/// whitespace ignored.
fn command(payload: &[u8]) -> Option<bool> {
    let mut p = payload;
    while let [c, rest @ ..] = p {
        if !c.is_ascii_whitespace() {
            break;
        }
        p = rest;
    }
    while let [rest @ .., c] = p {
        if !c.is_ascii_whitespace() {
            break;
        }
        p = rest;
    }
    if p.eq_ignore_ascii_case(b"on") {
        Some(true)
    } else if p.eq_ignore_ascii_case(b"off") {
        Some(false)
    } else {
        None
    }
}

fn word(on: u8) -> &'static [u8] {
    if on != 0 {
        b"on"
    } else {
        b"off"
    }
}

unsafe fn log2(s: &State, level: u8, a: &[u8], b: &[u8]) {
    let mut line = [0u8; 80];
    let mut n = 0usize;
    for &c in a.iter().chain(b.iter()) {
        if let Some(d) = line.get_mut(n) {
            *d = c;
            n += 1;
        }
    }
    dev_log(&*s.syscalls, level, line.as_ptr(), n);
}

/// A whole-record write's answer: `Ok(true)` placed, `Ok(false)` the
/// channel is full now (its drain steps the module), `Err` a refusal no
/// drain can change (a record larger than the ring).
fn placed(rc: i32, n: usize) -> Result<bool, i32> {
    if rc >= 0 {
        Ok(rc as usize == n)
    } else if rc == abi::answer::RETRY {
        Ok(false)
    } else {
        Err(rc)
    }
}

/// The state as one publish frame; `Ok(false)` while the channel is full.
unsafe fn report(s: &mut State) -> Result<bool, i32> {
    if s.state_out < 0 {
        return Ok(true);
    }
    let t = s.topic_len as usize;
    let w = word(s.on);
    let mut f = [0u8; 1 + TOPIC_MAX + 3];
    f[0] = t as u8;
    f[1..1 + t].copy_from_slice(&s.topic[..t]);
    f[1 + t..1 + t + w.len()].copy_from_slice(w);
    let n = 1 + t + w.len();
    let sys = &*s.syscalls;
    placed((sys.channel_write)(s.state_out, f.as_ptr(), n), n)
}

/// The LED as one FMP message; `Ok(false)` while the channel is full.
unsafe fn drive(s: &mut State) -> Result<bool, i32> {
    if s.led_out < 0 {
        return Ok(true);
    }
    let ty = if s.on != 0 { MSG_ON } else { MSG_OFF };
    let mut f = [0u8; FMP_HDR];
    f[..4].copy_from_slice(&ty.to_le_bytes());
    let sys = &*s.syscalls;
    placed((sys.channel_write)(s.led_out, f.as_ptr(), FMP_HDR), FMP_HDR)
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
    s.cmd_in = in_chan;
    s.state_out = out_chan;
    s.led_out = dev_channel_port(sys, 1, 1);
    s.topic[..5].copy_from_slice(b"state");
    s.topic_len = 5;
    set_defaults(s);
    if !params.is_null() && params_len > 0 {
        parse_tlv(s, params, params_len);
    }
    if s.bad != 0 {
        log2(
            s,
            1,
            b"[switch] refusing to construct: topic is 1..64 bytes",
            b"",
        );
        return abi::answer::INVALID;
    }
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
    match step(s) {
        Ok(true) => {
            // Commands were read: what is left in the ring is the next
            // pass's, since bytes left unread wake nothing.
            dev_wake_self(&*s.syscalls);
            StepReturn::Continue
        }
        Ok(false) => StepReturn::Continue,
        Err(rc) => StepReturn::error(rc),
    }
}

/// One step's commands, at most four. `Ok(true)` when it read one.
unsafe fn step(s: &mut State) -> Result<bool, i32> {
    let sys = &*s.syscalls;
    if s.led_owed != 0 && drive(s)? {
        s.led_owed = 0;
    }
    if s.owed != 0 && report(s)? {
        s.owed = 0;
    }
    let mut read = false;
    for _ in 0..4 {
        if s.owed != 0 || s.cmd_in < 0 {
            break;
        }
        let poll = (sys.channel_poll)(s.cmd_in, POLL_IN);
        if poll <= 0 || (poll as u32 & POLL_IN) == 0 {
            break;
        }
        let r = (sys.channel_read)(s.cmd_in, s.buf.as_mut_ptr(), CMD_MAX);
        if r <= 0 {
            break;
        }
        read = true;
        let n = r as usize;
        let t = s.buf[0] as usize;
        let payload = s.buf.get(1 + t..n).unwrap_or(&[]);
        let Some(on) = command(payload) else {
            let shown = &payload[..payload.len().min(32)];
            log2(s, 2, b"[switch] ignored command: ", shown);
            continue;
        };
        s.on = u8::from(on);
        log2(s, 3, b"[switch] ", word(s.on));
        s.led_owed = u8::from(!drive(s)?);
        s.owed = u8::from(!report(s)?);
    }
    Ok(read)
}
