//! owner_key_probe — a workload's own `key_vault`, kept under its owner's
//! key, as its module sees it. See `manifest.toml` for the lines it logs.
#![no_std]

use core::ffi::c_void;

use abi::contracts::key_vault as kv;
use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

const EAGAIN: i32 = -11;
/// The probe's key in the workload's vault.
const LABEL: [u8; 5] = *b"probe";

/// The key opened (or refused for good): nothing more is asked.
const P_DONE: u8 = 1;

#[repr(C)]
pub struct State {
    syscalls: *const SyscallTable,
    phase: u8,
    said_wait: bool,
    steps: u32,
}

/// One log line: `text`, then `v` in decimal when given.
unsafe fn say(sys: &SyscallTable, text: &[u8], v: Option<i64>) {
    let mut b = [0u8; 64];
    let mut n = 0usize;
    for &c in text {
        if let Some(d) = b.get_mut(n) {
            *d = c;
            n += 1;
        }
    }
    if let Some(v) = v {
        if v < 0 {
            if let Some(d) = b.get_mut(n) {
                *d = b'-';
                n += 1;
            }
        }
        let mut u = v.unsigned_abs();
        let mut dg = [0u8; 20];
        let mut k = 0usize;
        loop {
            if let Some(x) = dg.get_mut(k) {
                *x = b'0' + (u % 10) as u8;
            }
            k += 1;
            u /= 10;
            if u == 0 || k == dg.len() {
                break;
            }
        }
        while k > 0 {
            k -= 1;
            if let Some(d) = b.get_mut(n) {
                *d = dg.get(k).copied().unwrap_or(b'0');
                n += 1;
            }
        }
    }
    dev_log(sys, 3, b.as_ptr(), n);
}

/// OPEN_OR_GENERATE of the probe's HMAC key, then a tag made with it: the
/// tag's length, or the vault's errno.
unsafe fn ask(sys: &SyscallTable) -> i32 {
    let mut arg = [0u8; kv::open::MAX_ARG];
    let label = LABEL;
    let Some(n) = kv::open::encode(
        &mut arg,
        &kv::open::Request {
            suite: kv::suite::HMAC_SHA256,
            usage: kv::usage::SIGN,
            flags: 0,
            label: &label,
        },
    ) else {
        return -22;
    };
    let h = (sys.provider_call)(
        -1,
        kv::OPEN_OR_GENERATE,
        arg.as_mut_ptr(),
        n,
        core::ptr::null_mut(),
        0,
    );
    if h < 0 {
        return h;
    }
    let mut data = [0u8; 32];
    data[..LABEL.len()].copy_from_slice(&label);
    let mut sarg = kv::sign::encode(kv::sign_mode::RAW, LABEL.len() as u32);
    (sys.provider_call)(
        h,
        kv::SIGN,
        sarg.as_mut_ptr(),
        sarg.len(),
        data.as_mut_ptr(),
        data.len(),
    )
}

fluxor_rt::module_facts! { state: State }

#[no_mangle]
#[link_section = ".text.module_init"]
pub extern "C" fn module_init(_syscalls: *const c_void) {}

/// # Safety
/// Kernel module-ABI entry point: `state`/`syscalls` are the loader-owned
/// instance arena and syscall table.
#[no_mangle]
#[link_section = ".text.module_new"]
pub unsafe extern "C" fn module_new(
    _in_chan: i32,
    _out_chan: i32,
    _ctrl_chan: i32,
    _params: *const u8,
    _params_len: usize,
    state: *mut u8,
    state_size: usize,
    syscalls: *const c_void,
) -> i32 {
    if syscalls.is_null() || state.is_null() || state_size < core::mem::size_of::<State>() {
        return -22;
    }
    core::ptr::write_bytes(state, 0, core::mem::size_of::<State>());
    let s = &mut *(state as *mut State);
    s.syscalls = syscalls as *const SyscallTable;
    0
}

/// # Safety
/// Kernel module-ABI entry point: `state` is this module's instance block.
#[no_mangle]
#[link_section = ".text.module_step"]
pub unsafe extern "C" fn module_step(state: *mut u8) -> StepReturn {
    if state.is_null() {
        return StepReturn::Continue;
    }
    let s = &mut *(state as *mut State);
    if s.syscalls.is_null() || s.phase == P_DONE {
        return StepReturn::Continue;
    }
    let sys = &*s.syscalls;
    s.steps = s.steps.saturating_add(1);
    let rc = ask(sys);
    if rc == EAGAIN {
        if !s.said_wait {
            s.said_wait = true;
            say(sys, b"[okp] waiting", None);
        }
        return StepReturn::Continue;
    }
    s.phase = P_DONE;
    if rc == 32 {
        say(sys, b"[okp] ready steps=", Some(i64::from(s.steps)));
    } else {
        say(sys, b"[okp] error=", Some(i64::from(rc)));
    }
    StepReturn::Continue
}
