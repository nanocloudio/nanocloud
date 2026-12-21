//! The claim chain's mount actuator: a Mnt record in, the raw facts of what
//! ran back. See `manifest.toml`.

#![no_std]

use core::convert::TryInto;
use core::ffi::c_void;

use abi::platform::linux::host_mount as hm;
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
const CARRY_FIELD: u8 = 254;

const REC: usize = 8192;
const MAX_ARG: usize = 128;

const OP_MOUNT: i64 = 50;
const OP_UNMOUNT: i64 = 51;

const ST_IDLE: u8 = 0;
/// The volume provider is making a filesystem (`host_mount::MKFS`), checking
/// one (`FSCK`), mounting or unmounting, off this thread; each is asked again,
/// with the same request, every step until it answers.
const ST_MKFS: u8 = 2;
const ST_FSCK: u8 = 3;
const ST_MOUNT: u8 = 4;
const ST_UMOUNT: u8 = 5;

/// What a check reports when the provider could not run it at all:
/// fsck(8)'s "operational error".
const FSCK_DID_NOT_RUN: i32 = 8;
/// The prefix every device path names: the provider resolves it to the block
/// device's own name beneath `/dev`.
const DEV_DIR: &[u8] = b"/dev/";

#[repr(C)]
struct State {
    syscalls: *const SyscallTable,
    request_in: i32,
    response_out: i32,
    stage: u8,
    _pad: [u8; 3],

    held: [u8; REC],
    held_len: u16,
    reply: [u8; REC],
    reply_len: u16,

    /// The facts gathered so far; -1 for what did not run.
    mkfs: i64,
    fsck: i64,

    answered: u32,
    dropped: u32,
    /// Whether this step moved a record in or out: what is left goes in the
    /// next pass, since bytes left unread do not step the module again.
    moved: bool,
    /// The answer a write was refused with for good (a record its channel
    /// can never carry); 0 when none was. The step fails with it.
    write_refused: i32,
}

mod params_def {
    use super::State;

    fluxor_rt::define_params! {
        State;
    }
}

// ---- record frames ----

fn frame_field(frame: &[u8], number: u8) -> Option<(u8, &[u8])> {
    let count = *frame.first()? as usize;
    let mut p = 1usize;
    for _ in 0..count {
        if p + 4 > frame.len() {
            return None;
        }
        let num = frame[p];
        let ty = frame[p + 1];
        let len = u16::from_le_bytes([frame[p + 2], frame[p + 3]]) as usize;
        if p + 4 + len > frame.len() {
            return None;
        }
        if num == number {
            return Some((ty, &frame[p + 4..p + 4 + len]));
        }
        p += 4 + len;
    }
    None
}

fn frame_i64(frame: &[u8], number: u8) -> i64 {
    match frame_field(frame, number) {
        Some((TY_I64, b)) if b.len() == 8 => i64::from_le_bytes(b.try_into().unwrap()),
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
        if off + 4 > data.len() {
            return None;
        }
        off += 4 + u16::from_le_bytes([data[off + 2], data[off + 3]]) as usize;
    }
    (off <= data.len()).then_some(off)
}

fn put(out: &mut [u8], at: usize, number: u8, ty: u8, v: &[u8]) -> Option<usize> {
    if v.len() > u16::MAX as usize || at + 4 + v.len() > out.len() {
        return None;
    }
    out[at] = number;
    out[at + 1] = ty;
    out[at + 2..at + 4].copy_from_slice(&(v.len() as u16).to_le_bytes());
    out[at + 4..at + 4 + v.len()].copy_from_slice(v);
    Some(at + 4 + v.len())
}

/// A request field: nothing empty, nothing long, no whitespace or control
/// byte.
fn word(b: &[u8]) -> bool {
    !b.is_empty() && b.len() <= MAX_ARG && b.iter().all(|&c| c > b' ' && c != 0x7f)
}

// ---- module ABI ----

fluxor_rt::module_facts! { state: State }

/// # Safety
/// Kernel module-ABI entry point: `state`/`syscalls` are the loader-owned
/// instance arena and syscall table.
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
        return -1;
    }
    if state_size < core::mem::size_of::<State>() {
        return -2;
    }
    let s = &mut *(state as *mut State);
    s.syscalls = syscalls as *const SyscallTable;
    s.request_in = in_chan;
    s.response_out = out_chan;
    s.moved = false;
    s.write_refused = 0;
    params_def::set_defaults(s);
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
        step_body(s, sys);
        if s.write_refused != 0 {
            return StepReturn::error(s.write_refused);
        }
        // A stage the provider answered `RETRY` on is stepped when the
        // provider finishes; a request arriving and a full output draining
        // step the module by themselves.
        let mut wake = Wake::new(dev_millis(sys));
        if s.moved {
            wake.again();
        }
        wake.arm(sys);
        StepReturn::Continue
    }
}

unsafe fn step_body(s: &mut State, sys: &SyscallTable) {
    if s.reply_len != 0 {
        flush_reply(s, sys);
        return;
    }
    match s.stage {
        ST_IDLE => {}
        ST_MOUNT => {
            mount(s, sys);
            return;
        }
        ST_UMOUNT => {
            umount(s, sys);
            return;
        }
        ST_MKFS => {
            mkfs(s, sys);
            return;
        }
        ST_FSCK => {
            fsck(s, sys);
            return;
        }
        _ => s.stage = ST_IDLE,
    }
    admit(s, sys);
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

unsafe fn admit(s: &mut State, sys: &SyscallTable) {
    let Some(len) = take_record(s, sys) else {
        return;
    };
    s.held_len = len as u16;
    s.moved = true;
    let rec = core::slice::from_raw_parts(s.held.as_ptr(), len);
    s.mkfs = -1;
    s.fsck = -1;
    let op = frame_i64(rec, 2);
    if op != OP_MOUNT && op != OP_UNMOUNT {
        s.dropped = s.dropped.wrapping_add(1);
        return;
    }
    // Nothing runs without the privilege, and the answer says so.
    // `CAPS` is a bit set: a root runtime answers SYS_ADMIN | CHOWN.
    let mut caps = [0u8; 4];
    let rc = (sys.provider_call)(
        -1,
        hm::CAPS,
        caps.as_mut_ptr(),
        caps.len(),
        core::ptr::null_mut(),
        0,
    );
    if rc != 0 || u32::from_le_bytes(caps) & hm::caps::SYS_ADMIN == 0 {
        answer(s, sys, 0, -1, 0);
        return;
    }
    if op == OP_UNMOUNT {
        umount(s, sys);
        return;
    }
    let (dev, fs) = (frame_bytes(rec, 4), frame_bytes(rec, 5));
    if !word(dev) || !word(fs) || !dev.starts_with(DEV_DIR) {
        answer(s, sys, 1, i64::from(-errno_inval()), 0);
        return;
    }
    // A volume provisioned to be formatted is made (the provider refuses to
    // make over a filesystem signature: EXISTS, and it is checked instead);
    // any other is checked.
    if frame_bytes(rec, 7) == b"1" {
        mkfs(s, sys);
    } else {
        fsck(s, sys);
    }
}

fn errno_inval() -> i32 {
    -22
}

/// The held request's device and filesystem type, copied out of the record.
unsafe fn held_dev_fs(s: &State) -> ([u8; MAX_ARG], usize, [u8; MAX_ARG], usize) {
    let rec = core::slice::from_raw_parts(s.held.as_ptr(), s.held_len as usize);
    let (dev, fs) = (frame_bytes(rec, 4), frame_bytes(rec, 5));
    let mut dev_buf = [0u8; MAX_ARG];
    let mut fs_buf = [0u8; MAX_ARG];
    // `admit` held both to `word`, at most MAX_ARG bytes.
    dev_buf[..dev.len()].copy_from_slice(dev);
    fs_buf[..fs.len()].copy_from_slice(fs);
    (dev_buf, dev.len(), fs_buf, fs.len())
}

/// Make a filesystem on the held device (`host_mount::MKFS`, `[fs_len:u8]
/// [fs][dev]`), made without discarding the device first: a blank device
/// reads zeros already, and a whole-device discard down a remote block stack
/// outlasts the device's I/O timeout.
unsafe fn mkfs(s: &mut State, sys: &SyscallTable) {
    let (dev, dl, fs, fl) = held_dev_fs(s);
    let mut data = [0u8; 1 + 2 * MAX_ARG];
    data[0] = fl as u8;
    data[1..1 + fl].copy_from_slice(&fs[..fl]);
    data[1 + fl..1 + fl + dl].copy_from_slice(&dev[..dl]);
    let rc = (sys.provider_call)(
        -1,
        hm::MKFS,
        core::ptr::null_mut(),
        0,
        data.as_mut_ptr(),
        1 + fl + dl,
    );
    match rc {
        answer::RETRY => s.stage = ST_MKFS,
        // A signature is there: check it rather than make over it.
        answer::EXISTS => fsck(s, sys),
        answer::DENIED => answer(s, sys, 0, -1, 0),
        0 => {
            s.mkfs = 0;
            mount(s, sys);
        }
        // The make's exit status, or the provider's refusal by its magnitude
        // (a device that is no block device, a type it does not make).
        e => {
            s.mkfs = i64::from(if e > 0 { e } else { -e });
            answer(s, sys, 1, -1, 0);
        }
    }
}

/// Check and repair the held device's filesystem (`host_mount::FSCK`,
/// `[dev]`), then mount it when fsck(8) leaves it clean or repaired.
unsafe fn fsck(s: &mut State, sys: &SyscallTable) {
    let (mut dev, dl, _, _) = held_dev_fs(s);
    let rc = (sys.provider_call)(-1, hm::FSCK, core::ptr::null_mut(), 0, dev.as_mut_ptr(), dl);
    match rc {
        answer::RETRY => s.stage = ST_FSCK,
        answer::DENIED => answer(s, sys, 0, -1, 0),
        e if e < 0 => {
            s.fsck = i64::from(FSCK_DID_NOT_RUN);
            answer(s, sys, 1, i64::from(-e), 0);
        }
        exit => {
            s.fsck = i64::from(exit);
            // fsck(8): 4 and above leaves errors, or could not run.
            if exit < 4 {
                mount(s, sys);
            } else {
                answer(s, sys, 1, -1, 0);
            }
        }
    }
}

/// Mount the claim's device under the platform's root.
unsafe fn mount(s: &mut State, sys: &SyscallTable) {
    let rec = core::slice::from_raw_parts(s.held.as_ptr(), s.held_len as usize);
    let (dev, claim, fs) = (
        frame_bytes(rec, 4),
        frame_bytes(rec, 3),
        frame_bytes(rec, 5),
    );
    let mut arg = [0u8; 6 + 3 * MAX_ARG];
    if dev.len() > MAX_ARG || claim.len() > MAX_ARG || fs.len() > MAX_ARG || claim.is_empty() {
        answer(s, sys, 1, i64::from(-errno_inval()), 0);
        return;
    }
    arg[0..2].copy_from_slice(&(dev.len() as u16).to_le_bytes());
    arg[2..4].copy_from_slice(&(claim.len() as u16).to_le_bytes());
    arg[4] = fs.len() as u8;
    arg[5] = 0;
    let mut n = 6;
    for part in [dev, claim, fs] {
        arg[n..n + part.len()].copy_from_slice(part);
        n += part.len();
    }
    let rc = (sys.provider_call)(-1, hm::MOUNT, core::ptr::null_mut(), 0, arg.as_mut_ptr(), n);
    if rc == answer::RETRY {
        s.stage = ST_MOUNT;
        return;
    }
    answer(s, sys, 1, i64::from(-rc.min(0)), 0);
}

/// Unmount the held claim's directory.
unsafe fn umount(s: &mut State, sys: &SyscallTable) {
    let rec = core::slice::from_raw_parts(s.held.as_ptr(), s.held_len as usize);
    let mut claim = [0u8; MAX_ARG];
    let c = frame_bytes(rec, 3);
    let n = c.len().min(MAX_ARG);
    claim[..n].copy_from_slice(&c[..n]);
    let rc = (sys.provider_call)(
        -1,
        hm::UMOUNT,
        core::ptr::null_mut(),
        0,
        claim.as_mut_ptr(),
        n,
    );
    if rc == answer::RETRY {
        s.stage = ST_UMOUNT;
        return;
    }
    // 1 unmounted, 0 nothing was mounted, else the answer that kept it.
    let (was, code) = match rc {
        1 => (1, 0),
        0 => (0, 0),
        e => (1, i64::from(-e)),
    };
    answer(s, sys, 1, code, was);
}

/// The mount point of the held claim: the platform's root, '/', the claim.
unsafe fn mount_dir(s: &State, sys: &SyscallTable, out: &mut [u8; 2 * MAX_ARG + 2]) -> usize {
    let rec = core::slice::from_raw_parts(s.held.as_ptr(), s.held_len as usize);
    let claim = frame_bytes(rec, 3);
    let root = (sys.provider_call)(
        -1,
        hm::ROOT,
        core::ptr::null_mut(),
        0,
        out.as_mut_ptr(),
        MAX_ARG,
    );
    if root <= 0 || claim.is_empty() || claim.len() > MAX_ARG {
        return 0;
    }
    let mut n = root as usize;
    out[n] = b'/';
    n += 1;
    out[n..n + claim.len()].copy_from_slice(claim);
    n + claim.len()
}

/// Build the Done record for the held request.
unsafe fn answer(s: &mut State, sys: &SyscallTable, privileged: i64, code: i64, was: i64) {
    s.stage = ST_IDLE;
    let held = core::slice::from_raw_parts(s.held.as_ptr(), s.held_len as usize);
    let op = frame_i64(held, 2);
    let mut dir = [0u8; 2 * MAX_ARG + 2];
    let dir_len = if op == OP_MOUNT && privileged == 1 && code == 0 {
        mount_dir(s, sys, &mut dir)
    } else {
        0
    };
    let mut out = [0u8; REC];
    let mut p = 1usize;
    let mut n = 0u8;
    let mut f = |out: &mut [u8], num: u8, ty: u8, v: &[u8]| -> bool {
        match put(out, p, num, ty, v) {
            Some(q) => {
                p = q;
                n += 1;
                true
            }
            None => false,
        }
    };
    let fits = f(&mut out, 1, TY_I64, &frame_i64(held, 1).to_le_bytes())
        && f(&mut out, 2, TY_I64, &op.to_le_bytes())
        && f(&mut out, 3, TY_BYTES, frame_bytes(held, 3))
        && f(&mut out, 4, TY_I64, &privileged.to_le_bytes())
        && f(&mut out, 5, TY_I64, &s.fsck.to_le_bytes())
        && f(&mut out, 6, TY_I64, &code.to_le_bytes())
        && f(&mut out, 7, TY_BYTES, &dir[..dir_len])
        && f(&mut out, 8, TY_I64, &was.to_le_bytes())
        && f(&mut out, 9, TY_I64, &s.mkfs.to_le_bytes())
        && match frame_field(held, CARRY_FIELD) {
            Some((ty, v)) => f(&mut out, CARRY_FIELD, ty, v),
            None => true,
        };
    if !fits {
        s.dropped = s.dropped.wrapping_add(1);
        return;
    }
    out[0] = n;
    s.reply[..p].copy_from_slice(&out[..p]);
    s.reply_len = p as u16;
    flush_reply(s, sys);
}

unsafe fn flush_reply(s: &mut State, sys: &SyscallTable) {
    let n = s.reply_len as usize;
    if put_record(s, sys, s.response_out, s.reply.as_ptr(), n) {
        s.reply_len = 0;
        s.answered = s.answered.wrapping_add(1);
    }
}

unsafe fn take_record(s: &mut State, sys: &SyscallTable) -> Option<usize> {
    let poll = (sys.channel_poll)(s.request_in, POLL_IN);
    if poll <= 0 || ((poll as u32) & POLL_IN) == 0 {
        return None;
    }
    let pk = (sys.channel_peek)(s.request_in, s.held.as_mut_ptr(), REC);
    let n = if pk == answer::INVALID {
        (sys.channel_read)(s.request_in, s.held.as_mut_ptr(), REC)
    } else if pk <= 0 {
        return None;
    } else {
        match frame_len(&s.held[..pk as usize]) {
            Some(fl) => (sys.channel_read)(s.request_in, s.held.as_mut_ptr(), fl),
            None if (pk as usize) < REC => return None,
            None => {
                (sys.channel_read)(s.request_in, s.held.as_mut_ptr(), REC);
                s.dropped = s.dropped.wrapping_add(1);
                return None;
            }
        }
    };
    (n > 0).then_some(n as usize)
}
