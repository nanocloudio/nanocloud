//! rd_asm: a decode-program listing (`.rd`) in, its `rd` bytecode out.
//!
//! The build step behind the `@rd_assembler` bound name, whose stack
//! (`packaging/stack/rd_asm.yaml`) meets fluxor's build-step interface. A
//! graph gives a `pipeline` module its decode program with it:
//!
//! ```yaml
//! - name: dec_kube
//!   type: pipeline
//!   params:
//!     decode:
//!       build: "@rd_assembler"
//!       from: ../../modules/app/_chronicle/kube.rd
//! ```
//!
//! Chronicle defines the `rd` opcodes and
//! no text syntax for them; this is nanocloud's, one statement per opcode:
//!
//! ```text
//! int <width> [le|be]   read a binary integer at the cursor
//! taken                 pop n, push the next n input bytes
//! rest                  push the rest of the input
//! set <field>           pop into the record at <field>
//! store <slot> / load <slot>       locals 0..7
//! str "<text>"          push a literal (\n \r \t \\ \" \xHH escapes)
//! before|after|hdr "<arg>"         value readers (pop a value, push a part)
//! part '<c>' <index>    the index-th <c>-separated part
//! field <n>             pop a record frame, push its field n (absent -> null)
//! partb '<c>' '<o>' '<e>' <index>  as part, but not splitting between <o> and <e>
//! pctdec                URL-decode a query value (%XX, + as space)
//! jsonat                pop a path, pop a document, push the value there
//! jsondef               pop raw, pop a path, pop a document, push it with the default
//! cat <n>  hex  coalesce  gate  drop <n>
//! finish
//! ```
//!
//! `#` starts a comment and `;` separates statements on a line, both before
//! any literal is read (a literal holds neither). A refusal goes to
//! `diagnostics` as `<input>:<line>: error: …` and the exit code to `exit`;
//! nothing is written to `output` then, so a cut or failed program is never
//! kept.

#![no_std]

use core::ffi::c_void;
use core::ptr;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

use abi::contracts::storage::fs;

/// The largest listing this step reads.
const SRC_BUF: usize = 32768;
/// A program is never longer than its listing.
const OUT_BUF: usize = SRC_BUF;
/// A path: one TLV entry, at most 255 bytes.
const MAX_PATH: usize = 255;
const DIAG_BUF: usize = MAX_PATH + 256;
const MAX_TOKENS: usize = 8;
const READ_CHUNK: usize = 4096;
/// A channel write is whole or nothing, so it must fit the channel.
const WRITE_CHUNK: usize = 4096;

const PH_READ: u8 = 0;
const PH_ASM: u8 = 1;
const PH_WRITE: u8 = 2;
const PH_EXIT: u8 = 3;
const PH_DONE: u8 = 4;

#[repr(C)]
struct State {
    syscalls: *const SyscallTable,
    output: i32,
    diagnostics: i32,
    exit: i32,
    file: i32,
    phase: u8,
    overlong: u8,
    code: i32,
    sent: usize,
    exit_sent: usize,
    input: [u8; MAX_PATH],
    input_len: usize,
    src_len: usize,
    out_len: usize,
    diag_len: usize,
    src: [u8; SRC_BUF],
    out: [u8; OUT_BUF],
    diag: [u8; DIAG_BUF],
}

fluxor_rt::module_facts! { state: State, stack: 8 * 1024 }

mod params_def {
    use super::*;

    fluxor_rt::define_params! {
        State;

        1, input, str, 0, max MAX_PATH
            => |s, d, len| {
                if len > MAX_PATH {
                    s.overlong = 1;
                } else {
                    let mut i = 0;
                    while i < len {
                        if let Some(b) = s.input.get_mut(i) {
                            *b = unsafe { *d.add(i) };
                        }
                        i += 1;
                    }
                    s.input_len = len;
                }
            };
    }
}

/// Append `src` to `dst` at `at`, as far as it fits; the new length.
fn put(dst: &mut [u8], at: usize, src: &[u8]) -> usize {
    let mut n = at;
    for &b in src {
        match dst.get_mut(n) {
            Some(slot) => *slot = b,
            None => break,
        }
        n += 1;
    }
    n
}

fn put_u32(dst: &mut [u8], at: usize, mut v: u32) -> usize {
    let mut digits = [0u8; 10];
    let mut k = 0;
    loop {
        if let Some(d) = digits.get_mut(k) {
            *d = b'0' + (v % 10) as u8;
        }
        k += 1;
        v /= 10;
        if v == 0 || k == digits.len() {
            break;
        }
    }
    let mut n = at;
    while k > 0 {
        k -= 1;
        let d = digits.get(k).copied().unwrap_or(b'0');
        n = put(dst, n, &[d]);
    }
    n
}

/// Hold a refusal for `line`: sent as `<input>:<line>: error: <msg>`.
fn refuse(s: &mut State, line: u32, msg: &[u8]) {
    let input = s.input;
    let mut n = put(&mut s.diag, 0, input.get(..s.input_len).unwrap_or(&[]));
    if line > 0 {
        n = put(&mut s.diag, n, b":");
        n = put_u32(&mut s.diag, n, line);
    }
    n = put(&mut s.diag, n, b": error: ");
    n = put(&mut s.diag, n, msg);
    n = put(&mut s.diag, n, b"\n");
    s.diag_len = n;
    s.code = 1;
    s.sent = 0;
    s.phase = PH_WRITE;
}

fn close(s: &mut State) {
    let sys = unsafe { &*s.syscalls };
    unsafe {
        (sys.provider_call)(s.file, fs::CLOSE, ptr::null_mut(), 0, ptr::null_mut(), 0);
    }
    s.file = -1;
}

/// One step of reading the listing into `src`.
fn step_read(s: &mut State) {
    let sys = unsafe { &*s.syscalls };
    if s.file < 0 {
        if s.overlong != 0 {
            return refuse(s, 0, b"`input` is longer than the step takes");
        }
        if s.input_len == 0 {
            return refuse(s, 0, b"no input listing");
        }
        let mut path = [0u8; MAX_PATH + 1];
        put(&mut path, 0, s.input.get(..s.input_len).unwrap_or(&[]));
        let file = unsafe {
            (sys.provider_call)(
                -1,
                fs::OPEN,
                path.as_mut_ptr(),
                s.input_len,
                ptr::null_mut(),
                0,
            )
        };
        if pending(file) {
            return;
        }
        if file < 0 {
            return refuse(s, 0, b"cannot open the listing");
        }
        s.file = file;
        return;
    }
    if s.src_len >= SRC_BUF {
        let mut one = [0u8; 1];
        let n = unsafe {
            (sys.provider_call)(s.file, fs::READ, ptr::null_mut(), 0, one.as_mut_ptr(), 1)
        };
        if pending(n) {
            return;
        }
        close(s);
        if n > 0 {
            return refuse(
                s,
                0,
                b"the listing is larger than the 32768 bytes the step reads",
            );
        }
        if n < 0 {
            return refuse(s, 0, b"cannot read the listing");
        }
        s.phase = PH_ASM;
        return;
    }
    let room = (SRC_BUF - s.src_len).min(READ_CHUNK);
    let n = unsafe {
        (sys.provider_call)(
            s.file,
            fs::READ,
            ptr::null_mut(),
            0,
            s.src.as_mut_ptr().add(s.src_len),
            room,
        )
    };
    if n > 0 {
        s.src_len += n as usize;
    } else if n == 0 {
        close(s);
        s.phase = PH_ASM;
    } else if !pending(n) {
        close(s);
        refuse(s, 0, b"cannot read the listing");
    }
}

/// An fs answer that is not one yet: the provider steps this module again
/// when it has one.
fn pending(rc: i32) -> bool {
    rc == abi::kernel_abi::answer::RETRY || rc == abi::kernel_abi::answer::IN_PROGRESS
}

/// The opcode a statement's name assembles to.
fn opcode(name: &[u8]) -> Option<u8> {
    Some(match name {
        b"int" => 0x75,
        b"taken" => 0x74,
        b"rest" => 0x78,
        b"set" => 0x40,
        b"store" => 0x54,
        b"load" => 0x55,
        b"str" => 0x12,
        b"before" => 0x7C,
        b"after" => 0x7D,
        b"part" => 0x7E,
        b"hdr" => 0x7F,
        b"coalesce" => 0x80,
        b"cat" => 0x81,
        b"hex" => 0x82,
        b"drop" => 0x83,
        b"gate" => 0x84,
        b"finish" => 0x41,
        b"field" => 0x85,
        b"jsonat" => 0x86,
        b"jsondef" => 0x87,
        b"pctdec" => 0x88,
        b"partb" => 0x89,
        _ => return None,
    })
}

fn is_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\x0b' | b'\x0c')
}

/// A non-negative decimal integer no larger than `max`.
fn number(tok: &[u8], max: u32) -> Option<u32> {
    if tok.is_empty() {
        return None;
    }
    let mut v: u32 = 0;
    for &b in tok {
        if !b.is_ascii_digit() {
            return None;
        }
        v = v.checked_mul(10)?.checked_add((b - b'0') as u32)?;
    }
    if v > max {
        return None;
    }
    Some(v)
}

/// The character of a `'<c>'` token.
fn chr(tok: &[u8]) -> Option<u8> {
    match tok {
        [b'\'', c, b'\''] if c.is_ascii() => Some(*c),
        _ => None,
    }
}

fn hexval(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Assemble one statement (`toks`) onto `out` at `n`; the new length, or the
/// refusal.
fn statement(out: &mut [u8], mut n: usize, toks: &[&[u8]]) -> Result<usize, &'static [u8]> {
    let name = toks.first().copied().unwrap_or(&[]);
    let op = opcode(name).ok_or(b"unknown op" as &'static [u8])?;
    let arg = |i: usize| toks.get(i).copied();
    let need = |i: usize| arg(i).ok_or(b"missing operand" as &'static [u8]);
    let full = b"the program is larger than the step writes" as &'static [u8];
    let mut emit = |n: &mut usize, bytes: &[u8]| -> Result<(), &'static [u8]> {
        let m = put(out, *n, bytes);
        if m - *n != bytes.len() {
            return Err(full);
        }
        *n = m;
        Ok(())
    };
    emit(&mut n, &[op])?;
    match name {
        b"int" => {
            let w = number(need(1)?, 255).ok_or(b"bad width" as &'static [u8])?;
            let le = match arg(2) {
                None | Some(b"le") => 1,
                Some(_) => 0,
            };
            emit(&mut n, &[w as u8, le])?;
        }
        b"set" => {
            let f = number(need(1)?, u32::MAX).ok_or(b"bad field" as &'static [u8])?;
            emit(&mut n, &f.to_le_bytes())?;
        }
        b"store" | b"load" | b"cat" | b"field" => {
            let v = number(need(1)?, 255).ok_or(b"bad operand" as &'static [u8])?;
            emit(&mut n, &[v as u8])?;
        }
        b"drop" => {
            let v = number(need(1)?, 65535).ok_or(b"bad operand" as &'static [u8])?;
            emit(&mut n, &(v as u16).to_le_bytes())?;
        }
        b"str" | b"before" | b"after" | b"hdr" => {
            let tok = need(1)?;
            let body = match tok {
                [b'"', inner @ .., b'"'] if tok.len() >= 2 => inner,
                _ => return Err(b"expected a quoted literal"),
            };
            // The length goes first: reserve it, write the bytes, fill it in.
            let at = n;
            emit(&mut n, &[0, 0])?;
            let start = n;
            let mut i = 0;
            while i < body.len() {
                let b = body.get(i).copied().unwrap_or(0);
                let mut byte = b;
                if b == b'\\' {
                    i += 1;
                    let e = body
                        .get(i)
                        .copied()
                        .ok_or(b"a literal ends in a backslash" as &'static [u8])?;
                    byte = match e {
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        b'0' => 0,
                        b'a' => 0x07,
                        b'b' => 0x08,
                        b'f' => 0x0c,
                        b'v' => 0x0b,
                        b'\\' | b'"' | b'\'' => e,
                        b'x' => {
                            let hi = body.get(i + 1).copied().and_then(hexval);
                            let lo = body.get(i + 2).copied().and_then(hexval);
                            match (hi, lo) {
                                (Some(h), Some(l)) => {
                                    i += 2;
                                    (h << 4) | l
                                }
                                _ => return Err(b"bad \\x escape"),
                            }
                        }
                        // As Python's unicode_escape keeps it: both bytes.
                        _ => {
                            emit(&mut n, b"\\")?;
                            e
                        }
                    };
                }
                emit(&mut n, &[byte])?;
                i += 1;
            }
            let len = n - start;
            if len > 65535 {
                return Err(b"a literal is longer than 65535 bytes");
            }
            put(out, at, &(len as u16).to_le_bytes());
        }
        b"part" => {
            let c = chr(need(1)?).ok_or(b"expected a quoted character" as &'static [u8])?;
            let i = number(need(2)?, 255).ok_or(b"bad index" as &'static [u8])?;
            emit(&mut n, &[c, i as u8])?;
        }
        b"partb" => {
            let c = chr(need(1)?).ok_or(b"expected a quoted character" as &'static [u8])?;
            let o = chr(need(2)?).ok_or(b"expected a quoted character" as &'static [u8])?;
            let e = chr(need(3)?).ok_or(b"expected a quoted character" as &'static [u8])?;
            let i = number(need(4)?, 255).ok_or(b"bad index" as &'static [u8])?;
            emit(&mut n, &[c, o, e, i as u8])?;
        }
        _ => {}
    }
    Ok(n)
}

/// Split one statement into its tokens: a quoted literal, a quoted
/// character, or a run of non-space.
fn tokens<'a>(stmt: &'a [u8], toks: &mut [&'a [u8]; MAX_TOKENS]) -> Result<usize, &'static [u8]> {
    let mut count = 0;
    let mut i = 0;
    while i < stmt.len() {
        let b = stmt.get(i).copied().unwrap_or(b' ');
        if is_space(b) {
            i += 1;
            continue;
        }
        let start = i;
        if b == b'"' {
            i += 1;
            loop {
                match stmt.get(i).copied() {
                    None => return Err(b"an unterminated literal"),
                    Some(b'\\') => i += 2,
                    Some(b'"') => {
                        i += 1;
                        break;
                    }
                    Some(_) => i += 1,
                }
            }
        } else if b == b'\'' && stmt.get(i + 2).copied() == Some(b'\'') {
            i += 3;
        } else {
            while i < stmt.len() && !is_space(stmt.get(i).copied().unwrap_or(b' ')) {
                i += 1;
            }
        }
        let tok = stmt.get(start..i.min(stmt.len())).unwrap_or(&[]);
        match toks.get_mut(count) {
            Some(slot) => *slot = tok,
            None => return Err(b"too many operands"),
        }
        count += 1;
    }
    Ok(count)
}

fn step_asm(s: &mut State) {
    let src_len = s.src_len;
    let mut n = 0usize;
    let mut line_no = 0u32;
    let mut at = 0usize;
    while at < src_len {
        line_no += 1;
        let mut end = at;
        while end < src_len && !matches!(s.src.get(end).copied(), Some(b'\n') | Some(b'\r')) {
            end += 1;
        }
        let next = if s.src.get(end).copied() == Some(b'\r')
            && s.src.get(end + 1).copied() == Some(b'\n')
        {
            end + 2
        } else {
            end + 1
        };
        let line = s.src.get(at..end).unwrap_or(&[]);
        let code = match line.iter().position(|&b| b == b'#') {
            Some(h) => line.get(..h).unwrap_or(&[]),
            None => line,
        };
        for stmt in code.split(|&b| b == b';') {
            let mut toks: [&[u8]; MAX_TOKENS] = [&[]; MAX_TOKENS];
            let count = match tokens(stmt, &mut toks) {
                Ok(c) => c,
                Err(m) => return refuse(s, line_no, m),
            };
            if count == 0 {
                continue;
            }
            match statement(&mut s.out, n, toks.get(..count).unwrap_or(&[])) {
                Ok(m) => n = m,
                Err(m) => return refuse(s, line_no, m),
            }
        }
        at = next;
    }
    if n == 0 {
        return refuse(s, 0, b"the listing holds no statement");
    }
    s.out_len = n;
    s.code = 0;
    s.sent = 0;
    s.phase = PH_WRITE;
}

/// Write what is left of `buf`: `Ok(true)` once all of it has gone,
/// `Ok(false)` while the channel is full (its drain steps this module), or
/// the answer a chunk was refused with for good.
fn send(sys: &SyscallTable, chan: i32, buf: &[u8], sent: &mut usize) -> Result<bool, i32> {
    while *sent < buf.len() {
        let left = buf.len() - *sent;
        let w =
            unsafe { (sys.channel_write)(chan, buf.as_ptr().add(*sent), left.min(WRITE_CHUNK)) };
        if w == abi::kernel_abi::answer::RETRY || w == 0 {
            return Ok(false);
        }
        if w < 0 {
            return Err(w);
        }
        *sent += w as usize;
    }
    Ok(true)
}

// --- Module ABI ----------------------------------------------------------

/// # Safety
/// Kernel module-ABI entry point: `state` is the loader-owned instance block
/// of `state_size` bytes and `syscalls` the kernel's syscall table.
#[no_mangle]
#[link_section = ".text.module_new"]
pub unsafe extern "C" fn module_new(
    _in_chan: i32,
    out_chan: i32,
    _ctrl_chan: i32,
    params: *const u8,
    params_len: usize,
    state: *mut u8,
    state_size: usize,
    syscalls: *const c_void,
) -> i32 {
    if syscalls.is_null() || state.is_null() || state_size < core::mem::size_of::<State>() {
        return abi::kernel_abi::answer::INVALID;
    }
    // Only the header: the buffers are written before they are read.
    ptr::write_bytes(state, 0, core::mem::offset_of!(State, src));
    let s = &mut *(state as *mut State);
    s.syscalls = syscalls as *const SyscallTable;
    s.output = out_chan;
    s.diagnostics = dev_channel_port(&*s.syscalls, 1, 1);
    s.exit = dev_channel_port(&*s.syscalls, 1, 2);
    s.file = -1;
    if !params.is_null() && params_len >= 4 && *params == 0xFE && *params.add(1) == 0x01 {
        params_def::parse_tlv(s, params, params_len);
    } else {
        params_def::set_defaults(s);
    }
    s.phase = PH_READ;
    0
}

/// # Safety
/// `state` is the block `module_new` initialised.
#[no_mangle]
#[link_section = ".text.module_step"]
pub unsafe extern "C" fn module_step(state: *mut c_void) -> StepReturn {
    if state.is_null() {
        return StepReturn::Done;
    }
    let s = &mut *(state as *mut State);
    let sys = &*s.syscalls;
    // Each phase hands on to the next in the same step; the step ends when
    // one waits: on the fs provider (it steps the module when it answers)
    // or on a full output (its drain does).
    loop {
        let before = (s.phase, s.file, s.src_len, s.sent, s.exit_sent);
        match phase_step(s, sys) {
            Ok(true) => return StepReturn::Done,
            Ok(false) => {}
            Err(rc) => return StepReturn::error(rc),
        }
        if (s.phase, s.file, s.src_len, s.sent, s.exit_sent) == before {
            return StepReturn::Continue;
        }
    }
}

/// Run the current phase once: `Ok(true)` when the step is finished, or the
/// answer an output refused a chunk with for good.
unsafe fn phase_step(s: &mut State, sys: &SyscallTable) -> Result<bool, i32> {
    match s.phase {
        PH_READ => step_read(s),
        PH_ASM => step_asm(s),
        PH_WRITE => {
            let done = if s.code == 0 {
                s.output < 0
                    || send(
                        sys,
                        s.output,
                        s.out.get(..s.out_len).unwrap_or(&[]),
                        &mut s.sent,
                    )?
            } else if s.diagnostics >= 0 {
                send(
                    sys,
                    s.diagnostics,
                    s.diag.get(..s.diag_len).unwrap_or(&[]),
                    &mut s.sent,
                )?
            } else {
                dev_log(sys, 1, s.diag.as_ptr(), s.diag_len);
                true
            };
            if done {
                s.phase = PH_EXIT;
            }
        }
        PH_EXIT => {
            let code = s.code.to_le_bytes();
            if s.exit < 0 || send(sys, s.exit, &code, &mut s.exit_sent)? {
                s.phase = PH_DONE;
                return Ok(true);
            }
        }
        _ => return Ok(true),
    }
    Ok(false)
}

fluxor_rt::wasm_entry!();
