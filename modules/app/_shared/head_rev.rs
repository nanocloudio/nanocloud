// A key's store revision, by HEAD — its own fragment because both store
// halves need it: `store.rs` (the connectors' conditional writes) and
// `store_source` (the revision a verdict is conditional on), which carries its
// own store plumbing and does not include `store.rs`. The including module
// supplies `MAX_KEY`.
//
// It also carries [`Got`], the answer of every live read, because both halves
// read through it.

/// What a live storage read answered: the value, its absence, not yet, or
/// a refusal that is final.
///
/// The storage contract has one way to say "not yet": `storage.object`
/// lets `GET`, `HEAD` and `RANGE_GET` answer `RETRY` while the value is
/// not available yet (a board store whose device is busy with a write, or
/// a store still recovering), and `storage.namespace` providers answer
/// `LIST` and an initial-listing `SUBSCRIBE` the same way; a provider whose
/// single slot is taken answers `BUSY`, and the write path's `IN_PROGRESS`
/// is the same statement ([`not_yet`]). That is "ask again", never
/// "absent": a reader that folds it into absence answers NotFound for a key
/// it has just written.
///
/// Every other refusal is the provider's DECISION: `UNKNOWN_OP` (the op is not
/// served — a graph whose module lacks the contract), `DENIED`, `INVALID`,
/// `IO_FAILED`, … Asking again gets the same answer for ever, so it is never
/// waited on: it is [`Got::Refused`], which the caller answers as a failure
/// — never as absence, which would answer NotFound for a record that is
/// there. A `match` on a `Got` has to say what it does with each, which is
/// the point.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Got<T> {
    Found(T),
    /// Absent (`NOT_FOUND`), or refused for the reader's own reason (a
    /// value past its buffer, a malformed answer): decided, and not worth
    /// asking again this pass.
    Absent,
    /// The contract's "not yet" ([`not_yet`]): not decided. Asked again on a
    /// later step; nothing may be concluded from it.
    Pending,
    /// The store refused the read with this answer, and will again: decided,
    /// and neither absence nor a value. The caller fails what it was doing
    /// and answers that failure.
    Refused(i32),
}

impl<T> Got<T> {
    /// The value, `None` for every other answer: only for a caller that has
    /// already handled [`Got::Pending`] and [`Got::Refused`].
    pub fn found(self) -> Option<T> {
        match self {
            Got::Found(v) => Some(v),
            _ => None,
        }
    }
}

/// Whether `rc` is the storage contract's "not yet": `RETRY` (a read, a
/// listing or a subscription that cannot be answered yet), `IN_PROGRESS` (a
/// request taken and not yet decided) or `BUSY` (the provider's slot for
/// it is taken until an earlier request finishes). Each is asked again on a
/// later step; every other refusal is final.
pub fn not_yet(rc: i32) -> bool {
    rc == abi::kernel_abi::answer::RETRY
        || rc == abi::kernel_abi::answer::IN_PROGRESS
        || rc == abi::kernel_abi::answer::BUSY
}

/// A write's answer as the write paths branch on it. `IN_PROGRESS` is a
/// write taken and not yet decided; `BUSY` is a store whose write slot an
/// earlier write still holds, which took nothing. Both are asked again on a
/// later step with byte-identical arguments, so both are
/// [`WriteAnswer::Pending`](abi::contracts::storage::object::WriteAnswer).
pub fn busy_pending(
    answer: abi::contracts::storage::object::WriteAnswer,
) -> abi::contracts::storage::object::WriteAnswer {
    use abi::contracts::storage::object::WriteAnswer;
    match answer {
        WriteAnswer::Decided(abi::kernel_abi::answer::BUSY) => WriteAnswer::Pending,
        a => a,
    }
}

/// What a refused read means. Only the contract's absence — `NOT_FOUND`, an
/// absent key as storage.object answers it — is absence; the contract's "not yet" ([`not_yet`]) is asked
/// again; any other refusal is final ([`Got::Refused`]).
pub fn refused<T>(rc: i32) -> Got<T> {
    if rc == abi::kernel_abi::answer::NOT_FOUND {
        Got::Absent
    } else if not_yet(rc) {
        Got::Pending
    } else {
        Got::Refused(rc)
    }
}

/// How often one module says that the store refuses its reads.
pub const REFUSAL_SAY_MS: u64 = 10_000;

/// When this module last said a refused read, and how many refusals it has
/// kept quiet since. A module that meets a refusing store fails that pass,
/// and a reconciler runs its pass again on its next trigger, which may be
/// every step: saying each refusal would be a log storm, and saying none
/// hides a broken store behind passes that never succeed. Kept in the
/// module's state (all zero is a fresh one) because each pass is new.
pub struct ReadNag {
    pub said_ms: core::cell::Cell<u64>,
    pub said: core::cell::Cell<bool>,
    pub quiet: core::cell::Cell<u32>,
    /// The same, for a value past the reader's buffer: a module that reads
    /// such values whole on its heap meets one on every walk past it.
    pub past_ms: core::cell::Cell<u64>,
    pub past: core::cell::Cell<bool>,
    pub past_quiet: core::cell::Cell<u32>,
}

impl Default for ReadNag {
    fn default() -> Self {
        Self::new()
    }
}

impl ReadNag {
    pub const fn new() -> ReadNag {
        ReadNag {
            said_ms: core::cell::Cell::new(0),
            said: core::cell::Cell::new(false),
            quiet: core::cell::Cell::new(0),
            past_ms: core::cell::Cell::new(0),
            past: core::cell::Cell::new(false),
            past_quiet: core::cell::Cell::new(0),
        }
    }
}

/// Say a value past the reader's buffer — refused, never read cut — at
/// ERROR, with the module and the key, at most once per [`REFUSAL_SAY_MS`]
/// per module. A reader with a heap reads it whole next (store_stamped,
/// store_big) and meets one on every walk past it: said each time, that is
/// a log storm that slows every module of the process.
///
/// # Safety
///
/// `sys` is the syscall table the kernel handed this module.
pub unsafe fn say_past_buffer(sys: &SyscallTable, nag: &ReadNag, key: &[u8]) {
    let now = dev_millis(sys);
    if nag.past.get() && now.wrapping_sub(nag.past_ms.get()) < REFUSAL_SAY_MS {
        nag.past_quiet.set(nag.past_quiet.get().saturating_add(1));
        return;
    }
    let quiet = nag.past_quiet.get();
    nag.past.set(true);
    nag.past_ms.set(now);
    nag.past_quiet.set(0);
    let mut b = [0u8; 384];
    let mut n = 0usize;
    let mut put = |part: &[u8]| {
        for &c in part {
            if let Some(slot) = b.get_mut(n) {
                *slot = c;
                n += 1;
            }
        }
    };
    let mut d = [0u8; 20];
    put(b"[store] module=");
    let idx = dev_self_index(sys);
    if idx < 0 {
        put(b"-");
    }
    put(nag_digits(u64::from(idx.unsigned_abs()), &mut d));
    put(b" GET ");
    put(key);
    put(b": value larger than the reader's buffer - REFUSED, not truncated (read whole where this module has a heap; ");
    put(nag_digits(u64::from(quiet), &mut d));
    put(b" more since the last said)");
    dev_log(sys, 1, b.as_ptr(), n);
}

/// A read the store refused with `rc`, as [`refused`] classifies it. A
/// final refusal is said at ERROR — the module, the op, the key and the
/// answer — at most once per [`REFUSAL_SAY_MS`] per module; absence and the
/// contract's "not yet" are not refusals to say.
///
/// # Safety
///
/// `sys` is the syscall table the kernel handed this module.
pub unsafe fn refusal<T>(
    sys: &SyscallTable,
    nag: &ReadNag,
    op: &[u8],
    key: &[u8],
    rc: i32,
) -> Got<T> {
    let got = refused(rc);
    if matches!(got, Got::Refused(_)) {
        say_refused(sys, nag, op, key, rc);
    }
    got
}

/// A `RANGE_GET` of an open handle refused with `rc`: the contract's "not
/// yet" is [`Got::Pending`] (the handle is closed and the whole read asked
/// again later); anything else is [`Got::Refused`], said at ERROR — the
/// handle names a value, so not even `NOT_FOUND` is absence here.
///
/// # Safety
///
/// `sys` is the syscall table the kernel handed this module.
pub unsafe fn range_refused<T>(sys: &SyscallTable, nag: &ReadNag, key: &[u8], rc: i32) -> Got<T> {
    if not_yet(rc) {
        return Got::Pending;
    }
    say_refused(sys, nag, b"RANGE_GET", key, rc);
    Got::Refused(rc)
}

/// Say a read refused for good at ERROR, rate-limited by `nag`
/// ([`refusal`]).
///
/// # Safety
///
/// `sys` is the syscall table the kernel handed this module.
pub unsafe fn say_refused(sys: &SyscallTable, nag: &ReadNag, op: &[u8], key: &[u8], rc: i32) {
    let now = dev_millis(sys);
    if nag.said.get() && now.wrapping_sub(nag.said_ms.get()) < REFUSAL_SAY_MS {
        nag.quiet.set(nag.quiet.get().saturating_add(1));
        return;
    }
    let quiet = nag.quiet.get();
    nag.said.set(true);
    nag.said_ms.set(now);
    nag.quiet.set(0);
    let mut b = [0u8; 384];
    let mut n = 0usize;
    let mut put = |part: &[u8]| {
        for &c in part {
            if let Some(slot) = b.get_mut(n) {
                *slot = c;
                n += 1;
            }
        }
    };
    let mut d = [0u8; 20];
    put(b"[store] ERROR module=");
    let idx = dev_self_index(sys);
    if idx < 0 {
        put(b"-");
    }
    put(nag_digits(u64::from(idx.unsigned_abs()), &mut d));
    put(b" ");
    put(op);
    put(b" ");
    put(key);
    put(b" refused rc=");
    if rc < 0 {
        put(b"-");
    }
    put(nag_digits(u64::from(rc.unsigned_abs()), &mut d));
    put(b": final, NOT absent - what read it FAILS, and is not asked again (");
    put(nag_digits(u64::from(quiet), &mut d));
    put(b" more refused since the last said)");
    dev_log(sys, 1, b.as_ptr(), n);
}

/// `v` in decimal, written into the end of `d`.
fn nag_digits(mut v: u64, d: &mut [u8; 20]) -> &[u8] {
    let mut i = d.len();
    loop {
        i -= 1;
        if let Some(slot) = d.get_mut(i) {
            *slot = b'0' + (v % 10) as u8;
        }
        v /= 10;
        if v == 0 || i == 0 {
            break;
        }
    }
    d.get(i..).unwrap_or(&[])
}

/// storage.object HEAD — the key's current revision (the etag's first eight
/// bytes), [`Got::Absent`] when the key is absent (`NOT_FOUND`),
/// [`Got::Pending`] while the store cannot answer yet and [`Got::Refused`]
/// for any other refusal ([`refusal`]). The opcode is local because only a
/// conditional writer needs it, and the fragment's contract is that an
/// including module names only the opcodes every module shares.
///
/// # Safety
///
/// `sys` is the syscall table the kernel handed this module.
pub unsafe fn head_rev(sys: &SyscallTable, nag: &ReadNag, key: &[u8]) -> Got<u64> {
    const OBJ_HEAD: u32 = abi::registry::storage_object::HEAD;
    use abi::contracts::storage::object::{head, range};
    // The answer — `[size:u64][mtime:u64][ct_len:u8][ct][etag_len:u8][etag]`
    // and the Kept block — is written in place over the request, so the arg
    // is sized for the longest record the provider may keep.
    let mut arg = [0u8; head::ARG_LEN];
    if key.len() > MAX_KEY || head::encode_request(&mut arg, key).is_none() {
        return Got::Absent;
    }
    let n = (sys.provider_call)(
        -1,
        OBJ_HEAD,
        arg.as_mut_ptr(),
        arg.len(),
        core::ptr::null_mut(),
        0,
    );
    if n < 0 {
        return refusal(sys, nag, b"HEAD", key, n);
    }
    // A malformed record is decided, not worth asking again.
    let Some((_, _, etag, _)) = arg.get(..n as usize).and_then(range::decode_head) else {
        return Got::Absent;
    };
    if etag.len() < 8 {
        return Got::Absent;
    }
    let mut b = [0u8; 8];
    b.copy_from_slice(&etag[..8]);
    Got::Found(u64::from_le_bytes(b))
}
