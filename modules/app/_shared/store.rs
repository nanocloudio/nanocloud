// Shared no_std store + parsing helpers for nanocloud fmods — included via
// `include!("../_shared/store.rs")`.
//
// One implementation of the store plumbing, for every module that touches the
// store. A per-module copy is not free: this is a quarter of all module source
// in the repo, and a copied helper drifts silently — a mis-sized write buffer
// or a dropped LIST cursor loses data without erroring.
//
// Only helpers with a SINGLE implementation across the repo live here. A module
// whose variant is deliberately different keeps its own copy, so that the
// divergence stays visible instead of being flattened into a shared default
// that would quietly break it.
//
// The including module must define the opcodes and bounds these helpers name:
// `MAX_KEY`, `MAX_VALUE`, `OBJ_GET`, `OBJ_PUT`, `OBJ_RANGE_GET`, `OBJ_CLOSE`,
// `OBJ_DELETE` and `NS_LIST`. The subscription helpers take their opcodes and
// layouts from the SDK (`namespace::{subscribe, changes}`).
//
// The object and namespace helpers reach the store through a [`Store`]: the
// syscall table, and — while a module serves a record — that record's
// [`Journal`]. A storage write may answer `IN_PROGRESS`: taken, not yet
// decided. The record is then held and served again next step, and the
// journal answers that serve's calls as the first serve saw them, up to the
// pending write, which is asked again exactly as it was first asked. So a
// write is never made twice and a serve never sees its own write half-way.
//
// A storage READ may answer the contract's "not yet" (`RETRY`, or `BUSY`
// from a provider whose slot is taken: [`not_yet`]) — the board's store
// answers it while its device is busy with a write. That is never absence.
// In a serve it holds the record exactly as a pending write does: the read
// is not recorded, every later call of the serve answers without reaching
// the store, and the next serve replays what was recorded and asks that
// read again. Outside a serve the [`Store`] remembers it
// ([`Store::waiting`]): every later call through it answers without
// reaching the store, and the caller drops the pass and runs it again on a
// later step.
//
// Any OTHER refusal but the contract's absence (`NOT_FOUND`) is the
// provider's decision — `UNKNOWN_OP` from a graph
// whose module lacks the contract, `DENIED`, `INVALID`, `IO_FAILED` — and asking
// again gets it again for ever. It is never waited on: the [`Store`]
// remembers it ([`Store::refusal`]), every later call of the pass answers
// without reaching the store, every write the pass would make is refused
// unasked (nothing is written on what a refused read let it conclude), and
// the caller answers the failure — a serve its record, with an error,
// never a record held for a read that will not be answered. It is said at
// ERROR, at most once per `REFUSAL_SAY_MS` per module (its [`ReadNag`]).
// The `*_live` readers answer a [`Got`], whose `Pending` and `Refused` a
// caller has to handle.
//
// A VALUE PAST THE JOURNAL. The journal holds 16 KiB; an object the API
// keeps may be 1.5 MiB. Its bytes are never recorded — only what tells the
// replay it saw the same object:
//   * A whole read ([`read_whole`]) records the value's length, the
//     revision its read handle observed and a 64-bit digest of its bytes.
//     The replay reads it live again and checks all three; any difference
//     is DIVERGENCE (the journal breaks, its writes are refused unasked) —
//     never a different object silently handed to a serve replaying the
//     first.
//   * A serve's own write can move the key it read before the replay
//     reads it again (taken, applied, decided only when asked again), so
//     before a write is first asked, any key this serve read whole and is
//     about to write is read once more and KEPT on the heap, checked
//     against its record: the replay hands out the kept bytes, not the
//     store's. A pre-image that cannot be kept (no heap) is not kept, and
//     the replay detects the moved key as divergence.
//   * A write whose value does not fit the journal records its length and
//     digest instead of its bytes; the replay must build the same value
//     (checked) and asks again with it. The provider identifies a write by
//     its bytes, not their address (`storage.object`'s "ask again with
//     byte-identical arguments"), so it is the same write: never made
//     twice. A different value is divergence, refused unasked. A serve
//     building a large value reads its clock ([`mono_millis`],
//     [`now_millis`], [`drawn_bytes`]) and its randomness ([`rand_fill`])
//     through the journal, so its replay builds the same bytes.
//
// ALL of them, even the ones that module never calls: the reference here is
// lexical, so a const that looks dead to `dead_code` is still what makes this
// file compile. Deleting one because the compiler called it unused is a build
// break, not a cleanup.

pub use abi::contracts::storage::object::{write_answer, WriteAnswer};

pub fn append(dst: &mut [u8], at: usize, src: &[u8]) -> usize {
    let n = src.len().min(dst.len().saturating_sub(at));
    dst[at..at + n].copy_from_slice(&src[..n]);
    at + n
}

pub fn last_seg(key: &[u8]) -> &[u8] {
    match key.iter().rposition(|&b| b == b'/') {
        Some(i) => &key[i + 1..],
        None => key,
    }
}

// ── The store a serve reaches ─────────────────────────────────────────────

/// Calls one record's serve may record.
const JOURNAL_CALLS: usize = 96;
/// Bytes the recorded answers of one serve may hold: what its reads
/// returned, and a pending write's key and value.
const JOURNAL_BYTES: usize = 16 * 1024;

const J_EXISTS: u8 = 1;
const J_GET: u8 = 2;
const J_WHOLE: u8 = 3;
const J_HEAD: u8 = 4;
const J_LIST: u8 = 5;
const J_WRITE: u8 = 6;
const J_TIME: u8 = 7;
const J_GETREV: u8 = 8;
const J_MONO: u8 = 9;
const J_RAND: u8 = 10;
const J_DRAWN: u8 = 11;

/// A whole read's record: `[revision:u64][digest:u64]`, its length the
/// call's answer.
const J_WHOLE_REC: usize = 16;
/// A recorded pending write: `[flags][pre][rev:u64][key_len:u16][key]`,
/// then its value, or (`W_DIGEST`) `[len:u64][digest:u64]` of it.
const W_PUT: u8 = 1;
const W_DIGEST: u8 = 2;
/// Pre-images one serve keeps on the heap (a whole read of a key the
/// serve then writes).
const JOURNAL_KEPT: usize = 4;

/// A write's recorded answer while it is undecided.
const J_PENDING: i64 = i64::MIN;

/// One call a serve made and what it answered.
#[derive(Clone, Copy)]
pub struct JCall {
    pub kind: u8,
    /// FNV-1a of the key the call named, to tell a serve that has taken
    /// another path from the one recorded.
    pub key: u32,
    pub rc: i64,
    pub off: u32,
    pub len: u32,
}

/// The store calls of the record a module is serving, in the order its
/// serve made them. Reset when a record is taken; kept while it is held.
pub struct Journal {
    pub calls: [JCall; JOURNAL_CALLS],
    pub bytes: [u8; JOURNAL_BYTES],
    /// Calls recorded, and calls this serve has made so far.
    pub n: u16,
    pub at: u16,
    pub used: u32,
    /// A write of this serve is undecided, or a read answered `RETRY`:
    /// every later call of the serve answers without reaching the store,
    /// and the record is held.
    pub stalled: bool,
    /// The serve outgrew the journal, or took another path than the one
    /// recorded: it cannot be served again faithfully, so it makes no
    /// further write and its record is answered as refused.
    pub broken: bool,
    /// A read of this serve was refused for good (an answer that is neither
    /// absence nor "not yet"; 0: none): the serve makes no further call,
    /// its writes are refused unasked, and its record is answered as
    /// failed — never held for an answer that will not come.
    pub refused: i32,
    /// The serving module's refused reads, said rate-limited. Not reset with
    /// the record: the limit is the module's, across records.
    pub nag: ReadNag,
    /// The table the kept pre-images are freed through (set by
    /// [`Store::serving`]).
    pub sys: *const SyscallTable,
    /// Pre-images kept for the replay: `(call, bytes, length)`, the call a
    /// whole read recorded; null when free.
    pub kept: [(u16, *mut u8, u32); JOURNAL_KEPT],
}

impl Journal {
    /// A journal in module state, before its first record: nothing kept.
    /// A module calls it once, in `module_new` (its state is not assumed
    /// zeroed).
    pub fn init(&mut self) {
        self.sys = core::ptr::null();
        self.kept = [(0, core::ptr::null_mut(), 0); JOURNAL_KEPT];
        self.reset();
    }

    /// A journal for a record just taken.
    pub fn reset(&mut self) {
        self.settle();
        self.n = 0;
        self.at = 0;
        self.used = 0;
        self.stalled = false;
        self.broken = false;
        self.refused = 0;
    }

    /// A serve of the held record begins: its calls replay from the first.
    pub fn begin(&mut self) {
        self.at = 0;
        self.stalled = false;
    }

    /// Whether this serve's record must be held (a write is undecided, or
    /// a read has to be asked again).
    pub fn held(&self) -> bool {
        self.stalled && !self.broken && self.refused == 0
    }

    /// The answer a read of this serve was refused with for good, if one
    /// was: its record is answered as failed.
    pub fn refusal(&self) -> Option<i32> {
        (self.refused != 0).then_some(self.refused)
    }

    /// The recorded call this one replays, if any: `Err` when the serve
    /// has gone another way than the record.
    fn replay(&mut self, kind: u8, key: u32) -> Result<Option<JCall>, ()> {
        if (self.at as usize) >= self.n as usize {
            return Ok(None);
        }
        let c = self.calls[self.at as usize];
        if c.kind != kind || c.key != key {
            self.broken = true;
            return Err(());
        }
        self.at += 1;
        Ok(Some(c))
    }

    /// Record a live call and its answer, with `data` kept; false when
    /// there is no room (the journal is then broken).
    pub fn record(&mut self, kind: u8, key: u32, rc: i64, data: &[&[u8]]) -> bool {
        let len: usize = data.iter().map(|d| d.len()).sum();
        if self.n as usize >= JOURNAL_CALLS || self.used as usize + len > JOURNAL_BYTES {
            self.broken = true;
            return false;
        }
        let off = self.used as usize;
        let mut at = off;
        for d in data {
            self.bytes[at..at + d.len()].copy_from_slice(d);
            at += d.len();
        }
        self.calls[self.n as usize] = JCall {
            kind,
            key,
            rc,
            off: off as u32,
            len: len as u32,
        };
        self.n += 1;
        self.at = self.n;
        self.used = at as u32;
        true
    }

    pub fn data(&self, c: &JCall) -> &[u8] {
        self.bytes
            .get(c.off as usize..(c.off + c.len) as usize)
            .unwrap_or(&[])
    }

    /// The record's pre-images freed: its serve is answered (or a new
    /// record taken). A module calls it once a serve is not held.
    pub fn settle(&mut self) {
        for k in self.kept.iter_mut() {
            if !k.1.is_null() {
                // SAFETY: allocated through this table when kept.
                if let Some(sys) = unsafe { self.sys.as_ref() } {
                    unsafe { heap_free(sys, k.1) };
                }
            }
            *k = (0, core::ptr::null_mut(), 0);
        }
    }

    /// The pre-image kept for call `at`.
    fn kept_at(&self, at: u16) -> Option<(*mut u8, usize)> {
        self.kept
            .iter()
            .find(|k| !k.1.is_null() && k.0 == at)
            .map(|k| (k.1, k.2 as usize))
    }

    /// Keep `p` (`n` bytes on the heap, now the journal's) as call `at`'s
    /// pre-image; false (the caller frees it) when every slot is taken.
    pub fn keep(&mut self, at: u16, p: *mut u8, n: usize) -> bool {
        match self.kept.iter_mut().find(|k| k.1.is_null()) {
            Some(k) => {
                *k = (at, p, n as u32);
                true
            }
            None => false,
        }
    }

    /// Whether a call must answer without reaching the store.
    pub fn silent(&self) -> bool {
        self.stalled || self.broken || self.refused != 0
    }
}

/// The store a module reaches: the syscall table, and the journal of the
/// record it is serving (none outside a serve).
///
/// One `Store` is one pass: a caller outside a serve makes a new one each
/// step, and once a read through it has answered `RETRY` it is
/// [`waiting`](Store::waiting) for the rest of the pass — or, once one was
/// refused for good, [`refused`](Store::refusal).
pub struct Store {
    pub sys: *const SyscallTable,
    pub j: *mut Journal,
    /// Where this module's refused reads are counted ([`ReadNag`]): the
    /// journal's in a serve, the module state's outside one.
    pub nag: *const ReadNag,
    /// A read of this pass answered `RETRY`.
    pub waited: core::cell::Cell<bool>,
    /// A read of this pass was refused for good: its answer (0: none).
    pub refused: core::cell::Cell<i32>,
}

impl core::ops::Deref for Store {
    type Target = SyscallTable;
    fn deref(&self) -> &SyscallTable {
        // SAFETY: built from a live `&SyscallTable`.
        unsafe { &*self.sys }
    }
}

impl Store {
    /// The store without a journal: every call goes to it. `nag` is the
    /// module state's: it outlives the pass.
    pub fn plain(sys: &SyscallTable, nag: &ReadNag) -> Store {
        Store {
            sys,
            j: core::ptr::null_mut(),
            nag,
            waited: core::cell::Cell::new(false),
            refused: core::cell::Cell::new(0),
        }
    }

    /// The store as the record `j` journals sees it.
    pub fn serving(sys: &SyscallTable, j: &mut Journal) -> Store {
        let nag: *const ReadNag = &j.nag;
        j.sys = sys;
        Store {
            sys,
            j,
            nag,
            waited: core::cell::Cell::new(false),
            refused: core::cell::Cell::new(0),
        }
    }

    pub fn table(&self) -> &SyscallTable {
        self
    }

    pub fn nag(&self) -> &ReadNag {
        // SAFETY: the module state or journal it came from outlives the
        // `Store`.
        unsafe { &*self.nag }
    }

    /// Whether this pass has to be run again on a later step, deciding
    /// nothing now: a read answered `RETRY`, or (in a serve) a write is
    /// undecided. A pass refused for good ([`refusal`](Store::refusal)) is
    /// not waiting: it has failed. What the pass read since is not the store's answer —
    /// a read answers absent, a walk ends, a write answers `Pending` — so a
    /// caller that sees this drops what it concluded.
    pub fn waiting(&self) -> bool {
        // SAFETY: the journal, when there is one, outlives the `Store`.
        self.waited.get() || unsafe { self.j.as_ref() }.is_some_and(|j| j.held())
    }

    /// A read answered the contract's "not yet": the pass waits, and in a
    /// serve the record is held.
    ///
    /// # Safety
    ///
    /// The store's journal, when set, outlives the call.
    pub unsafe fn wait(&self) {
        self.waited.set(true);
        if let Some(j) = self.j.as_mut() {
            j.stalled = true;
        }
    }

    /// A read was refused for good with `rc`: the pass FAILS. Nothing more
    /// of it reaches the store, its writes are refused unasked, and in a
    /// serve the record is answered as failed, not held. The first refusal
    /// is the one kept.
    ///
    /// # Safety
    ///
    /// The store's journal, when set, outlives the call.
    pub unsafe fn refuse(&self, rc: i32) {
        if self.refused.get() == 0 {
            self.refused.set(rc);
        }
        if let Some(j) = self.j.as_mut() {
            if j.refused == 0 {
                j.refused = rc;
            }
        }
    }

    /// The answer a read of this pass was refused with for good, if one
    /// was. A caller that sees it answers a failure — never what the pass
    /// concluded, since every read after it answered without the store
    /// (absent, a walk ended short) and every write was refused.
    pub fn refusal(&self) -> Option<i32> {
        let r = self.refused.get();
        if r != 0 {
            return Some(r);
        }
        // SAFETY: the journal, when there is one, outlives the `Store`.
        unsafe { self.j.as_ref() }.and_then(Journal::refusal)
    }

    /// Whether nothing may be concluded from this pass's reads: it is
    /// [`waiting`](Store::waiting) (run it again later) or
    /// [`refused`](Store::refusal) (it has failed). A read that answered
    /// "nothing" in it is neither absence nor an empty listing.
    pub fn stopped(&self) -> bool {
        self.waiting() || self.refusal().is_some()
    }

    /// Whether a call must answer without reaching the store.
    ///
    /// # Safety
    ///
    /// The store's journal, when set, outlives the call.
    pub unsafe fn silent(&self) -> bool {
        self.waited.get() || self.refused.get() != 0 || self.j.as_ref().is_some_and(|j| j.silent())
    }
}

/// FNV-1a over `key`.
pub fn key_hash(key: &[u8]) -> u32 {
    let mut h = 0x811c_9dc5u32;
    for &b in key {
        h = (h ^ u32::from(b)).wrapping_mul(0x0100_0193);
    }
    h
}

/// The wall clock (Unix ms), as the serve first saw it.
///
/// # Safety
///
/// `sys` is a pass's [`Store`]: its syscall table is the one the kernel handed this module, and its journal and nag, when set, outlive the call.
pub unsafe fn now_millis(sys: &Store) -> u64 {
    if let Some(j) = sys.j.as_mut() {
        if j.silent() {
            return 0;
        }
        if let Ok(Some(c)) = j.replay(J_TIME, 0) {
            return c.rc as u64;
        }
        let t = dev_unix_millis(sys.table());
        j.record(J_TIME, 0, t as i64, &[]);
        return t;
    }
    dev_unix_millis(sys.table())
}

/// The monotonic clock (ms), as the serve first saw it: a value built from
/// it (a tomb's deadline) is built the same on the replay.
///
/// # Safety
///
/// `sys` is a pass's [`Store`]: its syscall table is the one the kernel handed this module, and its journal and nag, when set, outlive the call.
pub unsafe fn mono_millis(sys: &Store) -> u64 {
    if let Some(j) = sys.j.as_mut() {
        if j.silent() {
            return 0;
        }
        if let Ok(Some(c)) = j.replay(J_MONO, 0) {
            return c.rc as u64;
        }
        let t = dev_millis(sys.table());
        j.record(J_MONO, 0, t as i64, &[]);
        return t;
    }
    dev_millis(sys.table())
}

/// Random bytes into `buf` (the platform's CSPRNG), as the serve first drew
/// them: a value built from them (a uid, a generated name) is built the
/// same on the replay. Zeros while the serve is silent.
///
/// # Safety
///
/// `sys` is a pass's [`Store`]: its syscall table is the one the kernel handed this module, and its journal and nag, when set, outlive the call.
pub unsafe fn rand_fill(sys: &Store, buf: &mut [u8]) {
    for b in buf.iter_mut() {
        *b = 0;
    }
    if let Some(j) = sys.j.as_mut() {
        if j.silent() {
            return;
        }
        if let Ok(Some(c)) = j.replay(J_RAND, buf.len() as u32) {
            for (d, s) in buf.iter_mut().zip(j.data(&c)) {
                *d = *s;
            }
            return;
        }
        dev_csprng_fill(sys.table(), buf.as_mut_ptr(), buf.len());
        j.record(J_RAND, buf.len() as u32, 0, &[buf]);
        return;
    }
    dev_csprng_fill(sys.table(), buf.as_mut_ptr(), buf.len());
}

/// Bytes the serve draws from outside the store (a moment, a clock reading
/// rendered), as the serve first drew them: `fill` writes them into `out`
/// and answers their length; the replay answers the recorded bytes and does
/// not call it. Empty while the serve is silent.
///
/// # Safety
///
/// `sys` is a pass's [`Store`]: its syscall table is the one the kernel handed this module, and its journal and nag, when set, outlive the call.
pub unsafe fn drawn_bytes(
    sys: &Store,
    out: &mut [u8],
    fill: impl FnOnce(&mut [u8]) -> usize,
) -> usize {
    if let Some(j) = sys.j.as_mut() {
        if j.silent() {
            return 0;
        }
        if let Ok(Some(c)) = j.replay(J_DRAWN, 0) {
            let d = j.data(&c);
            let n = d.len().min(out.len());
            for (o, s) in out.iter_mut().zip(d.iter()) {
                *o = *s;
            }
            return n;
        }
        let n = fill(out).min(out.len());
        j.record(J_DRAWN, 0, 0, &[out.get(..n).unwrap_or(&[])]);
        return n;
    }
    fill(out).min(out.len())
}

/// 64-bit FNV-1a over `v`: what a whole read or a large write records in
/// place of its bytes.
fn value_digest(v: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for &b in v {
        h = (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
    }
    h
}

/// True iff `key` currently exists (open+close a GET handle).
/// False when absent — or when the pass is [`waiting`](Store::waiting) or
/// [`refused`](Store::refusal), which the caller checks before acting on
/// it.
///
/// # Safety
///
/// `sys` is a pass's [`Store`]: its syscall table is the one the kernel handed this module, and its journal and nag, when set, outlive the call.
pub unsafe fn exists(sys: &Store, key: &[u8]) -> bool {
    let kh = key_hash(key);
    if sys.silent() {
        return false;
    }
    if let Some(j) = sys.j.as_mut() {
        match j.replay(J_EXISTS, kh) {
            Ok(Some(c)) => return c.rc != 0,
            Ok(None) => {}
            Err(()) => return false,
        }
    }
    let found = match exists_live(sys.table(), sys.nag(), key) {
        Got::Pending => {
            sys.wait();
            return false;
        }
        Got::Refused(rc) => {
            sys.refuse(rc);
            return false;
        }
        Got::Found(()) => true,
        Got::Absent => false,
    };
    if let Some(j) = sys.j.as_mut() {
        j.record(J_EXISTS, kh, i64::from(found), &[]);
    }
    found
}

unsafe fn exists_live(sys: &SyscallTable, nag: &ReadNag, key: &[u8]) -> Got<()> {
    if key.len() > MAX_KEY {
        return Got::Absent;
    }
    let h = obj_get(sys, key);
    if h < 0 {
        return refusal(sys, nag, b"GET", key, h);
    }
    obj_close(sys, h);
    Got::Found(())
}

/// storage.object GET of `key` (`object::key` is its record): the read
/// handle, or the provider's answer.
///
/// # Safety
///
/// `sys` is the syscall table the kernel handed this module.
pub unsafe fn obj_get(sys: &SyscallTable, key: &[u8]) -> i32 {
    let mut arg = [0u8; MAX_KEY + 2];
    let Some(n) = abi::contracts::storage::object::key::encode(&mut arg, key) else {
        return abi::kernel_abi::answer::INVALID;
    };
    (sys.provider_call)(-1, OBJ_GET, arg.as_mut_ptr(), n, core::ptr::null_mut(), 0)
}

/// storage.object RANGE_GET on read handle `h`: up to `len` bytes from
/// `offset` into `dst`. The bytes read, or the provider's answer.
///
/// # Safety
///
/// `sys` is the syscall table the kernel handed this module, and `dst` is valid for writes of `len` bytes.
pub unsafe fn obj_range(sys: &SyscallTable, h: i32, offset: u64, dst: *mut u8, len: usize) -> i32 {
    let mut arg = abi::contracts::storage::object::range_get::encode(offset);
    (sys.provider_call)(h, OBJ_RANGE_GET, arg.as_mut_ptr(), arg.len(), dst, len)
}

/// storage.object CLOSE of read handle `h`.
///
/// # Safety
///
/// `sys` is the syscall table the kernel handed this module.
pub unsafe fn obj_close(sys: &SyscallTable, h: i32) {
    (sys.provider_call)(
        h,
        OBJ_CLOSE,
        core::ptr::null_mut(),
        0,
        core::ptr::null_mut(),
        0,
    );
}

/// storage.object GET+RANGE_GET+CLOSE — read `key` into `dst`. Returns
/// length; `None` when absent — or when the pass is
/// [`waiting`](Store::waiting) or [`refused`](Store::refusal), which the
/// caller checks before acting on it.
///
/// # Safety
///
/// `sys` is a pass's [`Store`]: its syscall table is the one the kernel handed this module, and its journal and nag, when set, outlive the call.
pub unsafe fn get_value(sys: &Store, key: &[u8], dst: &mut [u8]) -> Option<usize> {
    let kh = key_hash(key);
    if sys.silent() {
        return None;
    }
    if let Some(j) = sys.j.as_mut() {
        match j.replay(J_GET, kh) {
            Ok(Some(c)) => {
                if c.rc < 0 {
                    return None;
                }
                let d = j.data(&c);
                let n = d.len().min(dst.len());
                dst[..n].copy_from_slice(&d[..n]);
                return Some(n);
            }
            Ok(None) => {}
            Err(()) => return None,
        }
    }
    let got = match get_value_live(sys.table(), sys.nag(), key, dst) {
        Got::Pending => {
            sys.wait();
            return None;
        }
        Got::Refused(rc) => {
            sys.refuse(rc);
            return None;
        }
        Got::Found(n) => Some(n),
        Got::Absent => None,
    };
    if let Some(j) = sys.j.as_mut() {
        match got {
            Some(n) => j.record(J_GET, kh, n as i64, &[&dst[..n]]),
            None => j.record(J_GET, kh, -1, &[]),
        };
    }
    got
}

/// # Safety
///
/// `sys` is the syscall table the kernel handed this module.
pub unsafe fn get_value_live(
    sys: &SyscallTable,
    nag: &ReadNag,
    key: &[u8],
    dst: &mut [u8],
) -> Got<usize> {
    match get_live(sys, nag, key, dst, false) {
        Got::Found((n, _)) => Got::Found(n),
        Got::Absent => Got::Absent,
        Got::Pending => Got::Pending,
        Got::Refused(rc) => Got::Refused(rc),
    }
}

/// storage.object GET, with the revision of the value read: the value and
/// its revision come from ONE read (the read handle's fence), so a
/// conditional write on that revision is conditional on exactly this
/// value — a separate HEAD may answer for another one, or (a board's store
/// whose device made the HEAD wait) answer nothing at all. `None` when
/// absent — or when the pass is [`waiting`](Store::waiting) or
/// [`refused`](Store::refusal), which the caller checks before acting on
/// it. The revision is 0 when the provider
/// gives the handle no fence.
///
/// # Safety
///
/// `sys` is a pass's [`Store`]: its syscall table is the one the kernel handed this module, and its journal and nag, when set, outlive the call.
pub unsafe fn get_value_rev(sys: &Store, key: &[u8], dst: &mut [u8]) -> Option<(usize, u64)> {
    let kh = key_hash(key);
    if sys.silent() {
        return None;
    }
    if let Some(j) = sys.j.as_mut() {
        match j.replay(J_GETREV, kh) {
            Ok(Some(c)) => {
                if c.rc < 0 {
                    return None;
                }
                let d = j.data(&c);
                let rev = u64::from_le_bytes(d.get(..8)?.try_into().ok()?);
                let v = d.get(8..)?;
                let n = v.len().min(dst.len());
                dst[..n].copy_from_slice(&v[..n]);
                return Some((n, rev));
            }
            Ok(None) => {}
            Err(()) => return None,
        }
    }
    let got = match get_live(sys.table(), sys.nag(), key, dst, true) {
        Got::Pending => {
            sys.wait();
            return None;
        }
        Got::Refused(rc) => {
            sys.refuse(rc);
            return None;
        }
        Got::Found(v) => Some(v),
        Got::Absent => None,
    };
    if let Some(j) = sys.j.as_mut() {
        match got {
            Some((n, rev)) => j.record(J_GETREV, kh, n as i64, &[&rev.to_le_bytes(), &dst[..n]]),
            None => j.record(J_GETREV, kh, -1, &[]),
        };
    }
    got
}

/// The revision a read handle observed (its `ViewConsistent` /
/// `RevisionMonotone` fence), 0 when the provider gives none.
///
/// `storage.object` requires a fence on a GET handle, so 0 here means the
/// provider is not keeping the contract — and 0 is a revision no PRE_ETAG
/// write can ever match, which turns the violation into a controller that
/// re-asserts a refused write forever and says nothing. So the refusal is
/// said out loud, and 0 is never a precondition.
unsafe fn handle_rev(sys: &SyscallTable, h: i32) -> u64 {
    use abi::fence::{Fence, QUERY_OP, WIRE_MAX_LEN};
    let mut f = [0u8; WIRE_MAX_LEN];
    let n = (sys.provider_call)(
        h,
        QUERY_OP,
        f.as_mut_ptr(),
        f.len(),
        core::ptr::null_mut(),
        0,
    );
    if n <= 0 {
        let m = b"[store] ERROR the store answered no fence on a read handle: storage.object requires one, and no conditional write can be made without it";
        dev_log(sys, 1, m.as_ptr(), m.len());
        return 0;
    }
    match Fence::decode(f.get(..n as usize).unwrap_or(&[])) {
        Some((Fence::ViewConsistent { revision, .. }, _))
        | Some((Fence::RevisionMonotone { revision, .. }, _)) => revision,
        _ => 0,
    }
}

/// The live GET behind [`get_value_live`] and [`get_value_rev`]: the
/// value's length and, when `want_rev`, its revision ([`handle_rev`]).
unsafe fn get_live(
    sys: &SyscallTable,
    nag: &ReadNag,
    key: &[u8],
    dst: &mut [u8],
    want_rev: bool,
) -> Got<(usize, u64)> {
    if key.len() > MAX_KEY {
        return Got::Absent;
    }
    let h = obj_get(sys, key);
    if h < 0 {
        return refusal(sys, nag, b"GET", key, h);
    }
    let rev = if want_rev { handle_rev(sys, h) } else { 0 };
    let n = obj_range(sys, h, 0, dst.as_mut_ptr(), dst.len());
    // A value the caller's buffer cannot hold is REFUSED, not returned as a
    // prefix of itself. `RANGE_GET` reports bytes copied, so a full buffer is
    // ambiguous; one more byte past it settles it. A truncated read of a
    // compact record silently drops its trailing fields — a sandbox spec that
    // loses `;phase=start` is created and never started — so the check belongs
    // here, for every reader, rather than in each buffer's size.
    let mut truncated = false;
    // A range the provider cannot serve yet: the handle is closed and the
    // whole read asked again later (a GET answers from the key as it then
    // is, so nothing is lost by opening it again). A range refused for good
    // fails the read. Neither is absence: the handle is open.
    let mut wait = n < 0;
    let mut rc = n;
    if n >= 0 && n as usize == dst.len() {
        let mut probe = [0u8; 1];
        let pr = obj_range(sys, h, dst.len() as u64, probe.as_mut_ptr(), probe.len());
        if pr > 0 {
            truncated = true;
        }
        if pr < 0 {
            wait = true;
            rc = pr;
        }
    }
    obj_close(sys, h);
    if wait {
        return range_refused(sys, nag, key, rc);
    }
    if truncated {
        say_past_buffer(sys, nag, key);
        return Got::Absent;
    }
    Got::Found((n as usize, rev))
}

/// A value too large for a caller's fixed buffer, read WHOLE onto this
/// module's heap (the buffer doubled as it fills, up to `max`). `None` when
/// absent, past `max`, or the module has no heap (or it is exhausted) — or
/// when the pass is [`waiting`](Store::waiting) or
/// [`refused`](Store::refusal). The caller frees it with `heap_free`.
///
/// In a serve the journal records its length, revision and digest, never
/// its bytes: the replay hands out the pre-image kept for it (a key the
/// serve wrote, [`keep_pre_images`]) or reads it live again, and a read
/// that is not the one recorded breaks the journal (divergence).
///
/// # Safety
///
/// `sys` is a pass's [`Store`]: its syscall table is the one the kernel handed this module, and its journal and nag, when set, outlive the call. What it returns is on this module's heap, the caller's to free with `heap_free`.
pub unsafe fn read_whole(sys: &Store, key: &[u8], max: usize) -> Option<(*mut u8, usize)> {
    let kh = key_hash(key);
    if sys.silent() {
        return None;
    }
    if let Some(j) = sys.j.as_mut() {
        match j.replay(J_WHOLE, kh) {
            Ok(Some(c)) => {
                if c.rc < 0 {
                    return None;
                }
                let at = j.at - 1;
                if let Some((kp, kn)) = j.kept_at(at) {
                    // The caller frees what it is handed: a copy.
                    let p = heap_alloc(sys.table(), kn.max(1) as u32);
                    if p.is_null() {
                        j.broken = true;
                        return None;
                    }
                    core::ptr::copy_nonoverlapping(kp, p, kn);
                    return Some((p, kn));
                }
                let d = j.data(&c);
                let rec = whole_rec(d);
                return match read_whole_rev_live(sys.table(), sys.nag(), key, max) {
                    Got::Pending => {
                        sys.wait();
                        None
                    }
                    Got::Refused(rc) => {
                        sys.refuse(rc);
                        None
                    }
                    Got::Found((p, n, rev)) if whole_same(rec, c.rc, p, n, rev) => Some((p, n)),
                    got => {
                        if let Got::Found((p, _, _)) = got {
                            heap_free(sys.table(), p);
                        }
                        j.broken = true;
                        let m = b"[store] a whole read replayed as another object - the serve DIVERGED, its writes refused";
                        dev_log(sys.table(), 1, m.as_ptr(), m.len());
                        None
                    }
                };
            }
            Ok(None) => {}
            Err(()) => return None,
        }
    }
    let got = match read_whole_rev_live(sys.table(), sys.nag(), key, max) {
        Got::Pending => {
            sys.wait();
            return None;
        }
        Got::Refused(rc) => {
            sys.refuse(rc);
            return None;
        }
        Got::Found(v) => Some(v),
        Got::Absent => None,
    };
    if let Some(j) = sys.j.as_mut() {
        match got {
            Some((p, n, rev)) => {
                let mut rec = [0u8; J_WHOLE_REC];
                rec[..8].copy_from_slice(&rev.to_le_bytes());
                rec[8..].copy_from_slice(
                    &value_digest(core::slice::from_raw_parts(p, n)).to_le_bytes(),
                );
                j.record(J_WHOLE, kh, n as i64, &[&rec])
            }
            None => j.record(J_WHOLE, kh, -1, &[]),
        };
    }
    got.map(|(p, n, _)| (p, n))
}

/// A whole read's record: `(revision, digest)`.
fn whole_rec(d: &[u8]) -> (u64, u64) {
    let mut r = [0u8; 8];
    let mut g = [0u8; 8];
    for (x, y) in r.iter_mut().zip(d.iter()) {
        *x = *y;
    }
    for (x, y) in g.iter_mut().zip(d.iter().skip(8)) {
        *x = *y;
    }
    (u64::from_le_bytes(r), u64::from_le_bytes(g))
}

/// Whether `n` bytes at `p` read at `rev` are the object a whole read
/// recorded (`rec`, length `rc`). A revision of 0 (a provider without read
/// fences) is not compared; length and digest always are.
unsafe fn whole_same(rec: (u64, u64), rc: i64, p: *const u8, n: usize, rev: u64) -> bool {
    n as i64 == rc
        && (rec.0 == 0 || rev == 0 || rec.0 == rev)
        && value_digest(core::slice::from_raw_parts(p, n)) == rec.1
}

/// Before this serve first asks a write of `key`: every whole read it made
/// of the same key is read again (still the pre-image: the write is not
/// asked yet) and kept on the heap, checked against its record. A replay
/// then hands out what the serve first read, though its own write has moved
/// the key. `Pending` when a read waits (the write is not asked: the record
/// is held), `Refused` when one is refused for good (the write is not asked
/// either: the serve fails); a pre-image that is not the one recorded, or
/// finds no room, is not kept, and a replay that needs it diverges.
unsafe fn keep_pre_images(sys: &Store, j: &mut Journal, key: &[u8], kh: u32) -> Got<()> {
    let mut i = 0usize;
    while i < j.n as usize {
        let c = j.calls[i];
        i += 1;
        if c.kind != J_WHOLE || c.key != kh || c.rc < 0 || j.kept_at((i - 1) as u16).is_some() {
            continue;
        }
        let rec = whole_rec(j.data(&c));
        match read_whole_rev_live(sys.table(), sys.nag(), key, c.rc as usize + 1) {
            Got::Pending => return Got::Pending,
            Got::Refused(rc) => return Got::Refused(rc),
            Got::Found((p, n, rev)) => {
                if !(whole_same(rec, c.rc, p, n, rev) && j.keep((i - 1) as u16, p, n)) {
                    heap_free(sys.table(), p);
                }
            }
            Got::Absent => {}
        }
    }
    Got::Found(())
}

/// # Safety
///
/// `sys` is the syscall table the kernel handed this module. What it returns is on this module's heap, the caller's to free with `heap_free`.
pub unsafe fn read_whole_live(
    sys: &SyscallTable,
    nag: &ReadNag,
    key: &[u8],
    max: usize,
) -> Got<(*mut u8, usize)> {
    match read_whole_rev_live(sys, nag, key, max) {
        Got::Found((p, n, _)) => Got::Found((p, n)),
        Got::Absent => Got::Absent,
        Got::Pending => Got::Pending,
        Got::Refused(rc) => Got::Refused(rc),
    }
}

/// [`read_whole_live`] with the revision its read handle observed
/// ([`handle_rev`]; 0 when the provider gives none).
///
/// # Safety
///
/// `sys` is the syscall table the kernel handed this module. What it returns is on this module's heap, the caller's to free with `heap_free`.
pub unsafe fn read_whole_rev_live(
    sys: &SyscallTable,
    nag: &ReadNag,
    key: &[u8],
    max: usize,
) -> Got<(*mut u8, usize, u64)> {
    if key.len() > MAX_KEY {
        return Got::Absent;
    }
    let h = obj_get(sys, key);
    if h < 0 {
        return refusal(sys, nag, b"GET", key, h);
    }
    let rev = handle_rev(sys, h);
    let mut cap = (64 * 1024usize).min(max.max(1));
    let mut p = heap_alloc(sys, cap as u32);
    let mut len = 0usize;
    let out = loop {
        if p.is_null() {
            break Got::Absent;
        }
        let n = obj_range(sys, h, len as u64, p.add(len), cap - len);
        if n < 0 {
            heap_free(sys, p);
            // Not yet: closed, and the whole read asked again later. A
            // range refused for good fails the read. Neither is absence:
            // the handle is open.
            break range_refused(sys, nag, key, n);
        }
        len += n as usize;
        if len < cap {
            break Got::Found((p, len, rev));
        }
        if cap >= max {
            heap_free(sys, p);
            break Got::Absent;
        }
        cap = (cap * 2).min(max);
        p = heap_realloc(sys, p, cap as u32);
    };
    obj_close(sys, h);
    out
}

/// A key's store revision ([`head_rev`]), as the serve first saw it. `None`
/// when absent — or when the pass is [`waiting`](Store::waiting) or
/// [`refused`](Store::refusal).
///
/// # Safety
///
/// `sys` is a pass's [`Store`]: its syscall table is the one the kernel handed this module, and its journal and nag, when set, outlive the call.
pub unsafe fn head(sys: &Store, key: &[u8]) -> Option<u64> {
    let kh = key_hash(key);
    if sys.silent() {
        return None;
    }
    if let Some(j) = sys.j.as_mut() {
        match j.replay(J_HEAD, kh) {
            Ok(Some(c)) => {
                return (c.rc >= 0).then(|| {
                    let mut b = [0u8; 8];
                    b.copy_from_slice(&j.data(&c)[..8]);
                    u64::from_le_bytes(b)
                })
            }
            Ok(None) => {}
            Err(()) => return None,
        }
    }
    let got = match head_rev(sys.table(), sys.nag(), key) {
        Got::Pending => {
            sys.wait();
            return None;
        }
        Got::Refused(rc) => {
            sys.refuse(rc);
            return None;
        }
        Got::Found(r) => Some(r),
        Got::Absent => None,
    };
    if let Some(j) = sys.j.as_mut() {
        match got {
            Some(r) => j.record(J_HEAD, kh, 0, &[&r.to_le_bytes()]),
            None => j.record(J_HEAD, kh, -1, &[]),
        };
    }
    got
}

// ── Store subscriptions: one handle per prefix, polled, a read owed ────────
//
// `storage.namespace` SUBSCRIBE answers a subscription handle: the store
// rings it when a watched prefix changes and writes no byte anywhere, and
// the kernel wakes the module. A module subscribes each prefix it watches
// ([`store_subscribe`]) and keeps them ([`StoreSub`]). Each step it asks
// [`store_rang`], which polls each handle (`HANDLE_POLL`, which takes the
// kernel's ring) and reads each that rang through it (`CHANGES`, which takes
// the store's: the store rings a subscription once until it is read): a
// burst of changes is one ring.
//
// What a ring owes is a READ that starts after it: a rescan, or a `CHANGES`
// read of the subscription. The module keeps that read owed (`dirty`,
// `pending`) until a pass COMPLETES — not merely until one started. A pass
// the store answered "not yet" (`RETRY`), `NO_MEMORY`, LOST or a refusal leaves
// it owed and is run again on the module's timer: a coalesced ring is not
// repeated, so a read dropped on a failure would wait for a change that may
// never come. A `CHANGES` read made through its subscription's handle and
// answered `RETRY` is rung again by the store once it can answer.

/// storage.namespace SUBSCRIBE on `prefix`. `flags` bit 0
/// (`subscribe::FLAG_RING_NOW`) rings it once at once. Returns the provider
/// rc: a subscription handle, which the caller keeps and polls
/// ([`store_rang`]); or the contract's "not yet" ([`not_yet`]) — no
/// subscription was made, and the caller subscribes again on a later step —
/// or a refusal (`NO_MEMORY`: the store's subscription capacity or this
/// module's quota is spent), said at ERROR here; the caller then rescans on
/// its timer.
///
/// # Safety
///
/// `sys` is the syscall table the kernel handed this module.
pub unsafe fn store_subscribe(sys: &SyscallTable, prefix: &[u8], flags: u8) -> i32 {
    use abi::contracts::storage::namespace as ns;
    let mut arg = [0u8; ns::subscribe::ARG_MAX];
    let req = ns::subscribe::Request { prefix, flags };
    let Some(len) = ns::subscribe::encode(&mut arg, &req) else {
        return abi::kernel_abi::answer::INVALID;
    };
    let rc = (sys.provider_call)(
        -1,
        ns::SUBSCRIBE,
        arg.as_mut_ptr(),
        len,
        core::ptr::null_mut(),
        0,
    );
    if rc < 0 && !not_yet(rc) {
        // A change under it will never wake this module: said at ERROR,
        // naming the module (its scheduler index) and the prefix.
        let mut b = [0u8; 256];
        let mut n = 0usize;
        let mut put = |part: &[u8]| {
            for &c in part {
                if let Some(slot) = b.get_mut(n) {
                    *slot = c;
                    n += 1;
                }
            }
        };
        let num = |v: u32, d: &mut [u8; 10]| -> usize {
            let mut t = [0u8; 10];
            let mut i = t.len();
            let mut u = v;
            loop {
                i -= 1;
                if let Some(slot) = t.get_mut(i) {
                    *slot = b'0' + (u % 10) as u8;
                }
                u /= 10;
                if u == 0 || i == 0 {
                    break;
                }
            }
            let k = t.len() - i;
            for (o, c) in d.iter_mut().zip(t.iter().skip(i)) {
                *o = *c;
            }
            k
        };
        let mut d = [0u8; 10];
        put(b"[store] ERROR module=");
        let k = num(dev_self_index(sys).unsigned_abs(), &mut d);
        put(d.get(..k).unwrap_or(&[]));
        put(b" SUBSCRIBE ");
        put(prefix);
        put(b" refused rc=-");
        let k = num(rc.unsigned_abs(), &mut d);
        put(d.get(..k).unwrap_or(&[]));
        put(b": changes under it will NOT wake this module - it rescans on its timer");
        dev_log(sys, 1, b.as_ptr(), n);
    }
    rc
}

/// One store subscription a module holds: its handle (-1: none), the prefix
/// it watches, and the revision its feed rests at — where the read that
/// takes its next ring starts.
#[derive(Clone, Copy)]
pub struct StoreSub {
    pub h: i32,
    pub at: u64,
    pub plen: u16,
    pub prefix: [u8; MAX_KEY],
}

impl StoreSub {
    pub const NONE: StoreSub = StoreSub {
        h: -1,
        at: 0,
        plen: 0,
        prefix: [0; MAX_KEY],
    };

    /// The subscription `store_subscribe` answered `h` for on `prefix`.
    pub fn new(h: i32, prefix: &[u8]) -> StoreSub {
        let mut s = StoreSub::NONE;
        let n = prefix.len().min(MAX_KEY);
        s.prefix[..n].copy_from_slice(&prefix[..n]);
        s.plen = n as u16;
        s.h = h;
        s
    }

    pub fn prefix(&self) -> &[u8] {
        self.prefix.get(..self.plen as usize).unwrap_or(&[])
    }
}

/// `HANDLE_POLL` each subscription in `subs` for `POLL_IN`, which takes its
/// ring, and read each that rang through its handle ([`store_take_ring`]):
/// the store rings a subscription once until it is read, so a ring not read
/// would be the last. Returns how many rang: non-zero means a pass is owed,
/// and it starts after the read.
///
/// # Safety
///
/// `sys` is the syscall table the kernel handed this module.
pub unsafe fn store_rang(sys: &SyscallTable, subs: &mut [StoreSub]) -> u32 {
    let mut rang = 0u32;
    for s in subs.iter_mut() {
        if s.h < 0 {
            continue;
        }
        let mut events = [abi::kernel_abi::poll::IN as u8];
        let rc = (sys.provider_call)(
            s.h,
            abi::kernel_abi::HANDLE_POLL,
            events.as_mut_ptr(),
            events.len(),
            core::ptr::null_mut(),
            0,
        );
        if rc > 0 && rc as u32 & abi::kernel_abi::poll::IN != 0 {
            rang += 1;
            store_take_ring(sys, s);
        }
    }
    rang
}

/// One `CHANGES` page of `s`'s prefix, read through its handle from where
/// its feed rests: the read the store takes the ring by, so the next change
/// rings again. The records are not this subscriber's business — its pass
/// reads the prefix itself — only where the feed now rests: the page's
/// `safe_rev`, or, on a page that says LOST (the rest point is one the store
/// cannot answer from), the revision the page was read at. A read the store
/// answers `RETRY` it rings again once it can answer.
unsafe fn store_take_ring(sys: &SyscallTable, s: &mut StoreSub) {
    use abi::contracts::storage::namespace::changes;
    let token = changes::revision_token(s.at);
    let mut page = [0u8; 512];
    let mut fence = None;
    let prefix = s.prefix;
    let plen = s.plen as usize;
    let rc = store_changes_page(sys, &prefix[..plen], s.h, &token, &mut page, &mut fence);
    let Some(p) = page
        .get(..rc.max(0) as usize)
        .and_then(changes::decode_page)
    else {
        return;
    };
    let read_at = match fence {
        Some(abi::fence::Fence::ViewConsistent { revision, .. }) => revision,
        _ => 0,
    };
    if p.lost {
        s.at = read_at;
    } else if p.safe_rev > s.at {
        s.at = p.safe_rev;
    }
}

/// One `CHANGES` page read of `prefix` from `token` into `out`
/// (`namespace::changes`) through `sub`: the subscription the read serves
/// (the store rings it again after a `RETRY`), or -1. The byte count
/// written, or a negative answer; `fence` receives the page's fence when the
/// read answered one.
unsafe fn store_changes_page(
    sys: &SyscallTable,
    prefix: &[u8],
    sub: i32,
    token: &[u8],
    out: &mut [u8],
    fence: &mut Option<abi::fence::Fence>,
) -> i32 {
    use abi::contracts::storage::namespace as ns;
    let mut arg = [0u8; ns::changes::ARG_MAX];
    let req = ns::changes::Request { prefix, token };
    let Some(len) = ns::changes::encode_request(&mut arg, &req) else {
        return abi::kernel_abi::answer::INVALID;
    };
    let rc = (sys.provider_call)(
        if sub < 0 { -1 } else { sub },
        ns::CHANGES,
        arg.as_mut_ptr(),
        len,
        out.as_mut_ptr(),
        out.len(),
    );
    *fence = if rc >= 0 {
        abi::fence::trailer::get(&arg[..len])
    } else {
        None
    };
    rc
}

/// A paged walk over every key under `prefix`, in key order.
///
/// Bounded memory, unbounded prefix. The walk holds ONE raw provider page and
/// hands out one key at a time; when the page is spent it fetches the next
/// from the cursor the provider returned. There is no output buffer, so there
/// is nothing for a large prefix to overflow, and the walk is complete only
/// when the PROVIDER says so — a `cursor_len` of 0 in the trailing record.
///
/// Listing a whole prefix into one fixed caller buffer is the shape that
/// truncates silently and reads as convergence: a prefix past the bound is
/// refused, or cut at page one, or cut where the repack overflows. The fix for
/// that is not a bigger buffer; it is no buffer, which is what this walk is.
///
/// A page the walk cannot parse is a provider fault, reported at error level
/// and ending the walk with `failed` set — never passed off as the end.
///
/// A page the provider answers with the contract's "not yet" ([`not_yet`]:
/// `RETRY`, `BUSY`) ends nothing: `next` answers `None` with `pending`
/// set, the pass is [`waiting`](Store::waiting), and a walk kept to a later
/// step resumes at the same cursor.
///
/// A page refused otherwise is refused for good — `UNKNOWN_OP` from a module
/// whose graph does not grant it `storage.namespace`, `DENIED`, `INVALID`, or
/// `NOT_FOUND` for a namespace that is not there (a listing has no "absent"
/// key: a refused page is never the end, and never empty). Asked again it
/// answers the same for ever, so it is never waited on: the walk ends with
/// `failed` set, the pass is [`refused`](Store::refusal) (its writes are
/// refused unasked), and the refusal is said at ERROR, rate-limited
/// ([`say_refused`]). A caller that ran out of keys checks `pending` and
/// `failed` (or the store's `waiting` and `refusal`) before it takes the
/// listing as complete, and answers a failed one as the failure it is.
///
/// Usage:
///     let mut walk = ListWalk::new(PREFIX);
///     while let Some(key) = walk.next(sys) { ... }
pub struct ListWalk {
    pub prefix: [u8; MAX_KEY],
    pub plen: usize,
    pub page: [u8; LIST_PAGE],
    pub n: usize,
    pub rp: usize,
    pub cursor: [u8; LIST_CURSOR],
    pub clen: usize,
    /// The provider has said the listing is complete (or the walk failed).
    pub done: bool,
    /// Set when a page could not be parsed, or was refused for good (or the
    /// pass was already refused). Callers that must distinguish "no keys"
    /// from "could not list" read this after the walk.
    pub failed: bool,
    /// The next page has not been answered yet (the contract's "not yet",
    /// or the pass was already waiting): the walk stopped short of its end,
    /// at its cursor.
    pub pending: bool,
    pub started: bool,
}

/// Bytes offered to one LIST call. Small on purpose: the page is stack-held
/// for the duration of the walk, and it bounds nothing but the syscall count.
const LIST_PAGE: usize = 512;
/// The contract encodes the trailing cursor's length as a u8, so 255 is the
/// most a provider can ever hand back. Sized to that bound rather than to any
/// one provider's current cursor, so a provider that moves to a key-shaped
/// cursor cannot silently end every walk at page one here.
const LIST_CURSOR: usize = 255;

impl ListWalk {
    pub fn new(prefix: &[u8]) -> ListWalk {
        let mut w = ListWalk {
            prefix: [0u8; MAX_KEY],
            plen: 0,
            page: [0u8; LIST_PAGE],
            n: 0,
            rp: 0,
            cursor: [0u8; LIST_CURSOR],
            clen: 0,
            done: false,
            failed: false,
            pending: false,
            started: false,
        };
        let n = prefix.len().min(MAX_KEY);
        w.prefix[..n].copy_from_slice(&prefix[..n]);
        w.plen = n;
        w
    }

    /// Fetch the next page into `self.page`. Returns false when there is
    /// nothing more to fetch.
    unsafe fn fetch(&mut self, sys: &Store) -> bool {
        if self.started && self.clen == 0 {
            self.done = true;
            return false;
        }
        if sys.refusal().is_some() {
            // The pass has failed: this walk cannot complete either.
            self.failed = true;
            self.done = true;
            return false;
        }
        if sys.silent() {
            // The pass answers nothing more: stopped at the cursor.
            self.pending = true;
            return false;
        }
        self.pending = false;
        let kh = key_hash(&self.prefix[..self.plen]) ^ key_hash(&self.cursor[..self.clen]);
        if let Some(j) = sys.j.as_mut() {
            match j.replay(J_LIST, kh) {
                Ok(Some(c)) => {
                    let n = self.took_page(sys, c.rc as i32, Some(j.data(&c)));
                    return n;
                }
                Ok(None) => {}
                Err(()) => {
                    self.done = true;
                    return false;
                }
            }
        }
        let n = self.fetch_live(sys.table());
        if n < 0 && not_yet(n) {
            // Not yet: nothing recorded, the cursor kept for the ask again.
            sys.wait();
            self.pending = true;
            return false;
        }
        if n < 0 {
            // Refused for good: not the end of the listing, and never
            // answered by asking again. The walk fails, and so does its pass.
            say_refused(
                sys.table(),
                sys.nag(),
                b"LIST",
                &self.prefix[..self.plen],
                n,
            );
            sys.refuse(n);
            self.failed = true;
            self.done = true;
            return false;
        }
        if let Some(j) = sys.j.as_mut() {
            let got = if n > 0 {
                &self.page[..n as usize]
            } else {
                &[][..]
            };
            j.record(J_LIST, kh, i64::from(n), &[got]);
        }
        self.took_page(sys, n, None)
    }

    /// The provider's answer to a page fetch, as fetched or replayed.
    unsafe fn took_page(&mut self, sys: &Store, n: i32, replayed: Option<&[u8]>) -> bool {
        self.started = true;
        if n < 0 {
            let m = b"[store] LIST failed - the walk is INCOMPLETE, not empty";
            dev_log(sys.table(), 1, m.as_ptr(), m.len());
            self.failed = true;
            self.done = true;
            return false;
        }
        if let Some(d) = replayed {
            let k = d.len().min(LIST_PAGE);
            self.page[..k].copy_from_slice(&d[..k]);
        }
        self.n = n as usize;
        self.rp = 0;
        self.clen = 0;
        true
    }

    /// One LIST call into `self.page`: the provider's answer.
    unsafe fn fetch_live(&mut self, sys: &SyscallTable) -> i32 {
        use abi::contracts::storage::namespace::list;
        let mut larg = [0u8; list::arg_len(MAX_KEY, LIST_CURSOR)];
        let req = list::Request {
            prefix: &self.prefix[..self.plen],
            cursor: &self.cursor[..self.clen],
        };
        let Some(p) = list::encode_request(&mut larg, &req) else {
            return abi::kernel_abi::answer::INVALID;
        };
        (sys.provider_call)(
            -1,
            NS_LIST,
            larg.as_mut_ptr(),
            p,
            self.page.as_mut_ptr(),
            LIST_PAGE,
        )
    }

    /// The next key, or None at the end of the listing.
    ///
    /// # Safety
    ///
    /// `sys` is a pass's [`Store`]: its syscall table is the one the kernel handed this module, and its journal and nag, when set, outlive the call.
    pub unsafe fn next(&mut self, sys: &Store) -> Option<&[u8]> {
        loop {
            if self.done {
                return None;
            }
            if self.rp >= self.n && !self.fetch(sys) {
                return None;
            }
            // entries: [name_len:u8][kind:u8][name]
            // trailer: [0xFF][0xFF][cursor_len:u8][cursor]
            //
            // BOTH sentinel bytes decide. `name_len` alone is ambiguous — a
            // name of exactly 255 bytes makes it 0xFF — and reading that as
            // the trailer drops the entry and every one after it, silently.
            // `kind` has three valid values, so 0xFF in the second position
            // can never begin an entry.
            let rp = self.rp;
            if rp >= self.n {
                // An empty page with no trailer: the provider is required to
                // terminate every page. Treat as a fault, not as the end.
                let m = b"[store] LIST page carried no trailing record - walk INCOMPLETE";
                dev_log(sys.table(), 1, m.as_ptr(), m.len());
                self.failed = true;
                self.done = true;
                return None;
            }
            let name_len = self.page[rp] as usize;
            if name_len == 0xFF && rp + 1 < self.n && self.page[rp + 1] == 0xFF {
                let cl = if rp + 3 <= self.n {
                    self.page[rp + 2] as usize
                } else {
                    0
                };
                if cl > 0 && rp + 3 + cl <= self.n && cl <= self.cursor.len() {
                    self.cursor[..cl].copy_from_slice(&self.page[rp + 3..rp + 3 + cl]);
                    self.clen = cl;
                } else if cl > 0 {
                    let m = b"[store] LIST cursor malformed - walk INCOMPLETE";
                    dev_log(sys.table(), 1, m.as_ptr(), m.len());
                    self.failed = true;
                    self.done = true;
                    return None;
                }
                // Page spent: the next call fetches from the cursor, or ends.
                self.rp = self.n;
                if self.clen == 0 {
                    self.done = true;
                    return None;
                }
                continue;
            }
            if rp + 2 + name_len > self.n {
                let m = b"[store] LIST entry overruns its page - walk INCOMPLETE";
                dev_log(sys.table(), 1, m.as_ptr(), m.len());
                self.failed = true;
                self.done = true;
                return None;
            }
            self.rp = rp + 2 + name_len;
            return Some(&self.page[rp + 2..rp + 2 + name_len]);
        }
    }
}

/// Live key count under `prefix` — a full walk, counting. `Pending` when a
/// page was not answered yet, `Refused` when the walk failed (a page refused
/// for good, or one that could not be parsed: `IO_FAILED`): the count would be
/// short.
///
/// # Safety
///
/// `sys` is a pass's [`Store`]: its syscall table is the one the kernel handed this module, and its journal and nag, when set, outlive the call.
pub unsafe fn list_count(sys: &Store, prefix: &[u8]) -> Got<usize> {
    let mut walk = ListWalk::new(prefix);
    let mut n = 0usize;
    while walk.next(sys).is_some() {
        n += 1;
    }
    if walk.pending {
        Got::Pending
    } else if walk.failed {
        Got::Refused(sys.refusal().unwrap_or(abi::kernel_abi::answer::IO_FAILED))
    } else {
        Got::Found(n)
    }
}

/// storage.object DELETE `key` unconditionally.
///
/// # Safety
///
/// `sys` is a pass's [`Store`]: its syscall table is the one the kernel handed this module, and its journal and nag, when set, outlive the call.
pub unsafe fn delete_value(sys: &Store, key: &[u8]) -> WriteAnswer {
    write(sys, key, None, PRE_ANY, 0)
}

/// storage.object PUT — write `key = value` unconditionally.
///
/// # Safety
///
/// `sys` is a pass's [`Store`]: its syscall table is the one the kernel handed this module, and its journal and nag, when set, outlive the call.
pub unsafe fn put_value(sys: &Store, key: &[u8], value: &[u8]) -> WriteAnswer {
    write(sys, key, Some(value), PRE_ANY, 0)
}

/// Whether a write was decided and applied. Inside a serve a write still
/// pending holds the record, so the serve's own reading of it does not
/// matter; a caller outside one asks again on [`WriteAnswer::Pending`].
pub fn done(a: WriteAnswer) -> bool {
    a == WriteAnswer::Decided(0)
}

/// A write's answer as the answer-shaped code the conditional callers
/// branch on; a pending write is `IN_PROGRESS`, which none of them takes
/// for a lost precondition.
pub fn code(a: WriteAnswer) -> i32 {
    match a {
        WriteAnswer::Decided(rc) => rc,
        WriteAnswer::Pending => abi::kernel_abi::answer::IN_PROGRESS,
    }
}

/// Preconditions a write may carry, by the contract's discriminants
/// (`storage::object::precondition`). Named here rather than in each module so
/// a conditional write reads the same wherever it is issued.
pub const PRE_ANY: u8 = 0;
/// Apply only if the key does not exist; the provider answers `EXISTS` (-17).
pub const PRE_ABSENT: u8 = 1;
/// Apply only if the key is still at the given revision; `RETRY` (-11) if
/// it moved — re-read and retry.
pub const PRE_ETAG: u8 = 2;

/// What a write of a pass whose read was refused for good (`rc`) answers,
/// unasked: the refusal — never one a conditional caller takes for a lost
/// precondition (`EXISTS`, `RETRY`), which reads as "someone else won".
fn unasked(rc: i32) -> i32 {
    if rc == abi::kernel_abi::answer::EXISTS || rc == abi::kernel_abi::answer::RETRY {
        abi::kernel_abi::answer::IO_FAILED
    } else {
        rc
    }
}

/// Encode a revision as the contract's 32-byte etag. Both stores key the etag
/// on the per-key revision, little-endian in the first eight bytes.
fn etag_of(rev: u64) -> [u8; 32] {
    let mut e = [0u8; 32];
    e[..8].copy_from_slice(&rev.to_le_bytes());
    e
}

/// storage.object PUT under a precondition, evaluated by the provider at ONE
/// linearization point — a HEAD-then-PUT is exactly the race the contract
/// forbids. Decided: 0, `EXISTS` (ABSENT lost), `RETRY` (ETAG
/// moved), or another negative answer.
///
/// # Safety
///
/// `sys` is a pass's [`Store`]: its syscall table is the one the kernel handed this module, and its journal and nag, when set, outlive the call.
pub unsafe fn put_cond(sys: &Store, key: &[u8], value: &[u8], pre: u8, rev: u64) -> WriteAnswer {
    write(sys, key, Some(value), pre, rev)
}

/// storage.object DELETE under a precondition. Same answers as [`put_cond`].
///
/// # Safety
///
/// `sys` is a pass's [`Store`]: its syscall table is the one the kernel handed this module, and its journal and nag, when set, outlive the call.
pub unsafe fn delete_cond(sys: &Store, key: &[u8], pre: u8, rev: u64) -> WriteAnswer {
    write(sys, key, None, pre, rev)
}

/// A PUT (`value` given) or DELETE of `key`, through the serve's journal:
/// a write it decided answers as decided, the write it holds is asked
/// again as first asked, and a new one is asked only with room to hold it.
///
/// A value that fits the journal is recorded and asked again from the
/// record. One that does not (an object past a record: a tomb, a staged
/// body, a replaced 1 MiB object) is recorded by its length and digest: the
/// replay must build the same value, which is checked, and is asked again
/// with it — the provider identifies the write by its bytes, so it is the
/// same write. Any other value is divergence, refused unasked.
///
/// # Safety
///
/// `sys` is a pass's [`Store`]: its syscall table is the one the kernel handed this module, and its journal and nag, when set, outlive the call.
pub unsafe fn write(
    sys: &Store,
    key: &[u8],
    value: Option<&[u8]>,
    pre: u8,
    rev: u64,
) -> WriteAnswer {
    let Some(j) = sys.j.as_mut() else {
        if let Some(rc) = sys.refusal() {
            // A read of this pass was refused for good: whatever led here is
            // not the store's answer, so nothing is asked, and the pass
            // fails.
            return WriteAnswer::Decided(unasked(rc));
        }
        if sys.waited.get() {
            // A read of this pass is not answered yet: whatever led here is
            // not the store's answer, so nothing is asked. The caller asks
            // again (its whole pass) on a later step.
            return WriteAnswer::Pending;
        }
        return write_live(sys.table(), key, value, pre, rev);
    };
    if let Some(rc) = j.refusal() {
        return WriteAnswer::Decided(unasked(rc));
    }
    if j.stalled {
        return WriteAnswer::Pending;
    }
    if j.broken {
        // IO_FAILED: a write of a serve that took another path than its
        // record (divergence), refused unasked.
        return WriteAnswer::Decided(abi::kernel_abi::answer::IO_FAILED);
    }
    let kh = key_hash(key);
    match j.replay(J_WRITE, kh) {
        Err(()) => return WriteAnswer::Decided(abi::kernel_abi::answer::IO_FAILED),
        Ok(Some(c)) if c.rc != J_PENDING => return WriteAnswer::Decided(c.rc as i32),
        Ok(Some(c)) => {
            // The write this record is held for, asked again as it was
            // first asked: `[flags][pre][rev:u64][key_len:u16][key]`, then
            // the value, or its `[len:u64][digest:u64]` (`W_DIGEST`).
            let at = (j.at - 1) as usize;
            let d = j.data(&c);
            let (Some(&flags), Some(&p)) = (d.first(), d.get(1)) else {
                j.broken = true;
                return WriteAnswer::Decided(abi::kernel_abi::answer::IO_FAILED);
            };
            let put = flags & W_PUT != 0;
            let r = u64::from_le_bytes(
                d.get(2..10)
                    .and_then(|b| b.try_into().ok())
                    .unwrap_or([0; 8]),
            );
            let kl = d
                .get(10..12)
                .and_then(|b| b.try_into().ok())
                .map_or(0, |b| u16::from_le_bytes(b) as usize);
            let (Some(k), Some(tail)) = (d.get(12..12 + kl), d.get(12 + kl..)) else {
                j.broken = true;
                return WriteAnswer::Decided(abi::kernel_abi::answer::IO_FAILED);
            };
            let v: &[u8] = if flags & W_DIGEST == 0 {
                tail
            } else {
                let (len, dig) = whole_rec(tail);
                match value {
                    Some(v) if put && v.len() as u64 == len && value_digest(v) == dig => v,
                    _ => {
                        // Not the value first asked: asking it would be a
                        // second write. The first stays the provider's.
                        j.broken = true;
                        let m = b"[store] a held write replayed with another value - the serve DIVERGED, not asked";
                        dev_log(sys.table(), 1, m.as_ptr(), m.len());
                        return WriteAnswer::Decided(abi::kernel_abi::answer::IO_FAILED);
                    }
                }
            };
            let a = write_live(sys.table(), k, put.then_some(v), p, r);
            match a {
                WriteAnswer::Pending => j.stalled = true,
                WriteAnswer::Decided(rc) => {
                    if let Some(c) = j.calls.get_mut(at) {
                        c.rc = i64::from(rc);
                    }
                }
            }
            return a;
        }
        Ok(None) => {}
    }
    // Room to hold it must be there before it is asked: a write the
    // provider has taken is never left untracked. A value the journal
    // cannot hold is held by its digest.
    let vlen = value.map_or(0, <[u8]>::len);
    let inline = 12 + key.len() + vlen;
    let by_digest = j.used as usize + inline > JOURNAL_BYTES;
    let need = if by_digest {
        12 + key.len() + J_WHOLE_REC
    } else {
        inline
    };
    if j.n as usize >= JOURNAL_CALLS || j.used as usize + need > JOURNAL_BYTES {
        j.broken = true;
        let m = b"[store] a serve outgrew its journal - its write REFUSED, not asked";
        dev_log(sys.table(), 1, m.as_ptr(), m.len());
        // NO_SPACE: no room in the journal to hold it.
        return WriteAnswer::Decided(abi::kernel_abi::answer::NO_SPACE);
    }
    // What this serve read whole of the key it now writes is kept: its
    // replay must see what it first read, not its own write.
    match keep_pre_images(sys, j, key, kh) {
        Got::Pending => {
            sys.wait();
            return WriteAnswer::Pending;
        }
        Got::Refused(rc) => {
            sys.refuse(rc);
            return WriteAnswer::Decided(unasked(rc));
        }
        Got::Found(()) | Got::Absent => {}
    }
    let a = write_live(sys.table(), key, value, pre, rev);
    match a {
        WriteAnswer::Pending => {
            let mut head = [0u8; 12];
            head[0] =
                if value.is_some() { W_PUT } else { 0 } | if by_digest { W_DIGEST } else { 0 };
            head[1] = pre;
            head[2..10].copy_from_slice(&rev.to_le_bytes());
            head[10..12].copy_from_slice(&(key.len() as u16).to_le_bytes());
            if by_digest {
                let v = value.unwrap_or(&[]);
                let mut dg = [0u8; J_WHOLE_REC];
                dg[..8].copy_from_slice(&(v.len() as u64).to_le_bytes());
                dg[8..].copy_from_slice(&value_digest(v).to_le_bytes());
                j.record(J_WRITE, kh, J_PENDING, &[&head, key, &dg]);
            } else {
                j.record(J_WRITE, kh, J_PENDING, &[&head, key, value.unwrap_or(&[])]);
            }
            j.stalled = true;
        }
        WriteAnswer::Decided(rc) => {
            j.record(J_WRITE, kh, i64::from(rc), &[]);
        }
    }
    a
}

/// The write itself: a PUT of `value`, or a DELETE.
///
/// # Safety
///
/// `sys` is the syscall table the kernel handed this module.
pub unsafe fn write_live(
    sys: &SyscallTable,
    key: &[u8],
    value: Option<&[u8]>,
    pre: u8,
    rev: u64,
) -> WriteAnswer {
    use abi::contracts::storage::object::{delete, put, Kept};
    // The value travels in `data`, so this buffer holds only the key, the
    // precondition and its etag, and the fence trailer — never the value.
    // Sizing it for the value would put several KB of dead stack under every
    // write, in a no_std environment that counts it.
    let mut arg = [0u8; put::arg_len(MAX_KEY, 0, 32, 0)];
    let etag = etag_of(rev);
    let etag: &[u8] = if pre == PRE_ETAG { &etag } else { &[] };
    if let Some(value) = value {
        // A control-plane record keeps nothing besides its bytes.
        let req = put::Request {
            key,
            content_type: &[],
            precondition: pre,
            etag,
            kept: Kept::none(),
        };
        let Some(n) = put::encode(&mut arg, &req) else {
            return WriteAnswer::Decided(-22);
        };
        busy_pending(write_answer((sys.provider_call)(
            -1,
            OBJ_PUT,
            arg.as_mut_ptr(),
            n,
            value.as_ptr() as *mut u8,
            value.len(),
        )))
    } else {
        let req = delete::Request {
            key,
            precondition: pre,
            etag,
        };
        let Some(n) = delete::encode_request(&mut arg, &req) else {
            return WriteAnswer::Decided(-22);
        };
        busy_pending(write_answer((sys.provider_call)(
            -1,
            OBJ_DELETE,
            arg.as_mut_ptr(),
            n,
            core::ptr::null_mut(),
            0,
        )))
    }
}

// ── TAKE: read a record and remove it, once ───────────────────────────────

/// What a [`take_value`] answered.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Took {
    /// Taken, by this take and no other: the value's length in `dst`.
    Taken(usize),
    /// Not there: never stored, or taken already (by any take).
    Absent,
    /// Not decided this step — a read waits (the contract's "not yet") or
    /// a write is pending (`IN_PROGRESS`). In a serve the record is held and
    /// served again; nothing may be answered from it, least of all "absent".
    Waiting,
    /// Not taken, and not known absent: the record kept moving under every
    /// try, the store refused a read or a write for good, or the record is
    /// past the reader's buffer.
    Failed,
}

/// A record a take has claimed holds this, then its take's nonce in hex. A
/// claimed record is being taken: another take of it answers it absent.
const TAKE_MARK: &[u8] = b"\0nanocloud.take:";
const TAKE_MARK_LEN: usize = 16 + 32;
/// Reads of a record that moved between its read and its claim, before a
/// take gives up ([`Took::Failed`]).
const TAKE_TRIES: usize = 4;

/// The claim a take with `nonce` writes.
fn take_mark(nonce: &[u8; 16]) -> [u8; TAKE_MARK_LEN] {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut m = [0u8; TAKE_MARK_LEN];
    for (d, s) in m.iter_mut().zip(TAKE_MARK) {
        *d = *s;
    }
    for (i, b) in nonce.iter().enumerate() {
        if let Some(d) = m.get_mut(16 + 2 * i..18 + 2 * i) {
            d[0] = HEX[(b >> 4) as usize];
            d[1] = HEX[(b & 15) as usize];
        }
    }
    m
}

/// A fresh nonce for one take: the platform's CSPRNG, or — where it has
/// none — the clock and `salt` mixed. Drawn once per record, before its
/// first serve, and kept while the record is held: every serve of one take
/// must write and recognise the same claim.
///
/// # Safety
///
/// `sys` is the syscall table the kernel handed this module.
pub unsafe fn take_nonce(sys: &SyscallTable, salt: u64) -> [u8; 16] {
    const CSPRNG_FILL: u32 = abi::registry::kernel::RANDOM_FILL;
    let mut n = [0u8; 16];
    let rc = (sys.provider_call)(
        -1,
        CSPRNG_FILL,
        core::ptr::null_mut(),
        0,
        n.as_mut_ptr(),
        n.len(),
    );
    if rc >= 0 && n != [0u8; 16] {
        return n;
    }
    let t = dev_unix_millis(sys) ^ salt.rotate_left(29) ^ (sys as *const SyscallTable as u64);
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for (i, d) in n.iter_mut().enumerate() {
        h = (h ^ t.rotate_left(i as u32 * 8)).wrapping_mul(0x0100_0000_01b3);
        *d = (h >> 56) as u8;
    }
    n
}

/// TAKE `key`: answer its value into `dst` and remove it, exactly once
/// whatever the store answers — however many takes race for it, however
/// often a read waits, and whether or not a write's answer reaches us.
///
/// The value is read with its revision from one read, then CLAIMED: the
/// record is replaced, conditional on that revision, by this take's mark
/// ([`TAKE_MARK`] + `nonce`); only then is it deleted. A claim that lost
/// its revision (`RETRY`) is read again: the take's own mark there means
/// its claim applied although its answer was lost (a store may answer a
/// write asked again as a fresh one), another take's mark means that take
/// has it, and the record changed means it is claimed again on its new
/// revision. A take without the claim — a delete conditional on the
/// revision read — cannot tell its own lost delete from another take's,
/// and answers a secret it spent as missing.
///
/// With `keep` the claim is not deleted: the record STAYS, spent — every
/// later take answers it absent, and a create of the key is refused because
/// it exists — so a single-use offer that its maker would otherwise make
/// again (it cannot tell "spent" from "never made") is spent for good in the
/// same one step (an enrollment grant's offer, management.plan).
///
/// `scratch` holds each read (at least as large as `dst`). Outside a serve
/// the caller asks again on [`Took::Waiting`] with the same nonce.
///
/// # Safety
///
/// `sys` is a pass's [`Store`]: its syscall table is the one the kernel handed this module, and its journal and nag, when set, outlive the call.
pub unsafe fn take_value(
    sys: &Store,
    key: &[u8],
    nonce: &[u8; 16],
    keep: bool,
    dst: &mut [u8],
    scratch: &mut [u8],
) -> Took {
    let mark = take_mark(nonce);
    let mut have: Option<usize> = None;
    for _ in 0..TAKE_TRIES {
        let Some((n, mut rev)) = get_value_rev(sys, key, scratch) else {
            if sys.refusal().is_some() {
                return Took::Failed;
            }
            if sys.waiting() {
                return Took::Waiting;
            }
            // Absent only as the store answers absence (`NOT_FOUND`): a
            // record the read refused for itself (past `scratch`) is there,
            // and answering it absent would spend nothing and say "missing".
            let there = exists(sys, key);
            return if sys.refusal().is_some() {
                Took::Failed
            } else if sys.waiting() {
                Took::Waiting
            } else if there {
                Took::Failed
            } else {
                Took::Absent
            };
        };
        let Some(v) = scratch.get(..n) else {
            return Took::Failed;
        };
        if v == mark.as_slice() {
            // Our claim stands: what it replaced was read before it.
            return match have {
                Some(len) if keep => Took::Taken(len),
                Some(len) => take_finish(sys, key, len),
                None => Took::Failed,
            };
        }
        if v.starts_with(TAKE_MARK) {
            return Took::Absent;
        }
        let Some(d) = dst.get_mut(..n) else {
            return Took::Failed;
        };
        for (d, s) in d.iter_mut().zip(v) {
            *d = *s;
        }
        have = Some(n);
        if rev == 0 {
            // A provider without read fences: its HEAD's revision.
            match head(sys, key) {
                Some(r) => rev = r,
                None if sys.refusal().is_some() => return Took::Failed,
                None if sys.waiting() => return Took::Waiting,
                None => continue,
            }
        }
        match put_cond(sys, key, &mark, PRE_ETAG, rev) {
            WriteAnswer::Decided(0) if keep => return Took::Taken(n),
            WriteAnswer::Decided(0) => return take_finish(sys, key, n),
            WriteAnswer::Pending => return Took::Waiting,
            // Moved since it was read (or our own claim, its answer lost):
            // read again.
            WriteAnswer::Decided(abi::kernel_abi::answer::RETRY) => {}
            WriteAnswer::Decided(_) => return Took::Failed,
        }
    }
    Took::Failed
}

/// The claimed record deleted: the take is done. A delete asked again after
/// its answer was lost finds nothing there, which is done too.
unsafe fn take_finish(sys: &Store, key: &[u8], len: usize) -> Took {
    match delete_value(sys, key) {
        WriteAnswer::Decided(0 | -2) => Took::Taken(len),
        WriteAnswer::Pending => Took::Waiting,
        WriteAnswer::Decided(_) => Took::Failed,
    }
}

include!("head_rev.rs");
