//! Store doc — the API writer's record adapter in front of lattice's JSON
//! document dialect. See `manifest.toml` for the wire and the rationale.

#![no_std]
#![allow(
    clippy::duplicate_mod,
    reason = "the PIC build #[path]-remounts shared lattice wire source"
)]

use core::convert::TryInto;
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
pub mod wake {
    use super::*;
    include!("../_shared/wake.rs");
}
use wake::Wake;
pub mod views {
    include!("../_shared/views.rs");
}
pub use views::*;
pub mod json {
    include!("../_shared/json.rs");
}
pub use json::*;
pub mod moment {
    use super::*;
    include!("../_shared/moment.rs");
}
pub use moment::*;
pub mod tomb {
    use super::*;
    include!("../_shared/tomb.rs");
}
pub use tomb::*;
pub mod podlive {
    use super::*;
    include!("../_shared/podlive.rs");
}
pub use podlive::*;
pub mod jsonpatch {
    use super::*;
    include!("../_shared/jsonpatch.rs");
}
pub use jsonpatch::*;
pub mod strdata {
    use super::*;
    include!("../_shared/strdata.rs");
}
pub use strdata::*;

// lattice's JSON document wire, from its published source — the channel
// contract its dialect reads, not restated here.
#[path = "../../../target/fluxor/lattice-common/doc_exec.rs"]
pub mod doc_exec;
#[path = "../../../target/fluxor/lattice-common/doc_json.rs"]
pub mod doc_json;
#[path = "../../../target/fluxor/lattice-common/wire.rs"]
pub mod wire;

use doc_exec::{
    FieldWriter, DIALECT_KUBERNETES, FLAG_DRY_RUN, FLAG_FORCE, OUT_BUSY, OUT_COMPACTED,
    OUT_CONFLICT, OUT_EXISTS, OUT_INVALID, OUT_MALFORMED, OUT_NOT_FOUND, OUT_NO_COLLECTION, OUT_OK,
    OUT_OWNERSHIP, OUT_TIMEOUT, OUT_TOO_LARGE, OUT_UNAVAILABLE, RFLAG_CREATED,
};
use doc_json::{
    JsonResponse, JR_ERROR, JR_TEXT, J_COLLECTION, J_DOC, J_ID, J_ID_PREFIX, J_IF_REVISION,
    J_MANAGER, J_PATCH, J_SCOPE_NAME, J_VIEW,
};

// Chronicle's decision engine, from its published cores, as store_effect
// fuses it: the arriving record is the decision's input and the outcome it
// constructs is the request.
pub mod dec {
    include!("../../../target/fluxor/chronicle-common/vm_core.rs");
    include!("../../../target/fluxor/chronicle-common/pipeline_core.rs");
    include!("../../../target/fluxor/chronicle-common/decision_core.rs");
    include!("../../../target/fluxor/chronicle-common/blob_core.rs");
    include!("../../../target/fluxor/chronicle-common/plan_stamp_core.rs");
}

const DEC_CONT: usize = dec::MAX_CONTAINER_BIN_FULL;

const OBJ_PUT: u32 = abi::registry::storage_object::PUT;
const OBJ_DELETE: u32 = abi::registry::storage_object::DELETE;
const OBJ_GET: u32 = abi::registry::storage_object::GET;
const OBJ_RANGE_GET: u32 = abi::registry::storage_object::RANGE_GET;
const OBJ_CLOSE: u32 = abi::registry::storage_object::CLOSE;
const NS_LIST: u32 = abi::registry::storage_namespace::LIST;
const MAX_KEY: usize = 256;
const MAX_PREFIX: usize = 64;

const PORT_INPUT: u8 = 0;
const PORT_OUTPUT: u8 = 1;

const TY_BYTES: u8 = 0;
const TY_I64: u8 = 1;

/// store_effect's op codes, the ones this node serves.
const OP_NOOP: i64 = 0;
/// A read of the object at the key: 200 with it, 404 when there is none (a
/// TokenRequest's ServiceAccount, which must exist and is not written).
const OP_GET: i64 = 1;
const OP_PUT: i64 = 3;
const OP_DELETE: i64 = 4;
const OP_CREATE: i64 = 8;
const OP_REPLACE: i64 = 9;
const OP_PATCH_MERGE: i64 = 13;
const OP_PATCH_JSON: i64 = 14;
const OP_PATCH_SMP: i64 = 15;
const OP_APPLY: i64 = 16;
/// store_effect's TAKE: the value answered and deleted in one step,
/// conditional on the revision read — a single-use claim (a join secret).
const OP_TAKE: i64 = 17;
/// store_effect's CLAIM: a take that leaves its claim, the record spent for
/// good (an enrollment grant's offer, never offered again).
const OP_CLAIM: i64 = 22;

/// One record frame.
const BUF: usize = 8192;
/// The largest reply record the next stage reads: `se_act`, Chronicle's
/// `decision`, whose in and out record buffers are both 4096 bytes. An
/// object as stored that would carry the reply past it is sent with an
/// EMPTY value instead, which `se_ans` (`apiplane_watch.plan ans`) reads
/// as "too large for a record" and answers with a GET registration the
/// watch chain serves. A reply past the bound is dropped by the reader, so
/// the client would wait out its timeout on a write that landed.
const REPLY_RECORD_MAX: usize = 4096;
const _: () = assert!(REPLY_RECORD_MAX <= BUF);
/// The largest staged body read whole (store_big's bound).
const DOC_MAX: usize = 3 << 20;
/// A request message (its envelope, head and fields around the body) and
/// an answer (the object as stored, rendered), each on the heap.
const MSG_CAP: usize = DOC_MAX + 65536;
/// The heap: the two message buffers, a staged body read beside them
/// (read_whole grows to DOC_MAX), a `fold`'s output and scratch for a body
/// of upstream's largest Secret (1 MiB of data, its `stringData` folded:
/// FOLD_MAX), and the allocator's rounding.
const FOLD_MAX: usize = 4 << 20;
const ARENA: usize = 2 * MSG_CAP + DOC_MAX + FOLD_MAX + (1 << 20);
/// A lost answer is a 503, never a writer stalled for good: how long the
/// dialect may take (`answer_ms`, default). A write it has not answered by
/// then may still land; the 503 says so, and the client retries.
const ANSWER_MS: u32 = 30_000;
/// An answer slower than this is said (with its outcome), as is every one
/// that is not the client's to act on (5xx).
const SLOW_ANSWER_MS: u64 = 2_000;
/// How long a deleted object's last state stays for a watch to carry.
/// How long a deleted object's tomb stays (`tomb_ms`): a watch's DELETED
/// event reads it, and a Pod's node spec lives as long (tomb.plan).
const TOMB_MS: u32 = 300_000;

const PHASE_IDLE: u8 = 0;
const PHASE_SEND: u8 = 1;
const PHASE_WAIT: u8 = 2;

/// A delete's collection bootstrap ([`State::boot`]). The executor keeps a
/// collection's descriptor (its schema: the finalizer guard, the stamps)
/// in its catalog, written by the first write through it — and only a
/// write (a create, replace, patch or apply) may create it. An object a
/// controller wrote straight to the store (store_stamped: a ReplicaSet's,
/// StatefulSet's or Job's Pod) is under a collection the executor may
/// never have been asked to write, and a delete there is answered "no
/// collection", the object left where it was. So that answer creates the
/// collection (a DRY-RUN merge patch of the same object: the dialect
/// describes it, the executor creates the collection and writes no
/// document) and asks the delete again, under the collection's guard.
const BOOT_NONE: u8 = 0;
/// The dry-run patch that creates the collection is in flight.
const BOOT_CREATING: u8 = 1;
/// The delete has been asked again: a second "no collection" is 503.
const BOOT_RETRIED: u8 = 2;

struct State {
    syscalls: *const SyscallTable,
    request_in: i32,
    doc_in: i32,
    response_out: i32,
    doc_out: i32,
    key_prefix: [u8; MAX_PREFIX],
    key_prefix_len: u8,
    /// `tomb = <prefix>`: where a completed delete leaves the object's last
    /// state for a watch's DELETED event (store_big's `tomb`).
    tomb: [u8; 48],
    tomb_len: u8,
    tomb_ms: u32,
    /// How long the dialect may take to answer ([`ANSWER_MS`]).
    answer_ms: u32,
    /// `blob = <prefix>`: a body `sha256:<hex>` is the staged body there.
    blob: [u8; 48],
    blob_len: u8,
    /// `fold = <key prefix>|<from>><to>[,…]` (_shared/strdata.rs): a
    /// write-only member folded into the stored one before the write leaves
    /// — a Secret's `stringData` into `data`, base64-encoded, as upstream's
    /// Secret strategy does on create and update.
    fold: [u8; 64],
    fold_len: u8,
    /// The decision container, a `blob` param arriving straight into
    /// `dec_cont`.
    dec_in: dec::BlobIn,
    dec_cont: [u8; DEC_CONT],
    dec_len: u16,
    dec_buf: [u8; BUF],
    dec_fault: u8,
    /// Work this step left for the next pass: a request served (another may
    /// wait unread), a reply read off `doc_in`, a bounded drain cut short.
    again: u8,
    /// The answer an output refused a record with for good (0: none): the
    /// step fails with it.
    write_refused: i32,
    dec_dropped: u32,
    dec_failed: u32,
    /// The Plan the decision came from (`plan` param), logged at load.
    plan: dec::PlanStamp,
    in_buf: [u8; BUF],
    /// A reply the output channel has not taken yet: `out_buf[out_at..out_len]`.
    out_buf: [u8; BUF],
    out_at: u32,
    out_len: u32,
    /// The request in flight: the decided record (its cid and carries),
    /// its op, and the object's key (marks removed).
    req: [u8; BUF],
    req_len: u32,
    op: i64,
    key: [u8; MAX_KEY],
    key_len: u16,
    phase: u8,
    /// The store calls of the request being served ([`Journal`]), and
    /// whether the request is held for a write the store has not decided.
    journal: Journal,
    held: u8,
    /// The held request's TAKE nonce ([`take_value`]): drawn when the
    /// request is first served, kept while it is held.
    take_nonce: [u8; 16],
    corr: u64,
    sent_ms: u64,
    /// The request message, envelope header first (heap).
    msg: *mut u8,
    msg_len: u32,
    parts: wire::PartWriter,
    frame: [u8; wire::ENVELOPE_HDR + wire::FRAME_PAYLOAD_MAX],
    /// The answer as it arrives (heap), and its reassembly.
    ans: *mut u8,
    reasm: wire::Reassembly,
    env: [u8; wire::FRAME_PAYLOAD_MAX],
    served: u32,
    refused: u32,
    timeouts: u32,
    /// Envelopes of answers no request awaited, drained and dropped.
    stale: u32,
    /// The request's collection bootstrap ([`BOOT_NONE`]…), and whether
    /// `req` is to be served again (the bootstrap's next message) instead
    /// of a new request read.
    boot: u8,
    redo: u8,
}

fn frame_field(frame: &[u8], number: u8) -> Option<(u8, &[u8])> {
    let count = *frame.first()? as usize;
    let mut p = 1usize;
    for _ in 0..count {
        let num = *frame.get(p)?;
        let ty = *frame.get(p + 1)?;
        let len = u16::from_le_bytes(frame.get(p + 2..p + 4)?.try_into().ok()?) as usize;
        let body = frame.get(p + 4..p + 4 + len)?;
        if num == number {
            return Some((ty, body));
        }
        p += 4 + len;
    }
    None
}

fn frame_i64(frame: &[u8], number: u8) -> Option<i64> {
    match frame_field(frame, number)? {
        (TY_I64, v) if v.len() == 8 => Some(i64::from_le_bytes(v.try_into().ok()?)),
        _ => None,
    }
}

fn put_field(out: &mut [u8], at: usize, number: u8, ty: u8, payload: &[u8]) -> Option<usize> {
    let len = u16::try_from(payload.len()).ok()?;
    let end = at.checked_add(4 + payload.len())?;
    let d = out.get_mut(at..end)?;
    d[0] = number;
    d[1] = ty;
    d[2..4].copy_from_slice(&len.to_le_bytes());
    d[4..].copy_from_slice(payload);
    Some(end)
}

/// `v` as decimal digits into `out`: its length.
fn dec(v: i64, out: &mut [u8; 24]) -> usize {
    let mut tmp = [0u8; 24];
    let mut u = v.unsigned_abs();
    let mut i = tmp.len();
    loop {
        i -= 1;
        tmp[i] = b'0' + (u % 10) as u8;
        u /= 10;
        if u == 0 || i == 1 {
            break;
        }
    }
    if v < 0 {
        i -= 1;
        tmp[i] = b'-';
    }
    let n = tmp.len() - i;
    out[..n].copy_from_slice(&tmp[i..]);
    n
}

/// A key or value part: bytes as they are, an integer as decimal.
fn part<'a>(f: Option<(u8, &'a [u8])>, digits: &'a mut [u8; 24]) -> &'a [u8] {
    match f {
        Some((TY_BYTES, b)) => b,
        Some((TY_I64, b)) if b.len() == 8 => {
            let n = dec(i64::from_le_bytes(b.try_into().unwrap_or([0; 8])), digits);
            &digits[..n]
        }
        _ => &[],
    }
}

/// Can a key segment be written inside a JSON string as it is? (A
/// Kubernetes name is a DNS label or subdomain; anything else is refused
/// rather than escaped into an id nobody named.)
fn plain_segment(s: &[u8]) -> bool {
    !s.is_empty()
        && s.iter()
            .all(|&b| b > 0x20 && b != b'"' && b != b'\\' && b < 0x7F)
}

/// The id a key's segments name, as JSON into `out`: `"name"` for one,
/// `["ns","name"]` for more. `prefix`: the leading segments only (a create
/// whose name is generated), always an array.
fn id_json(segs: &[&[u8]], prefix: bool, out: &mut [u8]) -> Option<usize> {
    let mut at = 0usize;
    let mut put = |b: &[u8], at: &mut usize| -> Option<()> {
        let end = at.checked_add(b.len())?;
        out.get_mut(*at..end)?.copy_from_slice(b);
        *at = end;
        Some(())
    };
    let array = prefix || segs.len() > 1;
    if array {
        put(b"[", &mut at)?;
    }
    for (i, s) in segs.iter().enumerate() {
        if !plain_segment(s) {
            return None;
        }
        if i > 0 {
            put(b",", &mut at)?;
        }
        put(b"\"", &mut at)?;
        put(s, &mut at)?;
        put(b"\"", &mut at)?;
    }
    if array {
        put(b"]", &mut at)?;
    }
    Some(at)
}

/// The dialect's outcome as the status store_big answers.
fn status_of(outcome: u8, flags: u8, op: i64) -> i64 {
    match outcome {
        OUT_OK if op == OP_APPLY && flags & RFLAG_CREATED != 0 => 201,
        OUT_OK => 200,
        OUT_NOT_FOUND => 404,
        OUT_EXISTS | OUT_CONFLICT | OUT_OWNERSHIP | OUT_COMPACTED => 409,
        OUT_INVALID => 422,
        OUT_MALFORMED => 400,
        OUT_TOO_LARGE => 413,
        OUT_BUSY | OUT_UNAVAILABLE | OUT_TIMEOUT => 503,
        _ => 500,
    }
}

impl State {
    fn sys(&self) -> &SyscallTable {
        // SAFETY: set once in module_new, the loader's table.
        unsafe { &*self.syscalls }
    }

    /// The store as the request being served sees it.
    fn store(&mut self) -> Store {
        // SAFETY: set once in module_new, the loader's table.
        Store::serving(unsafe { &*self.syscalls }, &mut self.journal)
    }

    fn msg_buf(&mut self) -> &mut [u8] {
        if self.msg.is_null() {
            return &mut [];
        }
        // SAFETY: MSG_CAP bytes of this module's heap, owned by `msg`.
        unsafe { core::slice::from_raw_parts_mut(self.msg, MSG_CAP) }
    }

    fn ans_buf(&mut self) -> &mut [u8] {
        if self.ans.is_null() {
            return &mut [];
        }
        // SAFETY: MSG_CAP bytes of this module's heap, owned by `ans`.
        unsafe { core::slice::from_raw_parts_mut(self.ans, MSG_CAP) }
    }

    /// The reply to the request in flight: its cid, `status`, `value` (when
    /// it fits a record; the chain reads a large object from the store),
    /// and its carries 30..39 as they came.
    fn reply(&mut self, status: i64, value: &[u8]) {
        let rl = (self.req_len as usize).min(BUF);
        // SAFETY: `rl` bytes of `req`, which nothing below writes.
        let req = unsafe { core::slice::from_raw_parts(self.req.as_ptr(), rl) };
        let cid = frame_i64(req, 1).unwrap_or(0);
        let mut carried = 0usize;
        for n in 30u8..=39 {
            if let Some((_, b)) = frame_field(req, n) {
                carried += 4 + b.len();
            }
        }
        let room = REPLY_RECORD_MAX.saturating_sub(1 + 3 * 4 + 16 + carried);
        let value = if value.len() <= room { value } else { &[] };
        let out = &mut self.out_buf;
        let mut count = 3u8;
        let p = put_field(out, 1, 1, TY_I64, &cid.to_le_bytes())
            .and_then(|p| put_field(out, p, 2, TY_I64, &status.to_le_bytes()))
            .and_then(|p| put_field(out, p, 3, TY_BYTES, value));
        let Some(mut p) = p else {
            self.out_len = 0;
            return;
        };
        for n in 30u8..=39 {
            if let Some((ty, b)) = frame_field(req, n) {
                match put_field(out, p, n, ty, b) {
                    Some(q) => {
                        p = q;
                        count += 1;
                    }
                    None => break,
                }
            }
        }
        out[0] = count;
        self.out_at = 0;
        self.out_len = p as u32;
        self.phase = PHASE_IDLE;
        self.boot = BOOT_NONE;
    }

    /// Write what is owed of the last reply. True when nothing is owed.
    fn flush_reply(&mut self) -> bool {
        if self.out_len == 0 || self.response_out < 0 {
            self.out_len = 0;
            return true;
        }
        let (at, len) = (self.out_at as usize, self.out_len as usize);
        let Some(rest) = self.out_buf.get(at..len) else {
            self.out_len = 0;
            return true;
        };
        // SAFETY: the channel reads `rest.len()` bytes at its pointer.
        let w = unsafe {
            (self.sys().channel_write)(self.response_out, rest.as_ptr() as *mut u8, rest.len())
        };
        if w > 0 {
            self.out_at += w as u32;
        } else if w < 0 && w != answer::RETRY {
            self.write_refused = w;
            return false;
        }
        if self.out_at >= self.out_len {
            self.out_at = 0;
            self.out_len = 0;
            self.served = self.served.wrapping_add(1);
            true
        } else {
            false
        }
    }

    /// Read one request record into `in_buf`: its length.
    fn read_request(&mut self) -> Option<usize> {
        // SAFETY: the loader's table, set in module_new.
        let sys = unsafe { &*self.syscalls };
        let chan = self.request_in;
        // SAFETY: reads into this module's own buffers, bounded by BUF.
        unsafe {
            let poll = (sys.channel_poll)(chan, POLL_IN);
            if poll <= 0 || (poll as u32) & POLL_IN == 0 {
                return None;
            }
            let buf = self.in_buf.as_mut_ptr();
            let pk = (sys.channel_peek)(chan, buf, BUF);
            let n = if pk == answer::INVALID {
                (sys.channel_read)(chan, buf, BUF)
            } else if pk <= 0 {
                return None;
            } else {
                match dec::frame_len(self.in_buf.get(..pk as usize)?) {
                    Some(fl) => (sys.channel_read)(chan, buf, fl),
                    None if (pk as usize) < BUF => return None,
                    None => {
                        (sys.channel_read)(chan, buf, BUF);
                        self.dec_failed = self.dec_failed.wrapping_add(1);
                        self.again = 1;
                        return None;
                    }
                }
            };
            (n > 0).then_some(n as usize)
        }
    }

    /// Run the fused decision over the `n`-byte record in `in_buf` into
    /// `dec_buf`: the outcome's length, `None` when it constructed nothing.
    fn decide(&mut self, n: usize) -> Option<usize> {
        let mut fields = [dec::Field {
            number: 0,
            value: dec::Value::Null,
        }; dec::MAX_PIPE_FIELDS];
        let raw = self.in_buf.get(..n)?;
        let Ok(nf) = dec::decode_frame(raw, &mut fields) else {
            self.dec_failed = self.dec_failed.wrapping_add(1);
            return None;
        };
        let params = [dec::Message {
            fields: &fields[..nf],
        }];
        let mut builder = dec::Builder::new();
        let mut sbuf = [0u8; dec::STAGE_SCRATCH_CAP];
        let mut scratch = dec::Scratch::new(&mut sbuf);
        let mut spent = 0u64;
        let cont = self.dec_cont.get(..self.dec_len as usize)?;
        if dec::run_decision_metered(cont, &params, &mut builder, &mut scratch, &mut spent).is_err()
        {
            self.dec_failed = self.dec_failed.wrapping_add(1);
            // Logged at the 1st, 2nd, 4th, … failure: the record is not
            // served, and nothing else would say why.
            if self.dec_failed.is_power_of_two() {
                let mut m = [0u8; 200];
                let mut n = 0usize;
                let mut put = |part: &[u8]| {
                    let k = part.len().min(m.len() - n);
                    m[n..n + k].copy_from_slice(&part[..k]);
                    n += k;
                };
                put(b"[store_doc] ");
                put(&self.key_prefix[..self.key_prefix_len as usize]);
                put(b": the fused decision failed closed: a rule read a field the record does not carry, or did not evaluate");
                unsafe { dev_log(self.sys(), 1, m.as_ptr(), n) };
            }
            return None;
        }
        if builder.message().fields.is_empty() {
            self.dec_dropped = self.dec_dropped.wrapping_add(1);
            return None;
        }
        match dec::encode_frame_scratch(&builder.message(), &scratch, &mut self.dec_buf) {
            Ok(m) => Some(m),
            Err(_) => {
                self.dec_failed = self.dec_failed.wrapping_add(1);
                None
            }
        }
    }

    /// Serve the request in `req`: answered at once (NOOP, PUT, refusals)
    /// or sent to the dialect (PHASE_SEND).
    fn serve(&mut self) {
        let rl = (self.req_len as usize).min(BUF);
        // SAFETY: `rl` bytes of `req`, which nothing below writes.
        let req = unsafe { core::slice::from_raw_parts(self.req.as_ptr(), rl) };
        let op = frame_i64(req, 2).unwrap_or(OP_NOOP);
        self.op = op;
        // The key: the prefix, then parts 3, 17, 18 (an integer as digits).
        let mut full = [0u8; MAX_KEY];
        let pl = self.key_prefix_len as usize;
        full[..pl].copy_from_slice(&self.key_prefix[..pl]);
        let mut kl = pl;
        for f in [3u8, 17, 18] {
            let mut digits = [0u8; 24];
            let p = part(frame_field(req, f), &mut digits);
            let Some(d) = full.get_mut(kl..kl + p.len()) else {
                self.reply(400, &[]);
                return;
            };
            d.copy_from_slice(p);
            kl += p.len();
        }
        let (key, marks) = view_split(&full[..kl]);
        let (view, manager, force, dry) = view_args(marks);
        self.key[..key.len()].copy_from_slice(key);
        self.key_len = key.len() as u16;
        // The value: parts 4..16 joined, an integer as digits.
        let mut value = [0u8; BUF];
        let mut vl = 0usize;
        for f in 4u8..=16 {
            let mut digits = [0u8; 24];
            let p = part(frame_field(req, f), &mut digits);
            let n = p.len().min(BUF - vl);
            value[vl..vl + n].copy_from_slice(&p[..n]);
            vl += n;
        }
        match op {
            OP_NOOP => return self.reply(204, &[]),
            OP_PUT => {
                // SAFETY: storage.object through the loader's table.
                let ok = unsafe { done(put_value(&self.store(), key, &value[..vl])) };
                return self.reply(if ok { 200 } else { 500 }, &[]);
            }
            OP_GET => {
                let mut got = [0u8; BUF];
                // SAFETY: storage.object through the loader's table.
                let read = unsafe { get_value(&self.store(), key, &mut got) };
                return match read {
                    Some(n) => self.reply(200, &got[..n]),
                    None => self.reply(404, &[]),
                };
            }
            OP_TAKE | OP_CLAIM => {
                // 200 with the value, taken by this request alone; 404 only
                // when it is not there. A take not decided this step holds
                // the request (the journal), and one that could not be
                // decided is 503, never "missing".
                if self.held == 0 {
                    let cid = frame_i64(req, 1).unwrap_or(0) as u64;
                    // SAFETY: the loader's table.
                    self.take_nonce = unsafe { take_nonce(self.sys(), cid ^ self.corr) };
                }
                if self.ans.is_null() {
                    return self.reply(503, &[]);
                }
                // Each read lands in the (idle) answer buffer: a TAKE
                // answers here, and never reaches the dialect.
                // SAFETY: MSG_CAP >= BUF bytes of this module's heap.
                let scratch = unsafe { core::slice::from_raw_parts_mut(self.ans, BUF) };
                let nonce = self.take_nonce;
                let st = self.store();
                let mut got = [0u8; BUF];
                // SAFETY: storage.object through the loader's table.
                let took =
                    unsafe { take_value(&st, key, &nonce, op == OP_CLAIM, &mut got, scratch) };
                return match took {
                    Took::Taken(n) => self.reply(200, got.get(..n).unwrap_or(&[])),
                    Took::Absent => self.reply(404, &[]),
                    Took::Waiting | Took::Failed => self.reply(503, &[]),
                };
            }
            OP_CREATE | OP_REPLACE | OP_PATCH_MERGE | OP_PATCH_JSON | OP_PATCH_SMP | OP_APPLY
            | OP_DELETE => {}
            _ => {
                self.refused = self.refused.wrapping_add(1);
                return self.reply(400, &[]);
            }
        }
        // `/<collection>/<id…>`: the path codec's key, read back.
        let Some(path) = key.strip_prefix(b"/") else {
            return self.reply(400, &[]);
        };
        let mut segs: [&[u8]; 6] = [&[]; 6];
        let mut ns = 0usize;
        for s in path.split(|b| *b == b'/') {
            if ns == segs.len() {
                return self.reply(400, &[]);
            }
            segs[ns] = s;
            ns += 1;
        }
        if ns < 2 || !plain_segment(segs[0]) {
            return self.reply(400, &[]);
        }
        let coll = segs[0];
        // A Pod's DELETE is graceful (_shared/podlive.rs): while anything of
        // it runs on its node, it is MARKED — deletionTimestamp, the moment
        // its grace ends, and deletionGracePeriodSeconds — a merge patch in
        // place of the delete, and stays (Terminating) until its node has
        // stopped it (pod_resolve deletes it then, outright). The grace is
        // the request's DeleteOptions', else the Pod's own; 0 (`--force
        // --grace-period=0`), or a Pod nothing of which runs, is deleted at
        // once — its tomb stating the grace, which its node's specs carry
        // (pod_specs.plan `gone`).
        let mut mark = [0u8; 160];
        let mut mark_len = 0usize;
        let pod_delete = op == OP_DELETE
            && coll == b"pods"
            && ns == 3
            && view.is_empty()
            && self.boot == BOOT_NONE;
        // A Namespace's DELETE is upstream's too: the namespace is MARKED —
        // deletionTimestamp and `status.phase: Terminating` — and stays
        // until its teardown (namespace.plan: sweep, then finalize) has
        // removed everything in it and deletes it. Deleting the record
        // outright would orphan every object it held.
        let ns_delete = op == OP_DELETE
            && coll == b"namespaces"
            && ns == 2
            && view.is_empty()
            && self.boot == BOOT_NONE;
        // A delete leaves the object's last state for the watch chain's
        // DELETED event BEFORE the delete: the chain reads the tomb when it
        // meets the delete in the change feed, which can be before this
        // node sees the answer. A delete that finds nothing, or is held by
        // a finalizer, leaves a tomb nothing reads; it expires.
        // Left once: a delete asked again after its collection bootstrap
        // has its tomb already.
        // The namespaces upstream never deletes (its NamespaceLifecycle
        // admission): refused, as it refuses them.
        if ns_delete
            && (segs[1] == b"default" || segs[1] == b"kube-system" || segs[1] == b"kube-public")
        {
            let mut m = [0u8; 320];
            let mut l = append(&mut m, 0, b"{\"kind\":\"Status\",\"apiVersion\":\"v1\",\"metadata\":{},\"status\":\"Failure\",\"message\":\"namespaces \\\"");
            l = append(&mut m, l, segs[1]);
            l = append(&mut m, l, b"\\\" is forbidden: this namespace may not be deleted\",\"reason\":\"Forbidden\",\"details\":{\"name\":\"");
            l = append(&mut m, l, segs[1]);
            l = append(&mut m, l, b"\",\"kind\":\"namespaces\"},\"code\":403}");
            return self.reply(403, m.get(..l).unwrap_or(&[]));
        }
        if op == OP_DELETE
            && (self.tomb_len > 0 || pod_delete || ns_delete)
            && view.is_empty()
            && self.boot == BOOT_NONE
        {
            let st = self.store();
            // SAFETY: storage.object reads through the loader's table.
            if let Some((p, n)) = unsafe { read_whole(&st, key, DOC_MAX) } {
                // SAFETY: `n` bytes read_whole filled at `p`, freed below.
                let obj = unsafe { core::slice::from_raw_parts(p, n) };
                let how = if pod_delete {
                    // SAFETY: storage reads and the clock through the
                    // loader's table.
                    unsafe { pod_delete_how(&st, obj, &value[..vl]) }
                } else if ns_delete {
                    // SAFETY: the clock through the loader's table.
                    unsafe { ns_delete_how(&st, obj) }
                } else {
                    PodDel::Outright(None)
                };
                match how {
                    PodDel::Outright(g) => {
                        if self.tomb_len > 0 {
                            self.leave_tomb(obj, g);
                        }
                    }
                    PodDel::Mark(g, until) => mark_len = mark_patch(g, until, &mut mark),
                    PodDel::Terminate(now) => mark_len = terminate_patch(now, &mut mark),
                    PodDel::Already | PodDel::Wait => {}
                }
                // SAFETY: read_whole's allocation, no longer read.
                unsafe { heap_free(self.sys(), p) };
                match how {
                    // Marked already: the delete is under way, as it was.
                    PodDel::Already => return self.reply(200, &[]),
                    // A read not answered yet: the request is held (the
                    // journal) and served again; never a delete decided
                    // without it. One refused for good fails the request
                    // (500, below).
                    PodDel::Wait => {
                        if !self.journal.held() {
                            self.reply(503, &[]);
                        }
                        return;
                    }
                    _ => {}
                }
            }
        }
        // A create whose key ends at the collection or namespace names no
        // object: its name is generated, its namespace stated.
        let generated = op == OP_CREATE && segs[ns - 1].is_empty();
        let ids = if generated {
            &segs[1..ns - 1]
        } else {
            &segs[1..ns]
        };
        let mut idb = [0u8; MAX_KEY + 16];
        let il = if generated && ids.is_empty() {
            0
        } else {
            match id_json(ids, generated, &mut idb) {
                Some(n) => n,
                None => return self.reply(400, &[]),
            }
        };
        // A staged body: its bytes, read whole onto the heap.
        let mut staged: *mut u8 = core::ptr::null_mut();
        let body: &[u8] = if self.blob_len > 0 && value[..vl].starts_with(b"sha256:") {
            let mut bk = [0u8; MAX_KEY];
            let bl = self.blob_len as usize;
            let hex = &value[7..vl];
            let Some(d) = bk.get_mut(bl..bl + hex.len()) else {
                return self.reply(413, &[]);
            };
            d.copy_from_slice(hex);
            bk[..bl].copy_from_slice(&self.blob[..bl]);
            // SAFETY: storage.object reads through the loader's table.
            match unsafe { read_whole(&self.store(), &bk[..bl + hex.len()], DOC_MAX) } {
                Some((p, n)) => {
                    staged = p;
                    // SAFETY: `n` bytes read_whole filled at `p`.
                    unsafe { core::slice::from_raw_parts(p, n) }
                }
                None => {
                    let m = b"[store_doc] a staged body is gone or past the heap - REFUSED";
                    // SAFETY: logging through the loader's table.
                    unsafe { dev_log(self.sys(), 1, m.as_ptr(), m.len()) };
                    return self.reply(413, &[]);
                }
            }
        } else {
            &value[..vl]
        };
        // `fold` (_shared/strdata.rs): a write-only member — a Secret's
        // `stringData` — folded into the stored one on the heap, so what
        // the dialect writes (and every reader reads) is `data` alone.
        let mut folded: *mut u8 = core::ptr::null_mut();
        let body: &[u8] = match self.fold_body(op, key, body) {
            Ok(Some((p, n))) => {
                folded = p;
                // SAFETY: `n` bytes fold_body wrote at `p`, freed below.
                unsafe { core::slice::from_raw_parts(p, n) }
            }
            Ok(None) => body,
            Err(st) => {
                if !staged.is_null() {
                    // SAFETY: read_whole's allocation, no longer read.
                    unsafe { heap_free(self.sys(), staged) };
                }
                return self.reply(st, &[]);
            }
        };
        let (dop, body_tag) = match op {
            // A graceful Pod delete: the mark, a merge patch.
            OP_DELETE if mark_len > 0 => (doc_exec::OP_PATCH_MERGE, J_PATCH),
            OP_CREATE => (doc_exec::OP_INSERT, J_DOC),
            OP_REPLACE => (doc_exec::OP_REPLACE, J_DOC),
            OP_PATCH_MERGE => (doc_exec::OP_PATCH_MERGE, J_PATCH),
            OP_PATCH_JSON => (doc_exec::OP_PATCH_JSON, J_PATCH),
            OP_PATCH_SMP => (doc_exec::OP_PATCH_KEYED, J_PATCH),
            OP_APPLY => (doc_exec::OP_APPLY, J_DOC),
            _ => (doc_exec::OP_DELETE, 0),
        };
        let mut flags = if force { FLAG_FORCE } else { 0 } | if dry { FLAG_DRY_RUN } else { 0 };
        // The collection bootstrap: the object merged with nothing, a dry
        // run, so the executor creates the collection and stores nothing.
        let creating = op == OP_DELETE && self.boot == BOOT_CREATING;
        let (dop, body_tag, body): (u8, u8, &[u8]) = if creating {
            flags = FLAG_DRY_RUN;
            (doc_exec::OP_PATCH_MERGE, J_PATCH, b"{}")
        } else if mark_len > 0 {
            // Answered as the patch it is (no collection bootstrap: a patch
            // creates its collection).
            self.op = OP_PATCH_MERGE;
            (dop, body_tag, mark.get(..mark_len).unwrap_or(&[]))
        } else {
            (dop, body_tag, body)
        };
        let manager: &[u8] = if manager.is_empty() {
            b"unknown"
        } else {
            manager
        };
        // The revision the request states (field 28); the one a body
        // states is the dialect's to read (`rv.if`, the schema's).
        let expected = frame_i64(req, 28).filter(|r| *r > 0 && !creating);
        self.corr = self.corr.wrapping_add(1);
        let corr = self.corr;
        let n = {
            let out = self
                .msg_buf()
                .get_mut(wire::ENVELOPE_HDR..)
                .unwrap_or(&mut []);
            (|| {
                let mut w = FieldWriter::request(out, corr, DIALECT_KUBERNETES, 0, 0, dop, flags)?;
                w.field(J_COLLECTION, &[coll])?;
                if il > 0 {
                    let tag = if generated { J_ID_PREFIX } else { J_ID };
                    w.field(tag, &[&idb[..il]])?;
                }
                if body_tag != 0 {
                    w.field(body_tag, &[body])?;
                }
                w.field(J_MANAGER, &[manager])?;
                if !view.is_empty() {
                    w.field(J_VIEW, &[view])?;
                    w.field(J_SCOPE_NAME, &[view])?;
                }
                if let Some(r) = expected {
                    w.field(J_IF_REVISION, &[&(r as u64).to_le_bytes()])?;
                }
                Some(w.finish())
            })()
        };
        if !staged.is_null() {
            // SAFETY: read_whole's allocation, no longer read.
            unsafe { heap_free(self.sys(), staged) };
        }
        if !folded.is_null() {
            // SAFETY: fold_body's allocation, no longer read.
            unsafe { heap_free(self.sys(), folded) };
        }
        let Some(n) = n else {
            return self.reply(413, &[]);
        };
        self.msg_len = n as u32;
        self.parts = wire::PartWriter::new(corr as u32, wire::MSG_JSON_DOC_REQUEST, n);
        self.reasm.reset();
        // SAFETY: the clock through the loader's table.
        self.sent_ms = unsafe { dev_millis(self.sys()) };
        self.phase = PHASE_SEND;
    }

    /// The body with the `fold` rule for `key` applied, on the heap —
    /// `Ok(None)` when no rule names the key or the body carries nothing to
    /// fold; `Err(status)` for a body the rule refuses (400: a member that
    /// is not a string) or one past the heap (413).
    fn fold_body(
        &mut self,
        op: i64,
        key: &[u8],
        body: &[u8],
    ) -> Result<Option<(*mut u8, usize)>, i64> {
        // A copy: the store read below borrows `self`.
        let fold = self.fold;
        let rule = fold.get(..self.fold_len as usize).unwrap_or(&[]);
        let Some((from, to)) = sd_rule(rule, key) else {
            return Ok(None);
        };
        let patch = match op {
            OP_CREATE | OP_REPLACE | OP_APPLY => false,
            OP_PATCH_MERGE | OP_PATCH_SMP | OP_PATCH_JSON => true,
            _ => return Ok(None),
        };
        // Nothing names the member: nothing to fold, and no heap spent.
        let mut quoted = [0u8; 66];
        let Some(q) = quoted.get_mut(..from.len() + 2) else {
            return Ok(None);
        };
        q[0] = b'"';
        q[1..from.len() + 1].copy_from_slice(from);
        q[from.len() + 1] = b'"';
        let q = &quoted[..from.len() + 2];
        if !body.windows(q.len()).any(|w| w == q) && op != OP_PATCH_JSON {
            return Ok(None);
        }
        if op == OP_PATCH_JSON {
            let mut slash = [0u8; 65];
            let Some(sl) = slash.get_mut(..from.len() + 1) else {
                return Ok(None);
            };
            sl[0] = b'/';
            sl[1..].copy_from_slice(from);
            if !body.windows(sl.len()).any(|w| w == &*sl) {
                return Ok(None);
            }
        }
        // The output: base64 is 4/3 of what it encodes, and a member's
        // bytes never outnumber its literal; the scratch holds one value.
        let out_n = body.len().saturating_mul(2).saturating_add(256);
        let scratch_n = body.len().saturating_add(16);
        if out_n + scratch_n > FOLD_MAX {
            return Err(413);
        }
        // SAFETY: this module's heap, through the loader's table.
        let p = unsafe { heap_alloc(self.sys(), (out_n + scratch_n) as u32) };
        if p.is_null() {
            return Err(413);
        }
        // SAFETY: `out_n + scratch_n` bytes just allocated, disjoint halves.
        let (out, scratch) = unsafe {
            (
                core::slice::from_raw_parts_mut(p, out_n),
                core::slice::from_raw_parts_mut(p.add(out_n), scratch_n),
            )
        };
        let mut o = JpOut::new(out);
        let r = if op == OP_PATCH_JSON {
            // Whether the stored object has `to`: an add below it needs it.
            let st = self.store();
            // SAFETY: storage.object reads through the loader's table.
            let has_to = match unsafe { read_whole(&st, key, DOC_MAX) } {
                Some((sp, sn)) => {
                    // SAFETY: `sn` bytes read_whole filled at `sp`.
                    let doc = unsafe { core::slice::from_raw_parts(sp, sn) };
                    let has = jp_get(doc, to).is_some_and(|v| jp_kind(v) == b'{');
                    // SAFETY: read_whole's allocation, no longer read.
                    unsafe { heap_free(self.sys(), sp) };
                    has
                }
                None => false,
            };
            sd_fold_json_patch(body, from, to, has_to, &mut o, scratch)
        } else {
            sd_fold(body, from, to, patch, &mut o, scratch)
        };
        match r {
            Ok(true) => Ok(Some((p, o.n))),
            Ok(false) => {
                // SAFETY: the allocation above, unused.
                unsafe { heap_free(self.sys(), p) };
                Ok(None)
            }
            Err(e) => {
                // SAFETY: the allocation above, no longer read.
                unsafe { heap_free(self.sys(), p) };
                Err(match e {
                    JpErr::Full => 413,
                    _ => 400,
                })
            }
        }
    }

    /// Send what is left of the request: `true` once all of it has gone.
    fn send(&mut self) -> bool {
        let len = self.msg_len as usize;
        let chan = self.doc_out;
        let sys = self.syscalls;
        // SAFETY: the loader's table, set in module_new.
        let sys = unsafe { &*sys };
        if len <= wire::FRAME_PAYLOAD_MAX {
            let buf = self.msg_buf();
            if !wire::write_envelope_hdr(buf, wire::MSG_JSON_DOC_REQUEST, len) {
                return true;
            }
            let total = wire::ENVELOPE_HDR + len;
            // SAFETY: `total` bytes of the heap message.
            let w = unsafe { (sys.channel_write)(chan, buf.as_mut_ptr(), total) };
            if w < 0 && w != answer::RETRY {
                self.write_refused = w;
            }
            return w == total as i32;
        }
        while !self.parts.done() {
            let (msg, frame) = (self.msg, &mut self.frame);
            // SAFETY: MSG_CAP bytes of the heap message; `len` of them written.
            let body = unsafe { core::slice::from_raw_parts(msg.add(wire::ENVELOPE_HDR), len) };
            let Some(n) = self.parts.frame(body, frame) else {
                return true;
            };
            // SAFETY: `n` bytes of the frame buffer.
            let w = unsafe { (sys.channel_write)(chan, frame.as_mut_ptr(), n) };
            if w != n as i32 {
                if w < 0 && w != answer::RETRY {
                    self.write_refused = w;
                }
                return false;
            }
            self.parts.sent();
        }
        true
    }

    /// Take the dialect's answer when it has come, and reply.
    fn receive(&mut self) {
        let sys = self.syscalls;
        // SAFETY: the loader's table, set in module_new.
        let sys = unsafe { &*sys };
        for _ in 0..64 {
            // SAFETY: reads into this module's own buffer.
            let Some((mt, n)) = (unsafe { read_envelope(sys, self.doc_in, &mut self.env) }) else {
                break;
            };
            let whole = match mt {
                wire::MSG_JSON_DOC_RESPONSE => {
                    // SAFETY: `n` bytes of `env`, which nothing below writes.
                    let env = unsafe { core::slice::from_raw_parts(self.env.as_ptr(), n) };
                    let Some(d) = self.ans_buf().get_mut(..n) else {
                        continue;
                    };
                    d.copy_from_slice(env);
                    Some(n)
                }
                wire::MSG_PART => {
                    // SAFETY: `n` bytes of `env`, which nothing below writes.
                    let env = unsafe { core::slice::from_raw_parts(self.env.as_ptr(), n) };
                    let (mut r, ans) = (self.reasm, self.ans);
                    // SAFETY: MSG_CAP bytes of the heap answer buffer.
                    let buf = unsafe { core::slice::from_raw_parts_mut(ans, MSG_CAP) };
                    let got = r.take(env, buf);
                    self.reasm = r;
                    match got {
                        Ok(Some((wire::MSG_JSON_DOC_RESPONSE, total))) => Some(total),
                        _ => None,
                    }
                }
                _ => None,
            };
            if let Some(total) = whole {
                if self.answer(total) {
                    return;
                }
            }
            // A record was read: what is left of the answer may already
            // wait unread.
            self.again = 1;
        }
        // SAFETY: the clock through the loader's table.
        let now = unsafe { dev_millis(sys) };
        if now.saturating_sub(self.sent_ms) > u64::from(self.answer_ms) {
            self.timeouts = self.timeouts.wrapping_add(1);
            let m = b"[store_doc] the dialect did not answer in time - 503";
            // SAFETY: logging through the loader's table.
            unsafe { dev_log(self.sys(), 1, m.as_ptr(), m.len()) };
            self.reply(503, &[]);
        }
    }

    /// Read and drop what the dialect sends while no request awaits it.
    fn drain_stale(&mut self) {
        let sys = self.syscalls;
        // SAFETY: the loader's table, set in module_new.
        let sys = unsafe { &*sys };
        for _ in 0..64 {
            // SAFETY: reads into this module's own buffer.
            if unsafe { read_envelope(sys, self.doc_in, &mut self.env) }.is_none() {
                self.reasm.reset();
                return;
            }
            self.stale = self.stale.wrapping_add(1);
        }
        // The bound was reached: the rest is drained in the next pass.
        self.again = 1;
        self.reasm.reset();
    }

    /// The answer in `ans[..total]`: replied when it is this request's.
    fn answer(&mut self, total: usize) -> bool {
        let ans = self.ans;
        if ans.is_null() {
            return false;
        }
        // SAFETY: `total` bytes of the heap answer buffer, read-only below
        // (the reply and the tomb write elsewhere).
        let body = unsafe { core::slice::from_raw_parts(ans, total) };
        let Some(a) = JsonResponse::decode_up_to(body, MSG_CAP) else {
            return false;
        };
        if a.corr_id != self.corr {
            // A late answer to a request that already timed out.
            return false;
        }
        // A delete under a collection the executor has no descriptor for:
        // created, then the delete asked again ([`BOOT_CREATING`]).
        if self.op == OP_DELETE {
            let next = match (self.boot, a.outcome) {
                (BOOT_NONE, OUT_NO_COLLECTION) => Some(BOOT_CREATING),
                (BOOT_CREATING, _) => Some(BOOT_RETRIED),
                _ => None,
            };
            if let Some(b) = next {
                if b == BOOT_CREATING {
                    let m = b"[store_doc] delete: the collection has no descriptor (its objects were written past the executor) - creating it";
                    // SAFETY: logging through the loader's table.
                    unsafe { dev_log(self.sys(), 2, m.as_ptr(), m.len()) };
                }
                self.boot = b;
                self.redo = 1;
                self.phase = PHASE_IDLE;
                return true;
            }
        }
        let status = match a.outcome {
            // Still no collection after creating it: not decided, retry.
            OUT_NO_COLLECTION if self.op == OP_DELETE => 503,
            o => status_of(o, a.flags, self.op),
        };
        let text = a.field(JR_TEXT).unwrap_or(&[]);
        // SAFETY: the clock through the loader's table.
        let took = unsafe { dev_millis(self.sys()) }.saturating_sub(self.sent_ms);
        if status >= 500 || took > SLOW_ANSWER_MS {
            let mut m = [0u8; 120];
            let mut d = [0u8; 24];
            let mut l = append(&mut m, 0, b"[store_doc] answer op=");
            let k = dec(self.op, &mut d);
            l = append(&mut m, l, &d[..k]);
            l = append(&mut m, l, b" outcome=");
            let k = dec(i64::from(a.outcome), &mut d);
            l = append(&mut m, l, &d[..k]);
            l = append(&mut m, l, b" status=");
            let k = dec(status, &mut d);
            l = append(&mut m, l, &d[..k]);
            l = append(&mut m, l, b" ms=");
            let k = dec(took as i64, &mut d);
            l = append(&mut m, l, &d[..k]);
            // SAFETY: logging through the loader's table.
            unsafe { dev_log(self.sys(), 2, m.as_ptr(), l.min(m.len())) };
        }
        // A refusal the client cannot act on (too large, unavailable,
        // anything internal) is said here with the engine's reason; the
        // rest (absent, conflicts, invalid) are the client's answers.
        if let Some(e) = a
            .field(JR_ERROR)
            .filter(|e| !e.is_empty() && (status == 413 || status >= 500))
        {
            let mut m = [0u8; 200];
            let mut l = append(&mut m, 0, b"[store_doc] refused: ");
            l = append(&mut m, l, e);
            // SAFETY: logging through the loader's table.
            unsafe { dev_log(self.sys(), 2, m.as_ptr(), l.min(m.len())) };
        }
        self.reply(status, text);
        true
    }

    /// Leave `obj` as the deleted key's tombstone (store_big's `tomb`);
    /// `grace` the delete's, when it is a Pod's ([`pod_delete_how`]).
    fn leave_tomb(&mut self, obj: &[u8], grace: Option<u64>) {
        let tl = self.tomb_len as usize;
        let kl = self.key_len as usize;
        if tl == 0 || obj.is_empty() || tl + kl > MAX_KEY {
            return;
        }
        let mut tk = [0u8; MAX_KEY];
        tk[..tl].copy_from_slice(&self.tomb[..tl]);
        tk[tl..tl + kl].copy_from_slice(&self.key[..kl]);
        // The deadline as a moment (`_shared/tomb.rs`): wall time when the
        // clock is trusted, else this boot's; drawn through the journal, so
        // a held delete builds the tomb (and its index) it first asked.
        let mut moment = [0u8; 64];
        // SAFETY: the clock through the loader's table.
        let ml = unsafe { tomb_deadline(&self.store(), self.tomb_ms as u64, &mut moment) };
        let deadline = &moment[..ml.min(moment.len())];
        // The request message is spent: the tomb is assembled there.
        let v = self.msg_buf();
        let mut l = 0usize;
        l = append(v, l, b"{\"deadline\":\"");
        l = append(v, l, deadline);
        l = append(v, l, b"\",\"obj\":");
        l = append(v, l, obj);
        l = append(v, l, b"}");
        if l >= v.len() {
            return;
        }
        let (msg, store) = (self.msg, self.store());
        // SAFETY: `l` bytes of the heap message just written. A tomb the
        // store has not decided holds the request: served again, its
        // journal asks the same write again. Its expiry index first
        // ([`put_tomb_at`]): no tomb without the entry that ends it.
        unsafe {
            if !put_tomb_at(
                &store,
                &self.tomb[..tl],
                &self.key[..kl],
                deadline,
                self.tomb_ms as u64,
                obj,
                grace,
            ) {
                return;
            }
            let v = core::slice::from_raw_parts(msg, l);
            let _ = put_value(&store, &tk[..tl + kl], v);
        }
    }
}

/// What a Pod's DELETE does ([`pod_delete_how`]).
#[derive(Clone, Copy)]
enum PodDel {
    /// Deleted at once, its tomb stating this grace (`None`: not a Pod's).
    Outright(Option<u64>),
    /// Marked: this grace, ending at this moment (Unix ms).
    Mark(u64, u64),
    /// A Namespace marked Terminating (deletionTimestamp: now, when the
    /// clock is trusted), its teardown to finish the delete.
    Terminate(Option<u64>),
    /// Marked already: the delete is where it was.
    Already,
    /// A read not answered yet: asked again.
    Wait,
}

/// What a DELETE (its body `opts`: DeleteOptions, or an Eviction) does to
/// the Pod `pod`, as upstream's API server and kubelet decide it between
/// them (_shared/podlive.rs). A clock not trusted yet (a board before SNTP)
/// cannot say when the grace ends: the Pod is deleted at once, its node
/// still given the grace.
unsafe fn pod_delete_how(st: &Store, pod: &[u8], opts: &[u8]) -> PodDel {
    let asked = pl_asked(opts);
    let grace = asked.unwrap_or_else(|| pl_own(pod));
    if grace == 0 || !pl_waits(pod) {
        return PodDel::Outright(Some(grace));
    }
    let marked = j_get2(pod, b"metadata", b"deletionTimestamp").is_some_and(|t| t != b"null");
    if marked {
        return PodDel::Already;
    }
    let node = j_get2(pod, b"spec", b"nodeName").unwrap_or(&[]);
    let uid = j_get2(pod, b"metadata", b"uid").unwrap_or(&[]);
    match pl_live(st, node, uid) {
        None => PodDel::Wait,
        Some(false) => PodDel::Outright(Some(grace)),
        Some(true) => match mo_trusted_ms(st.table()) {
            Some(now) => PodDel::Mark(grace, now.saturating_add(grace.saturating_mul(1000))),
            None => PodDel::Outright(Some(grace)),
        },
    }
}

/// The mark of a graceful delete, a merge patch:
/// What a DELETE does to the Namespace `obj`: marked Terminating, or
/// already so.
unsafe fn ns_delete_how(st: &Store, obj: &[u8]) -> PodDel {
    if j_get2(obj, b"status", b"phase") == Some(&b"Terminating"[..]) {
        return PodDel::Already;
    }
    PodDel::Terminate(mo_trusted_ms(st.table()))
}

/// `{"metadata":{"deletionTimestamp":"<now>"},"status":{"phase":"Terminating"}}`
/// (no deletionTimestamp from a clock not trusted yet).
fn terminate_patch(now: Option<u64>, out: &mut [u8; 160]) -> usize {
    let mut l = 0usize;
    if let Some(now) = now {
        let mut ts = [0u8; 20];
        pl_rfc3339(now, &mut ts);
        l = append(out, 0, b"{\"metadata\":{\"deletionTimestamp\":\"");
        l = append(out, l, &ts);
        l = append(out, l, b"\"},");
    } else {
        l = append(out, l, b"{");
    }
    append(out, l, b"\"status\":{\"phase\":\"Terminating\"}}")
}

/// `{"metadata":{"deletionTimestamp":"<until>","deletionGracePeriodSeconds":<grace>}}`.
/// Its length.
fn mark_patch(grace: u64, until: u64, out: &mut [u8; 160]) -> usize {
    let mut ts = [0u8; 20];
    pl_rfc3339(until, &mut ts);
    let mut d = [0u8; 20];
    let dn = mo_dec(grace, &mut d, 0);
    let mut l = append(out, 0, b"{\"metadata\":{\"deletionTimestamp\":\"");
    l = append(out, l, &ts);
    l = append(out, l, b"\",\"deletionGracePeriodSeconds\":");
    l = append(out, l, d.get(..dn).unwrap_or(&[]));
    append(out, l, b"}}")
}

/// One envelope from `chan` into `buf`: `(type, payload length)`.
unsafe fn read_envelope(sys: &SyscallTable, chan: i32, buf: &mut [u8]) -> Option<(u8, usize)> {
    if chan < 0 {
        return None;
    }
    let poll = (sys.channel_poll)(chan, POLL_IN);
    if poll <= 0 || (poll as u32) & POLL_IN == 0 {
        return None;
    }
    let mut hdr = [0u8; wire::ENVELOPE_HDR];
    if (sys.channel_read)(chan, hdr.as_mut_ptr(), wire::ENVELOPE_HDR) < wire::ENVELOPE_HDR as i32 {
        return None;
    }
    let n = u16::from_le_bytes([hdr[1], hdr[2]]) as usize;
    if n > buf.len() {
        let mut sink = [0u8; 256];
        let mut left = n;
        while left > 0 {
            let k = left.min(sink.len());
            if (sys.channel_read)(chan, sink.as_mut_ptr(), k) <= 0 {
                break;
            }
            left -= k;
        }
        return None;
    }
    if n > 0 && ((sys.channel_read)(chan, buf.as_mut_ptr(), n) as usize) < n {
        return None;
    }
    Some((hdr[0], n))
}

unsafe fn ptr_copy(dst: *mut u8, src: *const u8, n: usize) {
    let mut i = 0usize;
    while i < n {
        *dst.add(i) = *src.add(i);
        i += 1;
    }
}

mod params_def {
    use super::ptr_copy;
    use super::State;
    use super::MAX_PREFIX;

    fluxor_rt::define_params! {
        State;

        1, key_prefix, str, 0
            => |s, d, len| {
                let n = if len > MAX_PREFIX { MAX_PREFIX } else { len };
                s.key_prefix_len = n as u8;
                if n > 0 { ptr_copy(s.key_prefix.as_mut_ptr(), d, n); }
            };

        2, tomb, str, 0
            => |s, d, len| {
                let n = if len > 48 { 48 } else { len };
                s.tomb_len = n as u8;
                if n > 0 { ptr_copy(s.tomb.as_mut_ptr(), d, n); }
            };

        // How long a tomb stays, ms (default TOMB_MS).
        4, tomb_ms, u32, 300000
            => |s, d, len| { s.tomb_ms = super::p_u32(d, len, 0, super::TOMB_MS); };

        // How long the dialect may take to answer a write, ms (default
        // ANSWER_MS): past it the write is answered 503, never left hanging.
        5, answer_ms, u32, 30000
            => |s, d, len| { s.answer_ms = super::p_u32(d, len, 0, super::ANSWER_MS).max(1); };

        3, blob, str, 0
            => |s, d, len| {
                let n = if len > 48 { 48 } else { len };
                s.blob_len = n as u8;
                if n > 0 { ptr_copy(s.blob.as_mut_ptr(), d, n); }
            };

        6, fold, str, 0
            => |s, d, len| {
                let n = if len > 64 { 64 } else { len };
                s.fold_len = n as u8;
                if n > 0 { ptr_copy(s.fold.as_mut_ptr(), d, n); }
            };

        // `blob`: the container's own bytes, in chunks of at most 255, the
        // first led by its whole length (chronicle blob_core). One cut short
        // or past its buffer is a fault, never a truncation.
        15, decision, blob, 0
            => |s, d, len| { s.dec_in.take(&mut s.dec_cont, core::slice::from_raw_parts(d, len)); };

        // The sealed Plan's digest, 32 bytes (`@plan_compiler`, `param:
        // plan`; chronicle plan_stamp_core): logged at load, otherwise inert.
        // Any other length is a fault, like a bad `decision`.
        16, plan, blob, 0
            => |s, d, len| { s.plan.take(core::slice::from_raw_parts(d, len)); };
    }
}

fluxor_rt::module_facts! { state: State, arena: ARENA }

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
    unsafe {
        if syscalls.is_null() || state.is_null() {
            return -1;
        }
        if state_size < core::mem::size_of::<State>() {
            return -2;
        }
        let s = &mut *(state as *mut State);
        let sys = &*(syscalls as *const SyscallTable);
        s.syscalls = syscalls as *const SyscallTable;
        s.request_in = in_chan;
        s.response_out = out_chan;
        s.doc_in = dev_channel_port(sys, PORT_INPUT, 1);
        s.journal.init();
        s.doc_out = dev_channel_port(sys, PORT_OUTPUT, 1);
        s.out_at = 0;
        s.out_len = 0;
        s.phase = PHASE_IDLE;
        s.corr = 0;
        s.dec_in = dec::BlobIn::new();
        s.dec_len = 0;
        s.dec_fault = 0;
        s.again = 0;
        s.write_refused = 0;
        s.plan = dec::PlanStamp::new();
        s.key_prefix_len = 0;
        s.tomb_len = 0;
        s.boot = BOOT_NONE;
        s.redo = 0;
        s.blob_len = 0;
        s.fold_len = 0;
        s.parts = wire::PartWriter::new(0, 0, 0);
        s.reasm = wire::Reassembly::new();
        params_def::set_defaults(s);
        params_def::parse_tlv(s, params, params_len);
        if s.dec_in.given() {
            match s.dec_in.whole() {
                Some(n) if dec::scan_decision_container(&s.dec_cont[..n]).is_ok() => {
                    s.dec_len = n as u16;
                }
                _ => s.dec_fault = 1,
            }
        }
        let plan = s.plan.check();
        if plan == dec::Stamp::Malformed {
            s.dec_fault = 1;
            let m = b"[store_doc] FAULT: plan param is not a 32-byte digest";
            dev_log(sys, 1, m.as_ptr(), m.len());
        } else if s.dec_fault != 0 {
            let m = b"[store_doc] FAULT: decision param invalid, truncated, or needs a builtin not in this build";
            dev_log(sys, 1, m.as_ptr(), m.len());
        } else if plan == dec::Stamp::Held {
            let mut line = [0u8; dec::PLAN_LOG_CAP];
            let n = s.plan.log_line(b"[store_doc] init", &mut line);
            dev_log(sys, 3, line.as_ptr(), n);
        }
        if s.doc_in < 0 || s.doc_out < 0 {
            return -3;
        }
        s.msg = heap_alloc(sys, MSG_CAP as u32);
        s.ans = heap_alloc(sys, MSG_CAP as u32);
        if s.msg.is_null() || s.ans.is_null() {
            let m = b"[store_doc] no heap for its message buffers";
            dev_log(sys, 1, m.as_ptr(), m.len());
            return -4;
        }
        0
    }
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    if state.is_null() {
        return StepReturn::Continue;
    }
    // SAFETY: the loader's instance arena, constructed by module_new.
    let s = unsafe { &mut *(state as *mut State) };
    if s.syscalls.is_null() || s.request_in < 0 {
        return StepReturn::Continue;
    }
    if s.dec_fault != 0 {
        // Said at load: a decision this module cannot run serves nothing.
        return StepReturn::error(answer::INVALID);
    }
    s.again = 0;
    step_body(s);
    if s.write_refused != 0 {
        return StepReturn::error(s.write_refused);
    }
    arm_wake(s);
    StepReturn::Continue
}

/// Arm the next step: the next pass when work is left for it, else the
/// dialect's answer deadline while a request awaits one. A request
/// arriving, an answer from the dialect, a full output draining and the
/// store answering a held write step the module by themselves.
fn arm_wake(s: &State) {
    let sys = s.sys();
    // SAFETY: the clock through the loader's table.
    let mut wake = Wake::new(unsafe { dev_millis(sys) });
    if s.again != 0 {
        wake.again();
    }
    if s.phase == PHASE_SEND || s.phase == PHASE_WAIT {
        wake.at(s
            .sent_ms
            .saturating_add(u64::from(s.answer_ms))
            .saturating_add(1));
    }
    // SAFETY: the loader's table.
    unsafe { wake.arm(sys) };
}

/// One step's work.
fn step_body(s: &mut State) {
    // What is owed goes first; nothing new is read until it has.
    if !s.flush_reply() {
        return;
    }
    match s.phase {
        PHASE_SEND => {
            if s.send() {
                s.phase = PHASE_WAIT;
            } else {
                // The dialect is not reading: it may be writing an answer
                // to a request already answered (503 past `answer_ms`),
                // which it finishes only once that answer is read — so
                // answers are read here too (a stale one is dropped by its
                // corr), and past `answer_ms` this request is 503 as well,
                // never a writer stalled for good.
                s.receive();
                if s.out_len > 0 {
                    s.flush_reply();
                }
            }
            if s.phase == PHASE_IDLE {
                // Answered (or redone): the next request in the next pass.
                s.again = 1;
            }
            return;
        }
        PHASE_WAIT => {
            s.receive();
            if s.out_len > 0 {
                s.flush_reply();
            }
            if s.phase == PHASE_IDLE {
                s.again = 1;
            }
            return;
        }
        _ => {}
    }
    // No request awaits an answer: one arriving now is to a request already
    // answered 503 (past `answer_ms`). Drained and dropped — left in the
    // channel, a large one blocks the dialect part-way through writing it,
    // and it never reads the next request (2026-10-18: one late 1 MiB
    // answer wedged every write behind it).
    s.drain_stale();
    if s.redo != 0 {
        // The same request, its next message (a collection bootstrap).
        s.redo = 0;
        s.journal.reset();
    } else if s.held == 0 {
        let Some(n) = s.read_request() else {
            return;
        };
        let len = if s.dec_len > 0 {
            match s.decide(n) {
                Some(l) => {
                    let (d, r) = (&s.dec_buf, &mut s.req);
                    r[..l].copy_from_slice(&d[..l]);
                    l
                }
                None => {
                    // Dropped by the decision: the next request in the next
                    // pass.
                    s.again = 1;
                    return;
                }
            }
        } else {
            let (d, r) = (&s.in_buf, &mut s.req);
            r[..n].copy_from_slice(&d[..n]);
            n
        };
        s.req_len = len as u32;
        s.journal.reset();
    } else {
        s.journal.begin();
    }
    s.serve();
    if s.journal.held() {
        // A write of this request is undecided: nothing the serve staged
        // goes out, and the request is served again next step.
        s.held = 1;
        s.out_len = 0;
        s.out_at = 0;
        s.phase = PHASE_IDLE;
        return;
    }
    s.held = 0;
    if s.journal.refusal().is_some() {
        // A read of this request was refused for good: what the serve
        // concluded from it — absent, nothing running, a listing ended
        // short — is not the store's answer, and asking again answers the
        // same. Answered 500 at once, whatever it staged: nothing goes to the
        // dialect on it.
        s.reply(500, &[]);
    }
    // Answered: the pre-images kept for a replay are not needed.
    s.journal.settle();
    if s.phase == PHASE_SEND && s.send() {
        s.phase = PHASE_WAIT;
    }
    s.flush_reply();
    // A request served: the next may already wait unread.
    s.again = 1;
}
