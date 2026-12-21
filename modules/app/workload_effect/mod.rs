//! Chronicle connector for the `workload` contract and its host-process
//! companion (`host_process`).
//!
//! See `manifest.toml` for the record layouts. The chains decide what happens
//! to a sandbox; this performs the op, keeps the one thing that cannot live in
//! the store — the live workload handles — and reports what it observes:
//! lifecycle transitions (WAIT), and, for a host process, its output, exec
//! results and PTY traffic, which are sessions on the host's workload
//! provider's lane (`host_process::session`).

#![no_std]

use core::convert::TryInto;
use core::ffi::c_void;

use abi::contracts::net::identity as idn;
use abi::contracts::workload as wl;
use abi::platform::linux::host_process as hp;
use abi::SyscallTable;
use fluxor_abi as abi;
use fluxor_contracts::graph::env_bind;
use fluxor_contracts::graph::{self as cgraph, Endpoint};
use fluxor_contracts::params_tlv;

use fluxor_rt::*;
pub mod argv {
    include!("../_shared/argv.rs");
}
pub use argv::*;
// `Got`, `refused` and the rate-limited `ReadNag` of every store read.
const MAX_KEY: usize = 256;
pub mod head_rev {
    use super::*;
    include!("../_shared/head_rev.rs");
}
use fluxor_sdk::crypto::sha256::*;
pub use head_rev::*;
// The moment a run starts, as a record keeps one (`mo_now`).
pub mod moment {
    use super::*;
    include!("../_shared/moment.rs");
}
pub use moment::*;
// A Graph object's `spec.endpoints`, read where its flxa is.
pub mod json {
    include!("../_shared/json.rs");
}
pub use json::*;
// A Pod's network declarations, as its node record carries them.
pub mod netdecl {
    include!("../_shared/netdecl.rs");
}
pub use netdecl::*;
pub mod wake {
    use super::*;
    include!("../_shared/wake.rs");
}
use wake::Wake;

const WL_CREATE: u32 = abi::registry::workload::CREATE;
const WL_START: u32 = abi::registry::workload::START;
const WL_WAIT: u32 = abi::registry::workload::WAIT;
const WL_SIGNAL: u32 = abi::registry::workload::SIGNAL;
const WL_DESTROY: u32 = abi::registry::workload::DESTROY;
const WL_PAUSE: u32 = abi::registry::workload::PAUSE;
const WL_RESUME: u32 = abi::registry::workload::RESUME;
const WL_CAPS: u32 = abi::registry::workload::CAPS;
/// The name a host's workload provider (`linux_workload`) is bound by, for
/// `workload` and for `host_process`'s CAPS (`kernel::BIND` NAME). A graph
/// or pack workload is the kernel's own backend's (handle -1).
const HOST_PROVIDER: &[u8] = b"host";
/// A host process's sessions: its own output, a command, a terminal, as
/// records on the workload provider's lane (`sess_out` down, `sess_in` up).
use abi::platform::linux::host_process::session as hs;
/// The largest session record either way: its frame head, the session
/// number and one `OUTPUT` at most.
const SESS_REC: usize = hs::FRAME_HDR + 4 + hs::OUTPUT_MAX;
/// The largest session record this module writes: an `OPEN` with its
/// command, or an `INPUT` of a terminal's queued bytes.
const SESS_OUT_REC: usize = hs::FRAME_HDR + hs::OPEN_HEAD + CMD_MAX;
/// A command or terminal command line at most.
const CMD_MAX: usize = 1024;
/// Commands and terminals open at once.
const MAX_SESS: usize = MAX_TTY + 4;
/// The carried context of the op that opened a session (fields 30..39 and
/// 254), kept as a record of its own for the event that ends it.
const CARRY_MAX: usize = 2048;
/// The most of a session's output one event carries.
const OUT_CHUNK: usize = 4096;
/// Session records read from the lane in one step at most.
const SESS_READS: usize = 8;
/// The lane's ports: `sess_in` (input 7), `sess_out` (output 3).
const SESS_IN: u8 = 7;
const SESS_OUT: u8 = 3;

const CAPS_OP_SIGNAL: u32 = abi::contracts::workload::caps::SIGNAL;
const CAPS_OP_PAUSE: u32 = abi::contracts::workload::caps::PAUSE;
const SIG_TERM: u32 = wl::SIG_TERM;
const SIG_KILL: u32 = wl::SIG_KILL;

const WL_CREATE_HEADER: usize = wl::CREATE_HEADER_SIZE;
/// The node's owner facts (`workload::OWNERS`): where a new workload's owner
/// slot and generation are read, which its address and name-service context
/// are given under.
const WL_OWNERS: u32 = abi::registry::workload::OWNERS;
/// The OWNERS answer at most: its head and a record per owner the node
/// holds (a sandbox each, the node's own, and drained ones still listed).
const OWNERS_BUF: usize = wl::owners::HEADER_LEN + wl::owners::RECORD_LEN * 2 * MAX_SB;
/// The workload an identity names (a caller that lost its handle).
const WL_LOOKUP: u32 = abi::registry::workload::LOOKUP;
/// `LOOKUP` answered, `DESTROY` by identity served.
const CAPS_OP_LOOKUP: u32 = abi::contracts::workload::caps::LOOKUP;
/// A CREATE the kernel says is live (`EXISTS`) but `LOOKUP` cannot find is
/// asked again this many times before it is reported failed.
const CREATE_EEXIST_RETRIES: u8 = 8;
const POSTURE_SHARED: u8 = 0;
const POSTURE_ISOLATED: u8 = 1;
/// A workload that is a module subgraph (a composed graph), realised by the
/// kernel's fmod-graph backend from the node's own modules. A bare-metal
/// node runs these and packs (`SOURCE_FMOD_PACK`), never a host process.
const SOURCE_FMOD_GRAPH: u8 = 0;
const SOURCE_HOST_PROCESS: u8 = 1;
/// A workload that brings its own modules: a pulled workload image (its
/// composed-graph layer, and one `.fmod` layer per module), staged by the kernel as
/// the workload's code — each module admitted by its pin, the layer digest.
const SOURCE_FMOD_PACK: u8 = 2;
/// The pack reference ahead of the pins and the composed graph
/// (`workload::pack_ref`).
const PACK_REF: usize = abi::contracts::workload::pack_ref::SIZE;
const PIN: usize = abi::contracts::workload::pack_ref::PIN_SIZE;
/// FXMT, as `fluxor build` lays out a module table: its header and one entry
/// per module (`fmod::table`), each module placed so its code (past the
/// module header, `fmod::header`) starts on a 4 KiB boundary of the table.
/// The layout is Fluxor's; only the magic and the version are values the
/// wire module does not carry.
use abi::wire::fmod;
const FXMT_MAGIC: u32 = 0x544D_5846;
const FXMT_VERSION: u16 = 1;
const CODE_ALIGN: usize = 4096;
/// Layers of one workload image: its composed graph and up to 64 modules — one
/// subgraph holds at most 64 (Fluxor's `MAX_ADD_MODULES`), and the image
/// plane refuses a manifest past it with its count (image.plan `ans`).
const MAX_LAYERS: usize = 65;
/// A pack is assembled in a grant from the kernel's elastic region, taken
/// at the first pack and kept for every one after: grants are not freed one
/// by one, so the node pays only when it runs a workload image, and only
/// for the largest. A grant grows by doubling (the smaller one is not
/// returned), so what it holds stays under twice the largest pack.
const ELASTIC_ALLOC: u32 = abi::registry::resource::ELASTIC_ALLOC;
const PACK_MIN: usize = 1 << 20;
/// The kernel's pack pool: no larger pack could be staged.
const PACK_MAX: usize = 16 << 20;
/// One read per step: a provider (fat32 on metal) answers within its budget.
const READ_CHUNK: usize = 64 * 1024;
const MANIFESTS_PREFIX: &[u8] = b"/image-manifests/";
/// /image-config/<pack>: a workload image's config as image.plan records it,
/// the endpoints it listens on as aligned `protocols=` / `ports=` lists.
const CONFIGS_PREFIX: &[u8] = b"/image-config/";
/// /pod-specs/<id>: a graph Pod's node record (pod_resolve's), whose
/// container `ports` are aligned `protocols=` / `ports=` lists, as an image
/// config's are: the endpoints the Pod itself is granted.
const POD_SPECS_PREFIX: &[u8] = b"/pod-specs/";
use abi::contracts::net::net_proto::grant as ep_grant;
/// The most endpoints one workload is granted.
const MAX_ENDPOINTS: usize = ep_grant::MAX_ADMITTED_ENDPOINTS;
/// One `net`/`endpoint` CREATE option, whole (`wl::opt` entry framing).
const EP_OPT: usize =
    1 + wl::endpoint::NS.len() + 1 + wl::endpoint::KEY.len() + 3 + wl::endpoint::LEN;
/// /image-manifests/<pack> at the layer bound: the store modules' value
/// bound (`MAX_VALUE`, 6144 B — 4224 B of digests, the sizes, the names).
const MAX_MANIFEST: usize = 6144;
const MAX_DIR: usize = 96;
const FS_OPEN: u32 = abi::registry::fs::OPEN;
const FS_READ: u32 = abi::registry::fs::READ;
const FS_CLOSE: u32 = abi::registry::fs::CLOSE;
/// `storage.object`: the composed graph of a graph-backed workload is read from
/// the Graph object (`graphs.nanocloud.io/v1`, `kubectl apply`'d to the
/// plane and replicated to every node) at `/graphs.nanocloud.io/<name>`,
/// whose `spec.flxa` carries it as hex.
const OBJ_GET: u32 = abi::registry::storage_object::GET;
const OBJ_RANGE_GET: u32 = abi::registry::storage_object::RANGE_GET;
const OBJ_CLOSE: u32 = abi::registry::storage_object::CLOSE;
const GRAPHS_PREFIX: &[u8] = b"/graphs.nanocloud.io/";
const MAX_GRAPH: usize = 64;
const FLXA_FIELD: &[u8] = b"\"flxa\":\"";
/// `OWNER_RESOLVER`'s family byte for an IPv4 server.
const NET_FAM_IPV4: u8 = 4;
const OPT_REQUIRED: u8 = 0x01;
/// How long a workload's address may take to be added (the Linux net
/// provider waits up to 2 s for the owner's facts) before its CREATE is
/// reported failed and the workload destroyed.
const ADDR_WAIT_MS: u64 = 10_000;
/// A workload whose address the net provider refused: the CREATE's answer.
const ADDR_UNAVAILABLE: i64 = answer::ADDRESS_UNAVAILABLE as i64;
/// No answer from the net provider within [`ADDR_WAIT_MS`].
const ADDR_TIMED_OUT: i64 = answer::TIMED_OUT as i64;
/// A graph or image workload's CREATE refused because an endpoint it
/// declares is held by another workload on the node's shared addresses
/// (the kernel's `EXISTS` for a CREATE carrying endpoints, its identity
/// not live): the CREATE's answer, `ADDRESS_IN_USE`.
const ENDPOINT_HELD: i64 = answer::ADDRESS_IN_USE as i64;
/// A graph workload's volumes (field 10) as its CREATE named them, kept so
/// each is withdrawn from the node's workload `fs` layer when it goes.
const BINDS_MAX: usize = 1024;
/// owner_fs `ctl` records: `[cmd][uid 16][dst_len][dst][vol_len][volume]
/// [path_len u16][path][ro]`, `cmd` 1 ADD, 2 REMOVE (uid and dst alone).
const CTL_ADD: u8 = 1;
const CTL_REMOVE: u8 = 2;
const CTL_DST_MAX: usize = 48;
const CTL_VOL_MAX: usize = 15;
const CTL_PATH_MAX: usize = 128;
const CTL_REC: usize = 1 + 16 + 1 + CTL_DST_MAX + 1 + CTL_VOL_MAX + 2 + CTL_PATH_MAX + 1;
/// The largest `addr_evt` record a net provider declares.
const ADDR_EVT_MAX: usize = 265;
/// The node's volume provider's file system (`linux_volume`, bound by the
/// name `volumes`), which a host directory beneath a volume root is lent
/// from: the runtime's own file system refuses every path beneath the
/// volume roots.
const CTL_VOLUMES: &[u8] = b"volumes";

const ST_RUNNING: u8 = wl::STATE_RUNNING;
const ST_EXITED: u8 = wl::STATE_EXITED;
const ST_SIGNALLED: u8 = wl::STATE_SIGNALLED;
const ST_PAUSED: u8 = wl::STATE_PAUSED;
/// Being realised after the workload provider's asynchronous CREATE.
const ST_CREATING: u8 = wl::STATE_CREATING;
/// It could not be realised; the code is why.
const ST_FAILED: u8 = wl::STATE_FAILED;

const OP_CREATE: i64 = 1;
const OP_START: i64 = 2;
const OP_DESTROY: i64 = 3;
const OP_SIGNAL: i64 = 4;
const OP_PAUSE: i64 = 5;
const OP_RESUME: i64 = 6;
const OP_EXEC: i64 = 7;
const OP_TTY_OPEN: i64 = 8;
const OP_TTY_CLOSE: i64 = 9;
const OP_TTY_IN: i64 = 10;

const EV_STATUS: i64 = 1;
const EV_LOG: i64 = 2;
const EV_EXEC: i64 = 3;
const EV_TTY_OUT: i64 = 4;
const EV_TTY_STATUS: i64 = 5;
const EV_BOOT: i64 = 6;
const EV_TTY_IN: i64 = 7;

const TY_BYTES: u8 = 0;
const TY_I64: u8 = 1;
const CARRY_LO: u8 = 30;
const CARRY_HI: u8 = 39;
/// The record's carried context (chronicle `CARRY_FIELD`): one nested
/// message, echoed unchanged beside the legacy 30..=39 range.
const CARRY_FIELD: u8 = 254;

const REQ_BUF: usize = 8192;
const EV_BUF: usize = 8192;
/// `pack=<name>;layers=<64 hex>,…;at=<index>,…` for every layer at most.
const BAD_MAX: usize = 32 + MAX_ID + MAX_LAYERS * 65 + MAX_LAYERS * 3;
const MAX_ID: usize = 128;
/// A moment's text at most (`mo_now`: `m<20 digits>@<32 hex>` fits).
const MOMENT_MAX: usize = 64;
/// Workloads held at once, a finished one until it is destroyed: a node keeps
/// a sandbox for every container of every Pod it hosts, its exit and logs
/// with it, running or not — so this is the node's own sandbox table (the
/// kernel's owner table, which the host's workload provider matches), and a
/// create past it is refused (`failed`, -12) by the kernel, not here.
const MAX_SB: usize = 64;
const MAX_TTY: usize = 4;
const MAX_SRC: usize = 4096;
/// A host process's CREATE options at most (its volumes), and the room a
/// graph's env binds may add to it.
const MAX_OPTS: usize = 4096;
const EXEC_CAP: usize = 2048;
const TTY_IN_CAP: usize = 1024;
const INPUTS: usize = 6;
const EXEC_SEEN: usize = 16;

#[repr(C)]
#[derive(Clone, Copy)]
struct Sandbox {
    in_use: bool,
    started: bool,
    exited: bool,
    paused: bool,
    sig_sent: u8,
    pause_sent: u8,
    id_len: u8,
    handle: i32,
    /// The last lifecycle label reported, so a re-offered CREATE for a live id
    /// re-reports rather than creates twice.
    last: u8,
    id: [u8; MAX_ID],
    /// The moment START started its process (`_shared/moment.rs`), carried by
    /// every status of the run: a run's start is the runtime's to say, not
    /// something a reader infers from having seen it running.
    run_len: u8,
    run_at: [u8; MOMENT_MAX],
    /// Its address, added by the node's net provider before it was reported
    /// created, and removed (`ADDR_DEL`) when it is destroyed.
    has_addr: bool,
    addr: [u8; 4],
    /// A graph workload's volumes (field 10 of its CREATE), lent through
    /// the node's workload `fs` layer: each withdrawn when it is destroyed.
    binds_len: u16,
    binds: [u8; BINDS_MAX],
    /// A host process, the workload provider's (its sessions are on that
    /// provider's lane); else the kernel's graph backend's.
    host: bool,
    /// Its own output's session (`LOG`), opened once START started it: its
    /// number, 0 for none.
    log_sid: u32,
    /// The `LOG` open is still to be written (the lane was full).
    log_open_owed: bool,
    /// Output emitted and not yet given back as credit.
    log_credit_owed: u32,
}

const SB_EMPTY: Sandbox = Sandbox {
    in_use: false,
    started: false,
    exited: false,
    paused: false,
    sig_sent: 0,
    pause_sent: 0,
    id_len: 0,
    handle: -1,
    last: 0,
    id: [0; MAX_ID],
    run_len: 0,
    run_at: [0; MOMENT_MAX],
    has_addr: false,
    addr: [0; 4],
    binds_len: 0,
    binds: [0; BINDS_MAX],
    host: false,
    log_sid: 0,
    log_open_owed: false,
    log_credit_owed: 0,
};

/// A command (`EXEC`) or a terminal (`TTY`) joined to a host process: a
/// session on the workload provider's lane.
#[repr(C)]
#[derive(Clone, Copy)]
struct Sess {
    in_use: bool,
    /// `hs::EXEC` or `hs::TTY`.
    kind: u8,
    /// Its workload ended with its provider (a handle answered
    /// `BAD_HANDLE`): the session's end is reported without an `EXITED`.
    lost: bool,
    /// `CLOSE` asked (TTY_CLOSE) and still to be written: the slot is freed
    /// once it is.
    close_owed: bool,
    /// `EOF` still to be written (a command takes no input).
    eof_owed: bool,
    sid: u32,
    /// The event's id: a terminal's tail, a command's workload id.
    name_len: u8,
    name: [u8; MAX_ID],
    /// The workload it is joined to.
    sb_len: u8,
    sb: [u8; MAX_ID],
    /// The op's correlation and carried context, for the event that ends
    /// the session (a command's result, a terminal's open or refusal).
    cid: i64,
    carry_len: u16,
    carry: [u8; CARRY_MAX],
    /// A command's output so far (past [`EXEC_CAP`] it is credited and
    /// dropped, as the old one-call EXEC answered at most that much).
    out_len: u16,
    out: [u8; EXEC_CAP],
    /// Output taken and not yet given back as credit.
    credit_owed: u32,
    /// A terminal's input not yet written.
    in_len: u16,
    /// The revision of the last input taken (op field 5): the same bytes
    /// re-offered before their key is cleared are not typed twice.
    in_rev: i64,
    input: [u8; TTY_IN_CAP],
}

const SESS_EMPTY: Sess = Sess {
    in_use: false,
    kind: 0,
    lost: false,
    close_owed: false,
    eof_owed: false,
    sid: 0,
    name_len: 0,
    name: [0; MAX_ID],
    sb_len: 0,
    sb: [0; MAX_ID],
    cid: 0,
    carry_len: 0,
    carry: [0; CARRY_MAX],
    out_len: 0,
    out: [0; EXEC_CAP],
    credit_owed: 0,
    in_len: 0,
    in_rev: 0,
    input: [0; TTY_IN_CAP],
};

/// Output read from the lane and owed to `event_out`, a chunk an event.
#[repr(C)]
struct Owed {
    /// `EV_LOG` or `EV_TTY_OUT`; 0 when nothing is owed.
    kind: i64,
    sid: u32,
    id_len: u8,
    id: [u8; MAX_ID],
    at: u16,
    len: u16,
    buf: [u8; hs::OUTPUT_MAX],
}

/// A workload image being read into a pack, a step at a time (a provider
/// may answer RETRY): one at a time, and no other op is taken meanwhile —
/// they wait in their channels, so none is lost or reordered behind it.
#[repr(C)]
struct Asm {
    active: bool,
    cid: i64,
    req_len: u16,
    req: [u8; REQ_BUF],
    n: u8,
    hex: [[u8; 64]; MAX_LAYERS],
    size: [u32; MAX_LAYERS],
    /// Where each layer lands in `buf`: the composed graph at the end of the CREATE
    /// arg, each module at its place in the table.
    at: [u32; MAX_LAYERS],
    buf: *mut u8,
    /// Where the composed graph lands once its env binds are written out
    /// (`bind_env`), and the room it has there; the graph layer as read
    /// (`at[0]`) lies past that room.
    bound_at: u32,
    bound_room: u32,
    pack_at: u32,
    pack_len: u32,
    cur: u8,
    file: i32,
    got: u32,
    hasher: Sha256,
    /// The manifest the pack is (its /image-manifests/ name), for a failed
    /// pack's report of the layers it could not use.
    name: [u8; MAX_ID],
    name_len: u8,
    /// The pack's CREATE is the one `creating` holds: a kernel refusal of
    /// its pins (DENIED) names every module layer.
    pending: bool,
    /// The endpoints the image listens on (`[protocol][port u16 LE]`), from
    /// its config: what its CREATE grants the workload's owner.
    ep: [[u8; wl::endpoint::LEN]; MAX_ENDPOINTS],
    ep_n: u8,
}

/// A CREATE the kernel stages over several calls (`IN_PROGRESS`): asked
/// again each step with the same spec, byte for byte, until it answers the
/// handle. The spec is the pack grant (a workload image) or `cbuf`. No other
/// op is taken meanwhile, so the spec cannot change under it.
#[repr(C)]
struct Pend {
    active: bool,
    /// The CREATE answered `EXISTS` and the LOOKUP after it is not answered
    /// yet: the LOOKUP is asked again, not the CREATE (a caller has one call
    /// out to a provider, so a new one would be refused until it expired).
    looking: bool,
    eexist: u8,
    /// The CREATE grants endpoints: its `EXISTS`, once no live workload
    /// answers its identity, is an endpoint held by another
    /// ([`ENDPOINT_HELD`]).
    endpoints: bool,
    cid: i64,
    req_len: u16,
    req: [u8; REQ_BUF],
    arg: *mut u8,
    arg_len: u32,
    /// A pack's module table, the CREATE's `data` (null for a graph).
    data: *mut u8,
    data_len: u32,
    /// The CREATE answered `handle`, and the workload's address (`addr`)
    /// was asked of the node's net provider: it is reported created once
    /// the provider says the address is added, failed (and destroyed) if
    /// it refuses or says nothing by `deadline`.
    net: bool,
    /// A host process: CREATE goes to the workload provider (`host_wl`).
    host: bool,
    /// The workload provider answered the CREATE with `handle` and is
    /// realising the workload (its WAIT answers `STATE_CREATING`): it is
    /// asked each step until it is realised or has failed.
    realising: bool,
    handle: i32,
    addr: [u8; 4],
    deadline: u64,
    /// The keys of the lanes this module holds into the workload's vaults
    /// kept under their owner's key (`seal_in`, [`seal_lanes`]): each takes
    /// the owner's key once the CREATE answers, before START.
    seal_keys: [u8; wl::MAX_CALLER_LANES],
    seal_n: u8,
    /// The owner's key, derived from the node's vault before the CREATE is
    /// asked ([`owner_key`]) and zeroed once written.
    key: [u8; OWNER_KEY_LEN],
    key_ready: bool,
}

#[repr(C)]
struct State {
    /// What the host's workload provider realizes of the host-process
    /// source (`host_process::CAPS` through the `host` binding, asked once it
    /// is bound: 0 until then): a read-only root, numeric groups, the strict
    /// group policy.
    hp_caps: u32,
    /// The handle bound to the host's workload provider (`BIND workload`
    /// NAME `host`): CREATE of a host process, and LOOKUP and DESTROY by
    /// identity of one. Negative until bound (a node with no workload
    /// provider — a bare-metal one — never binds it).
    host_wl: i32,
    /// The workload provider's `CAPS` word, through `host_wl`.
    host_ops: u32,
    /// The handle the `host_process` CAPS are asked through; -1 until bound.
    host_hp: i32,
    /// A workload whose DESTROY is owed ([`destroy`]); -1 for none.
    doomed: i32,
    /// Which of the provider's two CAPS words are read ([`host_bind`]).
    host_read: u8,
    /// The workload provider's lane: session records down (`sess_out`) and
    /// up (`sess_in`). -1 unwired.
    sess_out: i32,
    sess_in: i32,
    /// The next session number (never 0, which names none).
    next_sid: u32,
    sessions: [Sess; MAX_SESS],
    /// Output owed to `event_out` (read before anything else on the lane).
    owed: Owed,
    /// One session record read from the lane.
    srec: [u8; SESS_REC],
    /// One session record being written.
    swr: [u8; SESS_OUT_REC],
    syscalls: *const SyscallTable,
    inputs: [i32; INPUTS],
    event_out: i32,
    /// The node's workload `fs` layer's `ctl` (owner_fs): the volumes lent
    /// to graph workloads. -1 unwired.
    fs_ctl: i32,
    /// The node's net provider's address control (`addr_ctl`) and its events
    /// (`addr_evt`): workloads' addresses and name-service contexts. -1
    /// unwired.
    addr_ctl: i32,
    addr_evt: i32,
    resolved: u8,
    /// The workload backend's `CAPS` word.
    caps_ops: u32,
    next_input: u8,
    boot: [u8; 20],
    boot_len: u8,
    booted: u8,

    sandboxes: [Sandbox; MAX_SB],
    /// The exec requests already run (by their name, carried at 30), so a
    /// level-triggered re-offer before its result lands does not run twice.
    execs: [[u8; MAX_ID]; EXEC_SEEN],
    /// Sessions that ended in this boot: a re-offered open between the end and
    /// its recorded status must not run the command again.
    tty_done: [[u8; MAX_ID]; EXEC_SEEN],
    tty_done_lens: [u8; EXEC_SEEN],
    tty_done_next: u8,
    exec_lens: [u8; EXEC_SEEN],
    /// The revision each was read at: a request name the caller reuses (a
    /// probe's) runs again once rewritten.
    exec_revs: [i64; EXEC_SEEN],
    exec_next: u8,

    /// An event the ring has not taken (all or the unsent tail): delivered
    /// before anything else happens, so no event is ever lost or torn.
    pend: [u8; EV_BUF],
    pend_at: u16,
    pend_len: u16,

    req: [u8; REQ_BUF],
    ev: [u8; EV_BUF],

    /// The elastic grant packs are assembled in (null until the first).
    grant: *mut u8,
    grant_len: usize,
    /// The node's blob cache, where a pulled image's layers are files named
    /// by their sha256.
    blobs: [u8; MAX_DIR],
    blobs_len: u8,
    /// The `blobs` param as given when it is past [`MAX_DIR`]: refused at
    /// construction, never run with no blob cache.
    blobs_over: usize,
    asm: Asm,
    creating: Pend,
    /// A failed pack's cached layers, as the record its status event carries
    /// (`pack=<name>;layers=<hex>,…;at=<index>,…`).
    bad: [u8; BAD_MAX],
    /// The pack whose layers were already named bad to image_heal. Every
    /// layer is verified against its digest here before it is staged, so a
    /// refusal that survives one re-fetch was never about the bytes: naming
    /// them again only drops and re-pulls a cache that is already right,
    /// for as long as the Pod is retried.
    blamed: [u8; MAX_ID],
    blamed_len: u8,
    /// An op whose store read, or whose call to the workload provider, was
    /// not answered yet ("not yet", not absence): taken again, before any new op, on a later step.
    held_op: [u8; REQ_BUF],
    held_op_len: u16,
    /// Work this step left for the next pass: an op taken (another may wait
    /// unread), a staged CREATE or a pack read that moved, session records
    /// read off the lane.
    again: u8,
    /// The kernel had no randomness for the boot's nonce: asked again
    /// `RANDOM_RETRY_MS` later.
    rand_wait: u8,
    /// The answer `event_out` refused an event with for good (0: none): the
    /// step fails with it.
    write_refused: i32,
    /// The spec of a graph or host workload's CREATE, held while staged.
    cbuf: [u8; WL_CREATE_HEADER + MAX_SRC + MAX_OPTS],
    /// A graph workload's environment, decoded for its env binds.
    envb: [u8; MAX_OPTS],
    /// The node's owner facts, read for a new workload's owner slot.
    owners: [u8; OWNERS_BUF],
    /// The node vault's owner-key master ([`OWNER_MASTER_LABEL`]), opened at
    /// the first workload that needs an owner's key; -1 until then.
    owner_master: i32,
    /// One `addr_evt` frame (a provider's events are at most this).
    evt: [u8; ADDR_EVT_MAX],
    /// This module's refused store reads, said rate-limited (`ReadNag`).
    nag: ReadNag,
    /// The cluster's Pod and Service ranges (`cluster_cidr`,
    /// `service_cidr`): what no workload's network declarations may route.
    ranges: [([u8; 4], u8); 2],
    /// The two params as given, read at construction.
    cl_txt: [u8; MAX_CIDR],
    cl_len: u8,
    sv_txt: [u8; MAX_CIDR],
    sv_len: u8,
    /// The workload provider's uid on a `rooted` node (`provider_uid`): what
    /// no workload sharing the node's namespaces may run as. 0: not
    /// configured, no check.
    provider_uid: u32,
}

/// The longest `cluster_cidr` / `service_cidr` param.
const MAX_CIDR: usize = 32;

mod params_def {

    use super::p_u32;
    use super::State;
    use super::MAX_CIDR;
    use super::MAX_DIR;

    fluxor_rt::define_params! {
        State;

        1, blobs, str, 0
            => |s, d, len| {
                if len > MAX_DIR {
                    s.blobs_over = len;
                    return;
                }
                s.blobs_len = len as u8;
                if len > 0 { core::ptr::copy_nonoverlapping(d, s.blobs.as_mut_ptr(), len); }
            };

        2, cluster_cidr, str, 0
            => |s, d, len| {
                // Past the bound it is no CIDR: refused at construction.
                let n = len.min(MAX_CIDR);
                s.cl_len = if len > MAX_CIDR { u8::MAX } else { n as u8 };
                if n > 0 { core::ptr::copy_nonoverlapping(d, s.cl_txt.as_mut_ptr(), n); }
            };

        3, service_cidr, str, 0
            => |s, d, len| {
                let n = len.min(MAX_CIDR);
                s.sv_len = if len > MAX_CIDR { u8::MAX } else { n as u8 };
                if n > 0 { core::ptr::copy_nonoverlapping(d, s.sv_txt.as_mut_ptr(), n); }
            };

        4, provider_uid, u32, 0
            => |s, d, len| { s.provider_uid = p_u32(d, len, 0, 0); };
    }
}

// ---- record helpers ----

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

fn frame_i64(frame: &[u8], number: u8) -> Option<i64> {
    match frame_field(frame, number) {
        Some((TY_I64, b)) if b.len() == 8 => Some(i64::from_le_bytes(b.try_into().unwrap())),
        _ => None,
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

fn put_field(out: &mut [u8], at: usize, number: u8, ty: u8, payload: &[u8]) -> Option<usize> {
    if payload.len() > u16::MAX as usize || at + 4 + payload.len() > out.len() {
        return None;
    }
    out[at] = number;
    out[at + 1] = ty;
    out[at + 2..at + 4].copy_from_slice(&(payload.len() as u16).to_le_bytes());
    out[at + 4..at + 4 + payload.len()].copy_from_slice(payload);
    Some(at + 4 + payload.len())
}

fn parse_u32(b: &[u8]) -> u32 {
    let mut v: u64 = 0;
    for &c in b {
        if !c.is_ascii_digit() {
            break;
        }
        v = (v * 10 + (c - b'0') as u64).min(u32::MAX as u64);
    }
    v as u32
}

/// Decimal digits as a u64, saturating; 0 for none.
fn parse_u64(b: &[u8]) -> u64 {
    let mut v: u64 = 0;
    for &c in b {
        if !c.is_ascii_digit() {
            break;
        }
        v = v.saturating_mul(10).saturating_add((c - b'0') as u64);
    }
    v
}

fn parse_ipv4(v: &[u8]) -> Option<[u8; 4]> {
    let mut out = [0u8; 4];
    let mut n = 0usize;
    for part in v.split(|&c| c == b'.') {
        if n == 4 || part.is_empty() || part.len() > 3 {
            return None;
        }
        let x = parse_u32(part);
        if x > 255 || !part.iter().all(|c| c.is_ascii_digit()) {
            return None;
        }
        out[n] = x as u8;
        n += 1;
    }
    (n == 4).then_some(out)
}

// ---- events ----

impl State {
    fn can_emit(&self) -> bool {
        self.pend_len == 0
    }
}

/// Deliver what a partial write still owes. True when nothing is owed.
unsafe fn flush(s: &mut State) -> bool {
    if s.pend_len == 0 {
        return true;
    }
    let sys = &*s.syscalls;
    let (at, len) = (s.pend_at as usize, s.pend_len as usize);
    let w = (sys.channel_write)(s.event_out, s.pend.as_ptr().add(at), len - at);
    if w > 0 {
        s.pend_at += w as u16;
    } else if w < 0 && w != answer::RETRY {
        s.write_refused = w;
        return false;
    }
    if s.pend_at as usize >= len {
        s.pend_at = 0;
        s.pend_len = 0;
        true
    } else {
        false
    }
}

/// Emit one event. It is written, or held whole in `pend` (callers check
/// `can_emit` first, so there is always room to hold it).
#[allow(
    clippy::too_many_arguments,
    reason = "one event record, field by field"
)]
unsafe fn emit(
    s: &mut State,
    cid: i64,
    kind: i64,
    id: &[u8],
    label: &[u8],
    code: i64,
    bytes: &[u8],
    carry_from: Option<&[u8]>,
) {
    let sys = &*s.syscalls;
    // A status of a started workload carries its run's start.
    let mut run = [0u8; MOMENT_MAX];
    let mut rl = 0usize;
    if kind == EV_STATUS {
        if let Some(i) = find_slot(s, id) {
            let sb = &s.sandboxes[i];
            if sb.started {
                rl = (sb.run_len as usize).min(MOMENT_MAX);
                run[..rl].copy_from_slice(&sb.run_at[..rl]);
            }
        }
    }
    let ev = &mut s.ev;
    let mut p = 1usize;
    let mut n = 0u8;
    macro_rules! field {
        ($e:expr) => {
            match $e {
                Some(v) => {
                    p = v;
                    n += 1;
                }
                None => return,
            }
        };
    }
    field!(put_field(ev, p, 1, TY_I64, &cid.to_le_bytes()));
    field!(put_field(ev, p, 2, TY_I64, &kind.to_le_bytes()));
    field!(put_field(ev, p, 3, TY_BYTES, id));
    field!(put_field(ev, p, 4, TY_BYTES, label));
    field!(put_field(ev, p, 5, TY_I64, &code.to_le_bytes()));
    field!(put_field(ev, p, 6, TY_BYTES, bytes));
    field!(put_field(
        ev,
        p,
        7,
        TY_BYTES,
        &s.boot[..s.boot_len as usize]
    ));
    // The code again as decimal text: a record's value parts are text, and a
    // decision cannot render a number.
    let mut digits = [0u8; 21];
    let dn = {
        let mut tmp = [0u8; 21];
        let mut i = tmp.len();
        let mut u = code.unsigned_abs();
        loop {
            i -= 1;
            tmp[i] = b'0' + (u % 10) as u8;
            u /= 10;
            if u == 0 {
                break;
            }
        }
        if code < 0 {
            i -= 1;
            tmp[i] = b'-';
        }
        let n = tmp.len() - i;
        digits[..n].copy_from_slice(&tmp[i..]);
        n
    };
    field!(put_field(ev, p, 8, TY_BYTES, &digits[..dn]));
    // Always present (empty when there is no run to name), as every field
    // before it: a decision reads a field the record carries.
    field!(put_field(ev, p, 9, TY_BYTES, &run[..rl]));
    if let Some(req) = carry_from {
        for f in (CARRY_LO..=CARRY_HI).chain(core::iter::once(CARRY_FIELD)) {
            if let Some((ty, v)) = frame_field(req, f) {
                field!(put_field(ev, p, f, ty, v));
            }
        }
    }
    ev[0] = n;
    let w = (sys.channel_write)(s.event_out, s.ev.as_ptr(), p);
    if w < 0 && w != answer::RETRY {
        s.write_refused = w;
    }
    let w = if w < 0 { 0 } else { w as usize };
    if w < p {
        s.pend[..p - w].copy_from_slice(&s.ev[w..p]);
        s.pend_at = 0;
        s.pend_len = (p - w) as u16;
    }
}

fn label_of(state: u8, code: i32) -> &'static [u8] {
    match state {
        ST_EXITED if code == 0 => b"exited",
        ST_EXITED => b"failed",
        ST_SIGNALLED => b"killed",
        _ => b"failed",
    }
}

// ---- slots ----

fn find_slot(s: &State, id: &[u8]) -> Option<usize> {
    s.sandboxes
        .iter()
        .position(|sb| sb.in_use && &sb.id[..sb.id_len as usize] == id)
}

/// The open terminal session of `tail` (one being closed is not).
fn find_tty(s: &State, tail: &[u8]) -> Option<usize> {
    s.sessions.iter().position(|t| {
        t.in_use && t.kind == hs::TTY && !t.close_owed && &t.name[..t.name_len as usize] == tail
    })
}

/// The host-process source (`SOURCE_HOST_PROCESS`, the linux backend's
/// format, `host_process::SOURCE_HOST_PROCESS`): `[flags:u8]` (isolated,
/// root read-only) then, each `[len:u16 LE][bytes]`, the rootfs, the argv
/// (NUL-separated), the environment (NUL-separated `NAME=VALUE`), the cwd,
/// the user and the groups (`[flags:u8][gid:u32 LE]×n`, `01 00 00` for
/// none). From the op: 4 the argv — whitespace-separated tokens, each with
/// `%XX` for a byte it cannot carry raw (a space inside `sh -c "a; b"`),
/// decoded here — 5 rootfs, 6 iso, 14 env, 15 host, 16 wd, 17 iwd, 18 user
/// (the last four `%XX`-escaped, decoded here).
///
/// The environment is the WHOLE of what the process gets — the backend adds
/// nothing of the runtime's: `HOSTNAME` (the Pod's name), then the
/// `,`-separated escaped entries of field 14 (the image's Env and the
/// container's, joined), a later entry overriding an earlier one of its
/// name, and the default `PATH` when none names one — as a container runtime
/// composes a Kubernetes container's environment. An entry with no `=` or no
/// name is not one, and is left out. The cwd is the container's workingDir,
/// else the image's (the backend's `/` when neither is set).
///
/// The identity (field 18, [`split_ident`]): the user [`compose_user`]
/// makes, the supplementary groups and their policy, whether the root is
/// read-only, the seccompProfile (unstated or RuntimeDefault: the runtime's
/// filter; Unconfined: none) and the capabilities added and dropped. A drop
/// the runtime cannot realize — of a default capability from a process
/// running as root — is refused `EOPNOTSUPP`, as is what the host cannot
/// realize (`caps`, the host's CAPS): RuntimeDefault asked for by name on a
/// host that installs no filter, an addition on one that cannot grant it. It is
/// refused `EOPNOTSUPP` rather than run without it, as a read-only root
/// without isolation is `INVALID`: a container is never run with less than
/// its securityContext asks. Its network declarations (`net`, the
/// host-process source's net part its Pod's node record carries:
/// [`pod_facts`]) follow the cap_add part (`SRC_NET`), only with an address
/// of its own (`INVALID` without) and only where the provider realizes
/// them (`caps::NET`, else `EOPNOTSUPP`).
/// Whether a host process runs in namespaces of its own: asked (field 6
/// `1`), or given an address of its own (field 8), whose network namespace
/// the host backend makes only beside the others.
fn isolated(req: &[u8]) -> bool {
    frame_bytes(req, 6) == b"1" || !frame_bytes(req, 8).is_empty()
}

fn spawn_src(buf: &mut [u8], req: &[u8], caps: u32, net: &[u8]) -> Result<usize, i64> {
    let mut ub = [0u8; MAX_IDENT];
    let ul = decode_text(frame_bytes(req, 18), &mut ub).ok_or(-22i64)?;
    let (user, groups, flags) = split_ident(ub.get(..ul).ok_or(-22i64)?).ok_or(-22i64)?;
    let f = parse_flags(flags).ok_or(-22i64)?;
    let iso = isolated(req);
    if f.ro_root && !iso {
        return Err(-22);
    }
    // An address of its own (field 8) is a network namespace of its own, in
    // namespaces of its own ([`isolated`]); the address itself is the net
    // provider's to give it once it is created.
    let own_net = !frame_bytes(req, 8).is_empty();
    if own_net && parse_ipv4(frame_bytes(req, 8)).is_none() {
        return Err(-22);
    }
    // Network declarations are realized in a network namespace of its own.
    if !net.is_empty() && !own_net {
        return Err(-22);
    }
    // A drop takes from the runtime's defaults; an addition stands whatever
    // is dropped (`ALL` included), as container runtimes apply them. A
    // process not running as root holds only what is added, so its drop is
    // already met; one running as root holds the defaults, which this
    // runtime cannot take from it.
    let mut ub2 = [0u8; MAX_IDENT];
    let un = compose_user(user, &mut ub2).ok_or(-22i64)?;
    let cap_add = f.cap_add;
    if runs_as_root(ub2.get(..un).unwrap_or(&[])) && f.cap_drop & DEFAULT_CAPS & !cap_add != 0 {
        return Err(-95);
    }
    let need = if f.ro_root {
        hp::caps::ROOT_READ_ONLY
    } else {
        0
    } | if groups.is_empty() {
        0
    } else {
        hp::caps::GROUPS
    } | if f.strict { hp::caps::GROUPS_STRICT } else { 0 }
        | if cap_add != 0 { hp::caps::CAP_ADD } else { 0 }
        | if f.filtered {
            hp::caps::SYSCALL_FILTER
        } else {
            0
        }
        | if net.is_empty() { 0 } else { hp::caps::NET };
    if caps & need != need {
        return Err(-95);
    }
    let mut b0 = 0u8;
    if iso {
        b0 |= hp::SRC_ISOLATED;
    }
    if f.ro_root {
        b0 |= hp::SRC_ROOT_READ_ONLY;
    }
    if f.unconfined {
        b0 |= hp::SRC_NO_SYSCALL_FILTER;
    }
    if cap_add != 0 {
        b0 |= hp::SRC_CAP_ADD;
    }
    if own_net {
        b0 |= hp::SRC_OWN_NETWORK;
    }
    if !net.is_empty() {
        b0 |= hp::SRC_NET;
    }
    let mut p = spawn_parts(buf, req, b0, user, groups, f.strict).ok_or(-22)?;
    if cap_add != 0 {
        // The cap_add part, after the groups part.
        p = copy_into(buf, p, &8u16.to_le_bytes()).ok_or(-22)?;
        p = copy_into(buf, p, &cap_add.to_le_bytes()).ok_or(-22)?;
    }
    if !net.is_empty() {
        // The net part, after the cap_add part.
        p = put_part(buf, p, net).ok_or(-22)?;
    }
    Ok(p)
}

/// What a host process's Pod's node record (/pod-specs/<id>,
/// pod_resolve's) says beyond its op: its network declarations (`netd=`,
/// decoded into the caller's part buffer: their length), whether it shares
/// the node's network (`hostnet=true`) and its container's name, for the
/// refusals that name its annotations.
struct PodFacts {
    net_len: usize,
    host_net: bool,
    ctr: [u8; 64],
    ctr_len: usize,
}

/// [`PodFacts`] of workload `id`, its declarations decoded into `net`.
/// [`Got::Absent`] when there is no such record (a sandbox no Pod made);
/// [`Got::Refused`] `-22` when its declarations are not hex of a part.
#[inline(never)]
unsafe fn pod_facts(
    sys: &SyscallTable,
    nag: &ReadNag,
    id: &[u8],
    net: &mut [u8; ND_PART_MAX],
) -> Got<PodFacts> {
    if id.is_empty() || id.len() > MAX_ID {
        return Got::Absent;
    }
    let mut key = [0u8; POD_SPECS_PREFIX.len() + MAX_ID];
    key[..POD_SPECS_PREFIX.len()].copy_from_slice(POD_SPECS_PREFIX);
    key[POD_SPECS_PREFIX.len()..POD_SPECS_PREFIX.len() + id.len()].copy_from_slice(id);
    let mut rec = [0u8; REQ_BUF];
    let rl = match store_get(
        sys,
        nag,
        &key[..POD_SPECS_PREFIX.len() + id.len()],
        &mut rec,
    ) {
        Got::Found(rl) => rl,
        Got::Absent => return Got::Absent,
        Got::Pending => return Got::Pending,
        Got::Refused(rc) => return Got::Refused(rc),
    };
    let rec = &rec[..rl];
    let hex = flat_field(rec, b"netd");
    let net_len = if hex.is_empty() {
        0
    } else {
        match nd_unhex(hex, net) {
            Some(n) if n > 0 => n,
            _ => {
                say_create_refused(sys, b"the Pod's network declarations", -22);
                return Got::Refused(-22);
            }
        }
    };
    let name = flat_field(rec, b"ctr");
    let mut ctr = [0u8; 64];
    let ctr_len = name.len().min(ctr.len());
    ctr[..ctr_len].copy_from_slice(&name[..ctr_len]);
    Got::Found(PodFacts {
        net_len,
        host_net: flat_field(rec, b"hostnet") == b"true",
        ctr,
        ctr_len,
    })
}

/// The capabilities a `user` node refuses to add, each with what replaces
/// it: NET_ADMIN, NET_RAW, SYS_ADMIN and MKNOD.
fn user_refused_cap(cap_add: u64) -> Option<&'static [u8]> {
    if cap_add & (1 << 12) != 0 {
        Some(b"NET_ADMIN")
    } else if cap_add & (1 << 13) != 0 {
        Some(b"NET_RAW")
    } else if cap_add & (1 << 21) != 0 {
        Some(b"SYS_ADMIN")
    } else if cap_add & (1 << 27) != 0 {
        Some(b"MKNOD")
    } else {
        None
    }
}

/// Admission of a host process at CREATE, by the node's privilege mode
/// (`host_process::caps::ROOTED` in `caps`: clear on a `user` node, which
/// never held root) and its Pod's network declarations (`net`). On a
/// `user` node a capability that administers the host's devices or network
/// (NET_ADMIN, NET_RAW, SYS_ADMIN, MKNOD) and a hostNetwork Pod are
/// refused, naming the declaration that replaces them. In either mode,
/// declarations are refused without a network of the workload's own (an
/// address, field 8), where the provider does not realize them
/// (`caps::NET`), or when one routes into the cluster's Pod or Service
/// range (`ranges`). A workload that shares the node's namespaces (not
/// [`isolated`]) running as the workload provider's uid (`provider_uid`, 0
/// when not configured) is refused `EACCES`: the provider's identity is the
/// node's. `Err` with why, written into `msg` (its length), and the answer
/// the CREATE fails with.
fn admit(
    req: &[u8],
    caps: u32,
    provider_uid: u32,
    pod: &PodFacts,
    net: &[u8],
    ranges: &[([u8; 4], u8); 2],
    msg: &mut [u8; 192],
) -> Result<(), (usize, i64)> {
    let ctr = pod.ctr.get(..pod.ctr_len).unwrap_or(&[]);
    let mut say = |parts: &[&[u8]], rc: i64| -> Result<(), (usize, i64)> {
        let mut n = 0usize;
        for part in parts {
            for &c in part.iter() {
                if let Some(d) = msg.get_mut(n) {
                    *d = c;
                    n += 1;
                }
            }
        }
        Err((n, rc))
    };
    if provider_uid != 0 && !isolated(req) && runs_as_uid(req) == Some(provider_uid) {
        let mut db = [0u8; 10];
        let digits = decimal(provider_uid, &mut db);
        return say(
            &[
                b"a shared-posture workload runs as uid ",
                digits,
                b", the workload provider's: the provider's identity is the node's - run it isolated (namespaces of its own) or as another uid",
            ],
            -13,
        );
    }
    let user = caps & hp::caps::ROOTED == 0;
    if user {
        let mut ub = [0u8; MAX_IDENT];
        let cap_add = decode_text(frame_bytes(req, 18), &mut ub)
            .and_then(|ul| split_ident(ub.get(..ul)?))
            .and_then(|(_, _, flags)| parse_flags(flags))
            .map(|f| f.cap_add)
            .unwrap_or(0);
        if let Some(cap) = user_refused_cap(cap_add) {
            return say(
                &[
                    b"a user-mode node: capabilities.add ",
                    cap,
                    b" - declare the device, route or egress in network.nanocloud.io/",
                    ctr,
                ],
                -95,
            );
        }
        if pod.host_net {
            return say(
                &[
                    b"a user-mode node: hostNetwork - the Pod has a network of its own; declare what it needs in network.nanocloud.io/",
                    ctr,
                ],
                -95,
            );
        }
    }
    if net.is_empty() {
        return Ok(());
    }
    if frame_bytes(req, 8).is_empty() {
        return say(
            &[
                b"network.nanocloud.io/",
                ctr,
                b": the workload has no network of its own on this node (no Pod network segment)",
            ],
            -22,
        );
    }
    if caps & hp::caps::NET == 0 {
        return say(
            &[
                b"network.nanocloud.io/",
                ctr,
                b": this node's workload provider does not realize network declarations",
            ],
            -95,
        );
    }
    if let Err(why) = nd_check(net) {
        return say(&[b"network.nanocloud.io/", ctr, b": ", why], -22);
    }
    let into_cluster = nd_any_prefix(net, |a, p| {
        ranges
            .iter()
            .any(|&(r, rp)| rp > 0 && nd_overlap(a, p, r, rp))
    });
    if into_cluster {
        return say(
            &[
                b"network.nanocloud.io/",
                ctr,
                b": a declared prefix overlaps the cluster's Pod or Service range",
            ],
            -22,
        );
    }
    Ok(())
}

/// The numeric uid a host process runs as (field 18, [`compose_user`]'s
/// user): 0 for root or no user. None when it names a user by name, which
/// the provider resolves against the image's passwd, or is not that shape.
fn runs_as_uid(req: &[u8]) -> Option<u32> {
    let mut ub = [0u8; MAX_IDENT];
    let ul = decode_text(frame_bytes(req, 18), &mut ub)?;
    let (user, _, _) = split_ident(ub.get(..ul)?)?;
    let mut cb = [0u8; MAX_IDENT];
    let cn = compose_user(user, &mut cb)?;
    let composed = cb.get(..cn)?;
    let name = composed.split(|&c| c == b':').next().unwrap_or(&[]);
    if matches!(name, b"" | b"root") {
        return Some(0);
    }
    if name.is_empty() || name.len() > 10 || !name.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let mut v: u64 = 0;
    for &c in name {
        v = v * 10 + u64::from(c - b'0');
    }
    u32::try_from(v).ok()
}

/// `v` in decimal, into `out`: the digits written.
fn decimal(v: u32, out: &mut [u8; 10]) -> &[u8] {
    let mut n = 0usize;
    let mut x = v;
    loop {
        if let Some(d) = out.get_mut(n) {
            *d = b'0' + (x % 10) as u8;
        }
        n += 1;
        x /= 10;
        if x == 0 || n >= out.len() {
            break;
        }
    }
    let n = n.min(out.len());
    if let Some(d) = out.get_mut(..n) {
        d.reverse();
    }
    out.get(..n).unwrap_or(&[])
}

/// The decoded identity of field 18 can carry this much: a user and up to
/// [`MAX_GROUPS`] groups.
const MAX_IDENT: usize = 512;
const MAX_GROUPS: usize = 32;

fn spawn_parts(
    buf: &mut [u8],
    req: &[u8],
    flags: u8,
    user: &[u8],
    groups: &[u8],
    strict: bool,
) -> Option<usize> {
    let rootfs = frame_bytes(req, 5);
    *buf.get_mut(0)? = flags;
    let mut p = put_part(buf, 1, rootfs)?;
    // argv
    let at = p;
    p += 2;
    let mut any = false;
    for tok in argv_tokens(frame_bytes(req, 4)) {
        if any {
            *buf.get_mut(p)? = 0;
            p += 1;
        }
        p += decode_text(tok, buf.get_mut(p..)?)?;
        any = true;
    }
    if !any {
        return None;
    }
    p = end_part(buf, at, p)?;
    // env
    let at = p;
    p = put_env(buf, p + 2, frame_bytes(req, 14), frame_bytes(req, 15))?;
    p = end_part(buf, at, p)?;
    // cwd: the container's, else the image's
    let wd = frame_bytes(req, 16);
    let wd = if wd.is_empty() {
        frame_bytes(req, 17)
    } else {
        wd
    };
    let at = p;
    p = at + 2 + decode_text(wd, buf.get_mut(at + 2..)?)?;
    p = end_part(buf, at, p)?;
    // user
    let at = p;
    p = at + 2 + compose_user(user, buf.get_mut(at + 2..)?)?;
    p = end_part(buf, at, p)?;
    // groups: the policy, then each gid
    let at = p;
    p += 2;
    *buf.get_mut(p)? = if strict { hp::GROUPS_STRICT } else { 0 };
    p += 1;
    let mut n = 0usize;
    for g in groups.split(|&c| c == b',').filter(|g| !g.is_empty()) {
        n += 1;
        if n > MAX_GROUPS {
            return None;
        }
        p = copy_into(buf, p, &parse_gid(g)?.to_le_bytes())?;
    }
    end_part(buf, at, p)
}

/// Say why a CREATE was refused: `what` (the process spec or the volume
/// binds, which this module could not state; the runtime, which answered
/// `rc`), so a CreateContainerError's answer has its cause beside it.
unsafe fn say_create_refused(sys: &SyscallTable, what: &[u8], rc: i64) {
    let mut m = [0u8; 256];
    let mut n = 0usize;
    let mut d = [0u8; 20];
    let mut v = rc.unsigned_abs();
    let mut k = 0usize;
    loop {
        if let Some(c) = d.get_mut(k) {
            *c = b'0' + (v % 10) as u8;
        }
        k += 1;
        v /= 10;
        if v == 0 || k >= d.len() {
            break;
        }
    }
    let digits = d.get(..k).unwrap_or(&[]);
    for &c in b"[workload_effect] CREATE refused by "
        .iter()
        .chain(what.iter())
        .chain(b": -".iter())
        .chain(digits.iter().rev())
    {
        if let Some(o) = m.get_mut(n) {
            *o = c;
            n += 1;
        }
    }
    dev_log(sys, 1, m.as_ptr(), n);
}

/// The identity's flags ([`split_ident`]).
#[derive(Default)]
struct IdentFlags {
    strict: bool,
    ro_root: bool,
    /// seccompProfile: Unconfined.
    unconfined: bool,
    /// seccompProfile: RuntimeDefault, asked for by name.
    filtered: bool,
    cap_drop: u64,
    cap_add: u64,
}

/// `[s][r][u|f][d<hex16>][c<hex16>]`, or None.
fn parse_flags(f: &[u8]) -> Option<IdentFlags> {
    let mut x = IdentFlags::default();
    let mut f = f;
    if let Some(r) = f.strip_prefix(b"s") {
        x.strict = true;
        f = r;
    }
    if let Some(r) = f.strip_prefix(b"r") {
        x.ro_root = true;
        f = r;
    }
    if let Some(r) = f.strip_prefix(b"u") {
        x.unconfined = true;
        f = r;
    } else if let Some(r) = f.strip_prefix(b"f") {
        x.filtered = true;
        f = r;
    }
    if let Some(r) = f.strip_prefix(b"d") {
        x.cap_drop = parse_hex16(r.get(..16)?)?;
        f = r.get(16..)?;
    }
    if let Some(r) = f.strip_prefix(b"c") {
        x.cap_add = parse_hex16(r.get(..16)?)?;
        f = r.get(16..)?;
    }
    f.is_empty().then_some(x)
}

fn parse_hex16(h: &[u8]) -> Option<u64> {
    let mut v = 0u64;
    for &c in h {
        let d = match c {
            b'0'..=b'9' => c - b'0',
            b'a'..=b'f' => c - b'a' + 10,
            _ => return None,
        };
        v = (v << 4) | u64::from(d);
    }
    Some(v)
}

/// The capabilities a process running as root holds without any addition:
/// the runtime's defaults (the OCI set — CHOWN, DAC_OVERRIDE, FOWNER,
/// FSETID, KILL, SETGID, SETUID, SETPCAP, NET_BIND_SERVICE, NET_RAW,
/// SYS_CHROOT, MKNOD, AUDIT_WRITE, SETFCAP).
const DEFAULT_CAPS: u64 = (1 << 0)
    | (1 << 1)
    | (1 << 3)
    | (1 << 4)
    | (1 << 5)
    | (1 << 6)
    | (1 << 7)
    | (1 << 8)
    | (1 << 10)
    | (1 << 13)
    | (1 << 18)
    | (1 << 27)
    | (1 << 29)
    | (1 << 31);

/// Whether the user [`compose_user`] made runs as root: uid 0, the name
/// `root`, or no user at all (the runtime's own identity, root on a node).
fn runs_as_root(user: &[u8]) -> bool {
    let name = user.split(|&c| c == b':').next().unwrap_or(&[]);
    matches!(name, b"" | b"0" | b"root")
}

/// A numeric group id, as Kubernetes allows one (0..=2147483647).
fn parse_gid(g: &[u8]) -> Option<u32> {
    if g.is_empty() || g.len() > 10 {
        return None;
    }
    let mut v: u64 = 0;
    for &c in g {
        if !c.is_ascii_digit() {
            return None;
        }
        v = v * 10 + u64::from(c - b'0');
    }
    (v <= 0x7FFF_FFFF).then_some(v as u32)
}

/// Field 18 decoded, split: the user ([`compose_user`]'s
/// `<image's User>/<runAsUser>/<runAsGroup>`, or a user alone), then — when
/// pod_resolve states any — `/<gid>,<gid>…/<flags>`: the supplementary groups
/// (fsGroup and supplementalGroups, numeric) and `s` (supplementalGroupsPolicy
/// Strict), `r` (readOnlyRootFilesystem), `u` or `f` (seccompProfile
/// Unconfined or RuntimeDefault), `d<hex16>` (capabilities.drop) and
/// `c<hex16>` (capabilities.add), each at most once and in that order. None
/// when it is not that shape.
fn split_ident(raw: &[u8]) -> Option<(&[u8], &[u8], &[u8])> {
    let mut slashes = raw
        .iter()
        .enumerate()
        .filter(|(_, &c)| c == b'/')
        .map(|(i, _)| i);
    let (_, _, Some(third)) = (slashes.next(), slashes.next(), slashes.next()) else {
        return Some((raw, &[], &[]));
    };
    let fourth = slashes.next()?;
    if slashes.next().is_some() {
        return None;
    }
    let flags = raw.get(fourth + 1..)?;
    parse_flags(flags)?;
    Some((raw.get(..third)?, raw.get(third + 1..fourth)?, flags))
}

/// The user a container runs as, from field 18: the image's User alone, or
/// `<the image's User>/<runAsUser>/<runAsGroup>` (pod_project) composed as
/// upstream's runtime does — a runAsUser replaces the image's user (with
/// runAsGroup as its group, else the one its passwd entry names), a
/// runAsGroup alone keeps the image's uid (root when it names none) with
/// that group.
fn compose_user(raw: &[u8], out: &mut [u8]) -> Option<usize> {
    let Some(s1) = raw.iter().position(|&c| c == b'/') else {
        return copy_into(out, 0, raw);
    };
    let base = raw.get(..s1)?;
    let rest = raw.get(s1 + 1..)?;
    let s2 = rest.iter().position(|&c| c == b'/')?;
    let ruid = rest.get(..s2)?;
    let rgid = rest.get(s2 + 1..)?;
    if !ruid.is_empty() {
        let p = copy_into(out, 0, ruid)?;
        if rgid.is_empty() {
            return Some(p);
        }
        let p = copy_into(out, p, b":")?;
        return copy_into(out, p, rgid);
    }
    if rgid.is_empty() {
        return copy_into(out, 0, base);
    }
    let uid = match base.iter().position(|&c| c == b':') {
        Some(c) => base.get(..c)?,
        None => base,
    };
    let uid: &[u8] = if uid.is_empty() { b"0" } else { uid };
    let p = copy_into(out, 0, uid)?;
    let p = copy_into(out, p, b":")?;
    copy_into(out, p, rgid)
}

/// One `%XX`-escaped token or entry decoded into `out`. None when it does
/// not fit, or when it decodes a NUL: no argument, variable, path or user
/// carries one, and `%00` is how a projection says what it rendered did not
/// fit (_shared/pathmod.rs, OVERFLOW) — so a command, an env, a cwd or a
/// user cut short is refused (the CREATE fails -22, the Pod Failed) and
/// never run as something else.
fn decode_text(tok: &[u8], out: &mut [u8]) -> Option<usize> {
    let n = argv_decode(tok, out)?;
    if !out.get(..n)?.iter().all(|&b| b != 0) {
        return None;
    }
    Some(n)
}

/// `[len:u16 LE][bytes]` at `at`; returns the end.
fn put_part(buf: &mut [u8], at: usize, bytes: &[u8]) -> Option<usize> {
    let n = u16::try_from(bytes.len()).ok()?;
    let le = n.to_le_bytes();
    *buf.get_mut(at)? = le[0];
    *buf.get_mut(at + 1)? = le[1];
    let dst = buf.get_mut(at + 2..at + 2 + bytes.len())?;
    for (d, &b) in dst.iter_mut().zip(bytes) {
        *d = b;
    }
    Some(at + 2 + bytes.len())
}

/// Write the length of the part whose bytes run from `at + 2` to `end`.
fn end_part(buf: &mut [u8], at: usize, end: usize) -> Option<usize> {
    let n = u16::try_from(end.checked_sub(at + 2)?).ok()?;
    let le = n.to_le_bytes();
    *buf.get_mut(at)? = le[0];
    *buf.get_mut(at + 1)? = le[1];
    Some(end)
}

/// An escaped env entry's name (before its first `=`); None when it is not
/// `NAME=VALUE`.
fn env_name(e: &[u8]) -> Option<&[u8]> {
    let i = e.iter().position(|&c| c == b'=')?;
    (i > 0).then(|| e.get(..i)).flatten()
}

/// The environment (see [`spawn_src`]) NUL-separated at `buf[p..]`; returns
/// the end.
fn put_env(buf: &mut [u8], mut p: usize, env: &[u8], host: &[u8]) -> Option<usize> {
    let start = p;
    let named = |name: &[u8]| env.split(|&c| c == b',').any(|e| env_name(e) == Some(name));
    let sep = |buf: &mut [u8], p: &mut usize| -> Option<()> {
        if *p > start {
            *buf.get_mut(*p)? = 0;
            *p += 1;
        }
        Some(())
    };
    if !host.is_empty() && !named(b"HOSTNAME") {
        sep(buf, &mut p)?;
        p = copy_into(buf, p, b"HOSTNAME=")?;
        p = copy_into(buf, p, host)?;
    }
    for (i, e) in env.split(|&c| c == b',').enumerate() {
        let Some(name) = env_name(e) else {
            // Not an entry — but an OVERFLOW (`%00`) is a list that did not
            // fit, and is refused rather than run without it.
            if e.windows(3).any(|w| w == b"%00") {
                return None;
            }
            continue;
        };
        // A later entry of this name overrides it.
        if env
            .split(|&c| c == b',')
            .skip(i + 1)
            .any(|l| env_name(l) == Some(name))
        {
            continue;
        }
        sep(buf, &mut p)?;
        p += decode_text(e, buf.get_mut(p..)?)?;
    }
    if !named(b"PATH") {
        sep(buf, &mut p)?;
        p = copy_into(
            buf,
            p,
            b"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        )?;
    }
    Some(p)
}

/// `bytes` at `buf[p..]`; returns the end.
fn copy_into(buf: &mut [u8], p: usize, bytes: &[u8]) -> Option<usize> {
    let dst = buf.get_mut(p..p + bytes.len())?;
    for (d, &b) in dst.iter_mut().zip(bytes) {
        *d = b;
    }
    Some(p + bytes.len())
}

/// The Tier-2 `mount`/`bind` entries for `<src>:<dst>[:ro],…`. None when an
/// entry is malformed — a volume that cannot be stated is refused, not dropped.
fn bind_options(binds: &[u8], out: &mut [u8]) -> Option<usize> {
    let mut p = 0usize;
    if binds.is_empty() {
        return Some(0);
    }
    for item in binds.split(|&c| c == b',') {
        // `name=<bind>` (a listing of rows) or the bind alone.
        let item = match item.iter().position(|&c| c == b'=') {
            Some(e) => &item[e + 1..],
            None => item,
        };
        let mut parts = item.split(|&c| c == b':');
        let (Some(src), Some(dst)) = (parts.next(), parts.next()) else {
            return None;
        };
        let ro = parts.next() == Some(b"ro");
        if src.is_empty() || dst.is_empty() {
            return None;
        }
        let val_len = src.len() + 1 + dst.len() + 1 + 1;
        let need = 1 + 5 + 1 + 4 + 1 + 2 + val_len;
        if p + need > out.len() {
            return None;
        }
        out[p] = 5;
        out[p + 1..p + 6].copy_from_slice(b"mount");
        out[p + 6] = 4;
        out[p + 7..p + 11].copy_from_slice(b"bind");
        out[p + 11] = OPT_REQUIRED;
        out[p + 12..p + 14].copy_from_slice(&(val_len as u16).to_le_bytes());
        let mut q = p + 14;
        out[q..q + src.len()].copy_from_slice(src);
        q += src.len();
        out[q] = 0;
        q += 1;
        out[q..q + dst.len()].copy_from_slice(dst);
        q += dst.len();
        out[q] = 0;
        q += 1;
        out[q] = if ro { b'1' } else { b'0' };
        p = q + 1;
    }
    Some(p)
}

/// A graph workload's environment (field 14: `NAME=VALUE`, `,`-separated,
/// each `%XX`-escaped) decoded into `buf` as `[len u16][NAME=VALUE]`
/// records in order: the bytes used. An entry with no `=` or no name is not
/// one and is left out. None when an entry does not decode or does not fit
/// — an OVERFLOW (`%00`) is an environment that did not fit, refused rather
/// than bound cut short.
fn env_records(env: &[u8], buf: &mut [u8]) -> Option<usize> {
    let mut p = 0usize;
    for e in env.split(|&c| c == b',') {
        if env_name(e).is_none() {
            if e.windows(3).any(|w| w == b"%00") {
                return None;
            }
            continue;
        }
        let n = decode_text(e, buf.get_mut(p + 2..)?)?;
        let le = u16::try_from(n).ok()?.to_le_bytes();
        *buf.get_mut(p)? = le[0];
        *buf.get_mut(p + 1)? = le[1];
        p += 2 + n;
    }
    Some(p)
}

/// The value the environment records ([`env_records`]) give `name`: its
/// last entry's, a later entry of a name overriding an earlier.
fn env_value<'a>(recs: &'a [u8], name: &[u8]) -> Option<&'a [u8]> {
    let mut found = None;
    let mut p = 0usize;
    while let (Some(&lo), Some(&hi)) = (recs.get(p), recs.get(p + 1)) {
        let n = usize::from(u16::from_le_bytes([lo, hi]));
        let e = recs.get(p + 2..p + 2 + n)?;
        if let Some((k, v)) = env_bind::entry(e) {
            if k == name {
                found = Some(v);
            }
        }
        p += 2 + n;
    }
    found
}

/// The composed graph `src` with its env binds written out (Fluxor's
/// `graph::env_bind`) from the workload's environment `env` (field 14), into
/// `out`: its length. The graph backend runs no graph that still carries a
/// bind, so this is how a graph workload is given its environment: each
/// param its graph binds by name takes the value the environment gives it.
/// `Err(-22)` for an environment that does not decode or a required name it
/// does not give, `Err(-7)` for a graph its values do not fit.
fn bind_env(src: &[u8], env: &[u8], scratch: &mut [u8], out: &mut [u8]) -> Result<usize, i64> {
    let n = env_records(env, scratch).ok_or(-22i64)?;
    let recs = scratch.get(..n).ok_or(-22i64)?;
    env_bind::bind(src, out, |name| env_value(recs, name)).map_err(|e| match e {
        env_bind::BindError::TooBig => -7,
        env_bind::BindError::Invalid => -22,
    })
}

/// Each volume of `binds` (field 10: `<src>:<dst>[:ro]`, `,`-separated, a
/// row `name=<bind>` or the bind alone) as `(src, dst, ro)`; `f` is called
/// for each and its error ends the walk. `Err(-22)` for a malformed one.
fn each_bind(
    binds: &[u8],
    mut f: impl FnMut(&[u8], &[u8], bool) -> Result<(), i64>,
) -> Result<(), i64> {
    if binds.is_empty() {
        return Ok(());
    }
    for item in binds.split(|&c| c == b',') {
        let item = match item.iter().position(|&c| c == b'=') {
            Some(e) => item.get(e + 1..).unwrap_or(&[]),
            None => item,
        };
        let mut parts = item.split(|&c| c == b':');
        let (Some(src), Some(dst)) = (parts.next(), parts.next()) else {
            return Err(-22);
        };
        if src.is_empty() || dst.is_empty() {
            return Err(-22);
        }
        f(src, dst, parts.next() == Some(b"ro"))?;
    }
    Ok(())
}

/// One owner_fs `ctl` record for owner `uid`'s volume at `dst` into `out`:
/// `REMOVE` when `lend` is None, else `ADD` of `lend` = `(src, ro)`. A host
/// directory (`/…`) is lent from the node's volume provider's file system
/// (`volumes`) beneath it, so it must lie beneath one of the node's volume
/// roots; any other `src` names a keyed `fs` provider of the node, whole.
/// Its length,
/// or None when a field passes the layer's bounds.
fn ctl_record(
    out: &mut [u8; CTL_REC],
    uid: &[u8; 16],
    dst: &[u8],
    lend: Option<(&[u8], bool)>,
) -> Option<usize> {
    if dst.len() > CTL_DST_MAX {
        return None;
    }
    out[0] = if lend.is_some() { CTL_ADD } else { CTL_REMOVE };
    out.get_mut(1..17)?.copy_from_slice(uid);
    out[17] = dst.len() as u8;
    out.get_mut(18..18 + dst.len())?.copy_from_slice(dst);
    let mut p = 18 + dst.len();
    let Some((src, ro)) = lend else {
        return Some(p);
    };
    let (vol, path): (&[u8], &[u8]) = if src.first() == Some(&b'/') {
        (CTL_VOLUMES, src)
    } else {
        (src, &[])
    };
    if vol.len() > CTL_VOL_MAX || path.len() > CTL_PATH_MAX {
        return None;
    }
    *out.get_mut(p)? = vol.len() as u8;
    out.get_mut(p + 1..p + 1 + vol.len())?.copy_from_slice(vol);
    p += 1 + vol.len();
    out.get_mut(p..p + 2)?
        .copy_from_slice(&(path.len() as u16).to_le_bytes());
    out.get_mut(p + 2..p + 2 + path.len())?
        .copy_from_slice(path);
    p += 2 + path.len();
    *out.get_mut(p)? = u8::from(ro);
    Some(p + 1)
}

/// Lend graph workload `uid` the volumes `binds` names (field 10) through
/// the node's workload `fs` layer: one `ADD` record each on its `ctl`,
/// written before the CREATE, so each is in force at the workload's first
/// call. `Err` with the answer the CREATE fails with: -22 for a volume that
/// cannot be stated, -38 when no layer is wired (a graph workload is never
/// run without the volumes it names), -11 when a record could not be
/// written (asked again by the chain).
unsafe fn lend_volumes(
    sys: &SyscallTable,
    ctl: i32,
    uid: &[u8; 16],
    binds: &[u8],
) -> Result<(), i64> {
    if binds.is_empty() {
        return Ok(());
    }
    if binds.len() > BINDS_MAX {
        return Err(-7);
    }
    if ctl < 0 {
        return Err(-38);
    }
    // Every volume is stated before any is written.
    each_bind(binds, |src, dst, ro| {
        ctl_record(&mut [0u8; CTL_REC], uid, dst, Some((src, ro)))
            .map(|_| ())
            .ok_or(-22)
    })?;
    each_bind(binds, |src, dst, ro| {
        let mut rec = [0u8; CTL_REC];
        let n = ctl_record(&mut rec, uid, dst, Some((src, ro))).ok_or(-22i64)?;
        if (sys.channel_write)(ctl, rec.as_ptr(), n) == n as i32 {
            Ok(())
        } else {
            Err(-11)
        }
    })
}

/// Withdraw what [`lend_volumes`] lent `uid`: a `REMOVE` per volume.
unsafe fn withdraw_volumes(sys: &SyscallTable, ctl: i32, uid: &[u8; 16], binds: &[u8]) {
    if ctl < 0 {
        return;
    }
    let _ = each_bind(binds, |_, dst, _| {
        let mut rec = [0u8; CTL_REC];
        if let Some(n) = ctl_record(&mut rec, uid, dst, None) {
            (sys.channel_write)(ctl, rec.as_ptr(), n);
        }
        Ok(())
    });
}

/// The composed-graph bytes of graph `name`: the Graph object at
/// `/graphs.nanocloud.io/<name>` read through `storage.object`, its
/// `spec.flxa` decoded from hex into `out`. [`Got::Absent`] when the object
/// is absent, carries no flxa, is not hex, or is larger than `out` — a graph
/// the node was not given is a workload it cannot run, reported
/// `failed(-2)` by the caller. [`Got::Pending`] when the
/// store has not answered yet (its "not yet": [`not_yet`]): the op is asked
/// again, never failed for it. [`Got::Refused`] when the store refused the
/// read for good: the op fails with that answer, never held for it.
///
/// Found, it is the graph's length and the endpoints its `spec.endpoints`
/// declares, written into `eps` ([`graph_endpoints`]). A declaration that
/// cannot be stated is [`Got::Refused`] `-22`: the workload is never run
/// granted fewer than it declares.
unsafe fn graph_source(
    sys: &SyscallTable,
    nag: &ReadNag,
    name: &[u8],
    out: &mut [u8],
    eps: &mut [[u8; wl::endpoint::LEN]; MAX_ENDPOINTS],
) -> Got<(usize, usize)> {
    if name.is_empty() || name.len() > MAX_GRAPH {
        return Got::Absent;
    }
    let mut key = [0u8; GRAPHS_PREFIX.len() + MAX_GRAPH];
    key[..GRAPHS_PREFIX.len()].copy_from_slice(GRAPHS_PREFIX);
    key[GRAPHS_PREFIX.len()..GRAPHS_PREFIX.len() + name.len()].copy_from_slice(name);
    let klen = GRAPHS_PREFIX.len() + name.len();
    let h = obj_get(sys, &key[..klen]);
    if h < 0 {
        return refusal(sys, nag, b"GET", &key[..klen], h);
    }
    // The object is JSON; its hex is twice the bytes. One read of the whole
    // record, then the `"flxa":"…"` string inside it.
    let mut rec = [0u8; 2 * MAX_SRC + 512];
    let got = obj_range(sys, h, 0, &mut rec);
    obj_close(sys, h);
    // A refused read of an open handle is never absence.
    if got < 0 {
        return range_refused(sys, nag, &key[..klen], got);
    }
    let Some(n) = graph_flxa(&rec, got, out) else {
        return Got::Absent;
    };
    let rec = rec.get(..got as usize).unwrap_or(&[]);
    match graph_endpoints(rec, eps) {
        Some(e) => Got::Found((n, e)),
        None => {
            say_create_refused(sys, b"the Graph's spec.endpoints", -22);
            Got::Refused(-22)
        }
    }
}

/// The endpoints a Graph object `rec` declares in `spec.endpoints`, each
/// `{protocol: TCP|UDP, port: 1..=65535, name?}` (`protocol` defaults to
/// TCP, as a container port's does), as `[protocol][port u16 LE]` into
/// `out`: their count, 0 when it declares none. None for a declaration that
/// is not a list of such entries, names one twice, or lists more than
/// [`MAX_ENDPOINTS`].
fn graph_endpoints(
    rec: &[u8],
    out: &mut [[u8; wl::endpoint::LEN]; MAX_ENDPOINTS],
) -> Option<usize> {
    let Some(list) = j_sub2(rec, b"spec", b"endpoints") else {
        // Absent is none; present but not a list cannot be stated.
        return j_get2(rec, b"spec", b"endpoints").is_none().then_some(0);
    };
    if list.first() != Some(&b'[') {
        return None;
    }
    let mut n = 0usize;
    while let Some(e) = j_idx(list, n) {
        if e.first() != Some(&b'{') || n == MAX_ENDPOINTS {
            return None;
        }
        let proto = match j_get1(e, b"protocol") {
            None => ep_grant::PROTO_TCP,
            Some(p) if p.eq_ignore_ascii_case(b"tcp") => ep_grant::PROTO_TCP,
            Some(p) if p.eq_ignore_ascii_case(b"udp") => ep_grant::PROTO_UDP,
            Some(_) => return None,
        };
        let port = j_get1(e, b"port")?;
        if port.is_empty() || port.len() > 5 || !port.iter().all(u8::is_ascii_digit) {
            return None;
        }
        let port = u16::try_from(parse_u32(port)).ok().filter(|&p| p != 0)?;
        let p = port.to_le_bytes();
        let ep = [proto, p[0], p[1]];
        if out[..n].contains(&ep) {
            return None;
        }
        out[n] = ep;
        n += 1;
    }
    Some(n)
}

/// Append the `net` options a graph or image workload's CREATE carries at
/// `arg[at..]`: one required `net`/`endpoint` per endpoint in `eps`, and a
/// required `net`/`own_address` when the workload is given an address of
/// its own (`own`, the CREATE's field 8), so its endpoints are leased on
/// that address alone and its replicas may share a port. The end of what
/// was written, None when `arg` cannot hold it.
fn put_net_options(
    arg: &mut [u8],
    mut at: usize,
    eps: &[[u8; wl::endpoint::LEN]],
    own: bool,
) -> Option<usize> {
    for ep in eps {
        let e = wl::opt::Entry {
            ns: wl::endpoint::NS,
            key: wl::endpoint::KEY,
            flags: wl::opt::OPT_REQUIRED,
            val: ep,
        };
        at = wl::opt::put(arg, at, &e)?;
    }
    if own {
        let e = wl::opt::Entry {
            ns: wl::own_address::NS,
            key: wl::own_address::KEY,
            flags: wl::opt::OPT_REQUIRED,
            val: &[],
        };
        at = wl::opt::put(arg, at, &e)?;
    }
    Some(at)
}

/// A workload op on `handle` that carries no `arg` or `data` (START,
/// DESTROY, PAUSE, RESUME): the provider's answer.
unsafe fn wl_call(sys: &SyscallTable, handle: i32, op: u32) -> i32 {
    (sys.provider_call)(
        handle,
        op,
        core::ptr::null_mut(),
        0,
        core::ptr::null_mut(),
        0,
    )
}

/// DESTROY `handle`, which nothing names any more. Not answered yet, it is
/// owed, and asked again before any new op: one dropped here would leave
/// the workload running with nobody to end it.
unsafe fn destroy(s: &mut State, handle: i32) {
    s.doomed = if not_yet(wl_call(&*s.syscalls, handle, WL_DESTROY)) {
        handle
    } else {
        -1
    };
}

/// The `CAPS` word op `op` answers in `arg` through `handle` (-1 for the
/// kernel's own backend, a bound handle for the provider it names; 0 when
/// it refuses). None: not answered yet ([`not_yet`]), asked again.
unsafe fn caps_word(sys: &SyscallTable, handle: i32, op: u32) -> Option<u32> {
    let mut w = [0u8; 4];
    let rc = (sys.provider_call)(
        handle,
        op,
        w.as_mut_ptr(),
        w.len(),
        core::ptr::null_mut(),
        0,
    );
    match rc {
        0 => Some(u32::from_le_bytes(w)),
        rc if not_yet(rc) => None,
        _ => Some(0),
    }
}

/// The handle bound to the host's workload provider (`BIND workload` NAME
/// `host`), bound the first time it is asked for and kept: a handle bound
/// by name outlives a restart of the provider it names. Bound, the
/// provider's `workload` CAPS word and its `host_process` CAPS word (through
/// the same name) are read once. The bind's negative answer when nothing
/// carries the name (a node with no workload provider); `RETRY` while a
/// CAPS word is not answered yet. The module takes no op before that is
/// over (`module_step`): a word read as 0 for being late would be kept.
unsafe fn host_bind(s: &mut State) -> i32 {
    if s.host_read == HOST_READ {
        return s.host_wl;
    }
    let sys = &*s.syscalls;
    if s.host_wl < 0 {
        let h = dev_bind_name(sys, abi::registry::workload::ID, HOST_PROVIDER);
        if h < 0 {
            return h;
        }
        s.host_wl = h;
        s.host_hp = dev_bind_name(sys, abi::registry::host_process::ID, HOST_PROVIDER);
    }
    if s.host_read == 0 {
        let Some(w) = caps_word(sys, s.host_wl, WL_CAPS) else {
            return answer::RETRY;
        };
        s.host_ops = w;
        s.host_read = 1;
    }
    if s.host_hp >= 0 {
        let Some(w) = caps_word(sys, s.host_hp, hp::CAPS) else {
            return answer::RETRY;
        };
        s.hp_caps = w;
    }
    s.host_read = HOST_READ;
    s.host_wl
}

/// [`State::host_read`] once both CAPS words are read.
const HOST_READ: u8 = 2;

/// The handle a workload of this kind is created, looked up and destroyed
/// by identity through, and the CAPS word of the backend behind it.
unsafe fn backend(s: &mut State, host: bool) -> (i32, u32) {
    if host {
        (host_bind(s), s.host_ops)
    } else {
        (-1, s.caps_ops)
    }
}

/// The identity a workload is created under (`create_header`): the first
/// 16 bytes of sha256 of its id, its owner's uid.
fn identity_of(id: &[u8]) -> [u8; 16] {
    let digest = sha256(id);
    let mut uid = [0u8; 16];
    uid.copy_from_slice(&digest[..16]);
    uid
}

// ---- the owner's key ----
//
// A workload's `key_vault` kept under its owner's key (`seal: owner`) takes
// that key from this module, the workload's creator, over a lane: the
// composer wires `Caller(k) -> key_vault.seal_in` for each such vault of a
// workload graph, and once the CREATE answers this module takes the lane
// (`workload::LANE [k, FROM_CALLER]`) and writes the key as one frame,
// before START. The key is the node vault's HMAC-SHA256 tag over the
// owner's uid (`OWNER_MASTER_LABEL`): the same owner gets the same key on
// this node across restarts, and no owner's key opens another's records.

/// `key_vault`'s type name hash, as a composed graph's module record carries
/// it.
const KEY_VAULT_HASH: u32 = cgraph::name_hash(b"key_vault");
/// `key_vault`'s `seal` param (tag 6) and its `owner` value.
const VAULT_SEAL_TAG: u8 = 6;
const VAULT_SEAL_OWNER: u8 = 2;
/// `key_vault`'s `seal_in` input: its second, after `blocks`.
const VAULT_SEAL_IN: u8 = 1;
/// Bytes of an owner's key: one `seal_in` frame.
const OWNER_KEY_LEN: usize = 32;
/// The node vault's key every owner's key is made from: HMAC-SHA256,
/// persisted with the node's vault, never readable.
const OWNER_MASTER_LABEL: [u8; 19] = *b"nanocloud/owner-key";
/// What the master's tag is taken over, before the owner's uid.
const OWNER_KEY_CONTEXT: &[u8] = b"nanocloud owner key:";
const KV_OPEN_OR_GENERATE: u32 = abi::contracts::key_vault::OPEN_OR_GENERATE;
const KV_SIGN: u32 = abi::contracts::key_vault::SIGN;

/// The lanes the owner's key is written on: for each `key_vault` of `graph`
/// kept under its owner's key, the key of the `Caller` edge into its
/// `seal_in`, into `out`. Their count; `Err(-22)` when such a vault has no
/// lane (a graph the composer did not build as a workload's), or more than
/// a workload's caller lanes. A graph that does not decode has none: the
/// kernel refuses it with its own reason.
fn seal_lanes(graph: &[u8], out: &mut [u8; wl::MAX_CALLER_LANES]) -> Result<usize, i64> {
    let Ok(g) = cgraph::decode(graph) else {
        return Ok(0);
    };
    let mut n = 0usize;
    for (i, m) in g.modules().enumerate() {
        if m.name_hash != KEY_VAULT_HASH {
            continue;
        }
        let mut seal = 0u8;
        params_tlv::walk_declared(m.params, |tag, v| {
            if tag == VAULT_SEAL_TAG {
                seal = v.first().copied().unwrap_or(0);
            }
        });
        if seal != VAULT_SEAL_OWNER {
            continue;
        }
        let lane = g.edges().find_map(|e| match e.from {
            Endpoint::Caller(k)
                if e.to == Endpoint::New(i as u16) && e.to_port == VAULT_SEAL_IN && !e.to_ctrl =>
            {
                Some(k)
            }
            _ => None,
        });
        match (lane, out.get_mut(n)) {
            (Some(k), Some(slot)) => {
                *slot = k;
                n += 1;
            }
            _ => return Err(-22),
        }
    }
    Ok(n)
}

/// The pending CREATE's owner's key, into `s.creating.key`: the node
/// vault's tag over the owner's uid (the CREATE header's identity).
/// `Err(RETRY)` while the vault cannot answer yet; `UNKNOWN_OP` with no vault
/// composed beside this module.
unsafe fn owner_key(s: &mut State) -> Result<(), i32> {
    use abi::contracts::key_vault as kv;
    let sys = &*s.syscalls;
    if s.owner_master < 0 {
        let mut arg = [0u8; kv::open::MAX_ARG];
        // A label on the stack: a request borrowing a constant would be laid
        // out as a table of pointers, which a module cannot hold.
        let label = OWNER_MASTER_LABEL;
        let Some(n) = kv::open::encode(
            &mut arg,
            &kv::open::Request {
                suite: kv::suite::HMAC_SHA256,
                usage: kv::usage::SIGN | kv::usage::PERSIST,
                flags: 0,
                label: &label,
            },
        ) else {
            return Err(-22);
        };
        let h = (sys.provider_call)(
            -1,
            KV_OPEN_OR_GENERATE,
            arg.as_mut_ptr(),
            n,
            core::ptr::null_mut(),
            0,
        );
        if h < 0 {
            return Err(h);
        }
        s.owner_master = h;
    }
    let mut data = [0u8; 64];
    let cl = OWNER_KEY_CONTEXT.len();
    data[..cl].copy_from_slice(OWNER_KEY_CONTEXT);
    core::ptr::copy_nonoverlapping(s.creating.arg, data.as_mut_ptr().add(cl), 16);
    let mut arg = kv::sign::encode(kv::sign_mode::RAW, (cl + 16) as u32);
    let rc = (sys.provider_call)(
        s.owner_master,
        KV_SIGN,
        arg.as_mut_ptr(),
        arg.len(),
        data.as_mut_ptr(),
        data.len(),
    );
    if rc == OWNER_KEY_LEN as i32 {
        s.creating.key.copy_from_slice(&data[..OWNER_KEY_LEN]);
        s.creating.key_ready = true;
    }
    data.fill(0);
    core::hint::black_box(&data);
    match rc {
        r if r == OWNER_KEY_LEN as i32 => Ok(()),
        r if not_yet(r) => Err(answer::RETRY),
        r => {
            // A handle the vault no longer knows (it restarted) is opened
            // again on the next workload.
            s.owner_master = -1;
            Err(if r < 0 { r } else { -5 })
        }
    }
}

/// Write the owner's key on each of the pending CREATE's seal lanes into
/// `handle`, then forget it. 0, or the answer of the lane or write that
/// failed.
unsafe fn deliver_owner_key(s: &mut State, handle: i32) -> i32 {
    let sys = &*s.syscalls;
    let mut rc = 0i32;
    for i in 0..(s.creating.seal_n as usize).min(wl::MAX_CALLER_LANES) {
        let ch = wl_lane(sys, handle, s.creating.seal_keys[i], wl::lane::FROM_CALLER);
        if ch < 0 {
            rc = ch;
            break;
        }
        let w = (sys.channel_write)(ch, s.creating.key.as_ptr(), OWNER_KEY_LEN);
        if w != OWNER_KEY_LEN as i32 {
            rc = if w < 0 { w } else { -5 };
            break;
        }
    }
    forget_owner_key(s);
    rc
}

/// Zero the pending CREATE's owner's key.
fn forget_owner_key(s: &mut State) {
    s.creating.key.fill(0);
    core::hint::black_box(&s.creating.key);
    s.creating.key_ready = false;
}

/// This module's lane `key` into the workload `handle` (`workload::LANE`),
/// in direction `dir`: its channel, or a negative answer.
unsafe fn wl_lane(sys: &SyscallTable, handle: i32, key: u8, dir: u8) -> i32 {
    let mut arg = [key, dir];
    (sys.provider_call)(
        handle,
        wl::LANE,
        arg.as_mut_ptr(),
        arg.len(),
        core::ptr::null_mut(),
        0,
    )
}

/// storage.object GET of `key`: the read handle, or the provider's answer.
unsafe fn obj_get(sys: &SyscallTable, key: &[u8]) -> i32 {
    let mut arg = [0u8; abi::contracts::storage::object::key::ARG_MAX];
    let Some(n) = abi::contracts::storage::object::key::encode(&mut arg, key) else {
        return -22;
    };
    (sys.provider_call)(-1, OBJ_GET, arg.as_mut_ptr(), n, core::ptr::null_mut(), 0)
}

/// storage.object RANGE_GET on read handle `h` from `offset` into `dst`: the
/// bytes read, or the provider's answer.
unsafe fn obj_range(sys: &SyscallTable, h: i32, offset: u64, dst: &mut [u8]) -> i32 {
    let mut arg = abi::contracts::storage::object::range_get::encode(offset);
    (sys.provider_call)(
        h,
        OBJ_RANGE_GET,
        arg.as_mut_ptr(),
        arg.len(),
        dst.as_mut_ptr(),
        dst.len(),
    )
}

/// storage.object CLOSE of read handle `h`.
unsafe fn obj_close(sys: &SyscallTable, h: i32) {
    (sys.provider_call)(
        h,
        OBJ_CLOSE,
        core::ptr::null_mut(),
        0,
        core::ptr::null_mut(),
        0,
    );
}

/// The `"flxa":"…"` hex of the Graph object `rec[..got]`, decoded into `out`.
fn graph_flxa(rec: &[u8], got: i32, out: &mut [u8]) -> Option<usize> {
    if got <= 0 {
        return None;
    }
    let rec = &rec[..(got as usize).min(rec.len())];
    let start = rec
        .windows(FLXA_FIELD.len())
        .position(|w| w == FLXA_FIELD)
        .map(|i| i + FLXA_FIELD.len())?;
    let n = rec[start..].iter().position(|&c| c == b'"')?;
    let hex = &rec[start..start + n];
    if n % 2 != 0 || n / 2 > out.len() {
        return None;
    }
    let v = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    };
    for i in 0..n / 2 {
        match (v(hex[2 * i]), v(hex[2 * i + 1])) {
            (Some(hi), Some(lo)) => out[i] = (hi << 4) | lo,
            _ => return None,
        }
    }
    Some(n / 2)
}

/// A store value whole into `out`; [`Got::Absent`] when absent or larger
/// than `out`, [`Got::Pending`] when the store has not answered yet (its
/// "not yet": [`not_yet`]), [`Got::Refused`] when it refused the read for
/// good ([`refused`]).
unsafe fn store_get(sys: &SyscallTable, nag: &ReadNag, key: &[u8], out: &mut [u8]) -> Got<usize> {
    if key.len() > 256 {
        return Got::Absent;
    }
    let h = obj_get(sys, key);
    if h < 0 {
        return refusal(sys, nag, b"GET", key, h);
    }
    let got = obj_range(sys, h, 0, out);
    obj_close(sys, h);
    if got < 0 {
        return range_refused(sys, nag, key, got);
    }
    if (got as usize) < out.len() {
        Got::Found(got as usize)
    } else {
        Got::Absent
    }
}

/// Hold op `req` for a later step: a store read it needs, or the workload
/// provider's answer to it, is not in yet.
fn hold_op(s: &mut State, req: &[u8]) {
    let n = req.len().min(REQ_BUF);
    s.held_op[..n].copy_from_slice(&req[..n]);
    s.held_op_len = n as u16;
}

/// The `name=` field of a flat `k=v;` record.
fn flat_field<'a>(rec: &'a [u8], name: &[u8]) -> &'a [u8] {
    for part in rec.split(|&c| c == b';') {
        if part.len() > name.len() && part[name.len()] == b'=' && &part[..name.len()] == name {
            return &part[name.len() + 1..];
        }
    }
    &[]
}

fn hex_nib(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        _ => None,
    }
}

/// The CREATE header, shared by every source kind: identity, posture, kind,
/// the envelope, the section lengths. The header names no network: a
/// workload's address and name-service context are given to the node's net
/// provider once it is created ([`net_begin`]). False for an address
/// (field 8) that is not IPv4, or sections past the header's widths.
fn create_header(
    arg: &mut [u8],
    kind: u8,
    id: &[u8],
    req: &[u8],
    src_len: usize,
    opts_len: usize,
) -> bool {
    let addr = frame_bytes(req, 8);
    if !addr.is_empty() && parse_ipv4(addr).is_none() {
        return false;
    }
    let (Ok(source_ref_len), Ok(options_len)) = (u16::try_from(src_len), u32::try_from(opts_len))
    else {
        return false;
    };
    let Some(out) = arg.get_mut(..WL_CREATE_HEADER) else {
        return false;
    };
    let header = wl::CreateHeader {
        // The workload's identity, on every backend: the kernel allocates
        // its owner by it, and an owner's resources — its storage root, a
        // volume lent it — key on it. The first 16 bytes of sha256 of the
        // sandbox id, which is the Pod's UID: the same for a re-offered
        // CREATE of one Pod, distinct for every other. The null identity
        // names no one; the kernel refuses it.
        identity: identity_of(id),
        // A process in namespaces of its own ([`isolated`]) is the ISOLATED
        // posture: the runtime requires the source's SRC_ISOLATED and the
        // posture to agree.
        posture: if kind == SOURCE_HOST_PROCESS && isolated(req) {
            POSTURE_ISOLATED
        } else {
            POSTURE_SHARED
        },
        source_kind: kind,
        // A Pod's workload is an owner of its own with a storage root of
        // its own; its ephemeral-storage limit (field 21) is what that owner
        // may hold in it.
        storage: wl::STORAGE_OWN_ROOT,
        // The envelope: the container's limits (fields 19 cpu millicores,
        // 20 memory bytes, decimal; empty = unlimited) and its task count
        // (field 7).
        compute_milli: parse_u64(frame_bytes(req, 19)).min(u32::MAX as u64) as u32,
        memory_bytes: parse_u64(frame_bytes(req, 20)),
        max_tasks: parse_u32(frame_bytes(req, 7)),
        io_weight: 0,
        source_ref_len,
        options_len,
        storage_bytes: parse_u64(frame_bytes(req, 21)),
    };
    let mut h = [0u8; WL_CREATE_HEADER];
    header.write(&mut h);
    out.copy_from_slice(&h);
    true
}

/// The `OWNER_RESOLVER` context for `dns` (`<server> <search>…`, field 23,
/// the Pod's resolv.conf as pod_resolve made it) at `out`:
/// `[family][server:16][n_search]([len][name])×n`, the search names that fit
/// the context's bound. Its length; 0 when there is none, or its server is
/// not an IPv4 address.
fn resolver_context(dns: &[u8], out: &mut [u8]) -> usize {
    use idn::owner_resolver as orv;
    let mut words = dns.split(|&c| c == b' ').filter(|w| !w.is_empty());
    let Some(server) = words.next().and_then(parse_ipv4) else {
        return 0;
    };
    if out.len() < orv::HEAD {
        return 0;
    }
    out[..orv::HEAD].fill(0);
    out[0] = NET_FAM_IPV4;
    out[1..5].copy_from_slice(&server);
    let mut vl = orv::HEAD;
    let mut n = 0u8;
    for w in words {
        if w.len() > 253 || vl + 1 + w.len() > orv::CONTEXT_MAX.min(out.len()) || n == u8::MAX {
            break;
        }
        out[vl] = w.len() as u8;
        out[vl + 1..vl + 1 + w.len()].copy_from_slice(w);
        vl += 1 + w.len();
        n += 1;
    }
    out[orv::HEAD - 1] = n;
    vl
}

/// The owner slot and generation of the workload created under `uid`, read
/// from the node's owner facts (`workload::OWNERS`); None when the node does
/// not list it.
unsafe fn owner_of(s: &mut State, uid: &[u8; 16]) -> Option<(u16, u32)> {
    let sys = &*s.syscalls;
    let n = (sys.provider_call)(
        -1,
        WL_OWNERS,
        core::ptr::null_mut(),
        0,
        s.owners.as_mut_ptr(),
        s.owners.len(),
    );
    if n < 0 {
        return None;
    }
    let ans = s.owners.get(..n as usize)?;
    let (count, rl, _, _) = wl::owners::read_head(ans)?;
    for i in 0..count {
        let at = wl::owners::HEADER_LEN + i * rl;
        let Some(r) = ans.get(at..at + rl) else {
            break;
        };
        // A drained owner's record stays listed while the plan names it; the
        // workload's own is active, or still being realised
        // (`STATE_CREATING`: the provider's CREATE is asynchronous and its
        // owner is admitted before the workload exists).
        if r.get(wl::owners::STATE) == Some(&wl::owners::STATE_GONE) {
            continue;
        }
        if r.get(wl::owners::UID..wl::owners::UID + 16) == Some(&uid[..]) {
            let slot = u16::from_le_bytes([r[wl::owners::SLOT], r[wl::owners::SLOT + 1]]);
            let g = wl::owners::GENERATION;
            let gen = u32::from_le_bytes([r[g], r[g + 1], r[g + 2], r[g + 3]]);
            return Some((slot, gen));
        }
    }
    None
}

/// What the node's net provider is told for a workload just created under
/// `handle`, before it is reported created: its name-service context
/// (field 23, `OWNER_RESOLVER`, not answered) and its own address (fields
/// 8, 9 and 22: `ADDR_ADD` with its prefix, its owner slot and its segment,
/// answered on `addr_evt`). `Ok(Some(addr))` when an address was asked and
/// its answer is awaited, `Ok(None)` when nothing is awaited, `Err(answer)`
/// when it could not be asked.
unsafe fn net_begin(s: &mut State, req: &[u8], id: &[u8]) -> Result<Option<[u8; 4]>, i64> {
    let addr = frame_bytes(req, 8);
    let dns = frame_bytes(req, 23);
    let mut ctx = [0u8; idn::owner_resolver::CONTEXT_MAX];
    let cl = resolver_context(dns, &mut ctx);
    if addr.is_empty() && cl == 0 {
        return Ok(None);
    }
    if s.addr_ctl < 0 {
        // The context is advisory: a node with no provider to give it to
        // runs the workload on the node's own name service. An address is
        // not: the workload is never run without it.
        return if addr.is_empty() { Ok(None) } else { Err(-38) };
    }
    let Some((slot, gen)) = owner_of(s, &identity_of(id)) else {
        return Err(-2);
    };
    let sys = &*s.syscalls;
    let mut frame = [0u8; idn::FRAME_HDR + idn::owner_resolver::PAYLOAD_MAX];
    if cl > 0 {
        let mut p = [0u8; idn::owner_resolver::PAYLOAD_MAX];
        p[0..2].copy_from_slice(&slot.to_le_bytes());
        p[2..6].copy_from_slice(&gen.to_le_bytes());
        p[idn::owner_resolver::OWNER..idn::owner_resolver::OWNER + cl].copy_from_slice(&ctx[..cl]);
        let n = idn::owner_resolver::OWNER + cl;
        if net_write_frame(
            sys,
            s.addr_ctl,
            idn::OWNER_RESOLVER,
            p.as_ptr(),
            n,
            frame.as_mut_ptr(),
            frame.len(),
        ) == 0
            && !addr.is_empty()
        {
            return Err(-11);
        }
    }
    if addr.is_empty() {
        return Ok(None);
    }
    let a = parse_ipv4(addr).ok_or(-22i64)?;
    let prefix = parse_u32(frame_bytes(req, 9)).min(32) as u8;
    // The identity's segment (field 22): the node's (node_routes's
    // `/sandbox-net`), whose gateway the workload reaches everything
    // through; 0 none.
    let segment = parse_u32(frame_bytes(req, 22)).min(u16::MAX as u32) as u16;
    let mut p = [0u8; idn::ADDR_ADD_PAYLOAD_MAX];
    p[..4].copy_from_slice(&a);
    p[idn::ADD_PREFIX_LEN_OFF] = if prefix == 0 { 24 } else { prefix };
    p[idn::ADD_OWNER_TAG_OFF..idn::ADD_OWNER_TAG_OFF + 2].copy_from_slice(&slot.to_le_bytes());
    p[idn::ADD_FLAGS_OFF] = 0;
    p[idn::ADD_SEGMENT_OFF..idn::ADD_SEGMENT_OFF + 2].copy_from_slice(&segment.to_le_bytes());
    // The address is this owner's, by slot and generation: it leaves with
    // the owner, and no later owner of the slot inherits it.
    p[idn::ADD_OWNER_GEN_OFF..idn::ADD_OWNER_GEN_OFF + 4].copy_from_slice(&gen.to_le_bytes());
    if net_write_frame(
        sys,
        s.addr_ctl,
        idn::ADDR_ADD,
        p.as_ptr(),
        p.len(),
        frame.as_mut_ptr(),
        frame.len(),
    ) == 0
    {
        return Err(-11);
    }
    Ok(Some(a))
}

/// Remove a workload's address from the node's net provider (`ADDR_DEL`).
unsafe fn addr_del(s: &mut State, addr: [u8; 4]) {
    let sys = &*s.syscalls;
    let mut p = [0u8; idn::ADDR_DEL_PAYLOAD_LEN];
    p[..4].copy_from_slice(&addr);
    let mut frame = [0u8; idn::FRAME_HDR + idn::ADDR_DEL_PAYLOAD_LEN];
    net_write_frame(
        sys,
        s.addr_ctl,
        idn::ADDR_DEL,
        p.as_ptr(),
        p.len(),
        frame.as_mut_ptr(),
        frame.len(),
    );
}

/// The net provider's answer to the pending CREATE's `ADDR_ADD`: `Some(0)`
/// added, `Some(answer)` refused or unanswered by the deadline, None not yet.
/// Events for other addresses are read and dropped: this module is the
/// provider's one writer, and asks one address at a time.
unsafe fn net_answer(s: &mut State) -> Option<i64> {
    let sys = &*s.syscalls;
    let want = s.creating.addr;
    loop {
        let (ty, n) = net_read_frame(sys, s.addr_evt, s.evt.as_mut_ptr(), s.evt.len());
        if ty == 0 {
            break;
        }
        let payload = s.evt.get(idn::FRAME_HDR..idn::FRAME_HDR + n).unwrap_or(&[]);
        let ours = payload.len() >= 16
            && payload.get(..4) == Some(&want[..])
            && payload
                .get(4..16)
                .is_some_and(|z| z.iter().all(|&b| b == 0));
        if !ours {
            continue;
        }
        if ty == idn::MSG_ADDR_ADDED {
            return Some(0);
        }
        if ty == idn::MSG_ADDR_REFUSED && payload.get(16) == Some(&idn::ADDR_ADD) {
            let mut m = [0u8; 80];
            let mut k = 0usize;
            let reason = payload.get(17).copied().unwrap_or(0);
            for &c in b"[workload_effect] the net provider refused the workload's address: reason "
                .iter()
                .chain(&[b'0' + reason / 10, b'0' + reason % 10])
            {
                if let Some(o) = m.get_mut(k) {
                    *o = c;
                    k += 1;
                }
            }
            dev_log(sys, 1, m.as_ptr(), k);
            return Some(ADDR_UNAVAILABLE);
        }
    }
    (dev_millis(sys) > s.creating.deadline).then_some(ADDR_TIMED_OUT)
}

/// A live workload's slot, taken for `handle` and reported created: with
/// the address the net provider added it (`addr`), and a graph workload's
/// volumes, each withdrawn when it is destroyed.
unsafe fn seat(s: &mut State, handle: i32, cid: i64, id: &[u8], req: &[u8], addr: Option<[u8; 4]>) {
    let Some(i) = s.sandboxes.iter().position(|sb| !sb.in_use) else {
        unwind(s, handle, id, req, addr);
        emit(s, cid, EV_STATUS, id, b"failed", -12, &[], Some(req));
        return;
    };
    let graph = !frame_bytes(req, 12).is_empty() || !frame_bytes(req, 13).is_empty();
    let binds = if graph { frame_bytes(req, 10) } else { &[] };
    let sb = &mut s.sandboxes[i];
    *sb = SB_EMPTY;
    sb.in_use = true;
    sb.handle = handle;
    sb.host = !graph;
    sb.id_len = id.len() as u8;
    sb.id[..id.len()].copy_from_slice(id);
    if let Some(a) = addr {
        sb.has_addr = true;
        sb.addr = a;
    }
    if let Some(dst) = sb.binds.get_mut(..binds.len()) {
        dst.copy_from_slice(binds);
        sb.binds_len = binds.len() as u16;
    }
    emit(s, cid, EV_STATUS, id, b"created", 0, &[], Some(req));
}

/// Undo a CREATE that answered `handle` but is not seated: the workload
/// destroyed, its address (if added) and its volumes withdrawn.
unsafe fn unwind(s: &mut State, handle: i32, id: &[u8], req: &[u8], addr: Option<[u8; 4]>) {
    let sys = &*s.syscalls;
    destroy(s, handle);
    if let Some(a) = addr {
        addr_del(s, a);
    }
    if !frame_bytes(req, 12).is_empty() || !frame_bytes(req, 13).is_empty() {
        withdraw_volumes(sys, s.fs_ctl, &identity_of(id), frame_bytes(req, 10));
    }
}

/// A pulled workload image to its pack: the manifest's layers (field 13
/// names it under /image-manifests/), laid out, then read a step at a time.
/// `failed(-2)` for an image the node has not pulled whole, `-7` past the
/// pack arena, `-22` for a manifest this cannot read.
unsafe fn asm_begin(s: &mut State, req: &[u8], cid: i64, id: &[u8], name: &[u8]) {
    let sys = &*s.syscalls;
    let mut key = [0u8; MANIFESTS_PREFIX.len() + 128];
    if name.len() > MAX_ID || s.blobs_len == 0 {
        emit(s, cid, EV_STATUS, id, b"failed", -22, &[], Some(req));
        return;
    }
    let mut rec = [0u8; MAX_MANIFEST];
    // The image's config first: the endpoints its owner is granted.
    key[..CONFIGS_PREFIX.len()].copy_from_slice(CONFIGS_PREFIX);
    key[CONFIGS_PREFIX.len()..CONFIGS_PREFIX.len() + name.len()].copy_from_slice(name);
    let kl = CONFIGS_PREFIX.len() + name.len();
    let cl = match store_get(sys, &s.nag, &key[..kl], &mut rec) {
        Got::Found(cl) => cl,
        Got::Pending => {
            hold_op(s, req);
            return;
        }
        Got::Refused(rc) => {
            emit(
                s,
                cid,
                EV_STATUS,
                id,
                b"failed",
                i64::from(rc),
                &[],
                Some(req),
            );
            return;
        }
        Got::Absent => {
            emit(s, cid, EV_STATUS, id, b"failed", -2, &[], Some(req));
            return;
        }
    };
    let Some(ep_n) = image_endpoints(&rec[..cl], &mut s.asm.ep) else {
        emit(s, cid, EV_STATUS, id, b"failed", -22, &[], Some(req));
        return;
    };
    // The Pod's own ports, beside the image's: one image serves on the
    // port each Pod states.
    // `rec` is free until the manifest is read into it.
    let ep_n = match pod_endpoints(sys, &s.nag, id, &mut rec, &mut s.asm.ep, ep_n) {
        Got::Found(n) => n,
        Got::Pending => {
            hold_op(s, req);
            return;
        }
        Got::Refused(rc) => {
            emit(
                s,
                cid,
                EV_STATUS,
                id,
                b"failed",
                i64::from(rc),
                &[],
                Some(req),
            );
            return;
        }
        Got::Absent => ep_n,
    };
    s.asm.ep_n = ep_n as u8;
    key[..MANIFESTS_PREFIX.len()].copy_from_slice(MANIFESTS_PREFIX);
    key[MANIFESTS_PREFIX.len()..MANIFESTS_PREFIX.len() + name.len()].copy_from_slice(name);
    let kl = MANIFESTS_PREFIX.len() + name.len();
    let rl = match store_get(sys, &s.nag, &key[..kl], &mut rec) {
        Got::Found(rl) => rl,
        Got::Pending => {
            hold_op(s, req);
            return;
        }
        // Refused for good: failed with the store's answer, never held.
        Got::Refused(rc) => {
            emit(
                s,
                cid,
                EV_STATUS,
                id,
                b"failed",
                i64::from(rc),
                &[],
                Some(req),
            );
            return;
        }
        Got::Absent => {
            emit(s, cid, EV_STATUS, id, b"failed", -2, &[], Some(req));
            return;
        }
    };
    let rec = &rec[..rl];
    let a = &mut s.asm;
    if flat_field(rec, b"kind") != b"workload" {
        emit(s, cid, EV_STATUS, id, b"failed", -22, &[], Some(req));
        return;
    }
    // Layer 0 is the composed graph, every other a module, in manifest order.
    let mut n = 0usize;
    let mut bad = false;
    for h in flat_field(rec, b"layers").split(|&c| c == b',') {
        if n == MAX_LAYERS || h.len() != 64 || h.iter().any(|&c| hex_nib(c).is_none()) {
            bad = true;
            break;
        }
        a.hex[n].copy_from_slice(h);
        n += 1;
    }
    let mut m = 0usize;
    for z in flat_field(rec, b"sizes").split(|&c| c == b',') {
        if m == n {
            bad = true;
            break;
        }
        let v = parse_u32(z);
        if v == 0 {
            bad = true;
            break;
        }
        a.size[m] = v;
        m += 1;
    }
    if bad || n < 2 || m != n {
        emit(s, cid, EV_STATUS, id, b"failed", -22, &[], Some(req));
        return;
    }
    let mods = n - 1;
    // The CREATE arg: header, pack reference, a pin per module, then the
    // graph with its env binds written out (`bind_env`), with room for what
    // the values add, then its endpoint options. The graph layer is read
    // past that room and bound into place once the pack is read.
    let bound_at = WL_CREATE_HEADER + PACK_REF + PIN * mods;
    let bound_room = a.size[0] as usize + MAX_OPTS + EP_OPT * MAX_ENDPOINTS;
    a.at[0] = (bound_at + bound_room) as u32;
    let arg_len = bound_at + bound_room + a.size[0] as usize;
    let pack_at = arg_len.div_ceil(16) * 16;
    let mut t = fmod::table::HEADER_SIZE + fmod::table::ENTRY_SIZE * mods;
    for i in 1..n {
        while !(t + fmod::header::SIZE).is_multiple_of(CODE_ALIGN) {
            t += 1;
        }
        a.at[i] = (pack_at + t) as u32;
        t += a.size[i] as usize;
    }
    let total = pack_at + t;
    if total > PACK_MAX {
        emit(s, cid, EV_STATUS, id, b"failed", -7, &[], Some(req));
        return;
    }
    if total > s.grant_len {
        let mut want = PACK_MIN;
        while want < total {
            want *= 2;
        }
        // In `[bytes u32]`; out `[addr u64][len u32]`, the grant.
        let mut arg = [0u8; 12];
        arg[..4].copy_from_slice(&(want.min(PACK_MAX) as u32).to_le_bytes());
        let rc = (sys.provider_call)(
            -1,
            ELASTIC_ALLOC,
            arg.as_mut_ptr(),
            arg.len(),
            core::ptr::null_mut(),
            0,
        );
        let got = u32::from_le_bytes([arg[8], arg[9], arg[10], arg[11]]) as usize;
        if rc != 0 || got < total {
            emit(s, cid, EV_STATUS, id, b"failed", -12, &[], Some(req));
            return;
        }
        let mut addr = [0u8; 8];
        addr.copy_from_slice(&arg[..8]);
        s.grant = u64::from_le_bytes(addr) as usize as *mut u8;
        s.grant_len = got;
    }
    let buf = s.grant;
    core::ptr::write_bytes(buf, 0, total);
    let a = &mut s.asm;
    a.buf = buf;
    a.bound_at = bound_at as u32;
    a.bound_room = bound_room as u32;
    a.pack_at = pack_at as u32;
    a.pack_len = t as u32;
    a.n = n as u8;
    a.cur = 0;
    a.file = -1;
    a.got = 0;
    a.hasher = Sha256::new();
    a.cid = cid;
    a.req[..req.len()].copy_from_slice(req);
    a.req_len = req.len() as u16;
    a.name[..name.len()].copy_from_slice(name);
    a.name_len = name.len() as u8;
    a.pending = false;
    a.active = true;
}

/// The endpoints a workload image's config record lists (`protocols=` and
/// `ports=`, aligned): each `[protocol][port u16 LE]` into `out`, their
/// count. None for lists that do not align, a protocol other than tcp or
/// udp, a port outside 1..=65535, one listed twice or more than
/// [`MAX_ENDPOINTS`]: an image whose endpoints cannot be stated is refused,
/// never run granted fewer.
fn image_endpoints(
    rec: &[u8],
    out: &mut [[u8; wl::endpoint::LEN]; MAX_ENDPOINTS],
) -> Option<usize> {
    let (protos, ports) = (flat_field(rec, b"protocols"), flat_field(rec, b"ports"));
    if protos.is_empty() && ports.is_empty() {
        return Some(0);
    }
    let mut ports = ports.split(|&c| c == b',');
    let mut n = 0usize;
    for proto in protos.split(|&c| c == b',') {
        let port = ports.next()?;
        let proto = match proto {
            b"tcp" => ep_grant::PROTO_TCP,
            b"udp" => ep_grant::PROTO_UDP,
            _ => return None,
        };
        if port.is_empty() || port.len() > 5 || !port.iter().all(u8::is_ascii_digit) {
            return None;
        }
        let port = u16::try_from(parse_u32(port)).ok().filter(|&p| p != 0)?;
        let p = port.to_le_bytes();
        let ep = [proto, p[0], p[1]];
        if n == MAX_ENDPOINTS || out[..n].contains(&ep) {
            return None;
        }
        out[n] = ep;
        n += 1;
    }
    if ports.next().is_some() {
        return None;
    }
    Some(n)
}

/// The endpoints the Pod of workload `id` states itself (its container's
/// `ports`, which pod_resolve records in its node record, /pod-specs/<id>,
/// as aligned `protocols=` / `ports=` lists) added to the `n` in `eps`
/// that its image or Graph declares: the new count. The Pod's grant, so one
/// image serves on whatever port each Pod names (a namespace's device
/// broker, its port the Pod's). [`Got::Absent`] when there is no such record
/// (a sandbox no Pod made) or it states no ports: `eps` stands. Ports that
/// cannot be stated, or more than [`MAX_ENDPOINTS`] together, are
/// [`Got::Refused`] `-22`: never run granted fewer than asked. The record
/// is read into `rec`.
unsafe fn pod_endpoints(
    sys: &SyscallTable,
    nag: &ReadNag,
    id: &[u8],
    rec: &mut [u8],
    eps: &mut [[u8; wl::endpoint::LEN]; MAX_ENDPOINTS],
    n: usize,
) -> Got<usize> {
    if id.is_empty() || id.len() > MAX_ID {
        return Got::Absent;
    }
    let mut key = [0u8; POD_SPECS_PREFIX.len() + MAX_ID];
    key[..POD_SPECS_PREFIX.len()].copy_from_slice(POD_SPECS_PREFIX);
    key[POD_SPECS_PREFIX.len()..POD_SPECS_PREFIX.len() + id.len()].copy_from_slice(id);
    let rl = match store_get(sys, nag, &key[..POD_SPECS_PREFIX.len() + id.len()], rec) {
        Got::Found(rl) => rl,
        Got::Absent => return Got::Absent,
        Got::Pending => return Got::Pending,
        Got::Refused(rc) => return Got::Refused(rc),
    };
    let mut own = [[0u8; wl::endpoint::LEN]; MAX_ENDPOINTS];
    let Some(k) = image_endpoints(&rec[..rl], &mut own) else {
        say_create_refused(sys, b"the Pod's ports", -22);
        return Got::Refused(-22);
    };
    if k == 0 {
        return Got::Absent;
    }
    let mut n = n;
    for ep in &own[..k] {
        if eps[..n].contains(ep) {
            continue;
        }
        if n == MAX_ENDPOINTS {
            say_create_refused(sys, b"the Pod's ports beside its image's", -22);
            return Got::Refused(-22);
        }
        eps[n] = *ep;
        n += 1;
    }
    Got::Found(n)
}

/// [`pod_endpoints`] with a buffer of its own, on the stack only while it
/// runs (a graph CREATE's frame holds its source already).
#[inline(never)]
unsafe fn pod_endpoints_read(
    sys: &SyscallTable,
    nag: &ReadNag,
    id: &[u8],
    eps: &mut [[u8; wl::endpoint::LEN]; MAX_ENDPOINTS],
    n: usize,
) -> Got<usize> {
    let mut rec = [0u8; MAX_MANIFEST];
    pod_endpoints(sys, nag, id, &mut rec, eps, n)
}

/// The pack is done (or failed): the heap block goes, the slot is free.
unsafe fn asm_end(s: &mut State, rc: i64) {
    let sys = &*s.syscalls;
    if s.asm.file >= 0 {
        let mut z = [0u8; 4];
        (sys.provider_call)(
            s.asm.file,
            FS_CLOSE,
            z.as_mut_ptr(),
            0,
            core::ptr::null_mut(),
            0,
        );
        s.asm.file = -1;
    }
    s.asm.buf = core::ptr::null_mut();
    s.asm.active = false;
    if rc < 0 {
        let mut req = [0u8; REQ_BUF];
        let rl = s.asm.req_len as usize;
        req[..rl].copy_from_slice(&s.asm.req[..rl]);
        let id = frame_bytes(&req[..rl], 3);
        let mut idb = [0u8; MAX_ID];
        let il = id.len().min(MAX_ID);
        idb[..il].copy_from_slice(&id[..il]);
        // A layer the cache does not hold, holds short, or holds as other
        // bytes than its digest: named, so the chain drops it from the cache
        // and has it fetched again (image_heal.plan).
        let cur = s.asm.cur as usize;
        let bl = if rc == -2 || rc == -5 || rc == -74 {
            bad_layers(s, cur, cur + 1)
        } else {
            0
        };
        let mut bad = [0u8; BAD_MAX];
        bad[..bl].copy_from_slice(&s.bad[..bl]);
        emit(
            s,
            s.asm.cid,
            EV_STATUS,
            &idb[..il],
            b"failed",
            rc,
            &bad[..bl],
            Some(&req[..rl]),
        );
    }
}

/// `pack=<name>;layers=<hex>,…;at=<index>,…` for layers `from..to` of the
/// pack in hand, into `s.bad`; its length.
unsafe fn bad_layers(s: &mut State, from: usize, to: usize) -> usize {
    let a = &s.asm;
    let to = to.min(a.n as usize).min(MAX_LAYERS);
    let out = &mut s.bad;
    let mut p = 0usize;
    let mut put = |b: &[u8], p: &mut usize| {
        for &c in b {
            if let Some(slot) = out.get_mut(*p) {
                *slot = c;
                *p += 1;
            }
        }
    };
    put(b"pack=", &mut p);
    put(a.name.get(..a.name_len as usize).unwrap_or(&[]), &mut p);
    put(b";layers=", &mut p);
    for i in from..to {
        if i > from {
            put(b",", &mut p);
        }
        put(a.hex.get(i).map(|h| &h[..]).unwrap_or(&[]), &mut p);
    }
    put(b";at=", &mut p);
    for i in from..to {
        if i > from {
            put(b",", &mut p);
        }
        let d = [b'0' + (i / 10) as u8, b'0' + (i % 10) as u8];
        put(if i < 10 { &d[1..] } else { &d[..] }, &mut p);
    }
    p
}

/// One read of the layer in hand; at the last layer's end, the CREATE.
unsafe fn asm_step(s: &mut State) {
    let sys = &*s.syscalls;
    let a = &mut s.asm;
    let i = a.cur as usize;
    if a.file < 0 {
        let mut path = [0u8; MAX_DIR + 1 + 64];
        let dl = s.blobs_len as usize;
        path[..dl].copy_from_slice(&s.blobs[..dl]);
        path[dl] = b'/';
        path[dl + 1..dl + 65].copy_from_slice(&a.hex[i]);
        let file = (sys.provider_call)(
            -1,
            FS_OPEN,
            path.as_mut_ptr(),
            dl + 65,
            core::ptr::null_mut(),
            0,
        );
        if file == answer::RETRY || file == answer::IN_PROGRESS {
            return;
        }
        if file < 0 {
            asm_end(s, -2); // a layer the cache does not hold
            return;
        }
        a.file = file;
    }
    let want = (a.size[i] - a.got) as usize;
    let dst = a.buf.add(a.at[i] as usize + a.got as usize);
    let n = (sys.provider_call)(
        a.file,
        FS_READ,
        core::ptr::null_mut(),
        0,
        dst,
        want.min(READ_CHUNK),
    );
    if n == answer::RETRY || n == answer::IN_PROGRESS {
        return;
    }
    if n <= 0 || n as usize > want {
        asm_end(s, -5); // short, or longer than the manifest says
        return;
    }
    a.hasher
        .update(core::slice::from_raw_parts(dst, n as usize));
    a.got += n as u32;
    if a.got < a.size[i] {
        return;
    }
    let mut z = [0u8; 4];
    (sys.provider_call)(
        a.file,
        FS_CLOSE,
        z.as_mut_ptr(),
        0,
        core::ptr::null_mut(),
        0,
    );
    a.file = -1;
    // The cache's bytes are the layer the manifest names, or nothing runs.
    let h = core::mem::take(&mut a.hasher).finalize();
    const HX: &[u8; 16] = b"0123456789abcdef";
    for (k, b) in h.iter().enumerate() {
        if a.hex[i][2 * k] != HX[(b >> 4) as usize] || a.hex[i][2 * k + 1] != HX[(b & 15) as usize]
        {
            asm_end(s, -74);
            return;
        }
    }
    a.got = 0;
    a.cur += 1;
    if (a.cur as usize) < a.n as usize {
        return;
    }
    asm_create(s);
}

/// Every layer in: the module table's header and entries, the pins, the
/// CREATE.
unsafe fn asm_create(s: &mut State) {
    let sys = &*s.syscalls;
    let a = &s.asm;
    let n = a.n as usize;
    let mods = n - 1;
    let buf = core::slice::from_raw_parts_mut(a.buf, a.pack_at as usize + a.pack_len as usize);
    let (arg, pack) = buf.split_at_mut(a.pack_at as usize);
    use fmod::table as tb;
    pack[tb::MAGIC..tb::MAGIC + 4].copy_from_slice(&FXMT_MAGIC.to_le_bytes());
    pack[tb::VERSION..tb::VERSION + 2].copy_from_slice(&FXMT_VERSION.to_le_bytes());
    pack[tb::MODULE_COUNT..tb::MODULE_COUNT + 2].copy_from_slice(&(mods as u16).to_le_bytes());
    pack[tb::TOTAL_SIZE..tb::TOTAL_SIZE + 4].copy_from_slice(&a.pack_len.to_le_bytes());
    // A workload pack carries no program section.
    pack[tb::PROGRAM_SECTION_OFFSET..tb::PROGRAM_SECTION_OFFSET + 4]
        .copy_from_slice(&0u32.to_le_bytes());
    for i in 1..n {
        let off = (a.at[i] - a.pack_at) as usize;
        let image = &pack[off..off + a.size[i] as usize];
        if image.len() < fmod::header::SIZE {
            asm_end(s, -22);
            return;
        }
        let name = &image[fmod::header::NAME..fmod::header::NAME + fmod::header::NAME_LEN];
        let nl = name
            .iter()
            .position(|&c| c == 0)
            .unwrap_or(fmod::header::NAME_LEN);
        let hash = fnv1a32(&name[..nl]);
        let e = tb::HEADER_SIZE + tb::ENTRY_SIZE * (i - 1);
        pack[e + tb::ENTRY_NAME_HASH..e + tb::ENTRY_NAME_HASH + 4]
            .copy_from_slice(&hash.to_le_bytes());
        pack[e + tb::ENTRY_OFFSET..e + tb::ENTRY_OFFSET + 4]
            .copy_from_slice(&(off as u32).to_le_bytes());
        pack[e + tb::ENTRY_SIZE_AT..e + tb::ENTRY_SIZE_AT + 4]
            .copy_from_slice(&a.size[i].to_le_bytes());
    }
    let rl = a.req_len as usize;
    let mut req = [0u8; REQ_BUF];
    req[..rl].copy_from_slice(&a.req[..rl]);
    let req = &req[..rl];
    let id = frame_bytes(req, 3);
    let mut idb = [0u8; MAX_ID];
    let il = id.len().min(MAX_ID);
    idb[..il].copy_from_slice(&id[..il]);
    let id = &idb[..il];
    // The graph layer, its env binds written out into the room before it.
    let (bound_at, room) = (a.bound_at as usize, a.bound_room as usize);
    let raw_len = a.size[0] as usize;
    let st = s as *mut State;
    let bound = {
        match arg.split_at_mut_checked(bound_at + room) {
            Some((head, raw)) => bind_env(
                raw.get(..raw_len).unwrap_or(&[]),
                frame_bytes(req, 14),
                &mut (*st).envb,
                head.get_mut(bound_at..).unwrap_or(&mut []),
            ),
            None => Err(-22),
        }
    };
    let bl = match bound {
        Ok(n) => n,
        Err(rc) => {
            say_create_refused(sys, b"the environment", rc);
            asm_end(s, rc);
            return;
        }
    };
    let graph_end = bound_at + bl;
    let src_len = graph_end - WL_CREATE_HEADER;
    // The endpoints the image listens on, each a required `net`/`endpoint`
    // option: granted to the workload's owner by this CREATE, on the node's
    // authority, and to no other sharing its addresses while it lives.
    let (eps, ep_n) = (s.asm.ep, usize::from(s.asm.ep_n));
    let own = !frame_bytes(req, 8).is_empty();
    let Some(arg_len) = put_net_options(arg, graph_end, &eps[..ep_n], own) else {
        asm_end(s, -22);
        return;
    };
    if !create_header(arg, SOURCE_FMOD_PACK, id, req, src_len, arg_len - graph_end) {
        asm_end(s, -22);
        return;
    }
    let mut lanes = [0u8; wl::MAX_CALLER_LANES];
    let nl = match seal_lanes(arg.get(bound_at..graph_end).unwrap_or(&[]), &mut lanes) {
        Ok(n) => n,
        Err(rc) => {
            say_create_refused(sys, b"the owner's key lanes", rc);
            asm_end(s, rc);
            return;
        }
    };
    if let Err(rc) = lend_volumes(sys, s.fs_ctl, &identity_of(id), frame_bytes(req, 10)) {
        say_create_refused(sys, b"the volume binds", rc);
        asm_end(s, rc);
        return;
    }
    let r = WL_CREATE_HEADER;
    {
        use abi::contracts::workload::pack_ref;
        arg[r..r + PACK_REF].fill(0);
        arg[r + pack_ref::PIN_COUNT..r + pack_ref::PIN_COUNT + 2]
            .copy_from_slice(&(mods as u16).to_le_bytes());
    }
    for i in 1..n {
        let p = r + PACK_REF + PIN * (i - 1);
        for k in 0..PIN {
            let hx = &s.asm.hex[i];
            arg[p + k] =
                (hex_nib(hx[2 * k]).unwrap_or(0) << 4) | hex_nib(hx[2 * k + 1]).unwrap_or(0);
        }
    }
    let arg_ptr = arg.as_mut_ptr();
    let arg_len = arg_len as u32;
    let data_ptr = pack.as_mut_ptr();
    let data_len = s.asm.pack_len;
    let cid = s.asm.cid;
    // The spec lives in the grant, which stays this workload's until its
    // CREATE answers: the next pack waits behind the pending create.
    asm_end(s, 0);
    let _ = sys;
    s.asm.pending = true;
    create_begin(
        s,
        cid,
        req,
        (arg_ptr, arg_len),
        (data_ptr, data_len),
        (&lanes, nl),
        ep_n > 0,
    );
}

/// Hold a CREATE's spec (`arg`) and a pack's module table (`data`, null
/// for none) and ask it the first time.
unsafe fn create_begin(
    s: &mut State,
    cid: i64,
    req: &[u8],
    arg: (*mut u8, u32),
    data: (*mut u8, u32),
    seal: (&[u8; wl::MAX_CALLER_LANES], usize),
    endpoints: bool,
) {
    let p = &mut s.creating;
    p.active = true;
    p.net = false;
    // A host process is the workload provider's; a graph or pack workload
    // (field 12 or 13) the kernel's own backend's.
    p.host = frame_bytes(req, 12).is_empty() && frame_bytes(req, 13).is_empty();
    p.realising = false;
    p.eexist = 0;
    p.looking = false;
    p.endpoints = endpoints;
    p.seal_keys = *seal.0;
    p.seal_n = seal.1.min(wl::MAX_CALLER_LANES) as u8;
    p.key = [0u8; OWNER_KEY_LEN];
    p.key_ready = false;
    p.cid = cid;
    p.req[..req.len()].copy_from_slice(req);
    p.req_len = req.len() as u16;
    p.arg = arg.0;
    p.arg_len = arg.1;
    p.data = data.0;
    p.data_len = data.1;
    create_step(s);
}

/// Fail the pending CREATE before it was asked of the kernel: `what`
/// refused it with `rc`, and a graph workload's volumes are withdrawn.
unsafe fn pending_refused(s: &mut State, what: &[u8], rc: i64) {
    let sys = &*s.syscalls;
    say_create_refused(sys, what, rc);
    forget_owner_key(s);
    let mut req = [0u8; REQ_BUF];
    let rl = s.creating.req_len as usize;
    req[..rl].copy_from_slice(&s.creating.req[..rl]);
    let req = &req[..rl];
    let id = frame_bytes(req, 3);
    let mut idb = [0u8; MAX_ID];
    let il = id.len().min(MAX_ID);
    idb[..il].copy_from_slice(&id[..il]);
    let cid = s.creating.cid;
    s.creating.active = false;
    s.asm.pending = false;
    if !frame_bytes(req, 12).is_empty() || !frame_bytes(req, 13).is_empty() {
        withdraw_volumes(
            sys,
            s.fs_ctl,
            &identity_of(&idb[..il]),
            frame_bytes(req, 10),
        );
    }
    emit(s, cid, EV_STATUS, &idb[..il], b"failed", rc, &[], Some(req));
}

/// Ask the pending CREATE again: the handle seats the workload; an answer
/// not in yet ([`not_yet`]) waits for the next step; EXISTS (a workload of
/// this identity is live — a CREATE that completed while this module was
/// faulted mid-call, or a restart of this module) adopts it by LOOKUP;
/// anything else fails it.
///
/// A host process is created through the workload provider (`host_wl`), a
/// graph or pack workload through the kernel's own backend (-1). The
/// provider's CREATE is asynchronous: it answers the handle at once and
/// realises the workload meanwhile ([`realise_step`]), so the workload is
/// reported created only once its WAIT has left `STATE_CREATING`.
unsafe fn create_step(s: &mut State) {
    let sys = &*s.syscalls;
    // The owner's key is in hand before the workload exists: once the
    // CREATE answers it is written on the vault's lane, before START.
    if s.creating.seal_n > 0 && !s.creating.key_ready {
        match owner_key(s) {
            Ok(()) => {}
            Err(answer::RETRY) => return,
            Err(rc) => {
                pending_refused(s, b"the node's key vault", i64::from(rc));
                return;
            }
        }
    }
    let host = s.creating.host;
    let (bh, ops) = backend(s, host);
    if host && bh < 0 {
        // No workload provider answers the name: a host process is never
        // created anywhere else.
        create_answered(s, bh);
        return;
    }
    let rc = if s.creating.looking {
        answer::EXISTS
    } else {
        (sys.provider_call)(
            bh,
            WL_CREATE,
            s.creating.arg,
            s.creating.arg_len as usize,
            s.creating.data,
            s.creating.data_len as usize,
        )
    };
    // Not answered yet: the same call made again collects the answer.
    if not_yet(rc) {
        return;
    }
    let mut handle = rc;
    if rc == answer::EXISTS && ops & CAPS_OP_LOOKUP != 0 {
        let mut ident = [0u8; 16];
        core::ptr::copy_nonoverlapping(s.creating.arg, ident.as_mut_ptr(), 16);
        let h = (sys.provider_call)(
            bh,
            WL_LOOKUP,
            ident.as_mut_ptr(),
            ident.len(),
            core::ptr::null_mut(),
            0,
        );
        // A staged CREATE is continued by the CREATE, not by looking again.
        s.creating.looking = not_yet(h) && h != answer::IN_PROGRESS;
        if h >= 0 {
            handle = h;
        } else if not_yet(h) {
            return; // still being staged, or not answered: asked again
        } else if s.creating.eexist < CREATE_EEXIST_RETRIES {
            s.creating.eexist += 1;
            return; // gone between the two calls: create again next step
        }
    }
    // No live workload answers its identity: what is held is an endpoint
    // it declares, by another workload on the node's shared addresses.
    if handle == answer::EXISTS && s.creating.endpoints {
        say_create_refused(sys, b"an endpoint another workload holds", ENDPOINT_HELD);
        handle = ENDPOINT_HELD as i32;
    }
    if handle >= 0 && host {
        // Answered at once; realised by the provider meanwhile.
        s.creating.realising = true;
        s.creating.handle = handle;
        realise_step(s);
        return;
    }
    create_answered(s, handle);
}

/// The workload provider's CREATE, being realised: its WAIT asked each step.
/// Realised, the CREATE is answered with its handle; failed (`STATE_FAILED`,
/// whose code is why, or a handle the provider no longer knows because it
/// ended meanwhile), the CREATE fails with that answer and what the provider
/// still holds of it is destroyed.
unsafe fn realise_step(s: &mut State) {
    let sys = &*s.syscalls;
    let handle = s.creating.handle;
    let mut w = [0u8; 5];
    let rc = (sys.provider_call)(
        handle,
        WL_WAIT,
        w.as_mut_ptr(),
        w.len(),
        core::ptr::null_mut(),
        0,
    );
    // Not answered yet is not realised.
    if not_yet(rc) || (rc == 5 && w[0] == ST_CREATING) {
        return;
    }
    s.creating.realising = false;
    if rc == answer::BAD_HANDLE {
        create_answered(s, answer::BAD_HANDLE);
        return;
    }
    if rc == 5 && w[0] == ST_FAILED {
        destroy(s, handle);
        let code = i32::from_le_bytes([w[1], w[2], w[3], w[4]]);
        create_answered(s, if code < 0 { code } else { -1 });
        return;
    }
    create_answered(s, handle);
}

/// The pending CREATE answered `handle` (a negative answer when it failed):
/// a failure is reported and undone; a workload is given its owner's key,
/// then its network, then seated and reported created.
unsafe fn create_answered(s: &mut State, handle: i32) {
    let sys = &*s.syscalls;
    let mut req = [0u8; REQ_BUF];
    let rl = s.creating.req_len as usize;
    req[..rl].copy_from_slice(&s.creating.req[..rl]);
    let req = &req[..rl];
    let id = frame_bytes(req, 3);
    let mut idb = [0u8; MAX_ID];
    let il = id.len().min(MAX_ID);
    idb[..il].copy_from_slice(&id[..il]);
    let cid = s.creating.cid;
    s.creating.active = false;
    let pack = core::mem::replace(&mut s.asm.pending, false);
    if handle < 0 {
        forget_owner_key(s);
        say_create_refused(sys, b"the workload backend", handle as i64);
        if !frame_bytes(req, 12).is_empty() || !frame_bytes(req, 13).is_empty() {
            withdraw_volumes(
                sys,
                s.fs_ctl,
                &identity_of(&idb[..il]),
                frame_bytes(req, 10),
            );
        }
        // NOT_EXECUTABLE says the staged bytes are not the module verified here,
        // which fetching the layers again can mend; DENIED says the pack's
        // grants reach the kernel, which no fetch can mend. Only the first
        // is the cache's fault, so only it names the layers bad.
        //
        // It is still bounded. The layers are verified against their own
        // digests before they are staged, so if a re-fetch changed nothing
        // the bytes were never the cause — naming them again would re-pull
        // a cache that already matches, for as long as the Pod is retried.
        // Keyed on the PACK, not the workload: every restart of the Pod is
        // a new workload id, so blaming per workload blames once per
        // restart, which is not a bound at all.
        let mut pn = [0u8; MAX_ID];
        let pl = (s.asm.name_len as usize).min(MAX_ID);
        if let (Some(dst), Some(src)) = (pn.get_mut(..pl), s.asm.name.get(..pl)) {
            dst.copy_from_slice(src);
        }
        let repeat = pack && s.blamed_len as usize == pl && s.blamed.get(..pl) == pn.get(..pl);
        // NOT_EXECUTABLE: the kernel's refusal of a pack whose staged module
        // is not the one verified here. The bytes are wrong, nothing is
        // forbidden, so it is the one refusal fetching the layers again mends.
        let bl = if pack && handle as i64 == answer::NOT_EXECUTABLE as i64 && !repeat {
            let n = bad_layers(s, 1, MAX_LAYERS);
            s.blamed_len = pl as u8;
            if let (Some(dst), Some(src)) = (s.blamed.get_mut(..pl), pn.get(..pl)) {
                dst.copy_from_slice(src);
            }
            n
        } else {
            0
        };
        let mut bad = [0u8; BAD_MAX];
        bad[..bl].copy_from_slice(&s.bad[..bl]);
        emit(
            s,
            cid,
            EV_STATUS,
            &idb[..il],
            b"failed",
            handle as i64,
            &bad[..bl],
            Some(req),
        );
        return;
    }
    // Seated: a pack that runs has nothing outstanding against its layers,
    // so a later corruption of this same image can be named bad again.
    s.blamed_len = 0;
    s.blamed = [0u8; MAX_ID];
    // Its vaults kept under their owner's key take it now, before START.
    if s.creating.seal_n > 0 {
        let rc = deliver_owner_key(s, handle);
        if rc < 0 {
            say_create_refused(sys, b"the owner's key lane", i64::from(rc));
            unwind(s, handle, &idb[..il], req, None);
            emit(
                s,
                cid,
                EV_STATUS,
                &idb[..il],
                b"failed",
                i64::from(rc),
                &[],
                Some(req),
            );
            return;
        }
    }
    // Created: its network is the node's net provider's to give it, before
    // it is reported created (and so before START).
    match net_begin(s, req, &idb[..il]) {
        Ok(None) => seat(s, handle, cid, &idb[..il], req, None),
        Ok(Some(addr)) => {
            let p = &mut s.creating;
            p.active = true;
            p.net = true;
            p.handle = handle;
            p.addr = addr;
            p.deadline = dev_millis(sys).saturating_add(ADDR_WAIT_MS);
        }
        Err(rc) => {
            say_create_refused(sys, b"the node's network", rc);
            unwind(s, handle, &idb[..il], req, None);
            emit(s, cid, EV_STATUS, &idb[..il], b"failed", rc, &[], Some(req));
        }
    }
}

/// The pending CREATE's address, asked of the net provider: added, the
/// workload is seated and reported created; refused or unanswered, it is
/// destroyed and reported failed.
unsafe fn net_step(s: &mut State) {
    let Some(rc) = net_answer(s) else {
        return;
    };
    let mut req = [0u8; REQ_BUF];
    let rl = s.creating.req_len as usize;
    req[..rl].copy_from_slice(&s.creating.req[..rl]);
    let req = &req[..rl];
    let id = frame_bytes(req, 3);
    let mut idb = [0u8; MAX_ID];
    let il = id.len().min(MAX_ID);
    idb[..il].copy_from_slice(&id[..il]);
    let (cid, handle, addr) = (s.creating.cid, s.creating.handle, s.creating.addr);
    s.creating.active = false;
    s.creating.net = false;
    if rc == 0 {
        seat(s, handle, cid, &idb[..il], req, Some(addr));
        return;
    }
    say_create_refused(&*s.syscalls, b"the node's network", rc);
    // An address answered late is withdrawn all the same.
    unwind(s, handle, &idb[..il], req, Some(addr));
    emit(s, cid, EV_STATUS, &idb[..il], b"failed", rc, &[], Some(req));
}

// ---- ops ----

unsafe fn op_create(s: &mut State, req: &[u8], cid: i64, id: &[u8]) {
    let sys = &*s.syscalls;
    if let Some(i) = find_slot(s, id) {
        // Already live: report what it is rather than create it twice.
        let sb = s.sandboxes[i];
        let label: &[u8] = if sb.started { b"running" } else { b"created" };
        let _ = sb;
        emit(s, cid, EV_STATUS, id, label, 0, &[], Some(req));
        return;
    }
    if id.len() > MAX_ID {
        emit(s, cid, EV_STATUS, id, b"failed", -22, &[], Some(req));
        return;
    }
    // A pulled workload image: read into a pack over the next steps.
    let pack = frame_bytes(req, 13);
    if !pack.is_empty() {
        asm_begin(s, req, cid, id, pack);
        return;
    }
    let graph = frame_bytes(req, 12);
    if graph.is_empty() {
        // A host process is the host's workload provider's: bound first,
        // so its CAPS (what it realizes of the source) is known before the
        // source is composed.
        let hb = host_bind(s);
        if hb < 0 {
            say_create_refused(sys, b"the node's workload provider", i64::from(hb));
            emit(
                s,
                cid,
                EV_STATUS,
                id,
                b"failed",
                i64::from(hb),
                &[],
                Some(req),
            );
            return;
        }
    }
    let mut src = [0u8; MAX_SRC];
    // The spec is held in `cbuf` until the CREATE answers (it may stage).
    let st = s as *mut State;
    let body = &mut (&mut (*st).cbuf)[WL_CREATE_HEADER..];
    // A graph-backed workload: its source is the composed subgraph the node's
    // render seeded at `/graphs/<name>`, not a process; the kernel realises
    // it as modules of the node's own image. Its environment is bound into
    // its modules' params and its volumes lent through the node's workload
    // `fs` layer. Its options are the `net` ones: the endpoints its Graph
    // declares, granted to each replica's owner, and `own_address` when the
    // replica is given an address of its own (`put_net_options`).
    let mut eps = [[0u8; wl::endpoint::LEN]; MAX_ENDPOINTS];
    let mut ep_n = 0usize;
    let (sl, ol, kind) = if !graph.is_empty() {
        match graph_source(sys, &s.nag, graph, &mut src, &mut eps) {
            Got::Pending => {
                hold_op(s, req);
                return;
            }
            Got::Found((n, e)) => {
                // The Pod's own ports, beside the Graph's.
                let e = match pod_endpoints_read(sys, &s.nag, id, &mut eps, e) {
                    Got::Found(e) => e,
                    Got::Pending => {
                        hold_op(s, req);
                        return;
                    }
                    Got::Refused(rc) => {
                        emit(
                            s,
                            cid,
                            EV_STATUS,
                            id,
                            b"failed",
                            i64::from(rc),
                            &[],
                            Some(req),
                        );
                        return;
                    }
                    Got::Absent => e,
                };
                ep_n = e;
                let raw = src.get(..n).unwrap_or(&[]);
                let own = !frame_bytes(req, 8).is_empty();
                let bl = match bind_env(raw, frame_bytes(req, 14), &mut (*st).envb, body) {
                    Ok(bl) => bl,
                    Err(rc) => {
                        say_create_refused(sys, b"the environment", rc);
                        emit(s, cid, EV_STATUS, id, b"failed", rc, &[], Some(req));
                        return;
                    }
                };
                match put_net_options(body, bl, &eps[..e], own) {
                    Some(end) => (bl, end - bl, SOURCE_FMOD_GRAPH),
                    None => {
                        say_create_refused(sys, b"the endpoint options", -7);
                        emit(s, cid, EV_STATUS, id, b"failed", -7, &[], Some(req));
                        return;
                    }
                }
            }
            // Refused for good: failed with the store's answer, never held.
            Got::Refused(rc) => {
                emit(
                    s,
                    cid,
                    EV_STATUS,
                    id,
                    b"failed",
                    i64::from(rc),
                    &[],
                    Some(req),
                );
                return;
            }
            Got::Absent => {
                emit(s, cid, EV_STATUS, id, b"failed", -2, &[], Some(req));
                return;
            }
        }
    } else {
        // Its Pod's facts beyond the op, and its admission.
        let mut net = [0u8; ND_PART_MAX];
        let facts = match pod_facts(sys, &s.nag, id, &mut net) {
            Got::Found(f) => f,
            Got::Absent => PodFacts {
                net_len: 0,
                host_net: false,
                ctr: [0u8; 64],
                ctr_len: 0,
            },
            Got::Pending => {
                hold_op(s, req);
                return;
            }
            Got::Refused(rc) => {
                emit(
                    s,
                    cid,
                    EV_STATUS,
                    id,
                    b"failed",
                    i64::from(rc),
                    &[],
                    Some(req),
                );
                return;
            }
        };
        let net = net.get(..facts.net_len).unwrap_or(&[]);
        let mut msg = [0u8; 192];
        if let Err((n, rc)) = admit(
            req,
            s.hp_caps,
            s.provider_uid,
            &facts,
            net,
            &s.ranges,
            &mut msg,
        ) {
            say_create_refused(sys, msg.get(..n).unwrap_or(&[]), rc);
            emit(s, cid, EV_STATUS, id, b"failed", rc, &[], Some(req));
            return;
        }
        let sl = match spawn_src(&mut src, req, s.hp_caps, net) {
            Ok(n) => n,
            Err(code) => {
                say_create_refused(sys, b"the process spec", code);
                emit(s, cid, EV_STATUS, id, b"failed", code, &[], Some(req));
                return;
            }
        };
        // Its volumes are bind-mounted by the host-process backend
        // (`mount`/`bind` options, after the source).
        let Some(ol) = bind_options(frame_bytes(req, 10), body.get_mut(sl..).unwrap_or(&mut []))
        else {
            say_create_refused(sys, b"the volume binds", -22);
            emit(s, cid, EV_STATUS, id, b"failed", -22, &[], Some(req));
            return;
        };
        if let Some(dst) = body.get_mut(..sl) {
            dst.copy_from_slice(&src[..sl]);
        }
        (sl, ol, SOURCE_HOST_PROCESS)
    };
    let arg = &mut (*st).cbuf;
    if !create_header(arg, kind, id, req, sl, ol) {
        emit(s, cid, EV_STATUS, id, b"failed", -22, &[], Some(req));
        return;
    }
    let mut lanes = [0u8; wl::MAX_CALLER_LANES];
    let nl = if kind == SOURCE_FMOD_GRAPH {
        let graph = arg
            .get(WL_CREATE_HEADER..WL_CREATE_HEADER + sl)
            .unwrap_or(&[]);
        match seal_lanes(graph, &mut lanes) {
            Ok(n) => n,
            Err(rc) => {
                say_create_refused(sys, b"the owner's key lanes", rc);
                emit(s, cid, EV_STATUS, id, b"failed", rc, &[], Some(req));
                return;
            }
        }
    } else {
        0
    };
    if kind == SOURCE_FMOD_GRAPH {
        if let Err(rc) = lend_volumes(sys, s.fs_ctl, &identity_of(id), frame_bytes(req, 10)) {
            say_create_refused(sys, b"the volume binds", rc);
            emit(s, cid, EV_STATUS, id, b"failed", rc, &[], Some(req));
            return;
        }
    }
    create_begin(
        s,
        cid,
        req,
        (arg.as_mut_ptr(), (WL_CREATE_HEADER + sl + ol) as u32),
        (core::ptr::null_mut(), 0),
        (&lanes, nl),
        ep_n > 0,
    );
}

unsafe fn op(s: &mut State, req: &[u8]) {
    let sys = &*s.syscalls;
    let cid = frame_i64(req, 1).unwrap_or(0);
    let opc = frame_i64(req, 2).unwrap_or(0);
    let mut idb = [0u8; MAX_ID];
    let idr = frame_bytes(req, 3);
    let il = idr.len().min(MAX_ID);
    idb[..il].copy_from_slice(&idr[..il]);
    let id = &idb[..il];
    let slot = find_slot(s, id);
    match opc {
        OP_CREATE => op_create(s, req, cid, id),
        OP_START => {
            if let Some(i) = slot {
                if s.sandboxes[i].started {
                    return;
                }
                let rc = wl_call(sys, s.sandboxes[i].handle, WL_START);
                if rc == answer::BAD_HANDLE {
                    // Its provider ended and was started again: the
                    // workload went with it.
                    gone(s, i);
                    return;
                }
                // Not answered yet, the provider may still have started it:
                // the same START is asked until its answer is in.
                if not_yet(rc) {
                    hold_op(s, req);
                    return;
                }
                if rc >= 0 {
                    // The run's start, stamped as the process starts.
                    let mut at = [0u8; MOMENT_MAX];
                    let al = mo_now(sys, &mut at);
                    let sb = &mut s.sandboxes[i];
                    sb.started = true;
                    sb.run_len = al.min(MOMENT_MAX) as u8;
                    sb.run_at = at;
                    // Its own output, from now on, on the provider's lane.
                    if sb.host && s.sess_out >= 0 {
                        sb.log_sid = take_sid(&mut s.next_sid);
                        sb.log_open_owed = true;
                    }
                    emit(s, cid, EV_STATUS, id, b"running", 0, &[], Some(req));
                }
            }
        }
        OP_DESTROY => {
            // Idempotent: a workload this runtime does not hold — one from
            // before a restart, which the restart ended — is destroyed
            // already, and is answered so; otherwise its status would stay
            // whatever the last boot recorded, and its delete never settle.
            if let Some(i) = slot {
                let sb = s.sandboxes[i];
                // A handle its provider no longer knows (`BAD_HANDLE`) names a
                // workload already gone: nothing is left to destroy.
                // Not answered yet, it is held: it is reported destroyed
                // only once it is.
                if not_yet(wl_call(sys, sb.handle, WL_DESTROY)) {
                    hold_op(s, req);
                    return;
                }
                if sb.has_addr {
                    addr_del(s, sb.addr);
                }
                let bl = (sb.binds_len as usize).min(BINDS_MAX);
                withdraw_volumes(sys, s.fs_ctl, &identity_of(id), &sb.binds[..bl]);
                // Its sessions are ended by the provider (`EXITED` each).
                s.sandboxes[i] = SB_EMPTY;
            } else {
                // No handle held: a workload of this identity may still be
                // live or staged (this module faulted, or restarted, mid
                // CREATE), on either backend. Destroyed by identity on each
                // that answers LOOKUP, or nothing carries it (`NOT_FOUND`).
                for host in [false, true] {
                    let (bh, ops) = backend(s, host);
                    if (host && bh < 0) || ops & CAPS_OP_LOOKUP == 0 {
                        continue;
                    }
                    let mut ident = identity_of(id);
                    let rc = (sys.provider_call)(
                        bh,
                        WL_DESTROY,
                        ident.as_mut_ptr(),
                        ident.len(),
                        core::ptr::null_mut(),
                        0,
                    );
                    if not_yet(rc) {
                        hold_op(s, req);
                        return;
                    }
                }
            }
            emit(s, cid, EV_STATUS, id, b"destroyed", 0, &[], Some(req));
        }
        OP_SIGNAL => {
            let want: u8 = match frame_bytes(req, 4) {
                b"term" => 1,
                b"kill" => 2,
                _ => 0,
            };
            if let Some(i) = slot {
                let sb = s.sandboxes[i];
                if want > 0
                    && ops_of(s, sb.host) & CAPS_OP_SIGNAL != 0
                    && sb.started
                    && !sb.exited
                    && sb.sig_sent < want
                {
                    let mut a = (if want == 2 { SIG_KILL } else { SIG_TERM }).to_le_bytes();
                    let rc = (sys.provider_call)(
                        sb.handle,
                        WL_SIGNAL,
                        a.as_mut_ptr(),
                        a.len(),
                        core::ptr::null_mut(),
                        0,
                    );
                    if not_yet(rc) {
                        hold_op(s, req);
                    } else if rc >= 0 {
                        s.sandboxes[i].sig_sent = want;
                    }
                }
            }
        }
        OP_PAUSE | OP_RESUME => {
            let want: u8 = if opc == OP_PAUSE { 1 } else { 2 };
            if let Some(i) = slot {
                let sb = s.sandboxes[i];
                if ops_of(s, sb.host) & CAPS_OP_PAUSE != 0
                    && sb.started
                    && !sb.exited
                    && sb.pause_sent != want
                {
                    let o = if want == 1 { WL_PAUSE } else { WL_RESUME };
                    let rc = wl_call(sys, sb.handle, o);
                    if not_yet(rc) {
                        hold_op(s, req);
                    } else if rc >= 0 {
                        s.sandboxes[i].pause_sent = want;
                    }
                }
            }
        }
        OP_EXEC => {
            let tag = match frame_field(req, CARRY_LO) {
                Some((TY_BYTES, t)) if !t.is_empty() && t.len() <= MAX_ID => t,
                _ => &[][..],
            };
            let rev = frame_i64(req, 11).unwrap_or(0);
            if !tag.is_empty() {
                let seen =
                    (0..EXEC_SEEN).position(|k| &s.execs[k][..s.exec_lens[k] as usize] == tag);
                match seen {
                    Some(k) if s.exec_revs[k] == rev => return,
                    Some(k) => s.exec_revs[k] = rev,
                    None => {
                        let k = s.exec_next as usize % EXEC_SEEN;
                        s.execs[k][..tag.len()].copy_from_slice(tag);
                        s.exec_lens[k] = tag.len() as u8;
                        s.exec_revs[k] = rev;
                        s.exec_next = s.exec_next.wrapping_add(1);
                    }
                }
            }
            // A sandbox that is not live answers 255 rather than hanging the
            // caller (a probe must fail deterministically).
            let live = slot.is_some_and(|i| s.sandboxes[i].started && !s.sandboxes[i].exited);
            let cmd = frame_bytes(req, 4);
            if !live || cmd.len() > CMD_MAX {
                emit(s, cid, EV_EXEC, id, b"", 255, &[], Some(req));
                return;
            }
            // A command is a session on the workload provider's lane: its
            // output and its exit code come back as records (`pump`), and
            // the result is one exec event, as before.
            let open = OpenReq {
                kind: hs::EXEC,
                name: id,
                sb: id,
                rows: 0,
                cols: 0,
                cmd,
            };
            let rc = sess_open(s, &open, cid, req);
            if rc < 0 {
                emit(s, cid, EV_EXEC, id, b"", i64::from(rc), &[], Some(req));
            }
        }
        OP_TTY_OPEN => {
            if find_tty(s, id).is_some()
                || (0..EXEC_SEEN).any(|k| &s.tty_done[k][..s.tty_done_lens[k] as usize] == id)
            {
                return;
            }
            let sbid = frame_bytes(req, 4);
            let Some(true) = find_slot(s, sbid).map(|i| s.sandboxes[i].started) else {
                return; // not live yet: the chain re-offers it
            };
            let rows = parse_u32(frame_bytes(req, 5)).min(u16::MAX as u32) as u16;
            let cols = parse_u32(frame_bytes(req, 6)).min(u16::MAX as u32) as u16;
            let cmd = frame_bytes(req, 7);
            let cmd = if cmd.is_empty() {
                b"/bin/sh".as_ref()
            } else {
                cmd
            };
            let cmd = cmd.get(..cmd.len().min(CMD_MAX)).unwrap_or(&[]);
            let rows = if rows == 0 { 24 } else { rows };
            let cols = if cols == 0 { 80 } else { cols };
            // Reported `open` when the provider answers `OPENED`, `failed`
            // with its answer when it answers `REFUSED`.
            let open = OpenReq {
                kind: hs::TTY,
                name: id,
                sb: sbid,
                rows,
                cols,
                cmd,
            };
            let rc = sess_open(s, &open, cid, req);
            if rc == answer::RETRY {
                return; // the lane is full: the chain re-offers it
            }
            if rc < 0 {
                emit(
                    s,
                    cid,
                    EV_TTY_STATUS,
                    id,
                    b"failed",
                    i64::from(rc),
                    &[],
                    Some(req),
                );
            }
        }
        OP_TTY_CLOSE => {
            if let Some(t) = find_tty(s, id) {
                // `CLOSE` written by the pump; the slot is freed once it is,
                // and what the provider still sends of it is dropped.
                s.sessions[t].close_owed = true;
            }
        }
        OP_TTY_IN => {
            if let Some(t) = find_tty(s, id) {
                let rev = frame_i64(req, 11).unwrap_or(0);
                if rev != 0 && rev <= s.sessions[t].in_rev {
                    return;
                }
                s.sessions[t].in_rev = rev;
                let bytes = frame_bytes(req, 4);
                let have = s.sessions[t].in_len as usize;
                let n = bytes.len().min(TTY_IN_CAP - have);
                s.sessions[t].input[have..have + n].copy_from_slice(&bytes[..n]);
                s.sessions[t].in_len = (have + n) as u16;
                // Acknowledged at once: the bytes are queued for the
                // terminal (written as `INPUT` by the pump) and the chain may
                // clear the key they came from.
                emit(s, cid, EV_TTY_IN, id, b"", n as i64, &[], Some(req));
            }
        }
        _ => {}
    }
}

/// One whole record from input `k`, or None.
unsafe fn take(s: &mut State, k: usize) -> Option<usize> {
    let sys = &*s.syscalls;
    let ch = s.inputs[k];
    if ch < 0 {
        return None;
    }
    let poll = (sys.channel_poll)(ch, POLL_IN);
    if poll <= 0 || ((poll as u32) & POLL_IN) == 0 {
        return None;
    }
    let pk = (sys.channel_peek)(ch, s.req.as_mut_ptr(), REQ_BUF);
    let n = if pk == answer::INVALID {
        (sys.channel_read)(ch, s.req.as_mut_ptr(), REQ_BUF)
    } else if pk <= 0 {
        return None;
    } else {
        match frame_len(&s.req[..pk as usize]) {
            Some(fl) => (sys.channel_read)(ch, s.req.as_mut_ptr(), fl),
            None if (pk as usize) < REQ_BUF => return None,
            None => {
                (sys.channel_read)(ch, s.req.as_mut_ptr(), REQ_BUF);
                return None;
            }
        }
    };
    (n > 0).then_some(n as usize)
}

// ---- observation ----

/// The CAPS word of the backend a workload is on.
fn ops_of(s: &State, host: bool) -> u32 {
    if host {
        s.host_ops
    } else {
        s.caps_ops
    }
}

/// A session number not in use (never 0, which names none).
fn take_sid(next: &mut u32) -> u32 {
    *next = next.wrapping_add(1);
    if *next == 0 {
        *next = 1;
    }
    *next
}

/// Workload `i` went with its provider: a call on its handle answered
/// `BAD_HANDLE` (the provider ended and was started again, retiring every
/// handle it had minted; its sandboxes die with it). Reported `failed`
/// with that answer; its commands and terminals end with it (`lost`, their
/// ends reported by the pump); its own output's session is gone.
unsafe fn gone(s: &mut State, i: usize) {
    let sb = &mut s.sandboxes[i];
    sb.exited = true;
    sb.paused = false;
    sb.log_sid = 0;
    sb.log_open_owed = false;
    sb.log_credit_owed = 0;
    let mut idb = [0u8; MAX_ID];
    let il = (sb.id_len as usize).min(MAX_ID);
    idb[..il].copy_from_slice(&sb.id[..il]);
    for t in s.sessions.iter_mut() {
        if t.in_use && t.sb[..t.sb_len as usize] == idb[..il] {
            t.lost = true;
        }
    }
    emit(
        s,
        0,
        EV_STATUS,
        &idb[..il],
        b"failed",
        i64::from(answer::BAD_HANDLE),
        &[],
        None,
    );
}

unsafe fn poll_sandboxes(s: &mut State) {
    let sys = &*s.syscalls;
    for i in 0..MAX_SB {
        if !s.can_emit() {
            return;
        }
        let sb = s.sandboxes[i];
        if !sb.in_use || !sb.started || sb.exited {
            continue;
        }
        // Its output is the lane's (`pump`), read before this: a workload
        // that printed and exited has its output recorded before its end.
        let mut w = [0u8; 5];
        let rc = (sys.provider_call)(
            sb.handle,
            WL_WAIT,
            w.as_mut_ptr(),
            w.len(),
            core::ptr::null_mut(),
            0,
        );
        if rc == answer::BAD_HANDLE {
            gone(s, i);
            continue;
        }
        if rc != 5 {
            continue;
        }
        let (state, code) = (w[0], i32::from_le_bytes([w[1], w[2], w[3], w[4]]));
        let id = &sb.id[..sb.id_len as usize];
        match state {
            ST_RUNNING => {
                if sb.paused {
                    s.sandboxes[i].paused = false;
                    emit(s, 0, EV_STATUS, id, b"running", 0, &[], None);
                }
            }
            ST_PAUSED => {
                if !sb.paused {
                    s.sandboxes[i].paused = true;
                    emit(s, 0, EV_STATUS, id, b"paused", 0, &[], None);
                }
            }
            // Not realised yet: a started workload never reads so, but a
            // state that is not an end is never reported as one.
            ST_CREATING => {}
            // EXITED, SIGNALLED, FAILED (the code its answer).
            _ => {
                s.sandboxes[i].exited = true;
                s.sandboxes[i].paused = false;
                emit(
                    s,
                    0,
                    EV_STATUS,
                    id,
                    label_of(state, code),
                    code as i64,
                    &[],
                    None,
                );
            }
        }
    }
}

/// What a session open asks for.
struct OpenReq<'a> {
    /// `hs::EXEC` or `hs::TTY`.
    kind: u8,
    /// The event id: a command's workload id, a terminal's tail.
    name: &'a [u8],
    /// The workload the session joins.
    sb: &'a [u8],
    rows: u16,
    cols: u16,
    cmd: &'a [u8],
}

/// The op's carried context (fields 30..39 and 254) as a record of its own
/// in `out`: its length, or None when it does not fit.
fn carry_of(req: &[u8], out: &mut [u8; CARRY_MAX]) -> Option<usize> {
    let mut p = 1usize;
    let mut n = 0u8;
    for f in (CARRY_LO..=CARRY_HI).chain(core::iter::once(CARRY_FIELD)) {
        if let Some((ty, v)) = frame_field(req, f) {
            p = put_field(out, p, f, ty, v)?;
            n += 1;
        }
    }
    out[0] = n;
    Some(p)
}

/// One session record, `[kind][len u16][session u32][rest]`, written whole
/// on the lane: false when the lane cannot take it now.
unsafe fn sess_send(s: &mut State, kind: u8, sid: u32, rest: &[u8]) -> bool {
    let sys = &*s.syscalls;
    let body_len = 4 + rest.len();
    if s.sess_out < 0 || hs::FRAME_HDR + body_len > s.swr.len() {
        return false;
    }
    let mut body = [0u8; SESS_OUT_REC];
    body[..4].copy_from_slice(&sid.to_le_bytes());
    body[4..body_len].copy_from_slice(rest);
    net_write_frame(
        sys,
        s.sess_out,
        kind,
        body.as_ptr(),
        body_len,
        s.swr.as_mut_ptr(),
        s.swr.len(),
    ) != 0
}

/// The `OPEN` head after the session number: `[kind][identity 16][rows
/// u16][cols u16]`, then the command.
unsafe fn sess_send_open(
    s: &mut State,
    sid: u32,
    kind: u8,
    sb: &[u8],
    size: (u16, u16),
    cmd: &[u8],
) -> bool {
    let mut rest = [0u8; hs::OPEN_HEAD - 4 + CMD_MAX];
    if cmd.len() > CMD_MAX {
        return false;
    }
    rest[0] = kind;
    rest[1..17].copy_from_slice(&identity_of(sb));
    rest[17..19].copy_from_slice(&size.0.to_le_bytes());
    rest[19..21].copy_from_slice(&size.1.to_le_bytes());
    let h = hs::OPEN_HEAD - 4;
    rest[h..h + cmd.len()].copy_from_slice(cmd);
    sess_send(s, hs::OPEN, sid, &rest[..h + cmd.len()])
}

/// Open a command or a terminal on workload `o.sb` (a host process): its
/// `OPEN` written now. 0 when written; else the answer the op is failed
/// with: `UNKNOWN_OP` for a workload with no host sessions (a graph workload,
/// or no lane wired), `NO_MEMORY` with every session in use, `TOO_BIG` for a
/// carried context past [`CARRY_MAX`], `RETRY` when the lane is full.
unsafe fn sess_open(s: &mut State, o: &OpenReq<'_>, cid: i64, req: &[u8]) -> i32 {
    let host = find_slot(s, o.sb).is_some_and(|i| s.sandboxes[i].host);
    if !host || s.sess_out < 0 || s.sess_in < 0 {
        return -38;
    }
    let Some(k) = s.sessions.iter().position(|t| !t.in_use) else {
        return -12;
    };
    let mut carry = [0u8; CARRY_MAX];
    let Some(cl) = carry_of(req, &mut carry) else {
        return -7;
    };
    if o.name.len() > MAX_ID || o.sb.len() > MAX_ID {
        return -22;
    }
    let sid = take_sid(&mut s.next_sid);
    if !sess_send_open(s, sid, o.kind, o.sb, (o.rows, o.cols), o.cmd) {
        return answer::RETRY;
    }
    let t = &mut s.sessions[k];
    *t = SESS_EMPTY;
    t.in_use = true;
    t.kind = o.kind;
    t.sid = sid;
    // A command takes no input.
    t.eof_owed = o.kind == hs::EXEC;
    t.name_len = o.name.len() as u8;
    t.name[..o.name.len()].copy_from_slice(o.name);
    t.sb_len = o.sb.len() as u8;
    t.sb[..o.sb.len()].copy_from_slice(o.sb);
    t.cid = cid;
    t.carry_len = cl as u16;
    t.carry[..cl].copy_from_slice(&carry[..cl]);
    0
}

/// Session `k` is over: its slot freed and, for a command it ended, its
/// result reported (`code`, its output) under the op's carried context; a
/// terminal's end is reported `exited` with `code` (spontaneous, as a
/// terminal's output is) and remembered, so a re-offered open does not run
/// it again.
unsafe fn sess_end(s: &mut State, k: usize, code: i32) {
    let t = s.sessions[k];
    s.sessions[k] = SESS_EMPTY;
    let name = &t.name[..t.name_len as usize];
    if t.kind == hs::EXEC {
        let carry = &t.carry[..t.carry_len as usize];
        let out = &t.out[..(t.out_len as usize).min(EXEC_CAP)];
        emit(
            s,
            t.cid,
            EV_EXEC,
            name,
            b"",
            i64::from(code),
            out,
            Some(carry),
        );
        return;
    }
    emit(
        s,
        0,
        EV_TTY_STATUS,
        name,
        b"exited",
        i64::from(code),
        &[],
        None,
    );
    let d = s.tty_done_next as usize % EXEC_SEEN;
    let tl = t.name_len as usize;
    s.tty_done[d][..tl].copy_from_slice(&t.name[..tl]);
    s.tty_done_lens[d] = tl as u8;
    s.tty_done_next = s.tty_done_next.wrapping_add(1);
}

/// The workload provider's lane, both ways, once a step:
/// - what this module owes it: a workload's `LOG` open, a command's `EOF`,
///   a terminal's input and `CLOSE`, and the credit for output already
///   taken (each given back once its bytes are emitted or kept, so a
///   session's window stays [`hs::INITIAL_CREDIT`]);
/// - output owed to `event_out`, a chunk an event, before any further
///   record is read, so the events keep the lane's order;
/// - the records it sends: `OPENED`, `REFUSED`, `OUTPUT`, `DROPPED`,
///   `EXITED`.
unsafe fn pump(s: &mut State) -> bool {
    if s.sess_out < 0 || s.sess_in < 0 {
        return false;
    }
    let sys = &*s.syscalls;
    // Owed down the lane.
    for i in 0..MAX_SB {
        let sb = s.sandboxes[i];
        if !sb.in_use || sb.log_sid == 0 {
            continue;
        }
        if sb.log_open_owed {
            let id = &sb.id[..sb.id_len as usize];
            if sess_send_open(s, sb.log_sid, hs::LOG, id, (0, 0), &[]) {
                s.sandboxes[i].log_open_owed = false;
            }
        } else if sb.log_credit_owed > 0
            && sess_send(s, hs::CREDIT, sb.log_sid, &sb.log_credit_owed.to_le_bytes())
        {
            s.sandboxes[i].log_credit_owed = 0;
        }
    }
    for k in 0..MAX_SESS {
        let t = s.sessions[k];
        if !t.in_use {
            continue;
        }
        if t.lost {
            if !s.can_emit() {
                continue;
            }
            sess_end(s, k, answer::BAD_HANDLE);
            continue;
        }
        if t.close_owed {
            if sess_send(s, hs::CLOSE, t.sid, &[]) {
                s.sessions[k] = SESS_EMPTY;
            }
            continue;
        }
        if t.eof_owed && sess_send(s, hs::EOF, t.sid, &[]) {
            s.sessions[k].eof_owed = false;
        }
        if t.in_len > 0 {
            let n = (t.in_len as usize).min(TTY_IN_CAP);
            if sess_send(s, hs::INPUT, t.sid, &t.input[..n]) {
                s.sessions[k].in_len = 0;
            }
        }
        if t.credit_owed > 0 && sess_send(s, hs::CREDIT, t.sid, &t.credit_owed.to_le_bytes()) {
            s.sessions[k].credit_owed = 0;
        }
    }
    let mut moved = false;
    for _ in 0..SESS_READS {
        // Output owed to `event_out` first, a chunk an event.
        while s.owed.kind != 0 {
            if !s.can_emit() {
                return moved;
            }
            let (at, len) = (s.owed.at as usize, s.owed.len as usize);
            let n = (len - at).min(OUT_CHUNK);
            let mut chunk = [0u8; OUT_CHUNK];
            chunk[..n].copy_from_slice(&s.owed.buf[at..at + n]);
            let mut idb = [0u8; MAX_ID];
            let il = (s.owed.id_len as usize).min(MAX_ID);
            idb[..il].copy_from_slice(&s.owed.id[..il]);
            let (okind, osid) = (s.owed.kind, s.owed.sid);
            emit(s, 0, okind, &idb[..il], b"", 0, &chunk[..n], None);
            moved = true;
            s.owed.at = (at + n) as u16;
            if at + n >= len {
                // Emitted whole: the session may send as much again.
                credit(s, osid, len as u32);
                s.owed.kind = 0;
            }
        }
        if !s.can_emit() {
            return moved;
        }
        let (kind, n) = net_read_frame(sys, s.sess_in, s.srec.as_mut_ptr(), s.srec.len());
        if kind == 0 {
            return moved;
        }
        moved = true;
        let Some(body) = s.srec.get(hs::FRAME_HDR..hs::FRAME_HDR + n) else {
            continue;
        };
        let Some(sid) = body
            .get(..4)
            .map(|b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
        else {
            continue;
        };
        let mut rest = [0u8; hs::OUTPUT_MAX];
        let rl = (n - 4).min(rest.len());
        rest[..rl].copy_from_slice(&body[4..4 + rl]);
        let rest = &rest[..rl];
        let word = rest
            .get(..4)
            .map(|b| i32::from_le_bytes([b[0], b[1], b[2], b[3]]))
            .unwrap_or(-1);
        // A workload's own output.
        if let Some(i) = s
            .sandboxes
            .iter()
            .position(|sb| sb.in_use && sb.log_sid == sid)
        {
            match kind {
                hs::OUTPUT => {
                    let (sid_b, sl) = (s.sandboxes[i].id, s.sandboxes[i].id_len as usize);
                    owe(s, EV_LOG, sid, &sid_b[..sl], rest);
                }
                // Its end, after its last output: the workload's own end is
                // WAIT's to report.
                hs::EXITED => s.sandboxes[i].log_sid = 0,
                // Refused (a workload that ended before the open reached
                // it): its output is not read.
                hs::REFUSED => s.sandboxes[i].log_sid = 0,
                // `DROPPED`: output the provider held past its bound and
                // dropped, oldest first; nothing to report but the gap.
                _ => {}
            }
            continue;
        }
        let Some(k) = s.sessions.iter().position(|t| t.in_use && t.sid == sid) else {
            // A session closed here (TTY_CLOSE) or gone: what it still
            // sends is dropped.
            continue;
        };
        let t = &mut s.sessions[k];
        if t.close_owed || t.lost {
            continue;
        }
        match kind {
            // A command's open needs no report: its result is the event.
            hs::OPENED if t.kind == hs::TTY => {
                let t = s.sessions[k];
                let carry = &t.carry[..t.carry_len as usize];
                let name = &t.name[..t.name_len as usize];
                emit(s, t.cid, EV_TTY_STATUS, name, b"open", 0, &[], Some(carry));
            }
            hs::REFUSED => {
                let t = s.sessions[k];
                s.sessions[k] = SESS_EMPTY;
                let carry = &t.carry[..t.carry_len as usize];
                let name = &t.name[..t.name_len as usize];
                if t.kind == hs::EXEC {
                    emit(
                        s,
                        t.cid,
                        EV_EXEC,
                        name,
                        b"",
                        i64::from(word),
                        &[],
                        Some(carry),
                    );
                } else {
                    emit(
                        s,
                        t.cid,
                        EV_TTY_STATUS,
                        name,
                        b"failed",
                        i64::from(word),
                        &[],
                        Some(carry),
                    );
                }
            }
            hs::OUTPUT if t.kind == hs::EXEC => {
                // Kept up to the bound an exec result carries; credited
                // whole at once (nothing waits on an event for it).
                let have = t.out_len as usize;
                let take = rest.len().min(EXEC_CAP - have);
                t.out[have..have + take].copy_from_slice(&rest[..take]);
                t.out_len = (have + take) as u16;
                t.credit_owed = t.credit_owed.saturating_add(rest.len() as u32);
            }
            hs::OUTPUT => {
                let name = t.name;
                let nl = t.name_len as usize;
                owe(s, EV_TTY_OUT, sid, &name[..nl], rest);
            }
            hs::EXITED => sess_end(s, k, word),
            _ => {}
        }
    }
    moved
}

/// Hold `bytes` of session `sid`'s output for `event_out` as events of
/// `kind` about `id`.
fn owe(s: &mut State, kind: i64, sid: u32, id: &[u8], bytes: &[u8]) {
    let n = bytes.len().min(hs::OUTPUT_MAX);
    let il = id.len().min(MAX_ID);
    let o = &mut s.owed;
    o.kind = kind;
    o.sid = sid;
    o.id_len = il as u8;
    o.id[..il].copy_from_slice(&id[..il]);
    o.buf[..n].copy_from_slice(&bytes[..n]);
    o.at = 0;
    o.len = n as u16;
    if n == 0 {
        o.kind = 0;
    }
}

/// `bytes` of session `sid`'s output were taken: given back as credit (by
/// the pump's next pass down the lane).
fn credit(s: &mut State, sid: u32, bytes: u32) {
    if let Some(sb) = s
        .sandboxes
        .iter_mut()
        .find(|sb| sb.in_use && sb.log_sid == sid)
    {
        sb.log_credit_owed = sb.log_credit_owed.saturating_add(bytes);
        return;
    }
    if let Some(t) = s.sessions.iter_mut().find(|t| t.in_use && t.sid == sid) {
        t.credit_owed = t.credit_owed.saturating_add(bytes);
    }
}

// ---- module ABI ----

fluxor_rt::module_facts! {
    state: State,
    records: [
        in 6 ADDR_EVT_ACCEPTS_RECORD = ADDR_EVT_MAX,
        out 2 ADDR_CTL_MAX_RECORD = idn::FRAME_HDR + idn::owner_resolver::PAYLOAD_MAX,
        in 7 SESS_IN_ACCEPTS_RECORD = SESS_REC,
        out 3 SESS_OUT_MAX_RECORD = SESS_OUT_REC,
    ],
}

/// Say why this module refuses to start: every pack CREATE would otherwise fail
/// -22 with nothing to read.
unsafe fn log_blobs_over(sys: &SyscallTable, len: usize) {
    let mut d = [0u8; 20];
    let mut k = 0;
    let mut v = len;
    while k < d.len() {
        d[k] = b'0' + (v % 10) as u8;
        k += 1;
        v /= 10;
        if v == 0 {
            break;
        }
    }
    let mut m = [0u8; 96];
    let mut n = 0;
    for &c in b"[workload_effect] refused: blobs param is "
        .iter()
        .chain(d[..k].iter().rev())
        .chain(b" bytes, past the 96 it holds".iter())
    {
        if let Some(o) = m.get_mut(n) {
            *o = c;
            n += 1;
        }
    }
    dev_log(sys, 1, m.as_ptr(), n);
}

/// # Safety
/// Kernel module-ABI entry point: `state`/`syscalls` are the loader-owned
/// instance arena and syscall table; `params` is the config TLV blob (may be
/// null when `params_len == 0`). All are valid for the lifetime the loader
/// guarantees; never called concurrently.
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
        s.inputs = [in_chan, -1, -1, -1, -1, -1];
        s.event_out = out_chan;
        s.fs_ctl = -1;
        s.addr_ctl = -1;
        s.addr_evt = -1;
        s.resolved = 0;
        s.caps_ops = 0;
        s.hp_caps = 0;
        s.host_wl = -1;
        s.host_ops = 0;
        s.host_hp = -1;
        s.doomed = -1;
        s.host_read = 0;
        s.sess_out = -1;
        s.sess_in = -1;
        s.next_sid = 0;
        s.sessions = [SESS_EMPTY; MAX_SESS];
        s.owed.kind = 0;
        s.next_input = 0;
        s.boot_len = 0;
        s.booted = 0;
        s.sandboxes = [SB_EMPTY; MAX_SB];
        s.exec_lens = [0; EXEC_SEEN];
        s.exec_revs = [0; EXEC_SEEN];
        s.tty_done_lens = [0; EXEC_SEEN];
        s.tty_done_next = 0;
        s.exec_next = 0;
        s.pend_at = 0;
        s.pend_len = 0;
        s.again = 0;
        s.rand_wait = 0;
        s.write_refused = 0;
        s.blobs_len = 0;
        s.blobs_over = 0;
        s.asm.active = false;
        s.asm.buf = core::ptr::null_mut();
        s.asm.file = -1;
        s.grant = core::ptr::null_mut();
        s.grant_len = 0;
        s.creating.active = false;
        s.creating.net = false;
        s.creating.realising = false;
        s.creating.seal_n = 0;
        s.creating.key_ready = false;
        s.owner_master = -1;
        s.cl_len = 0;
        s.sv_len = 0;
        s.provider_uid = 0;
        params_def::set_defaults(s);
        params_def::parse_tlv(s, params, params_len);
        if s.blobs_over > 0 {
            log_blobs_over(&*s.syscalls, s.blobs_over);
            return -22;
        }
        // The cluster's ranges, node_routes' defaults unless stated.
        let cl = match s.cl_txt.get(..usize::from(s.cl_len)) {
            Some([]) => nd_parse_cidr(b"10.244.0.0/16"),
            Some(t) => nd_parse_cidr(t),
            None => None,
        };
        let sv = match s.sv_txt.get(..usize::from(s.sv_len)) {
            Some([]) => nd_parse_cidr(b"10.96.0.0/16"),
            Some(t) => nd_parse_cidr(t),
            None => None,
        };
        match (cl, sv) {
            (Some(c), Some(v)) => s.ranges = [c, v],
            _ => {
                let m = b"[workload_effect] refused: `cluster_cidr`/`service_cidr` is not <a.b.c.d>/<n>";
                dev_log(&*s.syscalls, 1, m.as_ptr(), m.len());
                return -22;
            }
        }
        0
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
        if s.syscalls.is_null() || s.event_out < 0 {
            return StepReturn::Continue;
        }
        s.again = 0;
        s.rand_wait = 0;
        step_body(s);
        if s.write_refused != 0 {
            return StepReturn::error(s.write_refused);
        }
        arm_wake(s);
        StepReturn::Continue
    }
}

/// How long after the kernel had no randomness the boot's nonce is asked
/// again.
const RANDOM_RETRY_MS: u64 = 10;
/// How often a workload provider realising a CREATE (its WAIT answering
/// `STATE_CREATING`) is asked again: nothing steps this module when it is
/// realised.
const REALISE_POLL_MS: u64 = 20;
/// How often a started workload's state is read (WAIT): its end steps
/// nothing here, so it is looked for on the clock.
const SANDBOX_POLL_MS: u64 = 100;

/// What a staged CREATE's step moved: compared before and after it.
fn creating_mark(s: &State) -> (bool, bool, bool, bool, u8, bool, i32) {
    let c = &s.creating;
    (
        c.active,
        c.net,
        c.realising,
        c.looking,
        c.eexist,
        c.key_ready,
        c.handle,
    )
}

/// Arm the next step: the next pass when work is left for it; else the
/// earliest of the boot's nonce asked again, a CREATE's realisation and
/// address deadline, and the next look at the started workloads. An op
/// arriving, the address provider's answer, session records on the lane, a
/// full output draining and a provider that answered "not yet" step the
/// module by themselves.
unsafe fn arm_wake(s: &State) {
    let sys = &*s.syscalls;
    let mut wake = Wake::new(dev_millis(sys));
    if s.again != 0 {
        wake.again();
    }
    if s.rand_wait != 0 {
        wake.within(RANDOM_RETRY_MS);
    }
    if s.creating.active && s.can_emit() {
        if s.creating.net {
            wake.at(s.creating.deadline.saturating_add(1));
        } else if s.creating.realising {
            wake.within(REALISE_POLL_MS);
        }
    }
    if s.sandboxes
        .iter()
        .any(|sb| sb.in_use && sb.started && !sb.exited)
    {
        wake.within(SANDBOX_POLL_MS);
    }
    wake.arm(sys);
}

/// One step's work.
unsafe fn step_body(s: &mut State) {
    let sys = &*s.syscalls;
    if s.resolved == 0 {
        for k in 1..INPUTS {
            s.inputs[k] = dev_channel_port(sys, 0, k as u8);
        }
        s.addr_evt = dev_channel_port(sys, 0, INPUTS as u8);
        s.fs_ctl = dev_channel_port(sys, 1, 1);
        s.addr_ctl = dev_channel_port(sys, 1, 2);
        // The workload provider's lane (a host node's `linux_workload`):
        // sessions down, their records up.
        s.sess_in = dev_channel_port(sys, 0, SESS_IN);
        s.sess_out = dev_channel_port(sys, 1, SESS_OUT);
        // The kernel's own backend's CAPS, then the workload provider's
        // (`host_bind`; a node with none has none to wait for).
        s.caps_ops = caps_word(sys, -1, WL_CAPS).unwrap_or(0);
        if host_bind(s) == answer::RETRY {
            return;
        }
        // This process's boot: a random nonce drawn at start, which no
        // restart repeats. Never the wall clock: a board reads 0 there
        // until its time protocol has answered, so every boot before
        // that was the same boot and a restart re-created nothing — the
        // last boot's statuses read as this one's, `Running` included.
        let mut nonce = [0u8; 8];
        if (sys.provider_call)(
            -1,
            abi::kernel_abi::RANDOM_FILL,
            core::ptr::null_mut(),
            0,
            nonce.as_mut_ptr(),
            nonce.len(),
        ) != 0
        {
            // No randomness yet: asked again `RANDOM_RETRY_MS` later; no
            // boot is announced (and nothing is created) without an
            // identity.
            s.rand_wait = 1;
            return;
        }
        let hex = |n: u8| if n < 10 { b'0' + n } else { b'a' + (n - 10) };
        let mut n = 0usize;
        for (pair, b) in s.boot.chunks_exact_mut(2).zip(nonce.iter()) {
            pair[0] = hex(*b >> 4);
            pair[1] = hex(*b & 0x0f);
            n += 2;
        }
        s.boot_len = n as u8;
        s.resolved = 1;
    }
    if !flush(s) {
        return;
    }
    if s.booted == 0 {
        emit(s, 0, EV_BOOT, b"", b"", 0, &[], None);
        s.booted = 1;
        s.again = 1;
        return;
    }
    // A DESTROY owed goes before any op: no other names its workload.
    if s.doomed >= 0 {
        let h = s.doomed;
        destroy(s, h);
        if s.doomed < 0 || pump(s) {
            s.again = 1;
        }
        poll_sandboxes(s);
        return;
    }
    // A CREATE being staged is asked again; the rest wait their turn.
    if s.creating.active {
        if s.can_emit() {
            let before = creating_mark(s);
            if s.creating.net {
                net_step(s);
            } else if s.creating.realising {
                realise_step(s);
            } else {
                create_step(s);
            }
            if creating_mark(s) != before {
                s.again = 1;
            }
        }
        if pump(s) {
            s.again = 1;
        }
        poll_sandboxes(s);
        return;
    }
    // A pack being read takes the step's op: the rest wait their turn.
    if s.asm.active {
        if s.can_emit() {
            let before = (s.asm.active, s.asm.cur, s.asm.got, s.asm.file);
            asm_step(s);
            if (s.asm.active, s.asm.cur, s.asm.got, s.asm.file) != before {
                s.again = 1;
            }
        }
        if pump(s) {
            s.again = 1;
        }
        poll_sandboxes(s);
        return;
    }
    // An op held on an answer that is not in yet goes before any new
    // one, asked again a step later.
    if s.held_op_len != 0 {
        if s.can_emit() {
            let n = s.held_op_len as usize;
            s.held_op_len = 0;
            let mut req = [0u8; REQ_BUF];
            req[..n].copy_from_slice(&s.held_op[..n]);
            op(s, &req[..n]);
            if s.held_op_len == 0 {
                s.again = 1;
            }
        }
        if pump(s) {
            s.again = 1;
        }
        poll_sandboxes(s);
        return;
    }
    // Ops, one per input per step, round-robin — then observation.
    for _ in 0..INPUTS {
        // One op pending (a CREATE, a pack being read, an op held, a
        // DESTROY owed) is the only one: the next would overwrite what
        // it stands on.
        if !s.can_emit() || s.creating.active || s.asm.active || s.held_op_len != 0 || s.doomed >= 0
        {
            break;
        }
        let k = s.next_input as usize % INPUTS;
        s.next_input = s.next_input.wrapping_add(1);
        if let Some(n) = take(s, k) {
            s.again = 1;
            let mut req = [0u8; REQ_BUF];
            req[..n].copy_from_slice(&s.req[..n]);
            op(s, &req[..n]);
        }
    }
    if pump(s) {
        s.again = 1;
    }
    poll_sandboxes(s);
}
