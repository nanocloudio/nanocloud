//! The nanocloud applet as a fluxor cli-applet fmod: ONE PIC module
//! dispatches the nanocloud verbs. The `cli` stack injects the host I/O
//! surface (cli_in/cli_out); this module reads argv (NUL-separated, from
//! `args`), routes on the verb, writes output to `stdout` (→
//! cli_out.bytes_in), latches an exit code on `exit` (→ cli_out.exit_in),
//! and returns Done so the run-to-completion CLI exits.
//!
//! Every verb takes three flags after it: `--offline`, `--node <host:port>`
//! and `--kubeconfig <file>`. Run `--offline`, the applet is a stopped
//! node's replica of the store, in its state directory, and its verbs read
//! and write the store directly; `join`, `token`, `logs` and `exec` need
//! the node's graph running and are refused there. Without `--offline` a
//! verb reaches a running node's API, which this build cannot yet do: its
//! TLS client takes its trust anchor from the graph, not from a kubeconfig,
//! so such a verb is refused, naming `--offline`.
//!
//!   nanocloud status                     # cluster object counts
//!   nanocloud get <r> [<ns/name>]        # list object names, or show one object
//!   nanocloud describe <r> <ns/name>     # labelled read of one object
//!   nanocloud create <r> <ns/name> <json>  # store a new object (fails if present)
//!   nanocloud apply  <r> <ns/name> <json>  # upsert an object (create or replace)
//!   nanocloud delete <r> <ns/name>       # remove one object (a store mutation)
//!   nanocloud scale  <r> <ns/name> <n>   # set desired replicas
//!   nanocloud rollout status|undo <ns/name>  # rollout progress / rollback
//!   nanocloud watch <r>                  # stream a resource listing on change
//!   nanocloud logs [-f] <id>             # a sandbox's stdout/stderr (-f = follow)
//!   nanocloud exec [-it] <id> [--] <cmd> # run a command inside a sandbox (-it = pty)
//!   nanocloud diagnostics                # the store's members, object counts
//!   nanocloud policy                     # NetworkPolicies + the compiled dataplane
//!   nanocloud volume                     # PersistentVolumeClaims + bound volumes
//!   nanocloud config                     # the applet's effective context
//!   nanocloud bundle export|apply        # dump / restore every object as key+JSON
//!   nanocloud ca                         # print the cluster CA certificate
//!   nanocloud token <sa> [<ns>]          # mint a ServiceAccount token (JWT)
//!   nanocloud join <secret> <ca-sha256>  # trade a join secret for credentials
//!   nanocloud help                       # lists commands

#![no_std]

use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;
pub mod json {
    include!("../_shared/json.rs");
}
pub use json::*;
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

const NS_LIST: u32 = abi::registry::storage_namespace::LIST;
const OBJ_PUT: u32 = abi::registry::storage_object::PUT;
const OBJ_GET: u32 = abi::registry::storage_object::GET;
const OBJ_RANGE_GET: u32 = abi::registry::storage_object::RANGE_GET;
const OBJ_DELETE: u32 = abi::registry::storage_object::DELETE;
const OBJ_CLOSE: u32 = abi::registry::storage_object::CLOSE;
const PORT_OUTPUT: u8 = 1;

const MAX_VALUE: usize = 4096;

// Buffers live on the PIC module's (small) stack, so they stay modest and are
// never nested at full size — an over-large `out` + a nested `raw` overflows.
// An object a verb prints or exports whole is read onto the heap instead
// (`read_whole`), up to `DOC_MAX`.
/// The longest key the store holds: every key a listing names fits.
const MAX_KEY: usize = abi::contracts::storage::handle::STORAGE_KEY_MAX;
const OUT_BUF: usize = 2048;
/// The argv record, as large as the `args` port: cli_in refuses a longer
/// argv at launch, so none arrives cut. Held in module state, never copied
/// onto the stack.
const ARGV_BUF: usize = 65536;
/// The largest object the store holds (the API's staged-body bound, and
/// store_effect's `DOC_MAX`): what `get`, `describe` and `bundle export`
/// read whole, and the longest value a `bundle apply` line may carry.
const DOC_MAX: usize = 3 << 20;
/// The longest `bundle apply` line: a key, a tab, an object, a newline.
const LINE_MAX: usize = MAX_KEY + 1 + DOC_MAX + 1;
/// The heap's working set; it grows to the manifest's `heap_cap` as an
/// object read whole or a long bundle line needs it.
const ARENA_BYTES: usize = 64 << 10;
/// How long to wait for the argv record before defaulting to `help` (cli_in
/// emits it early; an empty argv — no `--` — never arrives, so we fall
/// through).
const ARGV_WAIT_MS: u64 = 2000;

// Store prefixes (the group-qualified keys the API plane writes). Kept as
// direct `&[u8]` statics used inline — a PIC module does NOT relocate the inner
// pointers of a nested const table (`&[(&[u8], &[u8])]`), so iterating such a
// table dereferences unrelocated (garbage) pointers and faults.
const PODS_PREFIX: &[u8] = b"/pods/";
const DEPLOYMENTS_PREFIX: &[u8] = b"/deployments.apps/";
const REPLICASETS_PREFIX: &[u8] = b"/replicasets.apps/";
const DAEMONSETS_PREFIX: &[u8] = b"/daemonsets.apps/";
const STATEFULSETS_PREFIX: &[u8] = b"/statefulsets.apps/";
const JOBS_PREFIX: &[u8] = b"/jobs.batch/";
const NODES_PREFIX: &[u8] = b"/nodes/";
const SERVICES_PREFIX: &[u8] = b"/services/";
const ENDPOINTS_PREFIX: &[u8] = b"/endpoints/";
const ENDPOINTSLICES_PREFIX: &[u8] = b"/endpointslices/";
const NAMESPACES_PREFIX: &[u8] = b"/namespaces/";
const EVENTS_PREFIX: &[u8] = b"/events/";
const CONFIGMAPS_PREFIX: &[u8] = b"/configmaps/";
const SECRETS_PREFIX: &[u8] = b"/secrets/";
const SERVICEACCOUNTS_PREFIX: &[u8] = b"/serviceaccounts/";
const VOLUMESNAPSHOTS_PREFIX: &[u8] = b"/volumesnapshots.snapshot.storage.k8s.io/";
const PVCS_PREFIX: &[u8] = b"/persistentvolumeclaims/";
const DEVICES_PREFIX: &[u8] = b"/devices.nanocloud.io/";
const NETWORKPOLICIES_PREFIX: &[u8] = b"/networkpolicies/";
const ZONESUMMARIES_PREFIX: &[u8] = b"/zonesummaries.nanocloud.io/";
const BOUND_VOLUMES_PREFIX: &[u8] = b"/volumes/";
const NETPOLICY_STATUS_KEY: &[u8] = b"/np-status/netpolicy";
// Pod logs (published by the sandbox runtime draining the workload READ op) + the
// sandbox lifecycle status (`state=<label>;code=<n>`) keyed by the same id.
const LOGS_PREFIX: &[u8] = b"/sandbox-logs/";
const SANDBOX_STATUS_PREFIX: &[u8] = b"/sandbox-status/";
/// Backstop for `logs -f`, `watch` and `exec -it`, so a never-terminating
/// sandbox cannot keep the applet running forever.
const STREAM_MAX_MS: u64 = 600_000;
/// How often a streaming command reads the store again for what it follows:
/// nothing pushes its keys' changes to the applet.
const STREAM_POLL_MS: u64 = 10;
/// The most bytes written to stdout in one record: well inside its ring, so
/// a long object is written in pieces rather than refused whole.
const STDOUT_CHUNK: usize = 4096;

// The exec request/response seam (serviced by the sandbox runtime running on the
// node): the CLI writes `/sandbox-exec/<id>/cli = <cmd>`, then polls
// `/sandbox-exec-result/<id>/cli` (exit code) + `/sandbox-exec-output/<id>/cli`
// (captured stdout/stderr), and deletes the trio when done.
const EXEC_REQ_PREFIX: &[u8] = b"/sandbox-exec/";
const EXEC_RESULT_PREFIX: &[u8] = b"/sandbox-exec-result/";
const EXEC_OUTPUT_PREFIX: &[u8] = b"/sandbox-exec-output/";
const EXEC_REQID: &[u8] = b"cli";
/// Poll backstop for `exec` and `token`: if no runner answers within this
/// long the CLI reports a timeout (rather than hang) — the node graph likely
/// isn't running.
const EXEC_WAIT_MS: u64 = 5000;

// Interactive PTY exec seam (kubectl exec -it). The CLI opens
// `/tty/<id>/cli/ctl`, streams stdin → `/tty/<id>/cli/in`, PTY output ←
// `/tty/<id>/cli/out`, and finishes on `/tty/<id>/cli/status` = `exited;…`.
const TTY_PREFIX: &[u8] = b"/tty/";
const TTY_SID: &[u8] = b"cli";
const PORT_INPUT: u8 = 0;

// CA cert (published by the device chain) + SA-token seam (the sa_token chain).
const CA_CERT_KEY: &[u8] = b"/ca-cert";
const TOKEN_REQ_KEY: &[u8] = b"/token-req/cli";
const TOKEN_RESP_KEY: &[u8] = b"/token-resp/cli";

/// Stream modes for the persistent (multi-step) commands.
const STREAM_LOGS_FOLLOW: u8 = 1;
const STREAM_EXEC_POLL: u8 = 2;
const STREAM_TTY: u8 = 3;
const STREAM_TOKEN_POLL: u8 = 4;
const STREAM_WATCH: u8 = 5;
const STREAM_BUNDLE_APPLY: u8 = 6;
/// Sentinel prior-hash for `watch` so the first listing always emits.
const WATCH_HASH_INIT: u32 = 0xFFFF_FFFF;
/// How long `bundle apply` waits with no new stdin before it takes its input
/// as ended.
const BUNDLE_IDLE_EOF_MS: u64 = 400;
/// How long `diagnostics` waits for a consensus state that names the
/// store's leader (one comes four times a second) before it says what it
/// has, `-` for what is unknown.
const MEMBERS_WAIT_MS: u64 = 3000;
/// The consensus state record (clustor `MSG_PARTITION_STATE`): an envelope
/// `[type:u8][len:u16 LE]`, then `[partition_id:u16][flags][hold][role]
/// [leader (0xFF unknown)][voters][learners][joint]…`, the members as
/// replica-id bitmasks.
const MSG_PARTITION_STATE: u8 = 0x78;
const MEMBERS_ACC: usize = 512;
/// Replica ids a membership bitmask names.
const MEMBER_IDS: u8 = 8;

/// Map a `get <resource>` name to its store prefix (direct literals — no table).
fn resource_prefix(resource: &[u8]) -> Option<&'static [u8]> {
    if resource == b"pods" {
        Some(PODS_PREFIX)
    } else if resource == b"deployments" {
        Some(DEPLOYMENTS_PREFIX)
    } else if resource == b"replicasets" {
        Some(REPLICASETS_PREFIX)
    } else if resource == b"daemonsets" {
        Some(DAEMONSETS_PREFIX)
    } else if resource == b"statefulsets" {
        Some(STATEFULSETS_PREFIX)
    } else if resource == b"jobs" {
        Some(JOBS_PREFIX)
    } else if resource == b"nodes" {
        Some(NODES_PREFIX)
    } else if resource == b"services" {
        Some(SERVICES_PREFIX)
    } else if resource == b"endpoints" {
        Some(ENDPOINTS_PREFIX)
    } else if resource == b"endpointslices" {
        Some(ENDPOINTSLICES_PREFIX)
    } else if resource == b"namespaces" {
        Some(NAMESPACES_PREFIX)
    } else if resource == b"events" {
        Some(EVENTS_PREFIX)
    } else if resource == b"configmaps" {
        Some(CONFIGMAPS_PREFIX)
    } else if resource == b"secrets" {
        Some(SECRETS_PREFIX)
    } else if resource == b"serviceaccounts" {
        Some(SERVICEACCOUNTS_PREFIX)
    } else if resource == b"volumesnapshots" {
        Some(VOLUMESNAPSHOTS_PREFIX)
    } else if resource == b"pvcs" || resource == b"persistentvolumeclaims" {
        Some(PVCS_PREFIX)
    } else if resource == b"devices" {
        Some(DEVICES_PREFIX)
    } else if resource == b"networkpolicies" || resource == b"netpol" {
        Some(NETWORKPOLICIES_PREFIX)
    } else if resource == b"zonesummaries" {
        Some(ZONESUMMARIES_PREFIX)
    } else {
        None
    }
}

#[repr(C)]
struct State {
    syscalls: *const SyscallTable,
    /// argv channel (input port 0 ← cli_in.args_out).
    args_chan: i32,
    /// stdout channel (output port 0 → cli_out.bytes_in).
    out_chan: i32,
    /// exit-code channel (output port 1 → cli_out.exit_in).
    exit_chan: i32,
    /// When this command began waiting for its argv record (ms; 0: not yet).
    argv_wait_from: u64,
    /// Work this step left for the next pass (a bundle line applied, stdin
    /// read).
    again: u8,
    /// The store answers: its replica serves (1), or since when (ms) this
    /// command has waited for it (0: not yet asked).
    store_ready: u8,
    store_wait_from: u64,
    done: u8,
    /// `logs -f` streaming: 1 = active. `stream_off` = bytes already emitted;
    /// `stream_at` = when the stream began (ms; for `bundle apply`, when
    /// stdin last brought bytes), its backstop's start; `stream_id` = the
    /// sandbox/pod id.
    stream_mode: u8,
    stream_idlen: u8,
    stream_off: u32,
    stream_at: u64,
    stream_id: [u8; 96],
    /// `exec -it` stdin: the stdin input port + a local buffer holding bytes not
    /// yet flushed to `/tty/<id>/cli/in` (flushed once the runner consumes prior).
    stdin_chan: i32,
    tty_pending_len: u16,
    tty_pending: [u8; 512],
    /// `watch`: hash of the last emitted listing (emit again only on change).
    watch_hash: u32,
    /// `bundle export`: how far earlier serves of the command came.
    export_mark: ExportMark,
    /// `bundle apply`: the line being read from stdin (on the heap, up to
    /// `LINE_MAX`), and how far the apply has come. One line is applied
    /// at a time, so a bundle of any length streams through.
    line: *mut u8,
    line_len: u32,
    line_next: u32,
    line_no: u32,
    applied: u32,
    /// `--offline` was given: this run is the node's replica of the store.
    offline: u8,
    /// A flag was given without its value.
    flag_missing: u8,
    /// The argv record has been read (and its flags taken out).
    argv_taken: u8,
    /// The store's members, from `members` (`MSG_PARTITION_STATE`):
    /// whether one has come, and the last one's voters, learners and
    /// leader (0xFF: none known).
    members_chan: i32,
    members_acc: [u8; MEMBERS_ACC],
    members_len: u16,
    members_seen: u8,
    voters: u8,
    learners: u8,
    leader: u8,
    members_wait_from: u64,
    /// The store calls of the command being served ([`Journal`]): a
    /// command waiting on a write the store has not decided is served again,
    /// from its argv here, until its writes are decided.
    journal: Journal,
    waiting: u8,
    argv: [u8; ARGV_BUF],
    argv_len: u32,
    /// `exec -it`: the stdin chunk written to the runner, owed until the
    /// store decides it; nothing more is drained into it meanwhile.
    tty_in_owed: u8,
    /// A command that has answered and is finishing: the keys it removes,
    /// each asked again until the store decides it, then its exit code.
    finish: [[u8; MAX_KEY]; FINISH_KEYS],
    finish_len: [u8; FINISH_KEYS],
    finish_code: i32,
    finishing: u8,
    /// This module's refused store reads, said rate-limited (`ReadNag`).
    nag: ReadNag,
}

/// Keys a finishing command removes.
const FINISH_KEYS: usize = 3;

/// The command FAILS: the store refused one of its reads for good (`rc`), so
/// what it would answer was built on reads that answered nothing. Said, exit
/// 1, finished — never a command left asking again for an answer that will
/// not come.
unsafe fn refused_exit(s: &mut State, sys: &SyscallTable, rc: i32) -> StepReturn {
    let mut m = [0u8; 96];
    let mut p = append(&mut m, 0, b"error: the store refused a read (rc=-");
    p = append_u32(&mut m, p, rc.unsigned_abs());
    p = append(&mut m, p, b") - the command FAILED\n");
    if s.out_chan >= 0 {
        say(sys, s.out_chan, &m[..p]);
    }
    if s.exit_chan >= 0 {
        let c = 1i32.to_le_bytes();
        let _ = (sys.channel_write)(s.exit_chan, c.as_ptr(), c.len());
    }
    s.stream_mode = 0;
    s.done = 1;
    StepReturn::Done
}

// ---- store ----

/// Keys under `prefix`, counted over every page. A page the store has not
/// answered yet (`RETRY`) leaves the count short, and the pass waiting
/// ([`Store::waiting`]): the command is served again and answers then. A
/// page refused for good leaves it short too, and the pass refused
/// ([`Store::refusal`]): the command fails ([`refused_exit`]).
unsafe fn count_prefix(sys: &Store, prefix: &[u8]) -> u32 {
    let mut walk = ListWalk::new(prefix);
    let mut count = 0u32;
    while walk.next(sys).is_some() {
        count += 1;
    }
    count
}

/// Build a full store key `<prefix><subpath>` into `buf`; returns its length
/// (0 on overflow). e.g. prefix `/pods/` + subpath `default/web-0`.
fn build_key(prefix: &[u8], subpath: &[u8], buf: &mut [u8]) -> usize {
    let n = prefix.len() + subpath.len();
    if n > buf.len() {
        return 0;
    }
    buf[..prefix.len()].copy_from_slice(prefix);
    buf[prefix.len()..n].copy_from_slice(subpath);
    n
}

// ---- text helpers ----

fn append_u32(dst: &mut [u8], at: usize, mut n: u32) -> usize {
    if at >= dst.len() {
        return at;
    }
    if n == 0 {
        dst[at] = b'0';
        return at + 1;
    }
    let mut tmp = [0u8; 10];
    let mut i = 0;
    while n > 0 && i < tmp.len() {
        tmp[i] = b'0' + (n % 10) as u8;
        n /= 10;
        i += 1;
    }
    let mut p = at;
    while i > 0 && p < dst.len() {
        i -= 1;
        dst[p] = tmp[i];
        p += 1;
    }
    p
}

// ---- commands ----

unsafe fn cmd_status(sys: &Store, out: &mut [u8]) -> usize {
    let mut p = append(out, 0, b"nanocloud status\n");
    p = append(out, p, b"  nodes:        ");
    p = append_u32(out, p, count_prefix(sys, NODES_PREFIX));
    p = append(out, p, b"\n  deployments:  ");
    p = append_u32(out, p, count_prefix(sys, DEPLOYMENTS_PREFIX));
    p = append(out, p, b"\n  replicasets:  ");
    p = append_u32(out, p, count_prefix(sys, REPLICASETS_PREFIX));
    p = append(out, p, b"\n  pods:         ");
    p = append_u32(out, p, count_prefix(sys, PODS_PREFIX));
    p = append(out, p, b"\n");
    p
}

/// The ids a membership bitmask names, comma-separated; `-` for none.
fn append_ids(out: &mut [u8], mut p: usize, mask: u8) -> usize {
    let mut any = false;
    let mut id = 0u8;
    while id < MEMBER_IDS {
        if (mask >> id) & 1 == 1 {
            if any {
                p = append(out, p, b",");
            }
            p = append_u32(out, p, u32::from(id));
            any = true;
        }
        id += 1;
    }
    if !any {
        p = append(out, p, b"-");
    }
    p
}

/// Take what `members` holds: each whole `MSG_PARTITION_STATE` record
/// leaves its voters, learners and leader; anything else is skipped. Run
/// every step, whatever the command, so the store's consensus never waits
/// on this reader.
unsafe fn drain_members(s: &mut State, sys: &SyscallTable) {
    if s.members_chan < 0 {
        return;
    }
    loop {
        let at = s.members_len as usize;
        let room = MEMBERS_ACC - at;
        if room == 0 {
            // A record past the accumulator: none is that long, so the
            // stream is not framed as expected. Start again.
            s.members_len = 0;
            continue;
        }
        let n = (sys.channel_read)(s.members_chan, s.members_acc.as_mut_ptr().add(at), room);
        if n <= 0 {
            break;
        }
        s.members_len = (at + n as usize) as u16;
        // Every whole envelope in the accumulator.
        let mut rp = 0usize;
        let len = s.members_len as usize;
        while rp + 3 <= len {
            let ty = s.members_acc[rp];
            let pl = u16::from_le_bytes([s.members_acc[rp + 1], s.members_acc[rp + 2]]) as usize;
            if rp + 3 + pl > len {
                break;
            }
            if ty == MSG_PARTITION_STATE && pl >= 9 {
                let b = rp + 3;
                s.leader = s.members_acc[b + 5];
                s.voters = s.members_acc[b + 6];
                s.learners = s.members_acc[b + 7];
                s.members_seen = 1;
            }
            rp += 3 + pl;
        }
        // What is left (a record not yet whole) to the front.
        let mut i = 0usize;
        while rp + i < len {
            s.members_acc[i] = s.members_acc[rp + i];
            i += 1;
        }
        s.members_len = i as u16;
    }
}

/// `diagnostics` — whether the store answers, its members, whether a node
/// has registered, and object counts across every resource type.
unsafe fn cmd_diagnostics(s: &State, sys: &Store, out: &mut [u8]) -> usize {
    let rows: [(&[u8], &[u8]); 16] = [
        (b"nodes", NODES_PREFIX),
        (b"namespaces", NAMESPACES_PREFIX),
        (b"deployments", DEPLOYMENTS_PREFIX),
        (b"replicasets", REPLICASETS_PREFIX),
        (b"daemonsets", DAEMONSETS_PREFIX),
        (b"statefulsets", STATEFULSETS_PREFIX),
        (b"jobs", JOBS_PREFIX),
        (b"pods", PODS_PREFIX),
        (b"services", SERVICES_PREFIX),
        (b"endpoints", ENDPOINTS_PREFIX),
        (b"configmaps", CONFIGMAPS_PREFIX),
        (b"secrets", SECRETS_PREFIX),
        (b"serviceaccounts", SERVICEACCOUNTS_PREFIX),
        (b"networkpolicies", NETWORKPOLICIES_PREFIX),
        (b"volumesnapshots", VOLUMESNAPSHOTS_PREFIX),
        (b"events", EVENTS_PREFIX),
    ];
    let mut p = append(out, 0, b"nanocloud diagnostics\n");
    let ready = count_prefix(sys, NODES_PREFIX) > 0;
    p = append(out, p, b"  control-plane store: reachable\n");
    p = append(out, p, b"  store members:       voters=");
    if s.members_seen != 0 {
        p = append_ids(out, p, s.voters);
        p = append(out, p, b" learners=");
        p = append_ids(out, p, s.learners);
        p = append(out, p, b" leader=");
        if s.leader < MEMBER_IDS {
            p = append_u32(out, p, u32::from(s.leader));
        } else {
            p = append(out, p, b"-");
        }
    } else {
        p = append(out, p, b"- learners=- leader=-");
    }
    p = append(out, p, b"\n  nodes ready:         ");
    p = append(out, p, if ready { b"yes" } else { b"no" });
    p = append(out, p, b"\n  ---- object counts ----\n");
    for (label, prefix) in rows.iter() {
        p = append(out, p, b"  ");
        p = append(out, p, label);
        // pad to a column.
        let mut pad = 18usize.saturating_sub(label.len());
        while pad > 0 {
            p = append(out, p, b" ");
            pad -= 1;
        }
        p = append_u32(out, p, count_prefix(sys, prefix));
        p = append(out, p, b"\n");
    }
    p
}

/// `policy` — list NetworkPolicies + whether the node enforces them (the
/// `netpolicy` table's status: `enforced=0|1;rules=…;generation=…`).
unsafe fn cmd_policy(sys: &Store, out: &mut [u8]) -> usize {
    let (np, _) = cmd_get(sys, b"networkpolicies", out);
    let mut p = np;
    p = append(out, p, b"---- enforcement (/np-status/netpolicy) ----\n");
    let mut val = [0u8; MAX_VALUE];
    match get_value(sys, NETPOLICY_STATUS_KEY, &mut val) {
        Some(n) if n > 0 => {
            p = append(out, p, &val[..n]);
            append(out, p, b"\n")
        }
        _ => append(out, p, b"(not applied yet)\n"),
    }
}

/// `volume` — list PersistentVolumeClaims and bound volumes.
unsafe fn cmd_volume(sys: &Store, out: &mut [u8]) -> usize {
    let mut p = append(out, 0, b"persistentvolumeclaims:\n");
    p = list_names_into(sys, PVCS_PREFIX, out, p);
    p = append(out, p, b"bound volumes:\n");
    list_names_into(sys, BOUND_VOLUMES_PREFIX, out, p)
}

/// List the final path segment of every key under `prefix`, one per line.
unsafe fn list_names_into(sys: &Store, prefix: &[u8], out: &mut [u8], mut p: usize) -> usize {
    let mut walk = ListWalk::new(prefix);
    let mut any = false;
    while let Some(key) = walk.next(sys) {
        p = append(out, p, b"  ");
        p = append(out, p, last_seg(key));
        p = append(out, p, b"\n");
        any = true;
    }
    if !any {
        p = append(out, p, b"  (none)\n");
    }
    p
}

/// `config` — the applet's effective context: offline, this node's replica.
fn cmd_config(out: &mut [u8]) -> usize {
    append(
        out,
        0,
        b"context:    offline (this node's replica of the store, in its state directory)\n\
          apiVersion: nanocloud.io/v1\n",
    )
}

/// The pod-template-hash of the Deployment `dep`: FNV-1a of its
/// `spec.template` as stored, in 8 hex digits — how the Deployment
/// controller names the template's ReplicaSet, `<deployment>-<hash>`.
fn template_hash(dep: &[u8], out: &mut [u8; 8]) {
    let tpl = j_sub2(dep, b"spec", b"template").unwrap_or(&[]);
    let mut h: u32 = 0x811c_9dc5;
    for &b in tpl {
        h ^= u32::from(b);
        h = h.wrapping_mul(0x0100_0193);
    }
    let mut k = out.len();
    while k > 0 {
        k -= 1;
        let d = (h & 0xf) as u8;
        if let Some(slot) = out.get_mut(k) {
            *slot = if d < 10 { b'0' + d } else { b'a' + d - 10 };
        }
        h >>= 4;
    }
}

/// A non-negative decimal token; `dflt` when absent or not one.
fn dec_or(raw: Option<&[u8]>, dflt: u32) -> u32 {
    match raw {
        Some(r) if !r.is_empty() && r.iter().all(|c| c.is_ascii_digit()) => {
            r.iter().fold(0u32, |v, &c| {
                v.saturating_mul(10).saturating_add(u32::from(c - b'0'))
            })
        }
        _ => dflt,
    }
}

/// Whether `owner` names one of the Deployment `name`'s ReplicaSets,
/// `<name>-<8 hex digits>`.
fn deployment_rs(owner: &[u8], name: &[u8]) -> bool {
    owner.len() == name.len() + 9
        && owner.get(..name.len()) == Some(name)
        && owner.get(name.len()) == Some(&b'-')
        && owner
            .get(name.len() + 1..)
            .is_some_and(|h| h.iter().all(|c| c.is_ascii_hexdigit()))
}

/// `rollout status <ns/name>` — how many of the Deployment's Pods carry its
/// current template (the template's ReplicaSet's, `<name>-<hash>-<i>`),
/// against its replicas; complete once they all do and no Pod of an older
/// template is left.
unsafe fn cmd_rollout_status(sys: &Store, subpath: &[u8], out: &mut [u8]) -> (usize, i32) {
    let mut dk = [0u8; MAX_KEY];
    let dl = build_key(DEPLOYMENTS_PREFIX, subpath, &mut dk);
    if dl == 0 {
        return (append(out, 0, b"error: name too long\n"), 1);
    }
    let Some((dp, dn)) = read_object(sys, &dk[..dl]) else {
        if sys.stopped() {
            return (0, 0);
        }
        return (append(out, 0, b"error: deployment not found\n"), 1);
    };
    let dep = core::slice::from_raw_parts(dp, dn);
    let mut hash = [0u8; 8];
    template_hash(dep, &mut hash);
    let replicas = dec_or(j_get2(dep, b"spec", b"replicas"), 1);
    heap_free(sys.table(), dp);
    let (ns, name) = split_ns_name(subpath);
    // The Deployment's Pods: `<name>-<hash>-<i>` under its namespace.
    let mut pk = [0u8; MAX_KEY];
    let mut pl = append(&mut pk, 0, PODS_PREFIX);
    pl = append(&mut pk, pl, ns);
    pl = append(&mut pk, pl, b"/");
    pl = append(&mut pk, pl, name);
    pl = append(&mut pk, pl, b"-");
    let mut walk = ListWalk::new(&pk[..pl]);
    let mut updated = 0u32;
    let mut old = 0u32;
    while let Some(k) = walk.next(sys) {
        let mut key = [0u8; MAX_KEY];
        let kl = k.len().min(MAX_KEY);
        key[..kl].copy_from_slice(&k[..kl]);
        let Some((p, n)) = read_object(sys, &key[..kl]) else {
            if sys.stopped() {
                return (0, 0);
            }
            continue;
        };
        let pod = core::slice::from_raw_parts(p, n);
        let owner = j_get4(pod, b"metadata", b"ownerReferences", b"0", b"name").unwrap_or(&[]);
        if deployment_rs(owner, name) {
            if j_get3(pod, b"metadata", b"labels", b"pod-template-hash") == Some(&hash[..])
                && j_get2(pod, b"metadata", b"deletionTimestamp").is_none()
            {
                updated += 1;
            } else {
                old += 1;
            }
        }
        heap_free(sys.table(), p);
    }
    let mut p = append(out, 0, b"deployment ");
    p = append(out, p, name);
    p = append(out, p, b": ");
    p = append_u32(out, p, updated);
    p = append(out, p, b"/");
    p = append_u32(out, p, replicas);
    p = append(out, p, b" pods at revision ");
    p = append(out, p, &hash);
    if updated >= replicas && old == 0 {
        (append(out, p, b"\nstatus: complete\n"), 0)
    } else {
        (append(out, p, b"\nstatus: progressing\n"), 0)
    }
}

/// `rollout undo <ns/name>` — back to the previous revision: the template of
/// the Deployment's ReplicaSet with the highest revision below its current
/// template's is written into the Deployment. Its ReplicaSet already holds
/// that template, so the controller scales it back up (and renumbers it the
/// newest revision) rather than making another.
unsafe fn cmd_rollout_undo(sys: &Store, subpath: &[u8], out: &mut [u8]) -> (usize, i32) {
    let (ns, name) = split_ns_name(subpath);
    let mut dk = [0u8; MAX_KEY];
    let dl = build_key(DEPLOYMENTS_PREFIX, subpath, &mut dk);
    if dl == 0 {
        return (append(out, 0, b"error: name too long\n"), 1);
    }
    let Some((dp, dn)) = read_object(sys, &dk[..dl]) else {
        if sys.stopped() {
            return (0, 0);
        }
        return (append(out, 0, b"error: deployment not found\n"), 1);
    };
    let mut hash = [0u8; 8];
    template_hash(core::slice::from_raw_parts(dp, dn), &mut hash);
    // The Deployment's ReplicaSets: the current template's revision, and the
    // newest of the others below it.
    let mut rk = [0u8; MAX_KEY];
    let mut rl = append(&mut rk, 0, REPLICASETS_PREFIX);
    rl = append(&mut rk, rl, ns);
    rl = append(&mut rk, rl, b"/");
    rl = append(&mut rk, rl, name);
    rl = append(&mut rk, rl, b"-");
    let mut cur = u32::MAX;
    let mut prev_key = [0u8; MAX_KEY];
    let mut prev_kl = 0usize;
    let mut prev_rev = 0u32;
    let mut seen = [0u32; 64];
    let mut nseen = 0usize;
    let mut walk = ListWalk::new(&rk[..rl]);
    while let Some(k) = walk.next(sys) {
        let mut key = [0u8; MAX_KEY];
        let kl = k.len().min(MAX_KEY);
        key[..kl].copy_from_slice(&k[..kl]);
        let Some((p, n)) = read_object(sys, &key[..kl]) else {
            if sys.stopped() {
                heap_free(sys.table(), dp);
                return (0, 0);
            }
            continue;
        };
        let rs = core::slice::from_raw_parts(p, n);
        let owned = j_get4(rs, b"metadata", b"ownerReferences", b"0", b"kind")
            == Some(&b"Deployment"[..])
            && j_get4(rs, b"metadata", b"ownerReferences", b"0", b"name") == Some(name);
        if owned {
            let rev = dec_or(
                j_get3(
                    rs,
                    b"metadata",
                    b"annotations",
                    b"deployment.kubernetes.io/revision",
                ),
                0,
            );
            let is_cur =
                j_get3(rs, b"metadata", b"labels", b"pod-template-hash") == Some(&hash[..]);
            if is_cur {
                cur = rev;
            } else if let Some(slot) = seen.get_mut(nseen) {
                *slot = rev;
                nseen += 1;
                // Kept while it is the newest seen; checked against the
                // current revision once every ReplicaSet is read.
                if rev >= prev_rev && rev > 0 {
                    prev_rev = rev;
                    prev_kl = kl;
                    prev_key[..kl].copy_from_slice(&key[..kl]);
                }
            }
        }
        heap_free(sys.table(), p);
    }
    // The previous revision is the newest one below the current: when the
    // newest other is above it (an undo already made), look again for the
    // newest below.
    if prev_kl > 0 && prev_rev >= cur {
        let below = seen
            .iter()
            .take(nseen)
            .copied()
            .filter(|&r| r < cur && r > 0)
            .max();
        prev_kl = 0;
        if let Some(want) = below {
            let mut walk = ListWalk::new(&rk[..rl]);
            while let Some(k) = walk.next(sys) {
                let mut key = [0u8; MAX_KEY];
                let kl = k.len().min(MAX_KEY);
                key[..kl].copy_from_slice(&k[..kl]);
                let Some((p, n)) = read_object(sys, &key[..kl]) else {
                    continue;
                };
                let rs = core::slice::from_raw_parts(p, n);
                let rev = dec_or(
                    j_get3(
                        rs,
                        b"metadata",
                        b"annotations",
                        b"deployment.kubernetes.io/revision",
                    ),
                    0,
                );
                let owned =
                    j_get4(rs, b"metadata", b"ownerReferences", b"0", b"name") == Some(name);
                heap_free(sys.table(), p);
                if owned && rev == want {
                    prev_kl = kl;
                    prev_key[..kl].copy_from_slice(&key[..kl]);
                    break;
                }
            }
        }
    }
    if prev_kl == 0 {
        heap_free(sys.table(), dp);
        if sys.stopped() {
            return (0, 0);
        }
        return (
            append(out, 0, b"error: no previous revision to roll back to\n"),
            1,
        );
    }
    let Some((rp, rn)) = read_object(sys, &prev_key[..prev_kl]) else {
        heap_free(sys.table(), dp);
        if sys.stopped() {
            return (0, 0);
        }
        return (append(out, 0, b"error: rollback failed\n"), 1);
    };
    let dep = core::slice::from_raw_parts(dp, dn);
    let tpl = j_sub2(core::slice::from_raw_parts(rp, rn), b"spec", b"template").unwrap_or(&[]);
    let room = dn + tpl.len() + 64;
    let np = heap_alloc(sys.table(), room as u32);
    let result = if tpl.is_empty() || np.is_null() {
        (append(out, 0, b"error: rollback failed\n"), 1)
    } else {
        let nd = core::slice::from_raw_parts_mut(np, room);
        let ndl = j_set2(dep, b"spec", b"template", tpl, nd);
        if ndl == 0 {
            (append(out, 0, b"error: rollback failed\n"), 1)
        } else if done(put_value(sys, &dk[..dl], &nd[..ndl])) {
            let mut p = append(out, 0, b"deployment ");
            p = append(out, p, name);
            (
                append(out, p, b" rolled back to the previous revision\n"),
                0,
            )
        } else {
            (append(out, 0, b"error: rollback write failed\n"), 1)
        }
    };
    if !np.is_null() {
        heap_free(sys.table(), np);
    }
    heap_free(sys.table(), rp);
    heap_free(sys.table(), dp);
    result
}

/// Where `bundle export` has come to: the prefix it is in (its index in
/// the export's list) and the last key it said there. A serve of the
/// command again (a read the store had not answered, `RETRY`) resumes past
/// it, so no line is said twice, whatever the store did meanwhile.
#[derive(Clone, Copy)]
#[repr(C)]
struct ExportMark {
    prefix: u8,
    len: u16,
    key: [u8; MAX_KEY],
}

/// Whether `key` (in the export's prefix `idx`) was said by an earlier
/// serve: an earlier prefix, or a key at or before the mark's in its own
/// (a listing names its keys in byte order).
fn export_said(mark: &ExportMark, idx: u8, key: &[u8]) -> bool {
    if idx != mark.prefix {
        return idx < mark.prefix;
    }
    let last = &mark.key[..mark.len as usize];
    let n = key.len().min(last.len());
    let mut i = 0;
    while i < n {
        if key[i] != last[i] {
            return key[i] < last[i];
        }
        i += 1;
    }
    key.len() <= last.len()
}

/// Emit `key\tvalue\n` for every object under `prefix` (the export's
/// prefix `idx`), written directly to the stdout channel (a full-cluster
/// dump exceeds the fixed out buffer). Each object is read whole onto the
/// heap, so none is cut or left out for its size.
unsafe fn export_prefix(sys: &Store, out_chan: i32, prefix: &[u8], idx: u8, mark: &mut ExportMark) {
    let mut walk = ListWalk::new(prefix);
    while let Some(k) = walk.next(sys) {
        let mut key = [0u8; MAX_KEY];
        let kl = k.len().min(MAX_KEY);
        key[..kl].copy_from_slice(&k[..kl]);
        if export_said(mark, idx, &key[..kl]) {
            continue;
        }
        let got = read_object(sys, &key[..kl]);
        if sys.stopped() {
            return;
        }
        if let Some((ptr, vlen)) = got {
            say(sys, out_chan, &key[..kl]);
            say(sys, out_chan, b"\t");
            say(sys, out_chan, core::slice::from_raw_parts(ptr, vlen));
            say(sys, out_chan, b"\n");
            heap_free(sys.table(), ptr);
            mark.prefix = idx;
            mark.len = kl as u16;
            mark.key[..kl].copy_from_slice(&key[..kl]);
        }
    }
}

/// `bundle export` — dump every object across all resource types as
/// `<store-key>\t<json>` lines, streamed to stdout (a restorable snapshot).
unsafe fn cmd_export(s: &mut State, sys: &Store) {
    let prefixes: [&[u8]; 17] = [
        NAMESPACES_PREFIX,
        NODES_PREFIX,
        DEPLOYMENTS_PREFIX,
        REPLICASETS_PREFIX,
        DAEMONSETS_PREFIX,
        STATEFULSETS_PREFIX,
        JOBS_PREFIX,
        PODS_PREFIX,
        SERVICES_PREFIX,
        ENDPOINTS_PREFIX,
        CONFIGMAPS_PREFIX,
        SECRETS_PREFIX,
        SERVICEACCOUNTS_PREFIX,
        NETWORKPOLICIES_PREFIX,
        PVCS_PREFIX,
        VOLUMESNAPSHOTS_PREFIX,
        DEVICES_PREFIX,
    ];
    for (idx, prefix) in prefixes.into_iter().enumerate() {
        export_prefix(sys, s.out_chan, prefix, idx as u8, &mut s.export_mark);
        if sys.stopped() {
            return;
        }
    }
}

/// One step of `watch <resource>`: re-list the resource and, when the listing
/// changed, emit a fresh snapshot of names. Runs until the step backstop (or the
/// process is killed) — `kubectl get -w` semantics.
unsafe fn watch_step(s: &mut State, sys: &SyscallTable) -> StepReturn {
    let reslen = s.stream_idlen as usize;
    let mut resbuf = [0u8; 96];
    resbuf[..reslen].copy_from_slice(&s.stream_id[..reslen]);
    let res = &resbuf[..reslen];
    let Some(prefix) = resource_prefix(res) else {
        if s.out_chan >= 0 {
            let m = b"error: unknown resource\n";
            say(sys, s.out_chan, m);
        }
        if s.exit_chan >= 0 {
            let c = 1i32.to_le_bytes();
            let _ = (sys.channel_write)(s.exit_chan, c.as_ptr(), c.len());
        }
        s.done = 1;
        return StepReturn::Done;
    };
    // The listing's hash over every page first: a page the store has not
    // answered yet (`RETRY`) says nothing this step, rather than a short
    // listing as a change.
    let st = Store::plain(sys, &s.nag);
    let mut walk = ListWalk::new(prefix);
    let mut h = 0x811c_9dc5u32;
    while let Some(key) = walk.next(&st) {
        h = (h ^ key_hash(key)).wrapping_mul(0x0100_0193);
    }
    if let Some(rc) = st.refusal() {
        return refused_exit(s, sys, rc);
    }
    if !st.waiting() && h != s.watch_hash {
        s.watch_hash = h;
        if s.out_chan >= 0 {
            let hdr = b"---- ";
            say(sys, s.out_chan, hdr);
            say(sys, s.out_chan, res);
            say(sys, s.out_chan, b" ----\n");
            let mut any = false;
            let mut walk = ListWalk::new(prefix);
            while let Some(key) = walk.next(&st) {
                let name = last_seg(key);
                say(sys, s.out_chan, name);
                say(sys, s.out_chan, b"\n");
                any = true;
            }
            if !any {
                let e = b"(none)\n";
                say(sys, s.out_chan, e);
            }
        }
    }
    if stream_age(s, sys) >= STREAM_MAX_MS {
        if s.exit_chan >= 0 {
            let c = 0i32.to_le_bytes();
            let _ = (sys.channel_write)(s.exit_chan, c.as_ptr(), c.len());
        }
        s.done = 1;
        return StepReturn::Done;
    }
    StepReturn::Continue
}

/// The end of `bundle apply`: `code` latched, the line buffer freed.
unsafe fn bundle_end(s: &mut State, sys: &SyscallTable, code: i32) -> StepReturn {
    if !s.line.is_null() {
        heap_free(sys, s.line);
        s.line = core::ptr::null_mut();
    }
    s.stream_mode = 0;
    if s.exit_chan >= 0 {
        let c = code.to_le_bytes();
        let _ = (sys.channel_write)(s.exit_chan, c.as_ptr(), c.len());
    }
    s.done = 1;
    StepReturn::Done
}

/// `bundle apply` refuses the line it is on: `error: line <n>: <why>; <k>
/// objects applied before it`, exit 1. The lines before it stay written.
unsafe fn bundle_refuse(s: &mut State, sys: &SyscallTable, why: &[u8], rc: i32) -> StepReturn {
    let mut m = [0u8; 192];
    let mut p = append(&mut m, 0, b"error: line ");
    p = append_u32(&mut m, p, s.line_no);
    p = append(&mut m, p, b": ");
    p = append(&mut m, p, why);
    if rc < 0 {
        p = append(&mut m, p, b" (rc=-");
        p = append_u32(&mut m, p, rc.unsigned_abs());
        p = append(&mut m, p, b")");
    }
    p = append(&mut m, p, b"; ");
    p = append_u32(&mut m, p, s.applied);
    p = append(&mut m, p, b" objects applied before it\n");
    say(sys, s.out_chan, &m[..p]);
    bundle_end(s, sys, 1)
}

/// Apply the held line `line[..end]` (its successor starting at `next`):
/// one `<store-key>\t<json>` written through the journal. A write the
/// store has not decided holds the line, applied again next step as it
/// was; a decided one moves the buffer on to the next line.
unsafe fn bundle_apply_line(
    s: &mut State,
    sys: &SyscallTable,
    end: usize,
    next: usize,
) -> StepReturn {
    let line = core::slice::from_raw_parts(s.line, end);
    if s.waiting == 0 {
        s.line_no += 1;
    }
    if !line.is_empty() {
        let Some(tab) = line.iter().position(|&c| c == b'\t') else {
            return bundle_refuse(s, sys, b"not a bundle line (<key><TAB><json>)", 0);
        };
        let key = &line[..tab];
        let val = &line[tab + 1..];
        if key.first() != Some(&b'/') {
            return bundle_refuse(s, sys, b"the key is not a store key", 0);
        }
        if key.len() > MAX_KEY {
            return bundle_refuse(
                s,
                sys,
                b"the key is longer than the store holds (255 bytes)",
                0,
            );
        }
        if val.len() > DOC_MAX {
            return bundle_refuse(
                s,
                sys,
                b"the object is larger than the store holds (3 MiB)",
                0,
            );
        }
        if s.waiting == 0 {
            s.journal.reset();
        } else {
            s.journal.begin();
        }
        let store = Store::serving(sys, &mut s.journal);
        let answer = put_value(&store, key, val);
        if s.journal.held() {
            s.waiting = 1;
            s.stream_off = end as u32;
            s.line_next = next as u32;
            return StepReturn::Continue;
        }
        s.waiting = 0;
        if let Some(rc) = s.journal.refusal() {
            return bundle_refuse(s, sys, b"the store refused a read", rc);
        }
        if s.journal.broken {
            return bundle_refuse(s, sys, b"the write outgrew the command's journal", 0);
        }
        if !done(answer) {
            return bundle_refuse(s, sys, b"the store refused the write", code(answer));
        }
        s.applied += 1;
    }
    s.again = 1;
    // The next line to the front.
    let len = s.line_len as usize;
    let rest = len.saturating_sub(next);
    if rest > 0 {
        core::ptr::copy(s.line.add(next), s.line, rest);
    }
    s.line_len = rest as u32;
    StepReturn::Continue
}

/// One step of `bundle apply` / `restore`: stdin read into the line buffer,
/// and each whole `<store-key>\t<json>` line applied as it comes, one per
/// step, so a bundle of any length streams through. A line longer than the
/// store's largest object, a line that is not a bundle line, or a write
/// the store refuses ends the apply with an error naming the line. Once
/// stdin goes idle (its end), a last line with no newline is applied, the
/// count printed, and the applet exits.
unsafe fn bundle_apply_step(s: &mut State, sys: &SyscallTable) -> StepReturn {
    if s.line.is_null() {
        s.line = heap_alloc(sys, LINE_MAX as u32);
        if s.line.is_null() {
            say(sys, s.out_chan, b"error: no room to read a bundle line\n");
            return bundle_end(s, sys, 1);
        }
        s.line_len = 0;
    }
    if s.waiting != 0 {
        let (end, next) = (s.stream_off as usize, s.line_next as usize);
        return bundle_apply_line(s, sys, end, next);
    }
    let len = s.line_len as usize;
    let held = core::slice::from_raw_parts(s.line, len);
    if let Some(nl) = held.iter().position(|&c| c == b'\n') {
        return bundle_apply_line(s, sys, nl, nl + 1);
    }
    if len >= LINE_MAX {
        s.line_no += 1;
        return bundle_refuse(s, sys, b"longer than the store's largest object (3 MiB)", 0);
    }
    if s.stdin_chan >= 0 {
        let n = (sys.channel_read)(s.stdin_chan, s.line.add(len), (LINE_MAX - len).min(8192));
        if n > 0 {
            s.line_len = (len + n as usize) as u32;
            s.stream_at = dev_millis(sys);
            s.again = 1;
            return StepReturn::Continue;
        }
    }
    if stream_age(s, sys) < BUNDLE_IDLE_EOF_MS {
        return StepReturn::Continue;
    }
    // The input has ended: a last line with no newline is a line too.
    if len > 0 {
        return bundle_apply_line(s, sys, len, len);
    }
    let mut out = [0u8; 64];
    let mut p = append(&mut out, 0, b"applied ");
    p = append_u32(&mut out, p, s.applied);
    p = append(&mut out, p, b" objects\n");
    say(sys, s.out_chan, &out[..p]);
    bundle_end(s, sys, 0)
}

/// `get <resource>` — one object name per line (the final key segment).
unsafe fn cmd_get(sys: &Store, resource: &[u8], out: &mut [u8]) -> (usize, i32) {
    let Some(prefix) = resource_prefix(resource) else {
        let mut p = append(out, 0, b"error: unknown resource '");
        p = append(out, p, resource);
        p = append(out, p, b"'\n");
        return (p, 1);
    };
    let mut walk = ListWalk::new(prefix);
    let mut p = 0usize;
    let mut any = false;
    while let Some(key) = walk.next(sys) {
        let name = last_seg(key);
        p = append(out, p, name);
        p = append(out, p, b"\n");
        any = true;
    }
    if !any {
        p = append(out, p, b"(none)\n");
    }
    (p, 0)
}

/// Write `bytes` to the stdout channel.
unsafe fn say(sys: &SyscallTable, out_chan: i32, bytes: &[u8]) {
    if out_chan < 0 {
        return;
    }
    for piece in bytes.chunks(STDOUT_CHUNK) {
        let _ = (sys.channel_write)(out_chan, piece.as_ptr(), piece.len());
    }
}

/// Milliseconds since the stream began (`stream_at`).
unsafe fn stream_age(s: &State, sys: &SyscallTable) -> u64 {
    dev_millis(sys).saturating_sub(s.stream_at)
}

/// Read the object at `key` whole onto the heap, as large as the store
/// holds one. `None` when it is absent, or when the pass has stopped
/// ([`Store::stopped`]: the caller says nothing then, and the command is
/// served again or fails).
unsafe fn read_object(sys: &Store, key: &[u8]) -> Option<(*mut u8, usize)> {
    let got = read_whole(sys, key, DOC_MAX);
    if sys.stopped() {
        if let Some((ptr, _)) = got {
            heap_free(sys.table(), ptr);
        }
        return None;
    }
    got
}

/// `get <resource> <subpath>` — show one object's stored value (its fields),
/// written whole to stdout however large it is.
unsafe fn cmd_get_one(
    sys: &Store,
    out_chan: i32,
    resource: &[u8],
    subpath: &[u8],
    out: &mut [u8],
) -> (usize, i32) {
    let Some(prefix) = resource_prefix(resource) else {
        let mut p = append(out, 0, b"error: unknown resource '");
        p = append(out, p, resource);
        return (append(out, p, b"'\n"), 1);
    };
    let mut key = [0u8; MAX_KEY];
    let klen = build_key(prefix, subpath, &mut key);
    if klen == 0 {
        return (append(out, 0, b"error: name too long\n"), 1);
    }
    let got = read_object(sys, &key[..klen]);
    if sys.stopped() {
        return (0, 0);
    }
    match got {
        Some((ptr, n)) => {
            say(sys, out_chan, subpath);
            say(sys, out_chan, b"\t");
            say(sys, out_chan, core::slice::from_raw_parts(ptr, n));
            say(sys, out_chan, b"\n");
            heap_free(sys.table(), ptr);
            (0, 0)
        }
        None => {
            let mut p = append(out, 0, b"error: not found: ");
            p = append(out, p, &key[..klen]);
            (append(out, p, b"\n"), 1)
        }
    }
}

/// `delete <resource> <subpath>` — remove one object from the store (a mutation).
unsafe fn cmd_delete(sys: &Store, resource: &[u8], subpath: &[u8], out: &mut [u8]) -> (usize, i32) {
    let Some(prefix) = resource_prefix(resource) else {
        let mut p = append(out, 0, b"error: unknown resource '");
        p = append(out, p, resource);
        return (append(out, p, b"'\n"), 1);
    };
    let mut key = [0u8; MAX_KEY];
    let klen = build_key(prefix, subpath, &mut key);
    if klen == 0 {
        return (append(out, 0, b"error: name too long\n"), 1);
    }
    if done(delete_value(sys, &key[..klen])) {
        let mut p = append(out, 0, resource);
        p = append(out, p, b" \"");
        p = append(out, p, subpath);
        (append(out, p, b"\" deleted\n"), 0)
    } else {
        let mut p = append(out, 0, b"error: delete failed: ");
        p = append(out, p, &key[..klen]);
        (append(out, p, b"\n"), 1)
    }
}

/// `scale <resource> <ns/name> <replicas>` — read-modify-write of desired state:
/// GET the object, rewrite `replicas=`, PUT it back. The reconciler cascade
/// (deployment → replicaset → pods) then converges on the new count.
unsafe fn cmd_scale(
    sys: &Store,
    resource: &[u8],
    subpath: &[u8],
    replicas: &[u8],
    out: &mut [u8],
) -> (usize, i32) {
    let Some(prefix) = resource_prefix(resource) else {
        let mut p = append(out, 0, b"error: unknown resource '");
        p = append(out, p, resource);
        return (append(out, p, b"'\n"), 1);
    };
    let mut key = [0u8; MAX_KEY];
    let klen = build_key(prefix, subpath, &mut key);
    if klen == 0 {
        return (append(out, 0, b"error: name too long\n"), 1);
    }
    // Read whole: a Deployment carries its users' template, and is often
    // past any buffer on the stack.
    let Some((vp, vn)) = read_object(sys, &key[..klen]) else {
        if sys.stopped() {
            return (0, 0);
        }
        let mut p = append(out, 0, b"error: not found: ");
        p = append(out, p, &key[..klen]);
        return (append(out, p, b"\n"), 1);
    };
    let room = vn + replicas.len() + 32;
    let np = heap_alloc(sys.table(), room as u32);
    let result = if np.is_null() {
        (append(out, 0, b"error: scale write failed\n"), 1)
    } else {
        let newdoc = core::slice::from_raw_parts_mut(np, room);
        // Set spec.replicas (a numeric JSON value) on the JSON object.
        let nlen = j_set2(
            core::slice::from_raw_parts(vp, vn),
            b"spec",
            b"replicas",
            replicas,
            newdoc,
        );
        if nlen == 0 {
            (append(out, 0, b"error: object has no spec\n"), 1)
        } else if done(put_value(sys, &key[..klen], &newdoc[..nlen])) {
            let mut p = append(out, 0, resource);
            p = append(out, p, b" \"");
            p = append(out, p, subpath);
            p = append(out, p, b"\" scaled to ");
            p = append(out, p, replicas);
            (append(out, p, b" replicas\n"), 0)
        } else {
            (append(out, 0, b"error: scale write failed\n"), 1)
        }
    };
    if !np.is_null() {
        heap_free(sys.table(), np);
    }
    heap_free(sys.table(), vp);
    result
}

/// `pause|resume <ns/name>` — nanocloud's own pause (Kubernetes has none):
/// the Pod's `nanocloud.io/paused: "true"` annotation set, or removed, by a
/// read-modify-write as `scale` does. Its node freezes every container of
/// it (the cgroup freezer) and thaws them when the annotation goes; a paused
/// Pod is still Running, never restarted for it, its run clock stopped.
/// `pause|resume <sandbox id>` (no `/`) asks one sandbox directly, through
/// `/sandbox-pause/<id>`, as `exec` and `logs` address one.
unsafe fn cmd_pause(sys: &Store, target: &[u8], pause: bool, out: &mut [u8]) -> (usize, i32) {
    let verb: &[u8] = if pause { b"paused" } else { b"resumed" };
    if target.iter().all(|&c| c != b'/') {
        let mut key = [0u8; MAX_KEY];
        let klen = build_key(b"/sandbox-pause/", target, &mut key);
        if klen == 0 {
            return (append(out, 0, b"error: name too long\n"), 1);
        }
        let ask: &[u8] = if pause { b"pause" } else { b"resume" };
        if !done(put_value(sys, &key[..klen], ask)) {
            return (append(out, 0, b"error: pause write failed\n"), 1);
        }
        let mut p = append(out, 0, b"sandbox \"");
        p = append(out, p, target);
        p = append(out, p, b"\" ");
        p = append(out, p, verb);
        return (append(out, p, b"\n"), 0);
    }
    let mut key = [0u8; MAX_KEY];
    let klen = build_key(PODS_PREFIX, target, &mut key);
    if klen == 0 {
        return (append(out, 0, b"error: name too long\n"), 1);
    }
    // Read whole: a Pod carries its users' spec, and is often past any
    // buffer on the stack.
    let Some((vp, vn)) = read_object(sys, &key[..klen]) else {
        if sys.stopped() {
            return (0, 0);
        }
        let mut p = append(out, 0, b"error: not found: ");
        p = append(out, p, &key[..klen]);
        return (append(out, p, b"\n"), 1);
    };
    let room = vn + 64;
    let np = heap_alloc(sys.table(), room as u32);
    let n = if np.is_null() {
        0
    } else {
        set_paused(
            core::slice::from_raw_parts(vp, vn),
            pause,
            core::slice::from_raw_parts_mut(np, room),
        )
    };
    let result = if n == 0 {
        (
            append(
                out,
                0,
                b"error: the Pod has no metadata, or would not fit\n",
            ),
            1,
        )
    } else if done(put_value(
        sys,
        &key[..klen],
        core::slice::from_raw_parts(np, n),
    )) {
        let mut p = append(out, 0, b"pod \"");
        p = append(out, p, target);
        p = append(out, p, b"\" ");
        p = append(out, p, verb);
        (append(out, p, b"\n"), 0)
    } else {
        (append(out, 0, b"error: pause write failed\n"), 1)
    };
    if !np.is_null() {
        heap_free(sys.table(), np);
    }
    heap_free(sys.table(), vp);
    result
}

/// The Pod document with its `nanocloud.io/paused` annotation `"true"`
/// (`pause`) or gone; its length in `out` (0: no metadata, or past `out`).
fn set_paused(doc: &[u8], pause: bool, out: &mut [u8]) -> usize {
    let Some(mi) = j_obj_get(doc, 0, b"metadata") else {
        return 0;
    };
    let Some(ai) = j_obj_get(doc, mi, b"annotations") else {
        if !pause {
            return j_cp(out, 0, doc);
        }
        let n = j_insert(
            doc,
            b"metadata",
            b"\"annotations\":{\"nanocloud.io/paused\":\"true\"}",
            out,
        );
        return if n >= out.len() { 0 } else { n };
    };
    let ae = j_skip(doc, ai);
    let ann = match doc.get(ai..ae) {
        Some(a) if a.first() == Some(&b'{') => a,
        _ => return 0,
    };
    // The annotations again, without ours, then ours when pausing.
    let mut p = j_cp(out, 0, doc.get(..ai).unwrap_or(&[]));
    p = j_cp(out, p, b"{");
    let mut first = true;
    if pause {
        p = j_cp(out, p, b"\"nanocloud.io/paused\":\"true\"");
        first = false;
    }
    let mut i = j_ws(ann, 1);
    while ann.get(i) == Some(&b'"') {
        let ks = i;
        let ke = j_skip(ann, ks);
        let key = ann.get(ks + 1..ke.saturating_sub(1)).unwrap_or(&[]);
        let c = j_ws(ann, ke);
        if ann.get(c) != Some(&b':') {
            return 0;
        }
        let vs = j_ws(ann, c + 1);
        let ve = j_skip(ann, vs);
        if key != b"nanocloud.io/paused" {
            if !first {
                p = j_cp(out, p, b",");
            }
            first = false;
            p = j_cp(out, p, ann.get(ks..ve).unwrap_or(&[]));
        }
        i = j_ws(ann, ve);
        if ann.get(i) == Some(&b',') {
            i = j_ws(ann, i + 1);
        }
    }
    p = j_cp(out, p, b"}");
    p = j_cp(out, p, doc.get(ae..).unwrap_or(&[]));
    if p >= out.len() {
        0
    } else {
        p
    }
}

/// `logs <id>` — print the sandbox's captured stdout/stderr (published by
/// the sandbox runtime at `/sandbox-logs/<id>`). One-shot; `logs -f` streams instead.
unsafe fn cmd_logs(sys: &Store, id: &[u8], out: &mut [u8]) -> (usize, i32) {
    let mut key = [0u8; MAX_KEY];
    let klen = build_key(LOGS_PREFIX, id, &mut key);
    if klen == 0 {
        return (append(out, 0, b"error: name too long\n"), 1);
    }
    let mut val = [0u8; MAX_VALUE];
    match get_value(sys, &key[..klen], &mut val) {
        Some(vlen) if vlen > 0 => (append(out, 0, &val[..vlen]), 0),
        _ => (append(out, 0, b"(no logs)\n"), 0),
    }
}

/// Every log byte the sandbox `id` ever wrote (`/sandbox-log-n/<id>`, the
/// sandbox runtime's tally), 0 when none is kept.
unsafe fn log_tally(st: &Store, id: &[u8]) -> u64 {
    let mut key = [0u8; MAX_KEY];
    let kl = build_key(b"/sandbox-log-n/", id, &mut key);
    let mut v = [0u8; 24];
    let n = if kl == 0 {
        0
    } else {
        get_value(st, &key[..kl], &mut v).unwrap_or(0)
    };
    let mut t: u64 = 0;
    for &b in v.get(..n).unwrap_or(&[]) {
        if b.is_ascii_digit() {
            t = t.saturating_mul(10).saturating_add(u64::from(b - b'0'));
        }
    }
    t
}

/// Is a sandbox status doc (`state=<label>;code=<n>`) in a terminal state? A
/// terminal sandbox emits no more logs, so `logs -f` stops.
fn status_is_terminal(doc: &[u8]) -> bool {
    // Extract the `state=` field value (up to the first `;`).
    let after = match doc.windows(6).position(|w| w == b"state=") {
        Some(i) => &doc[i + 6..],
        None => return false,
    };
    let label = match after.iter().position(|&b| b == b';') {
        Some(i) => &after[..i],
        None => after,
    };
    label == b"exited" || label == b"failed" || label == b"killed" || label == b"destroyed"
}

/// One step of `logs -f`: emit any log bytes past `stream_off` (an offset in
/// the whole stream, so a tail trimmed meanwhile is neither re-sent nor
/// misread), then stop once
/// the sandbox status is terminal (or the step backstop trips). Returns the
/// module_step result (`Continue` while streaming, `Done` once finished).
unsafe fn stream_step(s: &mut State, sys: &SyscallTable) -> StepReturn {
    let st = Store::plain(sys, &s.nag);
    let idlen = s.stream_idlen as usize;
    let mut idbuf = [0u8; 96];
    idbuf[..idlen].copy_from_slice(&s.stream_id[..idlen]);
    let id = &idbuf[..idlen];

    // Emit new log bytes.
    let mut key = [0u8; MAX_KEY];
    let klen = build_key(LOGS_PREFIX, id, &mut key);
    let mut val = [0u8; MAX_VALUE];
    let vlen = if klen == 0 {
        0
    } else {
        get_value(&st, &key[..klen], &mut val).unwrap_or(0)
    };
    // Where the bounded tail sits in the whole stream: every byte ever
    // written (/sandbox-log-n/), read on both sides of the tail so the two
    // agree (a write between them is read again next step).
    let t1 = log_tally(&st, id);
    let t2 = if klen == 0 {
        t1
    } else {
        let mut again = [0u8; MAX_VALUE];
        let n2 = get_value(&st, &key[..klen], &mut again).unwrap_or(0);
        if n2 != vlen {
            return StepReturn::Continue;
        }
        log_tally(&st, id)
    };
    if let Some(rc) = st.refusal() {
        return refused_exit(s, sys, rc);
    }
    if st.waiting() || t1 != t2 {
        // Not answered yet (`RETRY`), or written meanwhile: asked next step.
        return StepReturn::Continue;
    }
    // No tally (a log written before it was kept): the tail is the stream.
    let total = if t1 < vlen as u64 { vlen as u64 } else { t1 };
    let start = total - vlen as u64;
    // Bytes the tail no longer holds were missed, not re-sent.
    let from = u64::from(s.stream_off).max(start);
    if total > from && s.out_chan >= 0 {
        let at = (from - start) as usize;
        say(sys, s.out_chan, &val[at..vlen]);
    }
    s.stream_off = total.min(u64::from(u32::MAX)) as u32;

    // Terminal? then flush is complete — latch exit 0 and finish.
    let mut skey = [0u8; MAX_KEY];
    let sklen = build_key(SANDBOX_STATUS_PREFIX, id, &mut skey);
    let mut sval = [0u8; MAX_VALUE];
    let terminal = sklen != 0
        && match get_value(&st, &skey[..sklen], &mut sval) {
            Some(sl) => status_is_terminal(&sval[..sl]),
            None => false,
        };
    if let Some(rc) = st.refusal() {
        return refused_exit(s, sys, rc);
    }
    if terminal || stream_age(s, sys) >= STREAM_MAX_MS {
        if s.exit_chan >= 0 {
            let c = 0i32.to_le_bytes();
            let _ = (sys.channel_write)(s.exit_chan, c.as_ptr(), c.len());
        }
        s.done = 1;
        return StepReturn::Done;
    }
    StepReturn::Continue
}

/// Build an exec seam key `<prefix><id>/cli` into `buf`; returns the length
/// (0 on overflow). The reqid is fixed (`cli`) — a single-node admin applet.
fn build_exec_key(prefix: &[u8], id: &[u8], buf: &mut [u8]) -> usize {
    let n = prefix.len() + id.len() + 1 + EXEC_REQID.len();
    if n > buf.len() {
        return 0;
    }
    let mut p = 0;
    buf[p..p + prefix.len()].copy_from_slice(prefix);
    p += prefix.len();
    buf[p..p + id.len()].copy_from_slice(id);
    p += id.len();
    buf[p] = b'/';
    p += 1;
    buf[p..p + EXEC_REQID.len()].copy_from_slice(EXEC_REQID);
    p += EXEC_REQID.len();
    p
}

/// Parse a decimal (optionally negative) exit code.
fn parse_int(b: &[u8]) -> i32 {
    let (neg, mut i) = if !b.is_empty() && b[0] == b'-' {
        (true, 1)
    } else {
        (false, 0)
    };
    let mut v: i32 = 0;
    while i < b.len() && b[i].is_ascii_digit() {
        v = v.saturating_mul(10).saturating_add((b[i] - b'0') as i32);
        i += 1;
    }
    if neg {
        -v
    } else {
        v
    }
}

/// One step of `exec`: poll for the runner's result. When it appears, emit the
/// captured output, delete the request/result/output trio, latch the command's
/// exit code, and finish. Times out (exit 1) if no runner answers — the node
/// graph (with the sandbox runtime) probably isn't running.
unsafe fn exec_poll_step(s: &mut State, sys: &SyscallTable) -> StepReturn {
    let st = Store::plain(sys, &s.nag);
    let idlen = s.stream_idlen as usize;
    let mut idbuf = [0u8; 96];
    idbuf[..idlen].copy_from_slice(&s.stream_id[..idlen]);
    let id = &idbuf[..idlen];

    let mut rkey = [0u8; MAX_KEY];
    let rl = build_exec_key(EXEC_RESULT_PREFIX, id, &mut rkey);
    let mut rval = [0u8; 32];
    if rl != 0 {
        if let Some(vlen) = get_value(&st, &rkey[..rl], &mut rval) {
            // Emit the captured output.
            let mut okey = [0u8; MAX_KEY];
            let ol = build_exec_key(EXEC_OUTPUT_PREFIX, id, &mut okey);
            let mut oval = [0u8; MAX_VALUE];
            if ol != 0 {
                let got = get_value(&st, &okey[..ol], &mut oval);
                if let Some(rc) = st.refusal() {
                    return refused_exit(s, sys, rc);
                }
                if st.waiting() {
                    // The output not answered yet: the result is read
                    // again next step, and nothing is removed unsaid.
                    return StepReturn::Continue;
                }
                if let Some(olen) = got {
                    if olen > 0 && s.out_chan >= 0 {
                        say(sys, s.out_chan, &oval[..olen]);
                    }
                }
            }
            // Clean up the seam so requests don't accumulate: the command
            // exits once the store has decided each removal.
            s.finish_code = parse_int(&rval[..vlen]);
            let mut qkey = [0u8; MAX_KEY];
            let ql = build_exec_key(EXEC_REQ_PREFIX, id, &mut qkey);
            if ql != 0 {
                owe_removal(s, &qkey[..ql]);
            }
            owe_removal(s, &rkey[..rl]);
            if ol != 0 {
                owe_removal(s, &okey[..ol]);
            }
            return finish_step(s, sys);
        }
    }
    if let Some(rc) = st.refusal() {
        return refused_exit(s, sys, rc);
    }
    if stream_age(s, sys) >= EXEC_WAIT_MS {
        let msg = b"error: exec timed out (is the control-plane/node graph running?)\n";
        if s.out_chan >= 0 {
            say(sys, s.out_chan, msg);
        }
        if s.exit_chan >= 0 {
            let c = 1i32.to_le_bytes();
            let _ = (sys.channel_write)(s.exit_chan, c.as_ptr(), c.len());
        }
        s.done = 1;
        return StepReturn::Done;
    }
    StepReturn::Continue
}

/// How long a command waits for the store to answer.
const STORE_READY_WAIT_MS: u64 = 30_000;

/// Whether the store answers a read: a GET of the root found, or answered
/// absent as the contract answers absence (`NOT_FOUND`) — `Found`.
/// The contract's "not yet" is not an answer (`Pending`): the command waits
/// for one, then says the store never came up. A refusal that is final
/// (`Refused`) is the store's answer, and the command fails on it at once.
unsafe fn store_answers(sys: &SyscallTable, nag: &ReadNag) -> Got<()> {
    let h = obj_get(sys, b"/");
    if h >= 0 {
        obj_close(sys, h);
        return Got::Found(());
    }
    match refusal::<()>(sys, nag, b"GET", b"/", h) {
        Got::Absent => Got::Found(()),
        got => got,
    }
}

/// Owe the removal of `key` before the command exits.
fn owe_removal(s: &mut State, key: &[u8]) {
    for i in 0..FINISH_KEYS {
        if s.finishing & (1 << i) == 0 && key.len() <= MAX_KEY {
            s.finish[i][..key.len()].copy_from_slice(key);
            s.finish_len[i] = key.len() as u8;
            s.finishing |= 1 << i;
            return;
        }
    }
}

/// A command that has answered: its owed removals asked again until the
/// store decides each, then its exit code.
unsafe fn finish_step(s: &mut State, sys: &SyscallTable) -> StepReturn {
    let store = Store::plain(sys, &s.nag);
    for i in 0..FINISH_KEYS {
        if s.finishing & (1 << i) != 0 {
            let k = &s.finish[i][..s.finish_len[i] as usize];
            if delete_value(&store, k) != WriteAnswer::Pending {
                s.finishing &= !(1 << i);
            }
        }
    }
    if s.finishing != 0 {
        return StepReturn::Continue;
    }
    if s.exit_chan >= 0 {
        let c = s.finish_code.to_le_bytes();
        let _ = (sys.channel_write)(s.exit_chan, c.as_ptr(), c.len());
    }
    s.done = 1;
    StepReturn::Done
}

/// Build a PTY session key `/tty/<id>/cli/<leaf>` into `buf`; length or 0.
fn build_tty_key(id: &[u8], leaf: &[u8], buf: &mut [u8]) -> usize {
    let n = TTY_PREFIX.len() + id.len() + 1 + TTY_SID.len() + 1 + leaf.len();
    if n > buf.len() {
        return 0;
    }
    let mut p = 0;
    buf[p..p + TTY_PREFIX.len()].copy_from_slice(TTY_PREFIX);
    p += TTY_PREFIX.len();
    buf[p..p + id.len()].copy_from_slice(id);
    p += id.len();
    buf[p] = b'/';
    p += 1;
    buf[p..p + TTY_SID.len()].copy_from_slice(TTY_SID);
    p += TTY_SID.len();
    buf[p] = b'/';
    p += 1;
    buf[p..p + leaf.len()].copy_from_slice(leaf);
    p += leaf.len();
    p
}

/// Extract the exit code from a `…;code=N` status doc.
fn status_code(v: &[u8]) -> i32 {
    match v.windows(5).position(|w| w == b"code=") {
        Some(i) => parse_int(&v[i + 5..]),
        None => 0,
    }
}

/// One step of `exec -it`: pump the interactive PTY session. Reads stdin from the
/// stdin port (buffering until the runner consumes the last chunk), flushes it to
/// `/tty/<id>/cli/in`, emits new PTY output from `/tty/<id>/cli/out`, and finishes
/// when the session status is terminal (exiting with the shell's code).
unsafe fn tty_step(s: &mut State, sys: &SyscallTable) -> StepReturn {
    let st = Store::plain(sys, &s.nag);
    let idlen = s.stream_idlen as usize;
    let mut idbuf = [0u8; 96];
    idbuf[..idlen].copy_from_slice(&s.stream_id[..idlen]);
    let id = &idbuf[..idlen];

    // 1. Drain the stdin port into the local pending buffer — not while a
    //    chunk written from it is undecided: asked again, it must be the same.
    if s.stdin_chan >= 0 && s.tty_in_owed == 0 {
        let mut buf = [0u8; 512];
        let n = (sys.channel_read)(s.stdin_chan, buf.as_mut_ptr(), buf.len());
        if n > 0 {
            let off = s.tty_pending_len as usize;
            let take = (n as usize).min(s.tty_pending.len() - off);
            s.tty_pending[off..off + take].copy_from_slice(&buf[..take]);
            s.tty_pending_len += take as u16;
        }
    }
    // 2. Flush pending stdin once the runner has consumed the previous chunk.
    if s.tty_pending_len > 0 {
        let mut inkey = [0u8; MAX_KEY];
        let ik = build_tty_key(id, b"in", &mut inkey);
        // A probe not answered yet (`RETRY`) leaves `st` waiting, and the
        // write after it answers `Pending` unasked: owed, asked next step.
        if ik != 0 && (s.tty_in_owed != 0 || !exists(&st, &inkey[..ik])) {
            let pl = s.tty_pending_len as usize;
            match put_value(&st, &inkey[..ik], &s.tty_pending[..pl]) {
                WriteAnswer::Pending => s.tty_in_owed = 1,
                WriteAnswer::Decided(_) => {
                    s.tty_in_owed = 0;
                    s.tty_pending_len = 0;
                }
            }
        }
    }
    // 3. Emit new PTY output.
    let mut okey = [0u8; MAX_KEY];
    let ok = build_tty_key(id, b"out", &mut okey);
    let mut oval = [0u8; MAX_VALUE];
    let olen = if ok != 0 {
        get_value(&st, &okey[..ok], &mut oval).unwrap_or(0)
    } else {
        0
    };
    if let Some(rc) = st.refusal() {
        return refused_exit(s, sys, rc);
    }
    if st.waiting() {
        return StepReturn::Continue; // asked next step; the output is not empty
    }
    let off = (s.stream_off as usize).min(olen);
    if olen > off && s.out_chan >= 0 {
        say(sys, s.out_chan, &oval[off..olen]);
    }
    s.stream_off = olen as u32;
    // 4. Poll session status.
    let mut skey = [0u8; MAX_KEY];
    let sk = build_tty_key(id, b"status", &mut skey);
    let mut sval = [0u8; 32];
    let (terminal, code) = if sk != 0 {
        match get_value(&st, &skey[..sk], &mut sval) {
            Some(n) if sval[..n].starts_with(b"exited") || sval[..n].starts_with(b"failed") => {
                (true, status_code(&sval[..n]))
            }
            _ => (false, 0),
        }
    } else {
        (false, 0)
    };
    if let Some(rc) = st.refusal() {
        return refused_exit(s, sys, rc);
    }
    if terminal || stream_age(s, sys) >= STREAM_MAX_MS {
        if s.exit_chan >= 0 {
            let c = code.to_le_bytes();
            let _ = (sys.channel_write)(s.exit_chan, c.as_ptr(), c.len());
        }
        s.done = 1;
        return StepReturn::Done;
    }
    StepReturn::Continue
}

/// One step of `token`: poll `/token-resp/cli` for the minted JWT. When it
/// appears, emit the token, delete the request/response, and exit. Times out
/// (exit 1) if no mint answers.
unsafe fn token_poll_step(s: &mut State, sys: &SyscallTable) -> StepReturn {
    let st = Store::plain(sys, &s.nag);
    let mut rval = [0u8; MAX_VALUE];
    if let Some(n) = get_value(&st, TOKEN_RESP_KEY, &mut rval) {
        let v = &rval[..n];
        let tok = if v.starts_with(b"token=") { &v[6..] } else { v };
        if s.out_chan >= 0 {
            say(sys, s.out_chan, tok);
            say(sys, s.out_chan, b"\n");
        }
        s.finish_code = 0;
        owe_removal(s, TOKEN_REQ_KEY);
        owe_removal(s, TOKEN_RESP_KEY);
        return finish_step(s, sys);
    }
    if let Some(rc) = st.refusal() {
        return refused_exit(s, sys, rc);
    }
    if stream_age(s, sys) >= EXEC_WAIT_MS {
        let msg = b"error: token mint timed out (is the control-plane graph running?)\n";
        if s.out_chan >= 0 {
            say(sys, s.out_chan, msg);
        }
        if s.exit_chan >= 0 {
            let c = 1i32.to_le_bytes();
            let _ = (sys.channel_write)(s.exit_chan, c.as_ptr(), c.len());
        }
        s.done = 1;
        return StepReturn::Done;
    }
    StepReturn::Continue
}

/// `ca` — print the cluster CA certificate (base64url DER, published by the
/// device chain from the authority's answer).
unsafe fn cmd_ca(sys: &Store, out: &mut [u8]) -> (usize, i32) {
    let mut val = [0u8; MAX_VALUE];
    match get_value(sys, CA_CERT_KEY, &mut val) {
        Some(n) if n > 0 => {
            let p = append(out, 0, &val[..n]);
            (append(out, p, b"\n"), 0)
        }
        _ => (
            append(
                out,
                0,
                b"(no CA certificate yet; one is published with the first device identity)\n",
            ),
            1,
        ),
    }
}

/// Split a `<namespace>/<name>` subpath into its two segments. Cluster-scoped
/// objects (nodes, namespaces) have no `/`, so the namespace is empty.
fn split_ns_name(subpath: &[u8]) -> (&[u8], &[u8]) {
    match subpath.iter().position(|&b| b == b'/') {
        Some(i) => (&subpath[..i], &subpath[i + 1..]),
        None => (&[], subpath),
    }
}

/// `describe <resource> <ns/name>` — a labelled read: Name / Namespace headers
/// followed by the object's stored JSON body, written whole to stdout.
unsafe fn cmd_describe(
    sys: &Store,
    out_chan: i32,
    resource: &[u8],
    subpath: &[u8],
    out: &mut [u8],
) -> (usize, i32) {
    let Some(prefix) = resource_prefix(resource) else {
        let mut p = append(out, 0, b"error: unknown resource '");
        p = append(out, p, resource);
        return (append(out, p, b"'\n"), 1);
    };
    let mut key = [0u8; MAX_KEY];
    let klen = build_key(prefix, subpath, &mut key);
    if klen == 0 {
        return (append(out, 0, b"error: name too long\n"), 1);
    }
    let got = read_object(sys, &key[..klen]);
    if sys.stopped() {
        return (0, 0);
    }
    let Some((ptr, n)) = got else {
        let mut p = append(out, 0, b"error: not found: ");
        p = append(out, p, &key[..klen]);
        return (append(out, p, b"\n"), 1);
    };
    let (ns, name) = split_ns_name(subpath);
    let mut p = append(out, 0, b"Name:       ");
    p = append(out, p, name);
    p = append(out, p, b"\nNamespace:  ");
    p = append(out, p, if ns.is_empty() { b"(cluster)" } else { ns });
    p = append(out, p, b"\nResource:   ");
    p = append(out, p, resource);
    p = append(out, p, b"\n\n");
    say(sys, out_chan, &out[..p]);
    say(sys, out_chan, core::slice::from_raw_parts(ptr, n));
    say(sys, out_chan, b"\n");
    heap_free(sys.table(), ptr);
    (0, 0)
}

/// Validate a JSON-object body — must be non-empty and open with `{`. Cheap
/// guard so `create`/`apply` don't store obvious garbage as an object.
fn is_json_object(body: &[u8]) -> bool {
    let t = j_ws(body, 0);
    t < body.len() && body[t] == b'{'
}

/// `create <resource> <ns/name> <json>` — store a new object, failing if the key
/// already exists (like `kubectl create`). A direct store write, same model as
/// `delete`/`scale`; the reconcilers then act on it.
unsafe fn cmd_create(
    sys: &Store,
    resource: &[u8],
    subpath: &[u8],
    body: &[u8],
    out: &mut [u8],
) -> (usize, i32) {
    let Some(prefix) = resource_prefix(resource) else {
        let mut p = append(out, 0, b"error: unknown resource '");
        p = append(out, p, resource);
        return (append(out, p, b"'\n"), 1);
    };
    if !is_json_object(body) {
        return (append(out, 0, b"error: body must be a JSON object\n"), 1);
    }
    let mut key = [0u8; MAX_KEY];
    let klen = build_key(prefix, subpath, &mut key);
    if klen == 0 {
        return (append(out, 0, b"error: name too long\n"), 1);
    }
    // One conditional write: the store decides create-vs-exists at a single
    // linearization point, so two creators cannot both succeed.
    match code(put_cond(sys, &key[..klen], body, PRE_ABSENT, 0)) {
        0 => {
            let mut p = append(out, 0, resource);
            p = append(out, p, b" \"");
            p = append(out, p, subpath);
            (append(out, p, b"\" created\n"), 0)
        }
        answer::EXISTS => {
            let mut p = append(out, 0, resource);
            p = append(out, p, b" \"");
            p = append(out, p, subpath);
            (append(out, p, b"\" already exists\n"), 1)
        }
        _ => (append(out, 0, b"error: create write failed\n"), 1),
    }
}

/// `apply <resource> <ns/name> <json>` — upsert the object (create or replace),
/// like `kubectl apply`. Reports created vs configured by probing first.
unsafe fn cmd_apply(
    sys: &Store,
    resource: &[u8],
    subpath: &[u8],
    body: &[u8],
    out: &mut [u8],
) -> (usize, i32) {
    let Some(prefix) = resource_prefix(resource) else {
        let mut p = append(out, 0, b"error: unknown resource '");
        p = append(out, p, resource);
        return (append(out, p, b"'\n"), 1);
    };
    if !is_json_object(body) {
        return (append(out, 0, b"error: body must be a JSON object\n"), 1);
    }
    let mut key = [0u8; MAX_KEY];
    let klen = build_key(prefix, subpath, &mut key);
    if klen == 0 {
        return (append(out, 0, b"error: name too long\n"), 1);
    }
    let existed = exists(sys, &key[..klen]);
    if done(put_value(sys, &key[..klen], body)) {
        let mut p = append(out, 0, resource);
        p = append(out, p, b" \"");
        p = append(out, p, subpath);
        (
            append(
                out,
                p,
                if existed {
                    b"\" configured\n"
                } else {
                    b"\" created\n"
                },
            ),
            0,
        )
    } else {
        (append(out, 0, b"error: apply write failed\n"), 1)
    }
}

fn cmd_help(out: &mut [u8]) -> usize {
    append(
        out,
        0,
        b"nanocloud (fluxor cli-applet)\n\
          commands:\n\
          \x20 status                          cluster object counts\n\
          \x20 get <resource>                  list object names (pods, deployments, nodes, ...)\n\
          \x20 get <resource> <ns/name>        show one object's stored fields\n\
          \x20 describe <resource> <ns/name>   labelled read of one object\n\
          \x20 create <resource> <ns/name> <json>  store a new object (fails if it exists)\n\
          \x20 apply <resource> <ns/name> <json>   upsert an object (create or replace)\n\
          \x20 delete <resource> <ns/name>     remove one object (a store mutation)\n\
          \x20 scale <resource> <ns/name> <n>  set desired replicas (read-modify-write)\n\
          \x20 rollout status|undo <ns/name>   deployment rollout status / rollback\n\
          \x20 logs [-f] <id>                  a sandbox's stdout/stderr (-f = follow)\n\
          \x20 exec [-it] <id> [--] <command>  run a command inside a sandbox (-it = pty)\n\
          \x20 pause|resume <ns/name>|<id>    freeze / thaw a Pod (nanocloud.io/paused) or a sandbox\n\
          \x20 ca                              print the cluster CA certificate\n\
          \x20 token <serviceaccount> [<ns>]  mint a ServiceAccount token (JWT)\n\
          \x20 join <secret> <ca-sha256> [--out <dir>]  trade a join secret for credentials\n\
          \x20 diagnostics                     the store's members, object counts\n\
          \x20 policy                          NetworkPolicies + compiled dataplane\n\
          \x20 volume                          PersistentVolumeClaims + bound volumes\n\
          \x20 config                          the applet's effective context\n\
          \x20 watch <resource>                stream a resource listing on change\n\
          \x20 bundle export                   dump every object (key\\tjson lines)\n\
          \x20 bundle apply / restore          create objects from a bundle on stdin\n\
          \x20 help                            this message\n\
          flags, after the verb:\n\
          \x20 --node <host>:<port>            the API to reach (default 127.0.0.1:7443)\n\
          \x20 --kubeconfig <file>             the credential and authority (default ~/.kube/config)\n\
          \x20 --offline                       open a stopped node's replica, in its store directory\n",
    )
}

/// Take the applet's flags out of the argv record `s.argv[..len]`, in
/// place, and return the record's new length. After the verb (never
/// before it, and never after a `--`, whose tokens are a command's):
/// `--offline` sets this run offline; `--node <host:port>` and
/// `--kubeconfig <file>` (or `--node=…`, `--kubeconfig=…`) name the API
/// and the credential, which an offline run does not use. A flag whose
/// value is missing is noted, for the run to refuse.
fn take_flags(s: &mut State, len: usize) -> usize {
    let len = len.min(ARGV_BUF);
    let mut rp = 0usize; // where the next token starts
    let mut wp = 0usize; // where the next kept token goes
    let mut index = 0usize;
    // The flag whose value the next token is: 1 `--node`, 2 `--kubeconfig`.
    let mut skip_value = 0u8;
    let mut passthrough = false;
    while rp < len {
        let mut end = rp;
        while end < len && s.argv[end] != 0 {
            end += 1;
        }
        let tok_len = end - rp;
        let mut keep = true;
        if tok_len == 0 {
            keep = false;
        } else if skip_value != 0 {
            skip_value = 0;
            keep = false;
        } else if index > 0 && !passthrough {
            let tok = &s.argv[rp..end];
            if tok == b"--" {
                passthrough = true;
            } else if tok == b"--offline" {
                s.offline = 1;
                keep = false;
            } else if tok == b"--node" {
                keep = false;
                skip_value = 1;
            } else if tok == b"--kubeconfig" {
                keep = false;
                skip_value = 2;
            } else if tok.starts_with(b"--node=") || tok.starts_with(b"--kubeconfig=") {
                keep = false;
            }
        }
        if keep {
            let mut i = 0;
            while i < tok_len {
                s.argv[wp + i] = s.argv[rp + i];
                i += 1;
            }
            wp += tok_len;
            if wp < ARGV_BUF {
                s.argv[wp] = 0;
                wp += 1;
            }
        }
        if tok_len > 0 {
            index += 1;
        }
        rp = end + 1;
    }
    if skip_value != 0 {
        // `--node` or `--kubeconfig` was the last token: no value followed.
        s.flag_missing = skip_value;
    }
    wp
}

/// Whether `verb` is one this applet has.
fn known_verb(verb: &[u8]) -> bool {
    verb == b"status"
        || verb == b"get"
        || verb == b"describe"
        || verb == b"create"
        || verb == b"apply"
        || verb == b"delete"
        || verb == b"scale"
        || verb == b"pause"
        || verb == b"resume"
        || verb == b"rollout"
        || verb == b"watch"
        || verb == b"logs"
        || verb == b"exec"
        || verb == b"diagnostics"
        || verb == b"policy"
        || verb == b"volume"
        || verb == b"config"
        || verb == b"bundle"
        || verb == b"restore"
        || verb == b"ca"
        || verb == b"token"
        || verb == b"join"
        || verb == b"install"
        || verb == b"uninstall"
        || verb == b"help"
}

/// The verbs that need the node's graph running: they ask a node to do
/// something (mint a token, run a command, hand over its output, trade a
/// join secret), which a stopped node's replica cannot.
fn needs_running_node(verb: &[u8]) -> bool {
    verb == b"join" || verb == b"token" || verb == b"logs" || verb == b"exec"
}

/// What a run answers before it reaches the store, if anything: `help`
/// (or no verb), an unknown verb, a flag missing its value, and a verb the
/// run's mode does not serve. Offline, `join`, `token`, `logs` and `exec`
/// are refused; online, every verb is, until the applet's graph carries a
/// client that can reach a node's API under its kubeconfig's authority.
fn before_store(s: &State, verb: &[u8], argc: usize, out: &mut [u8]) -> Option<(usize, i32)> {
    if argc == 0 || verb == b"help" {
        return Some((cmd_help(out), 0));
    }
    if !known_verb(verb) {
        let mut p = append(out, 0, b"error: unknown command '");
        p = append(out, p, verb);
        p = append(out, p, b"' (try `help`)\n");
        return Some((p, 1));
    }
    if verb == b"install" || verb == b"uninstall" {
        return None;
    }
    if s.flag_missing != 0 {
        let p = if s.flag_missing == 2 {
            append(out, 0, b"error: --kubeconfig needs a file\n")
        } else {
            append(out, 0, b"error: --node needs <host>:<port>\n")
        };
        return Some((p, 1));
    }
    if s.offline == 0 {
        let mut p = append(out, 0, b"error: ");
        p = append(out, p, verb);
        p = append(
            out,
            p,
            b": this build cannot reach a node's API yet; run it with --offline in a stopped node's store directory\n",
        );
        return Some((p, 1));
    }
    if needs_running_node(verb) {
        let mut p = append(out, 0, b"error: ");
        p = append(out, p, verb);
        p = append(
            out,
            p,
            b" needs the node's graph running, and does not run --offline\n",
        );
        return Some((p, 1));
    }
    None
}

/// Whether the command only reads the store: its pass is run again whole
/// while a read is not yet answered, with no journal to outgrow.
fn reads_only(verb: &[u8], arec: &[u8], argv: &[(usize, usize); 16], argc: usize) -> bool {
    if verb == b"status"
        || verb == b"get"
        || verb == b"describe"
        || verb == b"diagnostics"
        || verb == b"policy"
        || verb == b"volume"
        || verb == b"config"
        || verb == b"ca"
    {
        return true;
    }
    if argc >= 2 {
        let action = &arec[argv[1].0..argv[1].1];
        if verb == b"bundle" && action == b"export" {
            return true;
        }
        if verb == b"rollout" && action == b"status" {
            return true;
        }
    }
    false
}

/// Split a NUL-separated argv record into slices (up to `MAXARGS`).
fn split_argv(rec: &[u8], out: &mut [(usize, usize); 16]) -> usize {
    let mut n = 0;
    let mut start = 0;
    let mut i = 0;
    while i <= rec.len() && n < out.len() {
        if i == rec.len() || rec[i] == 0 {
            if i > start {
                out[n] = (start, i);
                n += 1;
            }
            start = i + 1;
        }
        i += 1;
    }
    n
}

fluxor_rt::module_facts! { state: State, arena: ARENA_BYTES }

#[no_mangle]
#[link_section = ".text.module_new"]
pub extern "C" fn module_new(
    in_chan: i32,
    out_chan: i32,
    _ctrl_chan: i32,
    _params: *const u8,
    _params_len: usize,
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
        s.args_chan = in_chan; // input port 0 ← cli_in.args_out
        s.out_chan = out_chan; // output port 0 → cli_out.bytes_in
        s.exit_chan = -1; // output port 1 → cli_out.exit_in (resolved lazily)
        s.journal.init();
        s.argv_wait_from = 0;
        s.again = 0;
        s.store_ready = 0;
        s.store_wait_from = 0;
        s.done = 0;
        s.stream_mode = 0;
        s.stream_idlen = 0;
        s.stream_off = 0;
        s.stream_at = 0;
        s.stream_id = [0u8; 96];
        s.stdin_chan = -1; // input port 1 ← cli_in.stdin_out (resolved lazily)
        s.tty_pending_len = 0;
        s.tty_pending = [0u8; 512];
        s.watch_hash = WATCH_HASH_INIT;
        s.line = core::ptr::null_mut();
        s.line_len = 0;
        s.line_next = 0;
        s.line_no = 0;
        s.applied = 0;
        s.offline = 0;
        s.flag_missing = 0;
        s.argv_taken = 0;
        s.argv_len = 0;
        s.waiting = 0;
        s.export_mark.prefix = 0;
        s.export_mark.len = 0;
        s.members_chan = -1; // input port 2 ← consensus.partition_state (resolved lazily)
        s.members_len = 0;
        s.members_seen = 0;
        s.voters = 0;
        s.learners = 0;
        s.leader = 0xFF;
        s.members_wait_from = 0;
        0
    }
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    unsafe {
        if state.is_null() {
            return StepReturn::Done;
        }
        let s = &mut *(state as *mut State);
        if s.syscalls.is_null() {
            return StepReturn::Done;
        }
        s.again = 0;
        let r = step_body(s);
        if r == StepReturn::Continue {
            arm_wake(s);
        }
        r
    }
}

/// Arm the next step on the clock: the next pass for work left; a streaming
/// command's next read of the store; the end of the waits for argv, for
/// the store, for the store's members and for stdin's end. The argv record,
/// stdin and the members' records arriving, and the store answering what it
/// said "not yet" to, step the applet by themselves.
unsafe fn arm_wake(s: &State) {
    let sys = &*s.syscalls;
    let mut wake = Wake::new(dev_millis(sys));
    if s.again != 0 {
        wake.again();
    }
    if s.finishing == 0 {
        match s.stream_mode {
            0 => {}
            STREAM_BUNDLE_APPLY => {
                if s.waiting == 0 {
                    wake.at(s.stream_at.saturating_add(BUNDLE_IDLE_EOF_MS));
                }
            }
            _ => wake.within(STREAM_POLL_MS),
        }
    }
    if s.argv_taken == 0 && s.argv_wait_from != 0 {
        wake.at(s.argv_wait_from.saturating_add(ARGV_WAIT_MS));
    }
    if s.store_ready == 0 && s.store_wait_from != 0 {
        wake.at(s.store_wait_from.saturating_add(STORE_READY_WAIT_MS));
    }
    if s.members_wait_from != 0 && (s.members_seen == 0 || s.leader >= MEMBER_IDS) {
        wake.at(s.members_wait_from.saturating_add(MEMBERS_WAIT_MS));
    }
    wake.arm(sys);
}

/// One step of the applet.
unsafe fn step_body(s: &mut State) -> StepReturn {
    let sys = &*s.syscalls;
    if s.done != 0 {
        return StepReturn::Done;
    }
    if s.exit_chan < 0 {
        s.exit_chan = dev_channel_port(sys, PORT_OUTPUT, 1);
    }

    if s.stdin_chan < 0 {
        s.stdin_chan = dev_channel_port(sys, PORT_INPUT, 1);
    }
    if s.members_chan < 0 {
        s.members_chan = dev_channel_port(sys, PORT_INPUT, 2);
    }
    drain_members(s, sys);

    if s.finishing != 0 {
        return finish_step(s, sys);
    }

    // Persistent (multi-step) commands: once armed, each step advances the
    // stream — `logs -f` emits log bytes; `exec` polls; `exec -it` pumps a pty.
    if s.stream_mode != 0 {
        return match s.stream_mode {
            STREAM_EXEC_POLL => exec_poll_step(s, sys),
            STREAM_TTY => tty_step(s, sys),
            STREAM_TOKEN_POLL => token_poll_step(s, sys),
            STREAM_WATCH => watch_step(s, sys),
            STREAM_BUNDLE_APPLY => bundle_apply_step(s, sys),
            _ => stream_step(s, sys),
        };
    }

    // Read the argv record (one NUL-separated record from cli_in) and
    // take its flags out. Retry a bounded number of steps; an empty argv
    // (no `--`) never arrives, so we fall through to `help`.
    if s.argv_taken == 0 {
        let an = if s.args_chan >= 0 {
            (sys.channel_read)(s.args_chan, s.argv.as_mut_ptr(), s.argv.len())
        } else {
            0
        };
        if an <= 0 {
            let now = dev_millis(sys);
            if s.argv_wait_from == 0 {
                s.argv_wait_from = now.max(1);
            }
            if now.wrapping_sub(s.argv_wait_from) < ARGV_WAIT_MS {
                return StepReturn::Continue; // keep waiting for argv
            }
        }
        let alen = if an > 0 { an as usize } else { 0 };
        s.argv_len = take_flags(s, alen) as u32;
        s.argv_taken = 1;
    }
    let alen = (s.argv_len as usize).min(ARGV_BUF);
    // The argv stays in module state for the whole run and nothing
    // writes it once taken: read in place, never copied to the stack.
    let arec: &[u8] = core::slice::from_raw_parts(s.argv.as_ptr(), alen);
    let mut argv = [(0usize, 0usize); 16];
    let argc = split_argv(arec, &mut argv);
    let verb: &[u8] = if argc > 0 {
        &arec[argv[0].0..argv[0].1]
    } else {
        b""
    };
    let mut out = [0u8; OUT_BUF];

    if s.store_ready == 0 {
        // What is answered without the store: help, an unknown verb, a
        // flag missing its value, a verb this mode does not run.
        if let Some((olen, code)) = before_store(s, verb, argc, &mut out) {
            say(sys, s.out_chan, &out[..olen]);
            if s.exit_chan >= 0 {
                let c = code.to_le_bytes();
                let _ = (sys.channel_write)(s.exit_chan, c.as_ptr(), c.len());
            }
            s.done = 1;
            return StepReturn::Done;
        }
        // The store is this node's replica of the group's: until it
        // serves (what it imports imported, its view caught up with the
        // log) a read answers ask-again, which a one-shot command would
        // take for absent. A command runs once it answers, or says it
        // never did.
        let answers = store_answers(sys, &s.nag);
        if let Got::Refused(rc) = answers {
            return refused_exit(s, sys, rc);
        }
        if answers != Got::Found(()) {
            let now = dev_millis(sys);
            if s.store_wait_from == 0 {
                s.store_wait_from = now.max(1);
            }
            if now.wrapping_sub(s.store_wait_from) < STORE_READY_WAIT_MS {
                return StepReturn::Continue;
            }
            let m = b"error: the store did not come up (run in its state directory, the service stopped)\n";
            say(sys, s.out_chan, m);
            if s.exit_chan >= 0 {
                let c = 1i32.to_le_bytes();
                let _ = (sys.channel_write)(s.exit_chan, c.as_ptr(), c.len());
            }
            s.done = 1;
            return StepReturn::Done;
        }
        s.store_ready = 1;
    }

    // `diagnostics` reports the store's members: it waits (briefly) for
    // a consensus state that names the leader; one comes four times a
    // second.
    if verb == b"diagnostics"
        && (s.members_seen == 0 || s.leader >= MEMBER_IDS)
        && s.members_chan >= 0
    {
        let now = dev_millis(sys);
        if s.members_wait_from == 0 {
            s.members_wait_from = now.max(1);
        }
        if now.wrapping_sub(s.members_wait_from) < MEMBERS_WAIT_MS {
            return StepReturn::Continue;
        }
    }

    if s.waiting != 0 {
        s.journal.begin();
    } else {
        s.journal.reset();
    }
    // A verb that only reads asks the store directly, its pass run again
    // whole while a read is not yet answered; a verb that writes goes
    // through its journal: one that waits on a write the store has not
    // decided is served again from its argv.
    let readonly = reads_only(verb, arec, &argv, argc);
    let plain = Store::plain(sys, &s.nag);
    let served = Store::serving(sys, &mut s.journal);
    let st = if readonly { &plain } else { &served };

    let (olen, code): (usize, i32) = if argc == 0 {
        (cmd_help(&mut out), 0)
    } else {
        let (s0, e0) = argv[0];
        let sub = &arec[s0..e0];
        if sub == b"status" {
            (cmd_status(st, &mut out), 0)
        } else if sub == b"get" {
            if argc >= 3 {
                let (s1, e1) = argv[1];
                let (s2, e2) = argv[2];
                cmd_get_one(st, s.out_chan, &arec[s1..e1], &arec[s2..e2], &mut out)
            } else if argc >= 2 {
                let (s1, e1) = argv[1];
                cmd_get(st, &arec[s1..e1], &mut out)
            } else {
                (append(&mut out, 0, b"error: get needs a resource\n"), 1)
            }
        } else if sub == b"describe" {
            if argc >= 3 {
                let (s1, e1) = argv[1];
                let (s2, e2) = argv[2];
                cmd_describe(st, s.out_chan, &arec[s1..e1], &arec[s2..e2], &mut out)
            } else {
                (
                    append(&mut out, 0, b"error: describe needs <resource> <ns/name>\n"),
                    1,
                )
            }
        } else if sub == b"create" {
            if argc >= 4 {
                let (s1, e1) = argv[1];
                let (s2, e2) = argv[2];
                let (s3, e3) = argv[3];
                cmd_create(st, &arec[s1..e1], &arec[s2..e2], &arec[s3..e3], &mut out)
            } else {
                (
                    append(
                        &mut out,
                        0,
                        b"error: create needs <resource> <ns/name> <json>\n",
                    ),
                    1,
                )
            }
        } else if sub == b"apply" {
            if argc >= 4 {
                let (s1, e1) = argv[1];
                let (s2, e2) = argv[2];
                let (s3, e3) = argv[3];
                cmd_apply(st, &arec[s1..e1], &arec[s2..e2], &arec[s3..e3], &mut out)
            } else {
                (
                    append(
                        &mut out,
                        0,
                        b"error: apply needs <resource> <ns/name> <json>\n",
                    ),
                    1,
                )
            }
        } else if sub == b"delete" {
            if argc >= 3 {
                let (s1, e1) = argv[1];
                let (s2, e2) = argv[2];
                cmd_delete(st, &arec[s1..e1], &arec[s2..e2], &mut out)
            } else {
                (
                    append(&mut out, 0, b"error: delete needs <resource> <ns/name>\n"),
                    1,
                )
            }
        } else if sub == b"scale" {
            if argc >= 4 {
                let (s1, e1) = argv[1];
                let (s2, e2) = argv[2];
                let (s3, e3) = argv[3];
                cmd_scale(st, &arec[s1..e1], &arec[s2..e2], &arec[s3..e3], &mut out)
            } else {
                (
                    append(
                        &mut out,
                        0,
                        b"error: scale needs <resource> <ns/name> <replicas>\n",
                    ),
                    1,
                )
            }
        } else if sub == b"pause" || sub == b"resume" {
            if argc >= 2 {
                let (s1, e1) = argv[1];
                cmd_pause(st, &arec[s1..e1], sub == b"pause", &mut out)
            } else {
                (
                    append(
                        &mut out,
                        0,
                        b"error: pause/resume needs <ns/name> or <sandbox id>\n",
                    ),
                    1,
                )
            }
        } else if sub == b"logs" {
            // logs [-f] <id>
            let follow = argc >= 2 && &arec[argv[1].0..argv[1].1] == b"-f";
            let id_idx = if follow { 2 } else { 1 };
            if argc > id_idx {
                let (is, ie) = argv[id_idx];
                let id = &arec[is..ie];
                if follow {
                    // Arm streaming — stream_step emits from the next step on.
                    let n = id.len().min(s.stream_id.len());
                    s.stream_id[..n].copy_from_slice(&id[..n]);
                    s.stream_idlen = n as u8;
                    s.stream_off = 0;
                    s.stream_at = dev_millis(sys);
                    s.stream_mode = STREAM_LOGS_FOLLOW;
                    (0usize, 0i32)
                } else {
                    cmd_logs(st, id, &mut out)
                }
            } else {
                (append(&mut out, 0, b"error: logs needs [-f] <id>\n"), 1)
            }
        } else if sub == b"exec" {
            // exec [-it|-i|-t] <id> [--] <command...>
            let mut ai = 1;
            let mut interactive = false;
            if ai < argc {
                let a1 = &arec[argv[ai].0..argv[ai].1];
                if a1.first() == Some(&b'-') {
                    interactive = a1.iter().any(|&c| c == b't' || c == b'i');
                    ai += 1;
                }
            }
            if ai >= argc {
                (
                    append(&mut out, 0, b"error: exec needs <id> [--] <command>\n"),
                    1,
                )
            } else {
                let (is, ie) = argv[ai];
                let id = &arec[is..ie];
                let mut ti = ai + 1;
                if ti < argc && &arec[argv[ti].0..argv[ti].1] == b"--" {
                    ti += 1;
                }
                if ti >= argc {
                    (append(&mut out, 0, b"error: exec needs a command\n"), 1)
                } else {
                    // Assemble the space-joined command line.
                    let mut cbuf = [0u8; MAX_VALUE];
                    let mut cl = 0usize;
                    let mut first = true;
                    for &(s2, e2) in &argv[ti..argc] {
                        if !first && cl < cbuf.len() {
                            cbuf[cl] = b' ';
                            cl += 1;
                        }
                        first = false;
                        let tok = &arec[s2..e2];
                        if cl + tok.len() > cbuf.len() {
                            break;
                        }
                        cbuf[cl..cl + tok.len()].copy_from_slice(tok);
                        cl += tok.len();
                    }
                    if interactive {
                        // Open a PTY session and stream it (tty_step drives it).
                        let mut ctl = [0u8; MAX_VALUE];
                        let mut cp = append(&mut ctl, 0, b"open;cmd=");
                        cp = append(&mut ctl, cp, &cbuf[..cl]);
                        let mut ckey = [0u8; MAX_KEY];
                        let ckl = build_tty_key(id, b"ctl", &mut ckey);
                        if ckl == 0 {
                            (append(&mut out, 0, b"error: name too long\n"), 1)
                        } else if done(put_value(st, &ckey[..ckl], &ctl[..cp])) {
                            let n = id.len().min(s.stream_id.len());
                            s.stream_id[..n].copy_from_slice(&id[..n]);
                            s.stream_idlen = n as u8;
                            s.stream_off = 0;
                            s.stream_at = dev_millis(sys);
                            s.tty_pending_len = 0;
                            s.stream_mode = STREAM_TTY;
                            (0usize, 0i32)
                        } else {
                            (append(&mut out, 0, b"error: tty open write failed\n"), 1)
                        }
                    } else {
                        let mut rkey = [0u8; MAX_KEY];
                        let rl = build_exec_key(EXEC_REQ_PREFIX, id, &mut rkey);
                        if rl == 0 {
                            (append(&mut out, 0, b"error: name too long\n"), 1)
                        } else if done(put_value(st, &rkey[..rl], &cbuf[..cl])) {
                            // Arm exec-poll mode; exec_poll_step drives the rest.
                            let n = id.len().min(s.stream_id.len());
                            s.stream_id[..n].copy_from_slice(&id[..n]);
                            s.stream_idlen = n as u8;
                            s.stream_at = dev_millis(sys);
                            s.stream_mode = STREAM_EXEC_POLL;
                            (0usize, 0i32)
                        } else {
                            (
                                append(&mut out, 0, b"error: exec request write failed\n"),
                                1,
                            )
                        }
                    }
                }
            }
        } else if sub == b"bundle" {
            // bundle export | bundle apply (stdin)
            let action = if argc >= 2 {
                &arec[argv[1].0..argv[1].1]
            } else {
                b"".as_slice()
            };
            if action == b"export" {
                cmd_export(s, st);
                (0usize, 0i32)
            } else if action == b"apply" {
                s.stream_at = dev_millis(sys);
                s.line_len = 0;
                s.line_no = 0;
                s.applied = 0;
                s.stream_mode = STREAM_BUNDLE_APPLY;
                (0usize, 0i32)
            } else {
                (append(&mut out, 0, b"usage: bundle export|apply\n"), 1)
            }
        } else if sub == b"restore" {
            // restore = apply a bundle (from `bundle export`) on stdin.
            s.stream_at = dev_millis(sys);
            s.line_len = 0;
            s.line_no = 0;
            s.applied = 0;
            s.stream_mode = STREAM_BUNDLE_APPLY;
            (0usize, 0i32)
        } else if sub == b"watch" {
            // watch <resource>  (stream a resource's listing on change)
            if argc >= 2 {
                let (s1, e1) = argv[1];
                let res = &arec[s1..e1];
                let n = res.len().min(s.stream_id.len());
                s.stream_id[..n].copy_from_slice(&res[..n]);
                s.stream_idlen = n as u8;
                s.stream_at = dev_millis(sys);
                s.watch_hash = WATCH_HASH_INIT;
                s.stream_mode = STREAM_WATCH;
                (0usize, 0i32)
            } else {
                (append(&mut out, 0, b"error: watch needs a resource\n"), 1)
            }
        } else if sub == b"rollout" {
            // rollout status <ns/name> | rollout undo <ns/name>
            if argc >= 3 {
                let action = &arec[argv[1].0..argv[1].1];
                let (s2, e2) = argv[2];
                let subpath = &arec[s2..e2];
                if action == b"status" {
                    cmd_rollout_status(st, subpath, &mut out)
                } else if action == b"undo" {
                    cmd_rollout_undo(st, subpath, &mut out)
                } else {
                    (
                        append(&mut out, 0, b"usage: rollout status|undo <ns/name>\n"),
                        1,
                    )
                }
            } else {
                (
                    append(&mut out, 0, b"usage: rollout status|undo <ns/name>\n"),
                    1,
                )
            }
        } else if sub == b"diagnostics" {
            (cmd_diagnostics(s, st, &mut out), 0)
        } else if sub == b"policy" {
            (cmd_policy(st, &mut out), 0)
        } else if sub == b"volume" {
            (cmd_volume(st, &mut out), 0)
        } else if sub == b"config" {
            (cmd_config(&mut out), 0)
        } else if sub == b"install" || sub == b"uninstall" {
            (
                    append(
                        &mut out,
                        0,
                        b"nanocloud is fluxor-native and installs as a Debian package:\n\
                          \x20 install:   apt install nanocloud   (control plane = the `nanocloud` systemd unit,\n\
                          \x20                                     `fluxor run controlplane.yaml`; CLI = `fluxor exec nanocloud`)\n\
                          \x20 uninstall: apt remove nanocloud\n",
                    ),
                    0,
                )
        } else if sub == b"ca" {
            cmd_ca(st, &mut out)
        } else if sub == b"token" {
            // token <serviceaccount> [<namespace>]
            if argc >= 2 {
                let (s1, e1) = argv[1];
                let sa = &arec[s1..e1];
                let ns: &[u8] = if argc >= 3 {
                    let (s2, e2) = argv[2];
                    &arec[s2..e2]
                } else {
                    b"default"
                };
                let mut req = [0u8; MAX_VALUE];
                let mut rp = append(&mut req, 0, b"ns=");
                rp = append(&mut req, rp, ns);
                rp = append(&mut req, rp, b";sa=");
                rp = append(&mut req, rp, sa);
                if done(put_value(st, TOKEN_REQ_KEY, &req[..rp])) {
                    s.stream_at = dev_millis(sys);
                    s.stream_mode = STREAM_TOKEN_POLL;
                    (0usize, 0i32)
                } else {
                    (
                        append(&mut out, 0, b"error: token request write failed\n"),
                        1,
                    )
                }
            } else {
                (
                    append(
                        &mut out,
                        0,
                        b"error: token needs <serviceaccount> [<namespace>]\n",
                    ),
                    1,
                )
            }
        } else if sub == b"help" {
            (cmd_help(&mut out), 0)
        } else {
            let mut p = append(&mut out, 0, b"error: unknown command '");
            p = append(&mut out, p, sub);
            p = append(&mut out, p, b"' (try `help`)\n");
            (p, 1)
        }
    };

    if readonly {
        if plain.waiting() {
            // A read not yet answered: nothing is concluded, and the
            // command is served again next step.
            s.waiting = 1;
            s.stream_mode = 0;
            return StepReturn::Continue;
        }
        if let Some(rc) = plain.refusal() {
            return refused_exit(s, sys, rc);
        }
    }
    if s.journal.held() {
        // A write of this command is undecided: nothing is answered, and
        // the command is served again next step.
        s.waiting = 1;
        s.stream_mode = 0;
        return StepReturn::Continue;
    }
    s.waiting = 0;
    if let Some(rc) = s.journal.refusal() {
        return refused_exit(s, sys, rc);
    }
    if s.journal.broken {
        // The command made more store calls than its journal records:
        // what it would answer is not the store's, so it fails.
        say(
            sys,
            s.out_chan,
            b"error: the command outgrew its journal - it FAILED\n",
        );
        if s.exit_chan >= 0 {
            let c = 1i32.to_le_bytes();
            let _ = (sys.channel_write)(s.exit_chan, c.as_ptr(), c.len());
        }
        s.done = 1;
        return StepReturn::Done;
    }

    // `logs -f` armed streaming instead of a one-shot answer: don't finalize
    // (no exit latch / Done yet) — subsequent steps stream via stream_step.
    if s.stream_mode != 0 {
        return StepReturn::Continue;
    }

    if s.out_chan >= 0 && olen > 0 {
        say(sys, s.out_chan, &out[..olen]);
    }
    if s.exit_chan >= 0 {
        let c = code.to_le_bytes();
        let _ = (sys.channel_write)(s.exit_chan, c.as_ptr(), c.len());
    }
    s.done = 1;
    StepReturn::Done
}

fluxor_rt::wasm_entry!();
