// The per-volume node graph a graph host stages as a workload (fluxor
// `workload` CREATE, fmod-graph source): the composed graph and its modules'
// parameters, built at run time from one volume's facts.
//
//   nbd_serve.blocks  <- crypt_block.blocks
//   crypt_block.lower <- loam_volume.blocks
//   loam_volume admin plane <-> tls clear <-> network (loam's admin_gate)
//   nbd_serve net     <-> network
//   crypt_block recipient, status -> the host; the host -> crypt_block shares
//   key_vault: the vault tls deposits the node's identity key in (unsealed,
//   nothing persisted: the key is handed over again at every attach)
//
// Two network lanes (`Lane` keys, served by the node's `linux_net`) and three
// lanes of the host's own (`Caller` keys): the kernel opens every channel,
// and the host reads its lanes back, one per key, with `workload::LANE`.
//
// Linux only: `loam_volume` and `crypt_block` borrow lent buffers and
// `key_vault` holds a conditional grant, so none may run inside a gated
// metal workload, which refuses the CREATE (`DENIED`).
//
// The graph is composed by Fluxor's composer (`fluxor_contracts::graph::plan`:
// fans, mailbox groups, rings, stepping order) and encoded by its one codec
// (`fluxor_contracts::graph`), as `fluxor build` composes a workload. Module
// parameters are the params TLV (`fluxor_contracts::params_tlv`), with
// `tls`'s credentials in the extended entries after the end marker, as the
// config builder lays them.

use fluxor_contracts::core_map;
use fluxor_contracts::graph::plan::{self, PlanModule, PlanPort, RingPlatform};
use fluxor_contracts::graph::{
    self as cgraph, EdgeClass, EdgeRecord, Endpoint, FaultPolicy, GraphSpec, ModuleRecord,
};
pub use fluxor_contracts::params_tlv;

/// Module positions in the graph.
pub const M_TLS: u16 = 0;
pub const M_VOLUME: u16 = 1;
pub const M_CRYPT: u16 = 2;
pub const M_NBD: u16 = 3;
pub const M_VAULT: u16 = 4;
const MODULES: usize = 5;

/// Network lanes: the Loam admin connection, and the NBD listener.
pub const NET_LOAM: u8 = 0;
pub const NET_NBD: u8 = 1;
/// The node module that serves the network lanes: `linux_net`.
const LANE_TARGET: u32 = cgraph::name_hash(b"linux_net");
/// `key_vault`'s `seal`: none (records kept readable; nothing persists here).
const SEAL_NONE: u8 = 1;
/// The params tag of an instance's heap cap (`heap.arena_bytes`, u32 LE),
/// which the kernel reads before it sizes the module's heap.
const HEAP_CAP_TAG: u8 = 0xEF;
/// The params tag saying the module uses its heap whole (`heap.raw_arena`,
/// one byte): the kernel commits the cap at instantiation.
const HEAP_RAW_ARENA_TAG: u8 = 0xEE;
/// `key_vault`'s heap at its default params, as its `[capacities]
/// heap_per_param` sizes it: the base, 8 slots of 176 bytes, 8 persisted
/// records of 200, 2 sign jobs of 448 and 32 anti-replay ids of 16. Its type
/// declares only the base, so a graph that gives no cap is refused; it uses
/// its heap whole (`raw_arena`), as `fluxor build` marks it.
const VAULT_HEAP: u32 = 256 + 8 * 176 + 8 * 200 + 2 * 448 + 32 * 16;
/// The host's lanes: crypt_block's recipient announcement and status record
/// to the host, and the host's share sets and control records to
/// crypt_block's `shares` input.
pub const CALLER_RECIPIENT: u8 = 0;
pub const CALLER_STATUS: u8 = 1;
pub const CALLER_SHARES: u8 = 2;

/// One volume's node graph.
pub struct VolumeGraph<'a> {
    /// The workload's identity: its owner in the node's graph.
    pub owner_uid: [u8; 16],
    /// Admitted module-state bytes (0 = unlimited).
    pub state_cap: u32,
    /// Loam: the admin gate's `host:port` to dial, the capability chains
    /// (the text of the node's capability file, one per line) the volume
    /// presents to it — handed over, since a workload reads none of the
    /// node's files — the name its certificate must carry
    /// (empty to check the dialled host), the trust anchors (DER), and the
    /// node's certificate and key (DER; the key PKCS#8). The gate binds the
    /// writer lease to this certificate, so the node's lease ops run under
    /// the same one.
    pub loam_authority: &'a [u8],
    pub capability: &'a [u8],
    pub verify_hostname: &'a [u8],
    pub trust_der: &'a [u8],
    pub cert_der: &'a [u8],
    pub key_der: &'a [u8],
    /// Accept certificates without a trusted clock.
    pub clock_unchecked: bool,
    /// The volume: its namespace root and path, the attach flow's lease
    /// holder (32 hex digits, empty for none) and fence (0 for none), and
    /// the lease's time to live.
    pub root: &'a [u8],
    pub path: &'a [u8],
    pub holder_hex: &'a [u8],
    pub fence: u64,
    pub lease_ttl_ms: u32,
    /// Lay a new container on a volume that holds none.
    pub format: bool,
    /// The published device's block size, crypt_block's unit and journal.
    pub block_size: u32,
    pub unit_size: u32,
    pub journal_units: u32,
    /// The NBD listener's port and export name (empty accepts any).
    pub nbd_port: u16,
    pub export: &'a [u8],
}

/// A cursor over a fixed buffer that reports overflow instead of panicking.
pub struct Out<'b> {
    pub buf: &'b mut [u8],
    pub n: usize,
    pub ok: bool,
}

impl<'b> Out<'b> {
    pub fn new(buf: &'b mut [u8]) -> Self {
        Out {
            buf,
            n: 0,
            ok: true,
        }
    }
    pub fn put(&mut self, b: &[u8]) {
        if !self.ok || self.n + b.len() > self.buf.len() {
            self.ok = false;
            return;
        }
        self.buf[self.n..self.n + b.len()].copy_from_slice(b);
        self.n += b.len();
    }
    pub fn u8(&mut self, v: u8) {
        self.put(&[v]);
    }
}

/// The most basic entries one module's params carry.
const MAX_BASIC: usize = 8;

/// A basic entry's value: borrowed bytes, or a little-endian scalar of up to
/// four bytes.
#[derive(Clone, Copy)]
pub enum Value<'v> {
    Bytes(&'v [u8]),
    Scalar([u8; 4], usize),
}

/// A basic entry as `params_tlv::merge_overrides` takes it.
fn entry_bytes<'a>(e: &'a (u8, Value<'_>)) -> (u8, &'a [u8]) {
    match &e.1 {
        Value::Bytes(b) => (e.0, b),
        Value::Scalar(a, n) => (e.0, &a[..*n]),
    }
}

/// One module's params blob (`fluxor_contracts::params_tlv`): the basic
/// entries, which `end` lays into an empty blob with
/// `params_tlv::merge_overrides` (header, entries, end marker), then the
/// extended entries `[tag][0x00][len BE]` that only a module scanning past
/// the end reads.
struct Params<'b, 'c, 'v> {
    o: &'c mut Out<'b>,
    basic: [(u8, Value<'v>); MAX_BASIC],
    n: usize,
}

impl<'b, 'c, 'v> Params<'b, 'c, 'v> {
    pub fn begin(o: &'c mut Out<'b>) -> Self {
        Params {
            o,
            basic: [(0, Value::Bytes(&[])); MAX_BASIC],
            n: 0,
        }
    }
    pub fn push(&mut self, tag: u8, v: Value<'v>) {
        if self.n == MAX_BASIC {
            self.o.ok = false;
            return;
        }
        self.basic[self.n] = (tag, v);
        self.n += 1;
    }
    pub fn entry(&mut self, tag: u8, v: &'v [u8]) {
        self.push(tag, Value::Bytes(v));
    }
    pub fn u8(&mut self, tag: u8, v: u8) {
        self.push(tag, Value::Scalar([v, 0, 0, 0], 1));
    }
    pub fn u16(&mut self, tag: u8, v: u16) {
        let b = v.to_le_bytes();
        self.push(tag, Value::Scalar([b[0], b[1], 0, 0], 2));
    }
    pub fn u32(&mut self, tag: u8, v: u32) {
        self.push(tag, Value::Scalar(v.to_le_bytes(), 4));
    }
    /// Lay the header, the basic entries and the end marker. An entry the
    /// buffer has no room for, or one over 255 bytes, fails the write.
    pub fn end(&mut self) {
        if !self.o.ok {
            return;
        }
        let at = self.o.n;
        // `get`, not a range index: a range index carries a panic location,
        // which lands in `.data.rel.ro` as an absolute pointer, and a module
        // is loaded at an arbitrary address with no relocation applied.
        let (Some(basic), Some(buf)) = (self.basic.get(..self.n), self.o.buf.get_mut(at..)) else {
            self.o.ok = false;
            return;
        };
        let entries = basic.iter().map(entry_bytes);
        let m = params_tlv::merge_overrides(buf, 0, entries);
        if m.dropped != 0 || m.len < 4 {
            self.o.ok = false;
            return;
        }
        self.o.n = at + m.len;
    }
    pub fn ext(&mut self, tag: u8, v: &[u8]) {
        if v.is_empty() {
            return;
        }
        if v.len() > u16::MAX as usize {
            self.o.ok = false;
            return;
        }
        self.o.u8(tag);
        self.o.u8(0);
        self.o.put(&(v.len() as u16).to_be_bytes());
        self.o.put(v);
    }
}

/// Decimal digits of `v`.
pub fn decimal(v: u64, out: &mut [u8; 20]) -> usize {
    let mut tmp = [0u8; 20];
    let mut i = tmp.len();
    let mut u = v;
    loop {
        i -= 1;
        tmp[i] = b'0' + (u % 10) as u8;
        u /= 10;
        if u == 0 {
            break;
        }
    }
    let n = tmp.len() - i;
    out[..n].copy_from_slice(&tmp[i..]);
    n
}

/// Each module's params, written one after another into a buffer: where
/// each one starts and ends.
fn write_params(g: &VolumeGraph<'_>, buf: &mut [u8]) -> Option<[(usize, usize); MODULES]> {
    let mut o = Out::new(buf);
    let mut at = [(0usize, 0usize); MODULES];

    at[M_TLS as usize].0 = o.n;
    {
        let mut p = Params::begin(&mut o);
        p.u8(1, 0); // mode: client
        p.u8(11, 2); // peer_auth: ca_dns
        p.u8(12, u8::from(g.clock_unchecked));
        if !g.verify_hostname.is_empty() {
            p.entry(24, g.verify_hostname); // verify_hostname
        }
        p.end();
        p.ext(10, g.cert_der);
        p.ext(11, g.key_der);
        p.ext(12, g.trust_der);
    }
    at[M_TLS as usize].1 = o.n;

    at[M_VOLUME as usize].0 = o.n;
    {
        let mut fence = [0u8; 20];
        let fence_len = decimal(g.fence, &mut fence);
        let mut p = Params::begin(&mut o);
        p.entry(1, g.root);
        p.entry(2, g.path);
        p.u32(3, g.lease_ttl_ms);
        p.u32(4, g.block_size);
        if !g.holder_hex.is_empty() {
            p.entry(5, g.holder_hex);
        }
        if g.fence != 0 {
            p.entry(6, &fence[..fence_len]);
        }
        p.entry(8, g.loam_authority);
        p.end();
        p.ext(20, g.capability); // capability_chains
    }
    at[M_VOLUME as usize].1 = o.n;

    at[M_CRYPT as usize].0 = o.n;
    {
        let mut p = Params::begin(&mut o);
        p.u8(2, u8::from(g.format));
        p.u32(3, g.block_size);
        p.u32(4, g.unit_size);
        p.u32(5, g.journal_units);
        p.u8(6, 1); // attach: the master comes from a share set
        p.end();
    }
    at[M_CRYPT as usize].1 = o.n;

    at[M_NBD as usize].0 = o.n;
    {
        let mut p = Params::begin(&mut o);
        p.u16(1, g.nbd_port);
        if !g.export.is_empty() {
            p.entry(2, g.export);
        }
        p.end();
    }
    at[M_NBD as usize].1 = o.n;

    at[M_VAULT as usize].0 = o.n;
    {
        let mut p = Params::begin(&mut o);
        p.u8(6, SEAL_NONE); // seal
        p.u32(HEAP_CAP_TAG, VAULT_HEAP);
        p.u8(HEAP_RAW_ARENA_TAG, 1);
        p.end();
    }
    at[M_VAULT as usize].1 = o.n;

    if o.ok {
        Some(at)
    } else {
        None
    }
}

/// `loam_volume`'s admin ports, which `tls`'s clear side does not size.
const ADMIN_BYTES: u32 = 131072;
/// `crypt_block`'s control input: a share set and the records after it.
const CONTROL_BYTES: u32 = 1024;

/// The declared edges.
const EDGES: usize = 11;

/// The ports each module's manifest declares that the graph wires, as the
/// composer reads them (aarch64, the volume host's target). None carries
/// mailbox records: every content type here is streamed and no port is
/// declared framed, so every edge is a ring.
pub const fn port(direction: u8, index: u8, buffer_size: u32, max_record: u32) -> PlanPort {
    PlanPort {
        direction,
        index,
        buffer_size,
        max_record,
        mailbox: false,
    }
}
const TLS_PORTS: [PlanPort; 4] = [
    port(plan::DIR_IN, 0, 0, 0),         // cipher_in
    port(plan::DIR_IN, 1, 0, 0),         // clear_in
    port(plan::DIR_OUT, 0, 16384, 8195), // cipher_out
    port(plan::DIR_OUT, 1, 0, 1483),     // clear_out
];
const VOLUME_PORTS: [PlanPort; 3] = [
    port(plan::DIR_IN, 0, ADMIN_BYTES, 0),  // admin_in
    port(plan::DIR_OUT, 0, 0, 0),           // blocks
    port(plan::DIR_OUT, 1, ADMIN_BYTES, 0), // admin_out
];
const CRYPT_PORTS: [PlanPort; 5] = [
    port(plan::DIR_IN, 0, 0, 0),               // lower
    port(plan::DIR_OUT, 0, 0, 0),              // blocks
    port(plan::DIR_OUT, 1, 128, 0),            // recipient
    port(plan::DIR_OUT, 2, 128, 0),            // status
    port(plan::DIR_CTRL, 0, CONTROL_BYTES, 0), // shares
];
const NBD_PORTS: [PlanPort; 3] = [
    port(plan::DIR_IN, 0, 0, 0),         // blocks
    port(plan::DIR_IN, 1, 65536, 0),     // net_in
    port(plan::DIR_OUT, 0, 65536, 4101), // net_out
];
/// The vault's `blocks` input is left unwired: nothing persists.
const VAULT_PORTS: [PlanPort; 0] = [];

/// The kernel's mailbox groups: the span every kernel has, whatever its
/// edge capacity.
const BUFFER_GROUPS: usize = fluxor_contracts::ring_size::buffer_groups(0);

fn edge(from: Endpoint, from_port: u8, to: Endpoint, to_port: u8, buffer_bytes: u32) -> EdgeRecord {
    EdgeRecord {
        from,
        from_port,
        to,
        to_port,
        to_ctrl: false,
        class: EdgeClass::Local,
        buffer_group: 0,
        rate_class: 0,
        retains_send: false,
        buffer_bytes,
        // Every write wakes the consumer: no member's input port declares a
        // wake threshold, and every edge here is rate class control.
        wake_bytes: 1,
        latency_us: 0,
    }
}

/// Bytes of params scratch [`encode`] needs at most, for credentials of
/// `cred_bytes` together and capability text of `capability_bytes`.
pub const fn params_room(cred_bytes: usize, capability_bytes: usize) -> usize {
    // Five TLV heads and end markers, a 255-byte string entry each for the
    // hostname, root, path, holder, fence, authority and export, the scalar
    // entries, and the extended entries' heads.
    5 * 6 + 7 * 257 + 128 + 4 * 4 + cred_bytes + capability_bytes
}

/// Compose `g` and encode it into `out`, its params laid out in `scratch`
/// first; the graph's length, or `None` when it does not fit, a value is out
/// of range (a parameter over 255 bytes, a credential over 64 KiB) or the
/// composer refuses it.
pub fn encode(g: &VolumeGraph<'_>, scratch: &mut [u8], out: &mut [u8]) -> Option<usize> {
    let at = write_params(g, scratch)?;
    let params = |m: u16| &scratch[at[m as usize].0..at[m as usize].1];

    let new = Endpoint::New;
    let lane = |key: u8| Endpoint::Lane {
        key,
        target: LANE_TARGET,
    };
    let mut edges = [EdgeRecord::default(); EDGES];
    // tls: cipher_in in0, clear_in in1; cipher_out out0, clear_out out1.
    edges[0] = edge(new(M_TLS), 0, lane(NET_LOAM), 0, 0);
    edges[1] = edge(lane(NET_LOAM), 0, new(M_TLS), 0, 0);
    // loam_volume: admin_in in0; blocks out0, admin_out out1 — net_proto
    // to and from tls's clear side.
    edges[2] = edge(new(M_TLS), 1, new(M_VOLUME), 0, ADMIN_BYTES);
    edges[3] = edge(new(M_VOLUME), 1, new(M_TLS), 1, ADMIN_BYTES);
    // crypt_block: lower in0, shares ctrl0; blocks out0, recipient out1,
    // status out2.
    edges[4] = edge(new(M_VOLUME), 0, new(M_CRYPT), 0, 0);
    edges[5] = edge(new(M_CRYPT), 1, Endpoint::Caller(CALLER_RECIPIENT), 0, 0);
    edges[6] = edge(new(M_CRYPT), 2, Endpoint::Caller(CALLER_STATUS), 0, 0);
    edges[7] = EdgeRecord {
        to_ctrl: true,
        ..edge(
            Endpoint::Caller(CALLER_SHARES),
            0,
            new(M_CRYPT),
            0,
            CONTROL_BYTES,
        )
    };
    // nbd_serve: blocks in0, net_in in1; net_out out0.
    edges[8] = edge(new(M_CRYPT), 0, new(M_NBD), 0, 0);
    edges[9] = edge(new(M_NBD), 0, lane(NET_NBD), 0, 0);
    edges[10] = edge(lane(NET_NBD), 0, new(M_NBD), 1, 0);

    let module = |ports: &'static [PlanPort]| PlanModule {
        ports,
        mailbox_safe: false,
        multi_inbound: false,
        multi_outbound: false,
        domain: 0,
    };
    let mods = [
        module(&TLS_PORTS),
        module(&VOLUME_PORTS),
        module(&CRYPT_PORTS),
        module(&NBD_PORTS),
        module(&VAULT_PORTS),
    ];
    // No port carries more than one edge, so the composer inserts no fan; a
    // fan would need room this graph does not give it, and is refused.
    let counts = plan::fan_pass(&mods, &mut edges, EDGES, &mut [], BUFFER_GROUPS).ok()?;
    if counts.fans != 0 || counts.edges != EDGES {
        return None;
    }
    plan::record_mailboxes(&mods, &mut edges, BUFFER_GROUPS).ok()?;
    let platform = RingPlatform {
        buffer_groups: BUFFER_GROUPS,
        // Every domain on core 0: this subgraph is single-core, so no edge
        // crosses cores and none is split into producer/consumer halves
        // joined by a pump.
        domain_cores: [0u8; core_map::DOMAINS],
    };
    plan::rings(&mods, &[], &edges, EDGES, platform, |_| {}).ok()?;
    // The admin plane is a deliberate cycle: tls's clear side feeds
    // loam_volume, whose answers feed tls back.
    let mut order = [0u16; MODULES];
    let mut indeg = [0u16; MODULES];
    plan::order(MODULES, &edges, true, &mut order, &mut indeg).ok()?;

    let record = |m: u16, name: &[u8]| ModuleRecord {
        name_hash: cgraph::name_hash(name),
        domain: 0,
        pre_pass: false,
        // Every member is a loaded module; none is realised by a host provider.
        host_provider: false,
        // The node's default step budget: a volume's modules run within it.
        step_deadline_us: 0,
        burst_us: 0,
        fault_policy: FaultPolicy::Skip,
        // No member declares a cadence or asks to be stepped every pass: each
        // is stepped when its inputs, providers or windows wake it.
        cadence_earliest_ms: 0,
        cadence_latest_ms: 0,
        every_pass: false,
        params: params(m),
    };
    let modules = [
        record(M_TLS, b"tls"),
        record(M_VOLUME, b"loam_volume"),
        record(M_CRYPT, b"crypt_block"),
        record(M_NBD, b"nbd_serve"),
        record(M_VAULT, b"key_vault"),
    ];
    let spec = GraphSpec {
        creator_authority: false,
        owner_uid: g.owner_uid,
        state_cap: g.state_cap,
        buffer_cap: 0,
        order: &order,
        modules: &modules,
        edges: &edges,
    };
    cgraph::encode_into(&spec, out).ok()
}
