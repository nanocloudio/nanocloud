#!/usr/bin/env python3
"""A graph-backed Pod's subgraph, composed and encoded off-node.

A graph-backed Pod names a subgraph the node realises as modules of its own
image (fluxor's `workload` contract, `SOURCE_FMOD_GRAPH`). The node reads the
blob from `/graphs/<name>` (`spec.flxa`) as hex; this writes it as the
composed graph the kernel admits, in the layout fluxor's one codec
(`fluxor_contracts::graph`) defines, every field little-endian:

    header  magic "FLXG" (4)  flags u16 = 0  module_count u16  edge_count u16
            0 u16  owner_uid (16, zero: the kernel copies the CREATE header's
            identity in)  state_cap u32 = 0  buffer_cap u32 = 0
    order   u16 per module, the stepping order; zero pad to 4
    module  entry_len u32 (28 + params)  flags u8 = 0  domain u8 = 0
            fault_policy u8 = 0  0  name_hash u32 (FNV-1a of the type name)
            step_deadline_us u32  burst_us u32  (zeros: the node's default
            budget, skip)  cadence_earliest_ms u32  cadence_latest_ms u32
            (zeros: no static window; the module is stepped when what it
            waits on changes)  params (the SDK TLV: FE 01 [len LE16]
            [tag len value]... FF 00 [extended entries])  zero pad to 4
    edge    from_kind u8  from_port u8  from_idx u16  to_kind u8  to_port u8
            to_idx u16  class u8 = 0  buffer_group u8 = 0  rate_class u8 = 0
            flags u8 (0x04: the consumer's control input)  buffer_bytes u32
            lane_target u32 (the FNV-1a of the type serving the edge's lane
            end, 0 when it has none)  wake_bytes u32 = 1  latency_us u32 = 0
            (every write wakes the consumer)

The composition is fluxor's (`fluxor_contracts::graph::plan`) for the graphs
this writes: no port carries more than one edge (no fan) and none carries
records (no mailbox group); a graph that needs either is `fluxor build
--emit=workload`'s, from its manifests. The stepping order is Kahn's,
breadth-first, over the edges between the graph's own modules; a graph with
a cycle is refused unless `--accept-cycles` is given, which steps the cycle's
members after the rest in declaration order. `tests/harness/tests/
flxa_encoder.rs` holds this to fluxor's codec and composer.

    flxa.py [--accept-cycles] <module>[:<tag>=<value>,...]... [--edge FROM TO BYTES]
        -> hex on stdout

A value is a u8 (`1=0`), a string (`1=s:nanocloud`), a u16 (`1=u16:10811`), a
u32 (`3=u32:30000`), or an extended entry past the end marker read from a file
(`10=f:cert.der` — `[tag][0x00][len BE][bytes]`, what `tls` takes its DER
credentials as). An edge endpoint is `kind:index:port` (kind 0 = a module of
this graph, 3 = a network lane, 4 = the caller's lane); a consumer port
`c<n>` is the module's control input n. A network lane is served by the
node's `linux_net`, or by the type named after `@` (`3:0:0@ip`, a metal
node's stack); an edge has at most one lane end.

A type resolves only against the module table packed into the image: list it
under the graph's `workload_modules:`.
"""
import struct
import sys

MAGIC = b"FLXG"
HEADER_LEN = 36
MODULE_HEAD_LEN = 28
EDGE_FLAG_TO_CTRL = 0x04
MAX_PORT_INDEX = 15
KIND_NEW = 0
KIND_LANE = 3
LANE_TARGET = "linux_net"


def name_hash(name: str) -> int:
    h = 0x811C9DC5
    for c in name.encode():
        h ^= c
        h = (h * 0x01000193) & 0xFFFFFFFF
    return h


def pad4(b: bytes) -> bytes:
    return b + bytes(-len(b) % 4)


def params_tlv(entries, ext=()) -> bytes:
    body = b"".join(bytes([tag, len(val)]) + val for tag, val in entries)
    tail = b"".join(bytes([tag, 0]) + struct.pack(">H", len(val)) + val for tag, val in ext)
    return b"\xfe\x01" + struct.pack("<H", len(body) + 2) + body + b"\xff\x00" + tail


def value(val: str):
    """(entry bytes, is_extended)"""
    if val.startswith("s:"):
        v = val[2:].encode()
    elif val.startswith("u32:"):
        v = struct.pack("<I", int(val[4:]))
    elif val.startswith("u16:"):
        v = struct.pack("<H", int(val[4:]))
    elif val.startswith("f:"):
        return open(val[2:], "rb").read(), True
    else:
        v = bytes([int(val) & 0xFF])
    if len(v) > 255:
        raise SystemExit(f"flxa: a parameter entry is at most 255 bytes ({val[:20]!r})")
    return v, False


def module(spec: str) -> bytes:
    name, _, rest = spec.partition(":")
    entries, ext = [], []
    if rest:
        for kv in rest.split(","):
            tag, _, val = kv.partition("=")
            v, is_ext = value(val)
            (ext if is_ext else entries).append((int(tag), v))
    p = params_tlv(entries, ext) if entries or ext else b""
    head = struct.pack("<IBBBxIIIII", MODULE_HEAD_LEN + len(p), 0, 0, 0, name_hash(name), 0, 0, 0, 0)
    return pad4(head + p)


def endpoint(s: str, consumer: bool):
    """(kind, index, port, ctrl, lane_target)"""
    s, _, target = s.partition("@")
    k, i, port = s.split(":")
    ctrl = port.startswith("c")
    if ctrl and not consumer:
        raise SystemExit(f"flxa: `{s}`: a control input is a consumer end")
    port = int(port[1:] if ctrl else port)
    if port > MAX_PORT_INDEX:
        raise SystemExit(f"flxa: `{s}`: port index past {MAX_PORT_INDEX}")
    kind = int(k)
    if target and kind != KIND_LANE:
        raise SystemExit(f"flxa: `{s}@{target}`: only a lane end names its target")
    lane = name_hash(target or LANE_TARGET) if kind == KIND_LANE else 0
    return kind, int(i), port, ctrl, lane


def order(n: int, edges, accept_cycles: bool):
    """Kahn's breadth-first order over the edges between the graph's modules,
    successors queued in edge order as their last inbound edge is taken."""
    inner = [(f[1], t[1]) for f, t, _ in edges if f[0] == KIND_NEW and t[0] == KIND_NEW]
    indeg = [0] * n
    for _, t in inner:
        indeg[t] += 1
    out = [m for m in range(n) if indeg[m] == 0]
    head = 0
    while head < len(out):
        m = out[head]
        head += 1
        for f, t in inner:
            if f == m:
                indeg[t] -= 1
                if indeg[t] == 0:
                    out.append(t)
    if len(out) < n:
        if not accept_cycles:
            raise SystemExit(
                f"flxa: the graph has a cycle through {n - len(out)} module(s); "
                "pass --accept-cycles to step its members in declaration order"
            )
        out += [m for m in range(n) if indeg[m] > 0]
    return out


def encode(modules, edges=(), accept_cycles=False) -> bytes:
    n = len(modules)
    for f, t, _ in edges:
        for end in (f, t):
            if end[0] == KIND_NEW and end[1] >= n:
                raise SystemExit(f"flxa: an edge names module {end[1]} of {n}")
        if f[4] and t[4]:
            raise SystemExit("flxa: an edge has at most one lane end")
    seen = set()
    for f, t, _ in edges:
        for key in ((f[0], f[1], "out", f[2]), (t[0], t[1], "in", t[2], t[3])):
            if key[0] == KIND_NEW and key in seen:
                raise SystemExit(
                    f"flxa: module {key[1]} {key[2]} port {key[3]} carries two edges; "
                    "a fanned graph is `fluxor build --emit=workload`'s"
                )
            seen.add(key)
    hdr = MAGIC + struct.pack("<HHHH", 0, n, len(edges), 0) + bytes(16) + struct.pack("<II", 0, 0)
    body = pad4(b"".join(struct.pack("<H", m) for m in order(n, edges, accept_cycles)))
    recs = b"".join(
        struct.pack("<BBHBBHBBBBIIII", f[0], f[2], f[1], t[0], t[2], t[1], 0, 0, 0,
                    EDGE_FLAG_TO_CTRL if t[3] else 0, nbytes, f[4] or t[4], 1, 0)
        for f, t, nbytes in edges
    )
    return hdr + body + b"".join(modules) + recs


if __name__ == "__main__":
    args = sys.argv[1:]
    mods, edges, accept = [], [], False
    while args:
        a = args.pop(0)
        if a == "--edge":
            edges.append((endpoint(args.pop(0), False), endpoint(args.pop(0), True), int(args.pop(0))))
        elif a == "--accept-cycles":
            accept = True
        else:
            mods.append(module(a))
    if not mods:
        sys.exit(__doc__)
    print(encode(mods, edges, accept).hex())
