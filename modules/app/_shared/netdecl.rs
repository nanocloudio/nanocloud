// A workload's network declarations as a Pod's node record carries them:
// the host-process source's net part (`host_process::net`, Fluxor's), its
// bytes hex-encoded in the record's `netd=` field. No allocator. Pure, and
// standalone: `include!`d by the Pod resolver (podres.rs, which writes the
// part), workload_effect (which hands it to the workload provider, beyond
// the cluster's ranges) and volume_files (whose rendered files name its
// interfaces' addresses).
//
// The part is `[count:u8]` then `count` entries `[kind:u8][len:u8][body]`,
// addresses IPv4 in network order:
//
//   interface  `[type:u8][mtu:u16 LE][prefix_len:u8][addr:4][name_len:u8][name]`
//   route      `[addr:4][prefix_len:u8][via_len:u8][via]`
//   egress     `[addr:4][prefix_len:u8][translate:u8]`
//
// [`nd_check`] holds a part to the rules the workload provider holds it to,
// so a Pod the provider would refuse is refused where it is resolved.

pub const ND_INTERFACE: u8 = fluxor_abi::platform::linux::host_process::net::INTERFACE;
pub const ND_ROUTE: u8 = fluxor_abi::platform::linux::host_process::net::ROUTE;
pub const ND_EGRESS: u8 = fluxor_abi::platform::linux::host_process::net::EGRESS;
pub const ND_TUN: u8 = fluxor_abi::platform::linux::host_process::net::TUN;
pub const ND_TAP: u8 = fluxor_abi::platform::linux::host_process::net::TAP;
pub const ND_MASQUERADE: u8 = fluxor_abi::platform::linux::host_process::net::MASQUERADE;
/// Most entries one part holds.
pub const ND_MAX_ENTRIES: usize = fluxor_abi::platform::linux::host_process::net::MAX_ENTRIES;
/// The longest interface name.
pub const ND_NAME_MAX: usize = fluxor_abi::platform::linux::host_process::net::NAME_MAX;
/// The longest part: every entry an interface with the longest name.
pub const ND_PART_MAX: usize = 1 + ND_MAX_ENTRIES * (2 + 9 + ND_NAME_MAX);

/// One interface of a part.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NdIface<'a> {
    pub name: &'a [u8],
    pub addr: [u8; 4],
    /// 0: no address.
    pub prefix: u8,
}

fn nd_mask(prefix: u8) -> u32 {
    if prefix == 0 {
        0
    } else {
        u32::MAX << (32 - u32::from(prefix.min(32)))
    }
}

fn nd_u32(a: [u8; 4]) -> u32 {
    u32::from_be_bytes(a)
}

fn nd_addr(b: &[u8]) -> [u8; 4] {
    [
        b.first().copied().unwrap_or(0),
        b.get(1).copied().unwrap_or(0),
        b.get(2).copied().unwrap_or(0),
        b.get(3).copied().unwrap_or(0),
    ]
}

/// Whether `a/pa` and `b/pb` share any address: one lies within the other.
pub fn nd_overlap(a: [u8; 4], pa: u8, b: [u8; 4], pb: u8) -> bool {
    let m = nd_mask(pa.min(pb));
    nd_u32(a) & m == nd_u32(b) & m
}

/// Whether `inner` lies within `outer`.
fn nd_within(inner: ([u8; 4], u8), outer: ([u8; 4], u8)) -> bool {
    inner.1 >= outer.1 && nd_u32(inner.0) & nd_mask(outer.1) == nd_u32(outer.0)
}

/// Whether `addr/prefix` names a network: no host bit set.
fn nd_is_network(addr: [u8; 4], prefix: u8) -> bool {
    nd_u32(addr) & !nd_mask(prefix) == 0
}

/// An interface name: 1..=[`ND_NAME_MAX`] bytes of `[A-Za-z0-9_.-]`, not
/// `lo`, `.` or `..`, and not beginning `fx` (the platform's own).
pub fn nd_name_ok(n: &[u8]) -> bool {
    !n.is_empty()
        && n.len() <= ND_NAME_MAX
        && n.iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
        && !matches!(n, b"lo" | b"." | b"..")
        && !n.starts_with(b"fx")
}

/// Entry `i` of `part`: its kind and body. None past the last, or where
/// the part is cut short.
pub fn nd_entry(part: &[u8], i: usize) -> Option<(u8, &[u8])> {
    let count = usize::from(*part.first()?);
    if i >= count {
        return None;
    }
    let mut p = 1usize;
    let mut k = 0usize;
    loop {
        let kind = *part.get(p)?;
        let len = usize::from(*part.get(p + 1)?);
        let body = part.get(p + 2..p + 2 + len)?;
        if k == i {
            return Some((kind, body));
        }
        p += 2 + len;
        k += 1;
    }
}

/// Interface `i` of `part` (counting interfaces only).
pub fn nd_iface(part: &[u8], i: usize) -> Option<NdIface<'_>> {
    let mut k = 0usize;
    let mut e = 0usize;
    while let Some((kind, body)) = nd_entry(part, e) {
        e += 1;
        if kind != ND_INTERFACE {
            continue;
        }
        if k == i {
            let name = body.get(9..)?;
            return Some(NdIface {
                name,
                addr: nd_addr(body.get(4..8)?),
                prefix: *body.get(3)?,
            });
        }
        k += 1;
    }
    None
}

/// Each prefix `part` routes into the workload: an interface's own network
/// (it is routed through the interface once it is up), each route's and
/// each egress prefix. `f` answering true ends the walk, and so true.
pub fn nd_any_prefix<F: FnMut([u8; 4], u8) -> bool>(part: &[u8], mut f: F) -> bool {
    let mut e = 0usize;
    while let Some((kind, body)) = nd_entry(part, e) {
        e += 1;
        let (addr, prefix) = match kind {
            ND_INTERFACE => match (body.get(4..8), body.get(3)) {
                (Some(a), Some(&p)) if p > 0 => {
                    let a = nd_addr(a);
                    ((nd_u32(a) & nd_mask(p)).to_be_bytes(), p)
                }
                _ => continue,
            },
            ND_ROUTE | ND_EGRESS => match (body.get(..4), body.get(4)) {
                (Some(a), Some(&p)) => (nd_addr(a), p),
                _ => continue,
            },
            _ => continue,
        };
        if f(addr, prefix) {
            return true;
        }
    }
    false
}

/// `part` held to the workload provider's rules (`host_process::net`):
/// `Err` with why, as a Pod's config error says it.
pub fn nd_check(part: &[u8]) -> Result<(), &'static [u8]> {
    let count = usize::from(*part.first().ok_or(&b"no declarations"[..])?);
    if count > ND_MAX_ENTRIES {
        return Err(b"more than 16 declarations");
    }
    let mut end = 1usize;
    for i in 0..count {
        let (kind, body) = nd_entry(part, i).ok_or(&b"a declaration cut short"[..])?;
        end += 2 + body.len();
        match kind {
            ND_INTERFACE => {
                let (Some(&ty), Some(m), Some(&prefix), Some(a), Some(&nl), Some(name)) = (
                    body.first(),
                    body.get(1..3),
                    body.get(3),
                    body.get(4..8),
                    body.get(8),
                    body.get(9..),
                ) else {
                    return Err(b"an interface cut short");
                };
                if ty != ND_TUN && ty != ND_TAP {
                    return Err(b"an interface kind is not tun or tap");
                }
                if prefix > 32 || name.len() != usize::from(nl) {
                    return Err(b"an interface is malformed");
                }
                if prefix == 0 && nd_addr(a) != [0; 4] {
                    return Err(b"an interface address has no prefix length");
                }
                let mtu = u16::from_le_bytes([
                    m.first().copied().unwrap_or(0),
                    m.get(1).copied().unwrap_or(0),
                ]);
                if mtu != 0 && mtu < 68 {
                    return Err(b"an interface mtu is below 68");
                }
                if !nd_name_ok(name) {
                    return Err(
                        b"an interface name is not 1-15 of [A-Za-z0-9_.-] (not lo, not fx...)",
                    );
                }
            }
            ND_ROUTE => {
                let (Some(a), Some(&prefix), Some(&vl), Some(via)) =
                    (body.get(..4), body.get(4), body.get(5), body.get(6..))
                else {
                    return Err(b"a route cut short");
                };
                if via.len() != usize::from(vl) || !nd_name_ok(via) {
                    return Err(b"a route's via is not an interface name");
                }
                if !(1..=32).contains(&prefix) || !nd_is_network(nd_addr(a), prefix) {
                    return Err(b"a route prefix is not a network (a.b.c.d/1-32, no host bits)");
                }
            }
            ND_EGRESS => {
                let (Some(a), Some(&prefix), Some(&tr)) = (body.get(..4), body.get(4), body.get(5))
                else {
                    return Err(b"an egress cut short");
                };
                if body.len() != 6 || tr != ND_MASQUERADE {
                    return Err(b"an egress translate is not masquerade");
                }
                if !(1..=32).contains(&prefix) || !nd_is_network(nd_addr(a), prefix) {
                    return Err(b"an egress from is not a network (a.b.c.d/1-32, no host bits)");
                }
            }
            _ => return Err(b"an unknown declaration"),
        }
    }
    if end != part.len() {
        return Err(b"bytes past the last declaration");
    }
    // Across entries: names distinct, every route through a declared
    // interface and not onto another interface's own network, prefixes
    // distinct, every egress within a routed prefix.
    let mut i = 0usize;
    while let Some(a) = nd_iface(part, i) {
        let mut k = 0usize;
        while k < i {
            if nd_iface(part, k).map(|b| b.name) == Some(a.name) {
                return Err(b"two interfaces of one name");
            }
            k += 1;
        }
        i += 1;
    }
    for r in 0..count {
        let Some((ND_ROUTE, body)) = nd_entry(part, r) else {
            continue;
        };
        let (ra, rp, via) = (
            nd_addr(body.get(..4).unwrap_or(&[])),
            body.get(4).copied().unwrap_or(0),
            body.get(6..).unwrap_or(&[]),
        );
        let mut declared = false;
        let mut f = 0usize;
        while let Some(itf) = nd_iface(part, f) {
            f += 1;
            if itf.name == via {
                declared = true;
            } else if itf.prefix != 0
                && itf.prefix == rp
                && (nd_u32(itf.addr) & nd_mask(itf.prefix)).to_be_bytes() == ra
            {
                return Err(b"a route onto another interface's own network");
            }
        }
        if !declared {
            return Err(b"a route's via names no declared interface");
        }
        for o in 0..r {
            if let Some((ND_ROUTE, ob)) = nd_entry(part, o) {
                if (
                    nd_addr(ob.get(..4).unwrap_or(&[])),
                    ob.get(4).copied().unwrap_or(0),
                ) == (ra, rp)
                {
                    return Err(b"two routes to one prefix");
                }
            }
        }
    }
    for e in 0..count {
        let Some((ND_EGRESS, body)) = nd_entry(part, e) else {
            continue;
        };
        let ep = (
            nd_addr(body.get(..4).unwrap_or(&[])),
            body.get(4).copied().unwrap_or(0),
        );
        let mut routed = false;
        for r in 0..count {
            if let Some((ND_ROUTE, rb)) = nd_entry(part, r) {
                let rp = (
                    nd_addr(rb.get(..4).unwrap_or(&[])),
                    rb.get(4).copied().unwrap_or(0),
                );
                routed |= nd_within(ep, rp);
            }
        }
        if !routed {
            return Err(b"an egress from lies within no routed prefix");
        }
        for o in 0..e {
            if let Some((ND_EGRESS, ob)) = nd_entry(part, o) {
                if (
                    nd_addr(ob.get(..4).unwrap_or(&[])),
                    ob.get(4).copied().unwrap_or(0),
                ) == ep
                {
                    return Err(b"two egress rules for one prefix");
                }
            }
        }
    }
    Ok(())
}

/// `part` as lowercase hex into `out`: its length. None when it does not
/// fit.
pub fn nd_hex(part: &[u8], out: &mut [u8]) -> Option<usize> {
    let mut n = 0usize;
    for &b in part {
        for d in [b >> 4, b & 15] {
            *out.get_mut(n)? = if d < 10 { b'0' + d } else { b'a' + d - 10 };
            n += 1;
        }
    }
    Some(n)
}

/// A record's `netd=` hex decoded into `out`: the part's length. None when
/// it is not hex or does not fit.
pub fn nd_unhex(hex: &[u8], out: &mut [u8]) -> Option<usize> {
    let nib = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        _ => None,
    };
    if !hex.len().is_multiple_of(2) {
        return None;
    }
    let mut n = 0usize;
    let mut i = 0usize;
    while i < hex.len() {
        let hi = nib(*hex.get(i)?)?;
        let lo = nib(*hex.get(i + 1)?)?;
        *out.get_mut(n)? = (hi << 4) | lo;
        n += 1;
        i += 2;
    }
    Some(n)
}

/// `a.b.c.d` (each 0..=255, no leading `+` or sign) as four bytes.
pub fn nd_parse_ip(s: &[u8]) -> Option<[u8; 4]> {
    let mut out = [0u8; 4];
    let mut k = 0usize;
    for part in s.split(|&c| c == b'.') {
        if part.is_empty() || part.len() > 3 || !part.iter().all(u8::is_ascii_digit) {
            return None;
        }
        let v = part.iter().fold(0u32, |v, &c| v * 10 + u32::from(c - b'0'));
        *out.get_mut(k)? = u8::try_from(v).ok()?;
        k += 1;
    }
    (k == 4).then_some(out)
}

/// `a.b.c.d/n` (`n` 0..=32) as its address and prefix length.
pub fn nd_parse_cidr(s: &[u8]) -> Option<([u8; 4], u8)> {
    let slash = s.iter().position(|&c| c == b'/')?;
    let ip = nd_parse_ip(s.get(..slash)?)?;
    let p = s.get(slash + 1..)?;
    if p.is_empty() || p.len() > 2 || !p.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let n = p.iter().fold(0u8, |v, &c| v * 10 + (c - b'0'));
    (n <= 32).then_some((ip, n))
}

/// An address as dotted decimal into `out`: its length.
pub fn nd_put_ip(a: [u8; 4], out: &mut [u8]) -> Option<usize> {
    let mut n = 0usize;
    for (i, &b) in a.iter().enumerate() {
        if i > 0 {
            *out.get_mut(n)? = b'.';
            n += 1;
        }
        let mut d = [0u8; 3];
        let mut k = 0usize;
        let mut v = b;
        loop {
            *d.get_mut(k)? = b'0' + v % 10;
            k += 1;
            v /= 10;
            if v == 0 {
                break;
            }
        }
        while k > 0 {
            k -= 1;
            *out.get_mut(n)? = *d.get(k)?;
            n += 1;
        }
    }
    Some(n)
}

/// The value a rendered file's `$(NET_<IFNAME>_ADDRESS)`,
/// `$(NET_<IFNAME>_PREFIX)` or `$(NET_<IFNAME>_NETMASK)` names, from
/// `part`'s interfaces, into `out`: its length. `<IFNAME>` is the
/// interface's name upper-cased, `-` and `.` as `_`. None for any other
/// name, or an interface with no address.
pub fn nd_var(part: &[u8], name: &[u8], out: &mut [u8]) -> Option<usize> {
    let rest = name.strip_prefix(b"NET_")?;
    let mut i = 0usize;
    while let Some(itf) = nd_iface(part, i) {
        i += 1;
        if itf.prefix == 0 || rest.len() <= itf.name.len() {
            continue;
        }
        let same = itf.name.iter().zip(rest.iter()).all(|(&c, &r)| {
            let u = if c == b'-' || c == b'.' {
                b'_'
            } else {
                c.to_ascii_uppercase()
            };
            u == r
        });
        if !same {
            continue;
        }
        match rest.get(itf.name.len()..)? {
            b"_ADDRESS" => return nd_put_ip(itf.addr, out),
            b"_PREFIX" => {
                let p = itf.prefix;
                let mut n = 0usize;
                if p >= 10 {
                    *out.get_mut(n)? = b'0' + p / 10;
                    n += 1;
                }
                *out.get_mut(n)? = b'0' + p % 10;
                return Some(n + 1);
            }
            b"_NETMASK" => return nd_put_ip(nd_mask(itf.prefix).to_be_bytes(), out),
            _ => {}
        }
    }
    None
}
