// A Pod's container as its node runs it: the kubelet's half of the
// Kubernetes semantics a flat node record cannot say by itself, transcribed
// once on the control plane (`pod_resolve`), `include!`d after `json.rs`,
// `pathmod.rs` (whose `ArgvOut`, `pm_quantity`, `pm_json_argv`, `pm_dec` and
// `pm_overflow` it uses) and `netdecl.rs`. Pure: what it reads past the Pod
// comes through a [`PrWorld`] — the store, for the module; fixtures, for the
// harness.
//
// What it decides, by upstream's rules (kubelet `makeEnvironmentVariables`,
// `ExpandContainerCommandAndArgs`, the API server's defaults):
//
//   env       the Service links of the Pod's namespace (`<SVC>_SERVICE_HOST`,
//             `_SERVICE_PORT`, `_SERVICE_PORT_<NAME>`, `<SVC>_PORT`,
//             `_PORT_<p>_<PROTO>[_PROTO|_PORT|_ADDR]`, only for a Service
//             with a cluster IP; the default namespace's `kubernetes` always,
//             the rest unless `enableServiceLinks: false`), then `envFrom`
//             (a ConfigMap's `data`, a Secret's decoded `data`, `prefix`ed),
//             then `env` in order — `value` with `$(VAR)` expanded against
//             what is defined so far and the Service links (`$$` is `$`, an
//             unknown reference is left as written), or `valueFrom` (a
//             ConfigMap or Secret key, the downward API's fieldRef and
//             resourceFieldRef). A later definition overrides an earlier one
//             of its name; a Service link never overrides the container's own.
//             A source that is missing and not `optional` is
//             CreateContainerConfigError, the container not run
//   cmd/args  each element JSON-decoded, then `$(VAR)` expanded against the
//             container's environment (not the image's), as an argv
//   user      securityContext `runAsUser` / `runAsGroup` / `runAsNonRoot`, the
//             container's over the Pod's (`ruid`, `rgid`, `nonroot`: the node
//             composes them with the image's User and refuses root); the
//             Pod's `fsGroup` and `supplementalGroups` (in that order) under
//             its `supplementalGroupsPolicy`, and the container's
//             `readOnlyRootFilesystem`, as `rgid`'s tail
//             `/<gid>,…/<s strict><r read-only root>` when any is stated
//             (workload_effect gives them to the process); `privileged` the
//             node cannot give, so a container asking for it is refused
//             rather than run without it
//   volumes   each volumeMount against the Pod's volumes, as the node's list
//             (`volume.plan`): a PersistentVolumeClaim `<ns>/<claim>` —
//             `@g/<vol>/<ns>/<claim>/<fsGroup>/<a|r>` when the Pod's fsGroup
//             owns it (not read-only; fsGroupChangePolicy Always or
//             OnRootMismatch) — a hostPath `<path>`, an emptyDir
//             `@e/<vol>[/<fsGroup>/<a|r>]` (medium Memory:
//             `@m/<vol>/<bytes>[/<fsGroup>/<a|r>]`, 0 bytes the runtime's
//             default bound), a ConfigMap
//             `@c/<vol>/<ns>/<name>/<mode>/<optional>/<fsGroup>[/<key>=<path>|…]`,
//             a Secret `@s/…` the same way — each `:<mountPath>[:ro]`; then
//             the container's rendered files (`files.nanocloud.io/<container>`,
//             pr_files), each `@f/…:<path>:ro`, which volume_files renders;
//             then, unless `automountServiceAccountToken` is false (the
//             Pod's, else its ServiceAccount's), the ServiceAccount's token,
//             the cluster's authority and the namespace as upstream mounts
//             them, `@p/kube-api-access/…:/var/run/secrets/kubernetes.io/serviceaccount:ro`
//             (pr_sa_mount). Each token a volume names (that one, and a
//             projected `serviceAccountToken` source) is asked of the mint as
//             `/token-req/<uid>~<volume>[-<n>]` (`x.tokens`), its file
//             `k~<that id>`
//   network   the container's declarations (`network.nanocloud.io/<container>`:
//             its TUN/TAP interfaces, routes and egress) as `netd=<hex>`, the
//             host-process source's net part (_shared/netdecl.rs), checked
//             here by the workload provider's rules (pr_net); `hostnet=true`
//             for a hostNetwork Pod
//   restart   the Pod's policy (`always` unless stated); an init container's
//             is `onfailure` unless the Pod's is `never`
//
// A field is never cut short: what does not fit is OVERFLOW (`%00`), which the
// node refuses (`pathmod.rs`).

const PR_MAX_ENV: usize = 160;
const PR_ENV_ARENA: usize = 12 * 1024;
/// A ConfigMap, Secret, Namespace or Node read whole.
const PR_OBJ: usize = 16 * 1024;
/// One Service.
const PR_SVC: usize = 4096;
/// A value decoded, or expanded.
const PR_VAL: usize = 4096;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum PrLook {
    Found(usize),
    Absent,
    /// Not answered yet: the transcription is asked again later.
    Pending,
}

/// What a transcription reads past the Pod.
pub trait PrWorld {
    /// `/<coll>/<ns>/<name>` (`/<coll>/<name>` when `ns` is empty) into `out`.
    fn object(&mut self, coll: &[u8], ns: &[u8], name: &[u8], out: &mut [u8]) -> PrLook;
    /// The value at `key`, whole (a record that is not an object's: the
    /// cluster DNS's address at `/cluster-dns`).
    fn raw(&mut self, key: &[u8], out: &mut [u8]) -> PrLook;
    /// Each Service of namespace `ns`, read into `buf` and handed to `f`.
    /// `Pending` when the listing (or a Service in it) is not answered yet.
    fn services<F: FnMut(&[u8])>(&mut self, ns: &[u8], buf: &mut [u8], f: F) -> PrLook;
}

/// An environment being built: entries in definition order, a later one of
/// a name overriding an earlier.
pub struct PrEnv {
    pub arena: [u8; PR_ENV_ARENA],
    pub used: usize,
    /// `[offset, name length, value length]`.
    pub ent: [[u16; 3]; PR_MAX_ENV],
    pub n: usize,
    pub over: bool,
}

impl PrEnv {
    fn clear(&mut self) {
        self.used = 0;
        self.n = 0;
        self.over = false;
    }

    pub fn push(&mut self, name: &[u8], value: &[u8]) {
        let need = name.len() + value.len();
        if self.n >= PR_MAX_ENV || self.used + need > PR_ENV_ARENA {
            self.over = true;
            return;
        }
        let at = self.used;
        let dst = match self.arena.get_mut(at..at + need) {
            Some(d) => d,
            None => {
                self.over = true;
                return;
            }
        };
        for (d, &c) in dst.iter_mut().zip(name.iter().chain(value.iter())) {
            *d = c;
        }
        if let Some(e) = self.ent.get_mut(self.n) {
            *e = [at as u16, name.len() as u16, value.len() as u16];
        }
        self.used += need;
        self.n += 1;
    }

    pub fn name(&self, i: usize) -> &[u8] {
        let e = self.ent.get(i).copied().unwrap_or([0, 0, 0]);
        let a = e[0] as usize;
        self.arena.get(a..a + e[1] as usize).unwrap_or(&[])
    }

    pub fn value(&self, i: usize) -> &[u8] {
        let e = self.ent.get(i).copied().unwrap_or([0, 0, 0]);
        let a = e[0] as usize + e[1] as usize;
        self.arena.get(a..a + e[2] as usize).unwrap_or(&[])
    }

    /// The latest definition of `name`.
    pub fn get(&self, name: &[u8]) -> Option<&[u8]> {
        (0..self.n)
            .rev()
            .find(|&i| self.name(i) == name)
            .map(|i| self.value(i))
    }

    /// Whether entry `i` is overridden by a later one of its name.
    pub fn shadowed(&self, i: usize) -> bool {
        let n = self.name(i);
        (i + 1..self.n).any(|k| self.name(k) == n)
    }
}

/// Everything a transcription works in, kept off the stack.
pub struct PrScratch {
    pub env: PrEnv,
    pub svc: PrEnv,
    pub obj: [u8; PR_OBJ],
    pub sbuf: [u8; PR_SVC],
    pub val: [u8; PR_VAL],
    pub val2: [u8; PR_VAL],
    /// The container's probes record (`/pod-probes/<id>`), as [`pr_spec`]
    /// left it: 0 when it has none (or is being deleted).
    pub probes: [u8; PR_PROBES],
    pub probes_len: usize,
    /// PersistentVolumeClaims the container's volumes need created (a
    /// StatefulSet's claim templates, [`pr_sts_claim`]): JSON documents, one
    /// a line.
    pub claims: [u8; PR_CLAIMS],
    pub claims_len: usize,
    /// The ServiceAccount tokens the container's volumes name, each asked of
    /// the mint (`/token-req/<id>`, sa_token.plan): `<id> <request>` lines,
    /// the request `ns=…;sa=…;aud=…;ttl=<s>;renew=<ms>` (renewed at 80% of
    /// its life).
    pub tokens: [u8; PR_TOKENS],
    pub tokens_len: usize,
    /// The Pod's fsGroup (`fsg_set` when it states one) and its
    /// fsGroupChangePolicy (`a` Always, `r` OnRootMismatch), for the volumes
    /// that take it.
    pub fsg: u32,
    pub fsg_set: bool,
    pub fsg_policy: u8,
    /// A graph-backed Pod of a pulled workload image whose env bindings
    /// its node has not recorded yet (the pack it resolved to, or that
    /// pack's image config): resolved again, as a Pod waiting on a
    /// ConfigMap is, so its record says `envok` once they are read.
    pub again: bool,
    /// The node's allocatable and capacity (a downward-API volume's
    /// resourceFieldRef of a limit not set).
    pub node_obj: [u8; 512],
    pub node_obj_len: usize,
    /// [`PrRes::NeedLease`]: the node's Pod CIDR the address is asked from.
    pub net_cidr: [u8; 32],
    pub net_cidr_len: usize,
}

const PR_CLAIMS: usize = 4096;

const PR_TOKENS: usize = 2048;

/// A token's life when its source states none (an hour), and the least a
/// source may state (ten minutes), in seconds, as upstream's.
const PR_TOKEN_TTL: u64 = 3600;
const PR_TOKEN_MIN: u64 = 600;

/// The ServiceAccount a Pod runs as: `serviceAccountName`, else the
/// deprecated `serviceAccount`, else the namespace's `default`.
fn pr_sa_name(spec: &[u8]) -> &[u8] {
    let n = pr_ms(spec, b"serviceAccountName");
    if !n.is_empty() {
        return n;
    }
    let n = pr_ms(spec, b"serviceAccount");
    if !n.is_empty() {
        return n;
    }
    b"default"
}

/// What a ServiceAccount token is asked for: the volume it is mounted from,
/// its place in a projected volume (`None`: the volume is the token's
/// alone), its audience and its lifetime in seconds.
struct PrTokenAsk<'a> {
    vname: &'a [u8],
    n: Option<usize>,
    aud: &'a [u8],
    ttl: u64,
}

/// A token of the Pod's ServiceAccount asked of the mint: the line
/// `<uid>~<vol>[-<n>] ns=…;sa=…;aud=…;ttl=…;renew=…` into `x.tokens` and its
/// file's source, `k~<id>`, into `out`.
fn pr_token(x: &mut PrScratch, pod: &[u8], ns: &[u8], ask: &PrTokenAsk<'_>, out: &mut PrOut) {
    let &PrTokenAsk { vname, n, aud, ttl } = ask;
    let meta = pr_m(pod, b"metadata").unwrap_or(b"{}");
    let uid = pr_ms(meta, b"uid");
    let spec = pr_m(pod, b"spec").unwrap_or(b"{}");
    let id_into = |o: &mut PrOut| {
        o.lit(uid);
        o.byte(b'~');
        o.lit(vname);
        if let Some(n) = n {
            o.byte(b'-');
            o.dec(n as u64);
        }
    };
    out.lit(b"k~");
    id_into(out);
    let at = x.tokens_len;
    let mut o = PrOut {
        b: x.tokens.get_mut(at..).unwrap_or(&mut []),
        n: 0,
        over: false,
    };
    id_into(&mut o);
    o.lit(b" ns=");
    o.lit(ns);
    o.lit(b";sa=");
    o.lit(pr_sa_name(spec));
    o.lit(b";aud=");
    o.lit(aud);
    o.lit(b";ttl=");
    o.dec(ttl);
    o.lit(b";renew=");
    o.dec(ttl.saturating_mul(800));
    o.byte(b'\n');
    if !o.over {
        x.tokens_len = at + o.n;
    }
}

/// The ServiceAccount volume upstream's admission gives every container:
/// `token` (a token of the Pod's ServiceAccount, an hour's, audience
/// `nanocloud`, renewed at 80% of its life), `ca.crt` (the cluster's
/// authority, `a~`) and `namespace`, mode 0644, read-only at
/// /var/run/secrets/kubernetes.io/serviceaccount — unless
/// `automountServiceAccountToken` is false on the Pod, or on its
/// ServiceAccount when the Pod does not say, or a mount of the container's own
/// is at that path. `sep` puts a comma before it. `None` while the
/// ServiceAccount's read is not answered; `Some(true)` when it was written.
fn pr_sa_mount<W: PrWorld>(
    w: &mut W,
    x: &mut PrScratch,
    pod: &[u8],
    ns: &[u8],
    mounts: &[u8],
    sep: bool,
    out: &mut PrOut,
) -> Option<bool> {
    let spec = pr_m(pod, b"spec").unwrap_or(b"{}");
    let mut k = 0usize;
    while let Some(m) = pr_at(mounts, k) {
        if pr_ms(m, b"mountPath") == b"/var/run/secrets/kubernetes.io/serviceaccount" {
            return Some(false);
        }
        k += 1;
    }
    let auto = match pr_m(spec, b"automountServiceAccountToken") {
        Some(v) => v != b"false",
        None => match w.object(b"serviceaccounts", ns, pr_sa_name(spec), &mut x.obj) {
            PrLook::Pending => return None,
            PrLook::Found(n) => {
                let sa = x.obj.get(..n).unwrap_or(&[]);
                pr_m(sa, b"automountServiceAccountToken") != Some(&b"false"[..])
            }
            PrLook::Absent => true,
        },
    };
    if !auto {
        return Some(false);
    }
    if sep {
        out.byte(b',');
    }
    out.lit(b"@p/kube-api-access/");
    out.lit(ns);
    out.lit(b"/644/");
    if x.fsg_set {
        out.dec(u64::from(x.fsg));
    }
    out.lit(b"/token==");
    let ask = PrTokenAsk {
        vname: b"kube-api-access",
        n: None,
        aud: b"nanocloud",
        ttl: PR_TOKEN_TTL,
    };
    pr_token(x, pod, ns, &ask, out);
    out.lit(b"|ca.crt==a~|namespace==t~");
    pr_text(ns, out);
    out.lit(b":/var/run/secrets/kubernetes.io/serviceaccount:ro");
    Some(true)
}

/// An audience a token request can carry: no separator of its record.
fn pr_aud_ok(a: &[u8]) -> bool {
    !a.is_empty()
        && a.len() <= 128
        && a.iter().all(|&c| {
            c > b' ' && !matches!(c, b';' | b'=' | b'%' | b',' | b'|' | b'~' | b'"' | b'\\')
        })
}

/// A container's probes record: three probes' argvs and parameters.
const PR_PROBES: usize = 2048;

/// A probe as the node's probe chain runs it: an argv on the exec seam. An
/// `exec` probe's command; an `httpGet` as `@http <host> <port> <path>
/// [<name>:<value>…]` (its headers) and a `tcpSocket` as `@tcp <host>
/// <port>`, which the node's dialer (probe_dial) answers rather than the
/// sandbox. `<host>` is the probe's, else the Pod's IP — its node's, whose
/// network it shares — a named port the container's port of that name.
/// Nothing for a probe the node cannot run (grpc, an HTTPS httpGet, a port
/// that names no port): it is not run, as before.
fn pr_probe_cmd(ctr: &[u8], probe: &[u8], host_ip: &[u8], o: &mut PrOut) {
    if let Some(cmd) = pr_m(pr_m(probe, b"exec").unwrap_or(b"{}"), b"command") {
        let start = o.n;
        let rest = o.b.get_mut(start..).unwrap_or(&mut []);
        let n = pm_json_argv(cmd, rest).unwrap_or(0);
        o.n = start + n;
        return;
    }
    let (http, h) = match (pr_m(probe, b"httpGet"), pr_m(probe, b"tcpSocket")) {
        (Some(h), _) => (true, h),
        (None, Some(t)) => (false, t),
        _ => return,
    };
    let scheme = pr_ms(h, b"scheme");
    if http && !scheme.is_empty() && scheme != b"HTTP" {
        return;
    }
    let port_raw = pr_m(h, b"port").unwrap_or(b"");
    let mut pb = [0u8; 8];
    let port: &[u8] = if port_raw.first() == Some(&b'"') {
        let name = pr_s(Some(port_raw));
        let ports = pr_m(ctr, b"ports").unwrap_or(b"[]");
        match pr_named(Some(ports), name) {
            Some(p) => pr_ms(p, b"containerPort"),
            None if name.iter().all(|c| c.is_ascii_digit()) => name,
            None => return,
        }
    } else {
        let d = pr_s(Some(port_raw));
        let n = d.len().min(8);
        for (o, &c) in pb.iter_mut().zip(d) {
            *o = c;
        }
        pb.get(..n).unwrap_or(&[])
    };
    if port.is_empty() || !port.iter().all(|c| c.is_ascii_digit()) {
        return;
    }
    let host = pr_ms(h, b"host");
    let host: &[u8] = if !host.is_empty() {
        host
    } else if !host_ip.is_empty() {
        host_ip
    } else {
        b"127.0.0.1"
    };
    let start = o.n;
    let mut full = false;
    {
        let rest = o.b.get_mut(start..).unwrap_or(&mut []);
        let mut aw = ArgvOut::new(rest);
        let tok = |aw: &mut ArgvOut, t: &[u8]| {
            for &c in t {
                aw.byte(c);
            }
            aw.next_token();
        };
        if http {
            tok(&mut aw, b"@http");
        } else {
            tok(&mut aw, b"@tcp");
        }
        tok(&mut aw, host);
        tok(&mut aw, port);
        if http {
            let path = pr_ms(h, b"path");
            if path.is_empty() {
                tok(&mut aw, b"/");
            } else {
                tok(&mut aw, path);
            }
            let hdrs = pr_m(h, b"httpHeaders").unwrap_or(b"[]");
            let mut k = 0usize;
            while let Some(hd) = pr_at(hdrs, k) {
                k += 1;
                for &c in pr_ms(hd, b"name")
                    .iter()
                    .chain(b":".iter())
                    .chain(pr_ms(hd, b"value").iter())
                {
                    aw.byte(c);
                }
                aw.next_token();
            }
        }
        if aw.full {
            full = true;
        } else {
            o.n = start + aw.len();
        }
    }
    if full {
        o.n = start;
        o.lit(b"%00");
    }
}

/// The container's probes record: `rp_*` (readiness), `lp_*` (liveness),
/// `sp_*` (startup) — each its argv ([`pr_probe_cmd`]) and periodSeconds,
/// timeoutSeconds, failureThreshold, successThreshold, initialDelaySeconds
/// as stated (empty: the probe chain's defaults). Nothing when the container
/// has no probe the node runs.
fn pr_probes(ctr: &[u8], host_ip: &[u8], o: &mut PrOut) {
    let start = o.n;
    let mut any = pr_probe_fields(ctr, b"readinessProbe", b"rp_", host_ip, o);
    o.byte(b';');
    any |= pr_probe_fields(ctr, b"livenessProbe", b"lp_", host_ip, o);
    o.byte(b';');
    any |= pr_probe_fields(ctr, b"startupProbe", b"sp_", host_ip, o);
    if !any {
        o.n = start;
    }
}

/// One probe's fields (see [`pr_probes`]); whether it has a command.
fn pr_probe_fields(ctr: &[u8], member: &[u8], pre: &[u8], host_ip: &[u8], o: &mut PrOut) -> bool {
    let probe = pr_m(ctr, member).unwrap_or(b"{}");
    o.lit(pre);
    o.lit(b"cmd=");
    let at = o.n;
    pr_probe_cmd(ctr, probe, host_ip, o);
    let any = o.n > at;
    o.byte(b';');
    o.lit(pre);
    o.lit(b"period=");
    o.lit(pr_ms(probe, b"periodSeconds"));
    o.byte(b';');
    o.lit(pre);
    o.lit(b"timeout=");
    o.lit(pr_ms(probe, b"timeoutSeconds"));
    o.byte(b';');
    o.lit(pre);
    o.lit(b"fail=");
    o.lit(pr_ms(probe, b"failureThreshold"));
    o.byte(b';');
    o.lit(pre);
    o.lit(b"succ=");
    o.lit(pr_ms(probe, b"successThreshold"));
    o.byte(b';');
    o.lit(pre);
    o.lit(b"delay=");
    o.lit(pr_ms(probe, b"initialDelaySeconds"));
    any
}

/// A record being written: bytes, or OVERFLOW once it does not fit.
struct PrOut<'a> {
    b: &'a mut [u8],
    n: usize,
    over: bool,
}

impl PrOut<'_> {
    pub fn lit(&mut self, s: &[u8]) {
        for &c in s {
            self.byte(c);
        }
    }

    pub fn byte(&mut self, c: u8) {
        match self.b.get_mut(self.n) {
            Some(slot) => {
                *slot = c;
                self.n += 1;
            }
            None => self.over = true,
        }
    }

    /// `%`, `,` and `;` escaped (`!esc`): a scalar inside a `k=v;` record or
    /// a `,` list.
    pub fn esc(&mut self, s: &[u8]) {
        for &c in s {
            match c {
                b'%' => self.lit(b"%25"),
                b',' => self.lit(b"%2C"),
                b';' => self.lit(b"%3B"),
                _ => self.byte(c),
            }
        }
    }

    pub fn dec(&mut self, v: u64) {
        let mut d = [0u8; 20];
        let n = pm_dec(v, &mut d);
        self.lit(d.get(..n).unwrap_or(&[]));
    }
}

/// The raw value of member `k` of the object `b` (a string with its quotes,
/// an object with its braces).
pub fn pr_m<'a>(b: &'a [u8], k: &[u8]) -> Option<&'a [u8]> {
    let i = j_obj_get(b, 0, k)?;
    let e = j_skip(b, i);
    b.get(i..e)
}

/// Element `n` of the array `b`, raw.
pub fn pr_at(b: &[u8], n: usize) -> Option<&[u8]> {
    let i = j_arr_get(b, 0, n)?;
    let e = j_skip(b, i);
    b.get(i..e)
}

/// A raw member's scalar: a string's content (still escaped), a literal's
/// bytes; EMPTY for an object or array.
pub fn pr_s(raw: Option<&[u8]>) -> &[u8] {
    match raw {
        Some(r) if !matches!(r.first(), Some(b'{') | Some(b'[')) => j_scalar(r, 0),
        _ => &[],
    }
}

/// Member `k` of `b` as a scalar (see [`pr_s`]).
/// The longest command or args rendering the node's chains carry (a
/// projected field, a decision's scratch): past it the field is OVERFLOW
/// (`%00`), which the spawn refuses (CreateContainerError), never a cut
/// command.
const PR_ARGV_MAX: usize = 512;

pub fn pr_ms<'a>(b: &'a [u8], k: &[u8]) -> &'a [u8] {
    pr_s(pr_m(b, k))
}

/// Field `k` of a flat `k=v;k=v` record (empty when absent).
fn pr_flat<'a>(rec: &'a [u8], k: &[u8]) -> &'a [u8] {
    for part in rec.split(|&c| c == b';') {
        if part.len() > k.len()
            && part.get(k.len()) == Some(&b'=')
            && part.get(..k.len()) == Some(k)
        {
            return part.get(k.len() + 1..).unwrap_or(&[]);
        }
    }
    &[]
}

/// The capabilities a `capabilities.add` / `.drop` list names, bit n =
/// capability n (capabilities(7)); `ALL` is every one this node knows. A
/// name it does not know is the container's config error.
fn pr_cap_mask(list: &[u8], err: &mut PrErr, cname: &[u8]) -> u64 {
    let mut mask = 0u64;
    let mut k = 0usize;
    while let Some(c) = pr_at(list, k) {
        k += 1;
        let name = pr_s(Some(c));
        let name = name.strip_prefix(b"CAP_").unwrap_or(name);
        if name == b"ALL" {
            mask |= (1u64 << (PR_CAP_LAST + 1)) - 1;
            continue;
        }
        match pr_cap_number(name) {
            Some(n) => mask |= 1u64 << n,
            None => err.set(&[
                b"container \"",
                cname,
                b"\": unknown capability \"",
                name,
                b"\"",
            ]),
        }
    }
    mask
}

/// The highest capability number this node maps (CHECKPOINT_RESTORE).
const PR_CAP_LAST: u32 = 40;

/// A capability's number by its name without the `CAP_` prefix.
fn pr_cap_number(name: &[u8]) -> Option<u32> {
    Some(match name {
        b"CHOWN" => 0,
        b"DAC_OVERRIDE" => 1,
        b"DAC_READ_SEARCH" => 2,
        b"FOWNER" => 3,
        b"FSETID" => 4,
        b"KILL" => 5,
        b"SETGID" => 6,
        b"SETUID" => 7,
        b"SETPCAP" => 8,
        b"LINUX_IMMUTABLE" => 9,
        b"NET_BIND_SERVICE" => 10,
        b"NET_BROADCAST" => 11,
        b"NET_ADMIN" => 12,
        b"NET_RAW" => 13,
        b"IPC_LOCK" => 14,
        b"IPC_OWNER" => 15,
        b"SYS_MODULE" => 16,
        b"SYS_RAWIO" => 17,
        b"SYS_CHROOT" => 18,
        b"SYS_PTRACE" => 19,
        b"SYS_PACCT" => 20,
        b"SYS_ADMIN" => 21,
        b"SYS_BOOT" => 22,
        b"SYS_NICE" => 23,
        b"SYS_RESOURCE" => 24,
        b"SYS_TIME" => 25,
        b"SYS_TTY_CONFIG" => 26,
        b"MKNOD" => 27,
        b"LEASE" => 28,
        b"AUDIT_WRITE" => 29,
        b"AUDIT_CONTROL" => 30,
        b"SETFCAP" => 31,
        b"MAC_OVERRIDE" => 32,
        b"MAC_ADMIN" => 33,
        b"SYSLOG" => 34,
        b"WAKE_ALARM" => 35,
        b"BLOCK_SUSPEND" => 36,
        b"AUDIT_READ" => 37,
        b"PERFMON" => 38,
        b"BPF" => 39,
        b"CHECKPOINT_RESTORE" => 40,
        _ => return None,
    })
}

/// `v` as 16 lowercase hex digits.
fn pr_hex16(o: &mut PrOut, v: u64) {
    let mut i = 16u32;
    while i > 0 {
        i -= 1;
        let d = ((v >> (i * 4)) & 0xF) as u8;
        o.byte(if d < 10 { b'0' + d } else { b'a' + d - 10 });
    }
}

fn pr_true(b: &[u8], k: &[u8]) -> bool {
    pr_ms(b, k) == b"true"
}

/// A JSON string's escaped content decoded into `out`. `None` when it does
/// not fit.
pub fn pr_unescape(s: &[u8], out: &mut [u8]) -> Option<usize> {
    let mut o = 0usize;
    let mut i = 0usize;
    let mut put = |o: &mut usize, c: u8| -> Option<()> {
        *out.get_mut(*o)? = c;
        *o += 1;
        Some(())
    };
    while i < s.len() {
        let c = *s.get(i)?;
        if c != b'\\' {
            put(&mut o, c)?;
            i += 1;
            continue;
        }
        let e = *s.get(i + 1)?;
        i += 2;
        match e {
            b'n' => put(&mut o, b'\n')?,
            b't' => put(&mut o, b'\t')?,
            b'r' => put(&mut o, b'\r')?,
            b'b' => put(&mut o, 0x08)?,
            b'f' => put(&mut o, 0x0c)?,
            b'u' => {
                let mut v = 0u32;
                for k in 0..4 {
                    v = (v << 4) | u32::from(argv_hex(*s.get(i + k)?)?);
                }
                i += 4;
                // A surrogate pair: the low half follows as `\uDCxx`.
                if (0xD800..0xDC00).contains(&v)
                    && s.get(i) == Some(&b'\\')
                    && s.get(i + 1) == Some(&b'u')
                {
                    let mut lo = 0u32;
                    for k in 0..4 {
                        lo = (lo << 4) | u32::from(argv_hex(*s.get(i + 2 + k)?)?);
                    }
                    if (0xDC00..0xE000).contains(&lo) {
                        v = 0x10000 + ((v - 0xD800) << 10) + (lo - 0xDC00);
                        i += 6;
                    }
                }
                let ch = char::from_u32(v).unwrap_or('\u{FFFD}');
                let mut utf = [0u8; 4];
                for &b in ch.encode_utf8(&mut utf).as_bytes() {
                    put(&mut o, b)?;
                }
            }
            other => put(&mut o, other)?,
        }
    }
    Some(o)
}

/// Standard base64 (a Secret's `data`) decoded into `out`; `None` when it is
/// not base64 or does not fit.
pub fn pr_b64(s: &[u8], out: &mut [u8]) -> Option<usize> {
    let val = |c: u8| -> Option<u32> {
        match c {
            b'A'..=b'Z' => Some(u32::from(c - b'A')),
            b'a'..=b'z' => Some(u32::from(c - b'a') + 26),
            b'0'..=b'9' => Some(u32::from(c - b'0') + 52),
            b'+' | b'-' => Some(62),
            b'/' | b'_' => Some(63),
            _ => None,
        }
    };
    let mut o = 0usize;
    let mut acc = 0u32;
    let mut bits = 0u32;
    for &c in s {
        if c == b'=' || c == b'\n' || c == b'\r' {
            continue;
        }
        acc = (acc << 6) | val(c)?;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            *out.get_mut(o)? = (acc >> bits) as u8;
            o += 1;
            acc &= (1 << bits) - 1;
        }
    }
    Some(o)
}

/// `$(VAR)` expansion (upstream's `third_party/forked/golang/expansion`):
/// `$$` is a literal `$`, `$(NAME)` the value `look` finds — or itself, as
/// written, when it finds none — and `$` before anything else is itself.
/// `None` when the result does not fit `out`.
pub fn pr_expand<'v, L: Fn(&[u8]) -> Option<&'v [u8]>>(
    src: &[u8],
    look: L,
    out: &mut [u8],
) -> Option<usize> {
    let mut o = 0usize;
    let mut put = |o: &mut usize, s: &[u8]| -> Option<()> {
        for &c in s {
            *out.get_mut(*o)? = c;
            *o += 1;
        }
        Some(())
    };
    let mut i = 0usize;
    while i < src.len() {
        let c = *src.get(i)?;
        if c != b'$' || i + 1 >= src.len() {
            put(&mut o, core::slice::from_ref(&c))?;
            i += 1;
            continue;
        }
        let nx = *src.get(i + 1)?;
        if nx == b'$' {
            put(&mut o, b"$")?;
            i += 2;
        } else if nx == b'(' {
            match src.get(i + 2..)?.iter().position(|&b| b == b')') {
                Some(r) => {
                    let name = src.get(i + 2..i + 2 + r)?;
                    match look(name) {
                        Some(v) => put(&mut o, v)?,
                        None => put(&mut o, src.get(i..i + 3 + r)?)?,
                    }
                    i += 3 + r;
                }
                None => {
                    put(&mut o, b"$(")?;
                    i += 2;
                }
            }
        } else {
            put(&mut o, src.get(i..i + 2)?)?;
            i += 2;
        }
    }
    Some(o)
}

/// A Service's name as upstream spells its variables: upper case, `-` as `_`.
fn pr_svc_name(name: &[u8], out: &mut [u8]) -> usize {
    let mut n = 0usize;
    for (o, &c) in out.iter_mut().zip(name) {
        *o = if c == b'-' {
            b'_'
        } else {
            c.to_ascii_uppercase()
        };
        n += 1;
    }
    n
}

/// One Service's link variables into `env` (kubelet `envvars.FromServices`).
fn pr_svc_env(svc: &[u8], env: &mut PrEnv) {
    let Some(meta) = pr_m(svc, b"metadata") else {
        return;
    };
    let Some(spec) = pr_m(svc, b"spec") else {
        return;
    };
    let ip = pr_ms(spec, b"clusterIP");
    if ip.is_empty() || ip == b"None" {
        return;
    }
    let mut up = [0u8; 80];
    let un = pr_svc_name(pr_ms(meta, b"name"), &mut up);
    let base = up.get(..un).unwrap_or(&[]);
    let ports = pr_m(spec, b"ports").unwrap_or(b"[]");
    let mut nm = [0u8; 160];
    let mut vb = [0u8; 96];
    let name = |parts: &[&[u8]], nm: &mut [u8; 160]| -> usize {
        let mut n = 0usize;
        for p in parts {
            for &c in p.iter() {
                if let Some(s) = nm.get_mut(n) {
                    *s = c;
                    n += 1;
                }
            }
        }
        n
    };
    let mut k = 0usize;
    while let Some(p) = pr_at(ports, k) {
        let port = pr_ms(p, b"port");
        let proto_raw = pr_ms(p, b"protocol");
        let mut proto = [0u8; 8];
        let pl = if proto_raw.is_empty() {
            proto[..3].copy_from_slice(b"TCP");
            3
        } else {
            let n = proto_raw.len().min(8);
            for (d, &c) in proto.iter_mut().zip(proto_raw) {
                *d = c.to_ascii_uppercase();
            }
            n
        };
        let proto_u = proto.get(..pl).unwrap_or(&[]);
        let mut lower = [0u8; 8];
        for (d, &c) in lower.iter_mut().zip(proto_u) {
            *d = c.to_ascii_lowercase();
        }
        let proto_l = lower.get(..pl).unwrap_or(&[]);
        // <proto>://<ip>:<port>
        let mut ul = 0usize;
        for &c in proto_l
            .iter()
            .chain(b"://".iter())
            .chain(ip.iter())
            .chain(b":".iter())
            .chain(port.iter())
        {
            if let Some(s) = vb.get_mut(ul) {
                *s = c;
                ul += 1;
            }
        }
        let url = vb;
        let url = url.get(..ul).unwrap_or(&[]);
        if k == 0 {
            let n = name(&[base, b"_SERVICE_HOST"], &mut nm);
            env.push(nm.get(..n).unwrap_or(&[]), ip);
            let n = name(&[base, b"_SERVICE_PORT"], &mut nm);
            env.push(nm.get(..n).unwrap_or(&[]), port);
            let n = name(&[base, b"_PORT"], &mut nm);
            env.push(nm.get(..n).unwrap_or(&[]), url);
        }
        let pname = pr_ms(p, b"name");
        if !pname.is_empty() {
            let mut pu = [0u8; 64];
            let pn = pr_svc_name(pname, &mut pu);
            let n = name(
                &[base, b"_SERVICE_PORT_", pu.get(..pn).unwrap_or(&[])],
                &mut nm,
            );
            env.push(nm.get(..n).unwrap_or(&[]), port);
        }
        let n = name(&[base, b"_PORT_", port, b"_", proto_u], &mut nm);
        env.push(nm.get(..n).unwrap_or(&[]), url);
        let n = name(&[base, b"_PORT_", port, b"_", proto_u, b"_PROTO"], &mut nm);
        env.push(nm.get(..n).unwrap_or(&[]), proto_l);
        let n = name(&[base, b"_PORT_", port, b"_", proto_u, b"_PORT"], &mut nm);
        env.push(nm.get(..n).unwrap_or(&[]), port);
        let n = name(&[base, b"_PORT_", port, b"_", proto_u, b"_ADDR"], &mut nm);
        env.push(nm.get(..n).unwrap_or(&[]), ip);
        k += 1;
    }
}

/// Why a container cannot be created as asked (CreateContainerConfigError),
/// as upstream words it: written once, the first reason found, already
/// escaped as a JSON string's content (the Pod's status quotes it).
struct PrErr {
    msg: [u8; 192],
    n: usize,
}

impl PrErr {
    pub fn set(&mut self, parts: &[&[u8]]) {
        if self.n != 0 {
            return;
        }
        for p in parts {
            for &c in p.iter() {
                // The record's own separators never reach the message, and it
                // is written as the JSON string the Pod's status will quote.
                let c = match c {
                    b';' | b',' | b'%' | b'\n' | b'\r' | b'\t' => b' ',
                    _ => c,
                };
                if c == b'"' || c == b'\\' {
                    if self.n + 2 > self.msg.len() {
                        return;
                    }
                    if let Some(s) = self.msg.get_mut(self.n) {
                        *s = b'\\';
                        self.n += 1;
                    }
                }
                if let Some(s) = self.msg.get_mut(self.n) {
                    *s = c;
                    self.n += 1;
                }
            }
        }
    }

    fn set1(&mut self, a: &[u8]) {
        let mut one: [&[u8]; 1] = [&[]];
        one[0] = a;
        self.set(&one);
    }

    pub fn get(&self) -> &[u8] {
        self.msg.get(..self.n).unwrap_or(&[])
    }
}

/// An env var's name is any printable text without `=` (upstream's
/// relaxed rule); anything else, from an `envFrom` source, is skipped.
fn pr_env_name_ok(n: &[u8]) -> bool {
    !n.is_empty() && n.iter().all(|&c| (0x21..0x7f).contains(&c) && c != b'=')
}

/// One ConfigMap's or Secret's `data` member value, decoded: a ConfigMap's
/// as the string it is, a Secret's from base64 (`stringData`, which the API
/// folds into `data`, is read as written when a store kept it). `None` when
/// it does not decode or fit.
fn pr_data_value(obj: &[u8], secret: bool, key: &[u8], out: &mut [u8]) -> Option<Option<usize>> {
    if let Some(data) = pr_m(obj, b"data") {
        if let Some(v) = pr_m(data, key) {
            let s = pr_s(Some(v));
            if secret {
                let mut tmp = [0u8; PR_VAL];
                let n = pr_unescape(s, &mut tmp)?;
                return Some(Some(pr_b64(tmp.get(..n)?, out)?));
            }
            return Some(Some(pr_unescape(s, out)?));
        }
    }
    if secret {
        if let Some(sd) = pr_m(obj, b"stringData") {
            if let Some(v) = pr_m(sd, key) {
                return Some(Some(pr_unescape(pr_s(Some(v)), out)?));
            }
        }
    }
    Some(None)
}

/// A downward-API `fieldRef` path's value for this Pod; `None` for a path
/// upstream does not offer to env.
fn pr_field<'a>(
    pod: &'a [u8],
    path: &[u8],
    host_ip: &'a [u8],
    pod_ip: &'a [u8],
    out: &'a mut [u8],
) -> Option<&'a [u8]> {
    let meta = pr_m(pod, b"metadata").unwrap_or(b"{}");
    let spec = pr_m(pod, b"spec").unwrap_or(b"{}");
    let raw: &[u8] = match path {
        b"metadata.name" => pr_ms(meta, b"name"),
        b"metadata.namespace" => pr_ms(meta, b"namespace"),
        b"metadata.uid" => pr_ms(meta, b"uid"),
        b"spec.nodeName" => pr_ms(spec, b"nodeName"),
        b"spec.serviceAccountName" => pr_ms(spec, b"serviceAccountName"),
        b"status.hostIP" | b"status.hostIPs" => host_ip,
        // A Pod shares its node's network unless it has an address of its
        // own: then its lease, else its node's (pod_status.plan).
        b"status.podIP" | b"status.podIPs" => pod_ip,
        _ => {
            let (coll, rest): (&[u8], &[u8]) =
                if let Some(r) = path.strip_prefix(b"metadata.labels['") {
                    (b"labels", r)
                } else if let Some(r) = path.strip_prefix(b"metadata.annotations['") {
                    (b"annotations", r)
                } else {
                    return None;
                };
            let key = rest.strip_suffix(b"']")?;
            let m = pr_m(meta, coll).unwrap_or(b"{}");
            pr_ms(m, key)
        }
    };
    let n = pr_unescape(raw, out)?;
    let done: &'a [u8] = out;
    done.get(..n)
}

/// A `resourceFieldRef`'s value: the container's limit or request divided by
/// `divisor` (default 1), rounded up; a limit not set is the node's
/// allocatable (upstream merges it in), a request not set is its limit or 0.
fn pr_resource(pod: &[u8], ctr: &[u8], r: &[u8], node: &[u8], out: &mut PrOut) -> bool {
    let res = pr_ms(r, b"resource");
    let cname = pr_ms(r, b"containerName");
    let target = if cname.is_empty() {
        ctr
    } else {
        let spec = pr_m(pod, b"spec").unwrap_or(b"{}");
        pr_named(pr_m(spec, b"containers"), cname)
            .or_else(|| pr_named(pr_m(spec, b"initContainers"), cname))
            .unwrap_or(ctr)
    };
    let (kind, what): (&[u8], &[u8]) = match res.iter().position(|&c| c == b'.') {
        Some(d) => (res.get(..d).unwrap_or(&[]), res.get(d + 1..).unwrap_or(&[])),
        None => return false,
    };
    let cpu = what == b"cpu";
    if !(cpu || what == b"memory" || what == b"ephemeral-storage")
        || !(kind == b"limits" || kind == b"requests")
    {
        return false;
    }
    let scale = if cpu { 3 } else { 0 };
    let resources = pr_m(target, b"resources").unwrap_or(b"{}");
    let limits = pr_m(resources, b"limits").unwrap_or(b"{}");
    let requests = pr_m(resources, b"requests").unwrap_or(b"{}");
    let alloc = pr_m(pr_m(node, b"status").unwrap_or(b"{}"), b"allocatable")
        .or_else(|| pr_m(pr_m(node, b"status").unwrap_or(b"{}"), b"capacity"))
        .unwrap_or(b"{}");
    let q = |obj: &[u8]| pm_quantity(pr_ms(obj, what), scale);
    let v = if kind == b"limits" {
        q(limits).or_else(|| q(alloc)).unwrap_or(0)
    } else {
        q(requests).or_else(|| q(limits)).unwrap_or(0)
    };
    let div_raw = pr_ms(r, b"divisor");
    let div = if div_raw.is_empty() {
        pm_quantity(b"1", scale)
    } else {
        pm_quantity(div_raw, scale)
    };
    let div = match div {
        Some(d) if d > 0 => d,
        _ => return false,
    };
    out.dec(v.div_ceil(div));
    true
}

/// The element of the array `list` whose `name` is `name`.
fn pr_named<'a>(list: Option<&'a [u8]>, name: &[u8]) -> Option<&'a [u8]> {
    let list = list?;
    let mut i = 0usize;
    while let Some(c) = pr_at(list, i) {
        if pr_ms(c, b"name") == name {
            return Some(c);
        }
        i += 1;
    }
    None
}

/// Whether the namespace forbids hostPath volumes: Pod Security's `baseline`
/// and `restricted` levels do (`pod-security.kubernetes.io/enforce`), the
/// default `privileged` level allows them.
fn pr_host_path_forbidden(ns_obj: &[u8]) -> bool {
    let labels = pr_m(pr_m(ns_obj, b"metadata").unwrap_or(b"{}"), b"labels").unwrap_or(b"{}");
    let level = pm_pick_raw(labels, b"pod-security.kubernetes.io/enforce");
    level == b"baseline" || level == b"restricted"
}

/// A member of an object by its whole name (as `!pick=` does), its scalar.
fn pm_pick_raw<'a>(obj: &'a [u8], name: &[u8]) -> &'a [u8] {
    pr_ms(obj, name)
}

/// A path the node's record can carry as a volume's: absolute (or, for an
/// item, relative), no `..`, none of the record's separators.
fn pr_path_ok(p: &[u8], absolute: bool) -> bool {
    !p.is_empty()
        && (p.first() == Some(&b'/')) == absolute
        && p.iter()
            .all(|&c| c > 0x20 && c < 0x7f && !matches!(c, b',' | b';' | b':' | b'%' | b'|' | b'='))
        && !p.split(|&c| c == b'/').any(|s| s == b"..")
}

/// A DNS name (a volume's, a claim's, a ConfigMap's): what the record can
/// carry between `/`.
fn pr_name_ok(n: &[u8]) -> bool {
    !n.is_empty()
        && n.iter()
            .all(|&c| c.is_ascii_alphanumeric() || c == b'-' || c == b'.')
}

/// A file mode (`defaultMode`, an item's `mode`: decimal in JSON) as the
/// octal digits `chmod` takes; 0644 when unstated.
fn pr_mode(raw: &[u8], out: &mut PrOut) -> bool {
    let mut v: u32 = 0;
    if raw.is_empty() {
        v = 0o644;
    } else {
        for &c in raw {
            if !c.is_ascii_digit() {
                return false;
            }
            v = v.saturating_mul(10).saturating_add(u32::from(c - b'0'));
        }
        if v > 0o777 {
            return false;
        }
    }
    out.byte(b'0' + ((v >> 6) & 7) as u8);
    out.byte(b'0' + ((v >> 3) & 7) as u8);
    out.byte(b'0' + (v & 7) as u8);
    true
}

/// A StatefulSet's Pod mounting one of the set's volumeClaimTemplates: the
/// claim upstream's StatefulSet controller gives each ordinal,
/// `<template>-<pod>` (the Pod's name is `<set>-<ordinal>`), stable across
/// the Pod's recreations. Its PersistentVolumeClaim is asked for (into
/// `x.claims`, created when not there yet: never replaced, never deleted
/// with the Pod). `Some(false)` when the Pod has no such template; `None`
/// when the set's read is not answered yet.
fn pr_sts_claim<W: PrWorld>(
    w: &mut W,
    x: &mut PrScratch,
    pod: &[u8],
    key: &[u8],
    vname: &[u8],
) -> Option<bool> {
    let slash = key.iter().position(|&c| c == b'/').unwrap_or(0);
    let ns = key.get(..slash).unwrap_or(&[]);
    let pname = key.get(slash + 1..).unwrap_or(&[]);
    let meta = pr_m(pod, b"metadata").unwrap_or(b"{}");
    let owners = pr_m(meta, b"ownerReferences").unwrap_or(b"[]");
    let mut k = 0usize;
    let set = loop {
        match pr_at(owners, k) {
            Some(o) if pr_ms(o, b"kind") == b"StatefulSet" => break pr_ms(o, b"name"),
            Some(_) => k += 1,
            None => return Some(false),
        }
    };
    let n = match w.object(b"statefulsets.apps", ns, set, &mut x.obj) {
        PrLook::Pending => return None,
        PrLook::Absent => return Some(false),
        PrLook::Found(n) => n,
    };
    let obj = x.obj.get(..n).unwrap_or(&[]);
    let sspec = pr_m(obj, b"spec").unwrap_or(b"{}");
    let tmpl = pr_named_meta(pr_m(sspec, b"volumeClaimTemplates"), vname);
    let Some(tmpl) = tmpl else {
        return Some(false);
    };
    let tmeta = pr_m(tmpl, b"metadata").unwrap_or(b"{}");
    let labels = pr_m(tmeta, b"labels")
        .or_else(|| pr_m(pr_m(sspec, b"selector").unwrap_or(b"{}"), b"matchLabels"))
        .unwrap_or(b"{}");
    let at = x.claims_len;
    let mut o = PrOut {
        b: x.claims.get_mut(at..).unwrap_or(&mut []),
        n: 0,
        over: false,
    };
    o.lit(b"{\"apiVersion\":\"v1\",\"kind\":\"PersistentVolumeClaim\",\"metadata\":{\"name\":\"");
    o.lit(vname);
    o.byte(b'-');
    o.lit(pname);
    o.lit(b"\",\"namespace\":\"");
    o.lit(ns);
    o.lit(b"\",\"labels\":");
    o.lit(labels);
    o.lit(b"},\"spec\":");
    o.lit(pr_m(tmpl, b"spec").unwrap_or(b"{}"));
    o.lit(b"}\n");
    if !o.over {
        x.claims_len = at + o.n;
    }
    Some(true)
}

/// The element of the array `list` whose `metadata.name` is `name`.
fn pr_named_meta<'a>(list: Option<&'a [u8]>, name: &[u8]) -> Option<&'a [u8]> {
    let list = list?;
    let mut i = 0usize;
    while let Some(c) = pr_at(list, i) {
        if pr_ms(pr_m(c, b"metadata").unwrap_or(b"{}"), b"name") == name {
            return Some(c);
        }
        i += 1;
    }
    None
}

/// The most supplementary groups a container is given (fsGroup and
/// supplementalGroups): what one node record field carries.
const PR_MAX_GROUPS: usize = 32;
const PR_GROUPS_TEXT: usize = PR_MAX_GROUPS * 11;

/// A group ID as upstream validates one: decimal, 0..=2147483647.
fn pr_gid_ok(g: &[u8]) -> bool {
    if g.is_empty() || g.len() > 10 || !g.iter().all(|c| c.is_ascii_digit()) {
        return false;
    }
    let mut v: u64 = 0;
    for &c in g {
        v = v * 10 + u64::from(c - b'0');
    }
    v <= 0x7FFF_FFFF
}

/// A group ID [`pr_gid_ok`] accepted, as a number.
fn pr_gid(g: &[u8]) -> u32 {
    g.iter().fold(0u32, |v, &c| {
        v.wrapping_mul(10).wrapping_add(u32::from(c - b'0'))
    })
}

/// `/<gid>/<policy>` of an emptyDir or a claim the fsGroup owns.
/// The largest memory-backed volume the volume provider mounts (`host_mount`
/// PROJECT's bound).
const PR_MEMORY_VOLUME_MAX: u64 = 1 << 30;

/// The Pod's memory limit, as upstream bounds a memory-backed emptyDir by
/// it: defined only when every container states one (0 otherwise).
fn pr_pod_mem_limit(pod: &[u8]) -> u64 {
    let cs = pr_m(pr_m(pod, b"spec").unwrap_or(b"{}"), b"containers").unwrap_or(b"[]");
    let mut i = 0usize;
    while let Some(c) = pr_at(cs, i) {
        i += 1;
        let lim = pr_m(pr_m(c, b"resources").unwrap_or(b"{}"), b"limits").unwrap_or(b"{}");
        if pr_ms(lim, b"memory").is_empty() {
            return 0;
        }
    }
    if i == 0 {
        return 0;
    }
    pm_pod_res(pod, b"limits", b"memory", 0)
}

fn pr_fsg_tail(x: &PrScratch, out: &mut PrOut) {
    out.byte(b'/');
    out.dec(u64::from(x.fsg));
    out.byte(b'/');
    out.byte(x.fsg_policy);
}

/// The longest volume list entry a node record carries: one element of the
/// node's `volumes[]` expansion, which the volume chain's decision splits
/// into its claim and mount (volume.plan `get`).
const PR_VOL_MAX: usize = 400;

/// A projected file's text for a node record: every byte but the plainest
/// `%XX`-escaped (volume_files decodes it), so no separator of the list
/// (`,` `;` `:` `|` `=` `~`), quote or line break is ever raw.
fn pr_text(v: &[u8], out: &mut PrOut) {
    const HEX: [u8; 16] = *b"0123456789ABCDEF";
    for &c in v {
        if c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-' | b' ' | b'/') {
            out.byte(c);
        } else {
            out.byte(b'%');
            out.byte(HEX.get(usize::from(c >> 4)).copied().unwrap_or(b'0'));
            out.byte(HEX.get(usize::from(c & 15)).copied().unwrap_or(b'0'));
        }
    }
}

/// A downward-API map (`metadata.labels`, `metadata.annotations`) as
/// upstream's volume writes it: `key="value"` lines, sorted by key, the
/// value quoted with `"` and `\` escaped.
fn pr_map_text(map: &[u8], val: &mut [u8], out: &mut PrOut) {
    let mut last: &[u8] = &[];
    loop {
        // The least key greater than the last written.
        let mut best: Option<(&[u8], &[u8])> = None;
        let mut i = j_ws(map, 1);
        while map.get(i) == Some(&b'"') {
            let ks = i + 1;
            let mut ke = ks;
            while let Some(&c) = map.get(ke) {
                if c == b'"' {
                    break;
                }
                ke += if c == b'\\' { 2 } else { 1 };
            }
            let k = map.get(ks..ke).unwrap_or(&[]);
            i = j_ws(map, ke + 1);
            if map.get(i) != Some(&b':') {
                return;
            }
            let vs = j_ws(map, i + 1);
            let ve = j_skip(map, vs);
            if k > last && best.is_none_or(|(b, _)| k < b) {
                best = Some((k, j_scalar(map, vs)));
            }
            i = j_ws(map, ve);
            if map.get(i) == Some(&b',') {
                i = j_ws(map, i + 1);
            }
        }
        let Some((k, v)) = best else {
            return;
        };
        pr_text(k, out);
        pr_text(b"=\"", out);
        let n = pr_unescape(v, val).unwrap_or(0);
        for &c in val.get(..n).unwrap_or(&[]) {
            match c {
                b'"' => pr_text(b"\\\"", out),
                b'\\' => pr_text(b"\\\\", out),
                b'\n' => pr_text(b"\\n", out),
                _ => pr_text(&[c], out),
            }
        }
        pr_text(b"\"\n", out);
        last = k;
    }
}

/// A downward-API item's file (`fieldRef`, `resourceFieldRef`) as a
/// projection item's text source `t~<text>`; false (said) when the node
/// cannot render it.
fn pr_downward_item(
    x: &mut PrScratch,
    pod: &[u8],
    vname: &[u8],
    it: &[u8],
    err: &mut PrErr,
    out: &mut PrOut,
) -> bool {
    out.lit(b"t~");
    if let Some(fr) = pr_m(it, b"fieldRef") {
        let path = pr_ms(fr, b"fieldPath");
        let meta = pr_m(pod, b"metadata").unwrap_or(b"{}");
        if path == b"metadata.labels" || path == b"metadata.annotations" {
            let coll: &[u8] = if path == b"metadata.labels" {
                b"labels"
            } else {
                b"annotations"
            };
            pr_map_text(pr_m(meta, coll).unwrap_or(b"{}"), &mut x.val, out);
            return true;
        }
        let allowed = matches!(
            path,
            b"metadata.name" | b"metadata.namespace" | b"metadata.uid"
        ) || path.starts_with(b"metadata.labels['")
            || path.starts_with(b"metadata.annotations['");
        let mut fv = [0u8; 512];
        match pr_field(pod, path, &[], &[], &mut fv) {
            Some(v) if allowed => {
                pr_text(v, out);
                return true;
            }
            _ => {}
        }
        err.set(&[
            b"volume \"",
            vname,
            b"\": fieldRef \"",
            path,
            b"\" is not supported",
        ]);
        return false;
    }
    if let Some(rf) = pr_m(it, b"resourceFieldRef") {
        let cname = pr_ms(rf, b"containerName");
        let spec = pr_m(pod, b"spec").unwrap_or(b"{}");
        let ctr = pr_named(pr_m(spec, b"containers"), cname)
            .or_else(|| pr_named(pr_m(spec, b"initContainers"), cname));
        let mut vb = [0u8; 32];
        let mut o = PrOut {
            b: &mut vb,
            n: 0,
            over: false,
        };
        let node = x.node_obj.get(..x.node_obj_len).unwrap_or(&[]);
        if let Some(ctr) = ctr.filter(|_| !cname.is_empty()) {
            if pr_resource(pod, ctr, rf, node, &mut o) && !o.over {
                let n = o.n;
                pr_text(vb.get(..n).unwrap_or(&[]), out);
                return true;
            }
        }
        err.set(&[
            b"volume \"",
            vname,
            b"\": resourceFieldRef \"",
            pr_ms(rf, b"resource"),
            b"\" of container \"",
            cname,
            b"\" is not supported",
        ]);
        return false;
    }
    err.set(&[b"volume \"", vname, b"\": an item with no source"]);
    false
}

/// A downwardAPI or projected volume as one projection the node writes
/// (volume_files `@w`, `@p`: on a memory filesystem):
/// `@p/<vol>/<ns>/<defaultMode>/<fsGroup>/` then its
/// files, `|`-separated, each `<path>=<mode>=<source>`: `t~<text>` (a
/// downward-API value, rendered here), `c~<name>~<key>~<optional>` or
/// `s~…` (a ConfigMap's or Secret's key, read on the node; an empty key and
/// path: every key, at its own name), or `k~<id>` (a token of the Pod's
/// ServiceAccount, `serviceAccountToken`, [`pr_token`]). A source the node
/// cannot project (clusterTrustBundle, podCertificate) is refused.
fn pr_projected(
    x: &mut PrScratch,
    pod: &[u8],
    ns: &[u8],
    vname: &[u8],
    vol: &[u8],
    err: &mut PrErr,
    out: &mut PrOut,
) {
    let (top, sources): (&[u8], Option<&[u8]>) = match pr_m(vol, b"projected") {
        Some(pj) => (pj, pr_m(pj, b"sources")),
        None => (pr_m(vol, b"downwardAPI").unwrap_or(b"{}"), None),
    };
    // A projected volume is on a memory filesystem (it may hold a Secret),
    // a downwardAPI volume is not, as upstream backs them.
    out.lit(if sources.is_some() { b"@p/" } else { b"@w/" });
    out.lit(vname);
    out.byte(b'/');
    out.lit(ns);
    out.byte(b'/');
    if !pr_mode(pr_ms(top, b"defaultMode"), out) {
        err.set(&[b"volume \"", vname, b"\": defaultMode is not a file mode"]);
        return;
    }
    out.byte(b'/');
    if x.fsg_set {
        out.dec(u64::from(x.fsg));
    }
    out.byte(b'/');
    let mut first = true;
    // One item: `<path>=<mode>=`, its source written by the caller.
    let mut item = |it: &[u8], path: &[u8], out: &mut PrOut, err: &mut PrErr| -> bool {
        let plain = path.iter().all(|&c| c != b'~');
        if !plain || (!path.is_empty() && !pr_path_ok(path, false)) {
            err.set(&[
                b"volume \"",
                vname,
                b"\": item \"",
                path,
                b"\" cannot be projected by this node",
            ]);
            return false;
        }
        if !first {
            out.byte(b'|');
        }
        first = false;
        out.lit(path);
        out.byte(b'=');
        let m = pr_ms(it, b"mode");
        if !m.is_empty() && !pr_mode(m, out) {
            err.set(&[b"volume \"", vname, b"\": item mode is not a file mode"]);
            return false;
        }
        out.byte(b'=');
        true
    };
    let Some(sources) = sources else {
        // downwardAPI: its items, each rendered.
        let items = pr_m(top, b"items").unwrap_or(b"[]");
        let mut k = 0usize;
        while let Some(it) = pr_at(items, k) {
            k += 1;
            let path = pr_ms(it, b"path");
            if path.is_empty() {
                err.set(&[b"volume \"", vname, b"\": an item has no path"]);
                return;
            }
            if !item(it, path, out, err) || !pr_downward_item(x, pod, vname, it, err, out) {
                return;
            }
        }
        return;
    };
    let mut k = 0usize;
    while let Some(src) = pr_at(sources, k) {
        k += 1;
        if let Some(da) = pr_m(src, b"downwardAPI") {
            let items = pr_m(da, b"items").unwrap_or(b"[]");
            let mut j = 0usize;
            while let Some(it) = pr_at(items, j) {
                j += 1;
                let path = pr_ms(it, b"path");
                if path.is_empty() {
                    err.set(&[b"volume \"", vname, b"\": an item has no path"]);
                    return;
                }
                if !item(it, path, out, err) || !pr_downward_item(x, pod, vname, it, err, out) {
                    return;
                }
            }
            continue;
        }
        // A token of the Pod's ServiceAccount, for the source's audience
        // (else `nanocloud`) and life (else an hour; at least ten minutes).
        if let Some(t) = pr_m(src, b"serviceAccountToken") {
            let path = pr_ms(t, b"path");
            if path.is_empty() {
                err.set(&[
                    b"volume \"",
                    vname,
                    b"\": a serviceAccountToken has no path",
                ]);
                return;
            }
            let exp = pr_ms(t, b"expirationSeconds");
            let ttl = if exp.is_empty() {
                Some(PR_TOKEN_TTL)
            } else if exp.len() <= 9 && exp.iter().all(u8::is_ascii_digit) {
                Some(exp.iter().fold(0u64, |a, &c| a * 10 + u64::from(c - b'0')))
            } else {
                None
            };
            let Some(ttl) = ttl.filter(|&t| t >= PR_TOKEN_MIN) else {
                err.set(&[
                    b"volume \"",
                    vname,
                    b"\": serviceAccountToken expirationSeconds must be at least 600",
                ]);
                return;
            };
            let aud = pr_ms(t, b"audience");
            let aud: &[u8] = if aud.is_empty() { b"nanocloud" } else { aud };
            if !pr_aud_ok(aud) {
                err.set(&[
                    b"volume \"",
                    vname,
                    b"\": serviceAccountToken audience \"",
                    aud,
                    b"\" cannot be carried by this node",
                ]);
                return;
            }
            if !item(b"{}", path, out, err) {
                return;
            }
            let ask = PrTokenAsk {
                vname,
                n: Some(k - 1),
                aud,
                ttl,
            };
            pr_token(x, pod, ns, &ask, out);
            continue;
        }
        let (tag, obj, name): (&[u8], &[u8], &[u8]) = if let Some(c) = pr_m(src, b"configMap") {
            (b"c~", c, pr_ms(c, b"name"))
        } else if let Some(s) = pr_m(src, b"secret") {
            (b"s~", s, pr_ms(s, b"name"))
        } else {
            err.set(&[
                b"volume \"",
                vname,
                b"\": a projected source this node does not support",
            ]);
            return;
        };
        if !pr_name_ok(name) {
            err.set(&[
                b"volume \"",
                vname,
                b"\": \"",
                name,
                b"\" is not an object name",
            ]);
            return;
        }
        let opt: &[u8] = if pr_true(obj, b"optional") {
            b"~1"
        } else {
            b"~0"
        };
        let key_ok = |key: &[u8]| {
            !key.is_empty()
                && key
                    .iter()
                    .all(|&c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
        };
        match pr_m(obj, b"items") {
            Some(items) => {
                let mut j = 0usize;
                while let Some(it) = pr_at(items, j) {
                    j += 1;
                    let key = pr_ms(it, b"key");
                    let path = pr_ms(it, b"path");
                    if !key_ok(key) || path.is_empty() || !item(it, path, out, err) {
                        err.set(&[
                            b"volume \"",
                            vname,
                            b"\": item \"",
                            key,
                            b"\" cannot be projected by this node",
                        ]);
                        return;
                    }
                    out.lit(tag);
                    out.lit(name);
                    out.byte(b'~');
                    out.lit(key);
                    out.lit(opt);
                }
            }
            None => {
                if !item(b"{}", b"", out, err) {
                    return;
                }
                out.lit(tag);
                out.lit(name);
                out.lit(b"~");
                out.lit(opt);
            }
        }
    }
}

/// The volume list entry for one volumeMount (see the header).
fn pr_volume<W: PrWorld>(
    w: &mut W,
    x: &mut PrScratch,
    pod: &[u8],
    key: &[u8],
    mount: &[u8],
    err: &mut PrErr,
    out: &mut PrOut,
) -> Option<()> {
    let slash = key.iter().position(|&c| c == b'/').unwrap_or(0);
    let ns = key.get(..slash).unwrap_or(&[]);
    let spec = pr_m(pod, b"spec").unwrap_or(b"{}");
    let vname = pr_ms(mount, b"name");
    let mp = pr_ms(mount, b"mountPath");
    if !pr_path_ok(mp, true) {
        err.set(&[
            b"volumeMount \"",
            vname,
            b"\": mountPath \"",
            mp,
            b"\" cannot be mounted by this node",
        ]);
        return Some(());
    }
    if !pr_ms(mount, b"subPath").is_empty() || !pr_ms(mount, b"subPathExpr").is_empty() {
        err.set(&[
            b"volumeMount \"",
            vname,
            b"\": subPath is not supported by this node",
        ]);
        return Some(());
    }
    let mut ro = pr_true(mount, b"readOnly");
    let vols = pr_m(spec, b"volumes").unwrap_or(b"[]");
    let mut i = 0usize;
    let vol = loop {
        match pr_at(vols, i) {
            Some(v) if pr_ms(v, b"name") == vname => break v,
            Some(_) => i += 1,
            None => {
                if pr_sts_claim(w, x, pod, key, vname)? && pr_name_ok(vname) {
                    let owned = x.fsg_set;
                    if owned {
                        out.lit(b"@g/");
                        out.lit(vname);
                        out.byte(b'/');
                    }
                    out.lit(ns);
                    out.byte(b'/');
                    out.lit(vname);
                    out.byte(b'-');
                    out.lit(key.get(slash + 1..).unwrap_or(&[]));
                    if owned {
                        pr_fsg_tail(x, out);
                    }
                    out.byte(b':');
                    out.lit(mp);
                    if ro {
                        out.lit(b":ro");
                    }
                    return Some(());
                }
                err.set(&[b"volumeMount \"", vname, b"\" names no volume of the Pod"]);
                return Some(());
            }
        }
    };
    if !pr_name_ok(vname) {
        err.set(&[b"volume \"", vname, b"\": a name this node cannot carry"]);
        return Some(());
    }
    if let Some(pvc) = pr_m(vol, b"persistentVolumeClaim") {
        let claim = pr_ms(pvc, b"claimName");
        if !pr_name_ok(claim) {
            err.set(&[
                b"volume \"",
                vname,
                b"\": claimName \"",
                claim,
                b"\" is not a claim name",
            ]);
            return Some(());
        }
        // The fsGroup owns a claim the Pod may write (upstream's ownership
        // management skips a read-only volume): volume_files gives it the
        // group before it is bound.
        let owned = x.fsg_set && !pr_true(pvc, b"readOnly");
        ro |= pr_true(pvc, b"readOnly");
        if owned {
            out.lit(b"@g/");
            out.lit(vname);
            out.byte(b'/');
        }
        out.lit(ns);
        out.byte(b'/');
        out.lit(claim);
        if owned {
            pr_fsg_tail(x, out);
        }
    } else if let Some(hp) = pr_m(vol, b"hostPath") {
        let path = pr_ms(hp, b"path");
        if !pr_path_ok(path, true) {
            err.set(&[
                b"volume \"",
                vname,
                b"\": hostPath \"",
                path,
                b"\" cannot be mounted by this node",
            ]);
            return Some(());
        }
        match w.object(b"namespaces", b"", ns, &mut x.obj) {
            PrLook::Pending => return None,
            PrLook::Found(n) => {
                if pr_host_path_forbidden(x.obj.get(..n).unwrap_or(&[])) {
                    err.set(&[
                        b"volume \"",
                        vname,
                        b"\": hostPath volumes are forbidden by namespace \"",
                        ns,
                        b"\"'s Pod Security level",
                    ]);
                    return Some(());
                }
            }
            PrLook::Absent => {}
        }
        out.lit(path);
    } else if let Some(ed) = pr_m(vol, b"emptyDir") {
        match pr_ms(ed, b"medium") {
            b"" => {
                out.lit(b"@e/");
                out.lit(vname);
            }
            // A memory filesystem, bounded by its sizeLimit, else by the
            // Pod's memory limit when every container states one, else by
            // the runtime's default (what it holds, at least 64 MiB).
            b"Memory" => {
                let limit = pr_ms(ed, b"sizeLimit");
                let size = if limit.is_empty() {
                    pr_pod_mem_limit(pod)
                } else {
                    match pm_quantity(limit, 0) {
                        Some(v) => v,
                        None => {
                            err.set(&[
                                b"volume \"",
                                vname,
                                b"\": sizeLimit \"",
                                limit,
                                b"\" is not a quantity",
                            ]);
                            return Some(());
                        }
                    }
                };
                if size > PR_MEMORY_VOLUME_MAX {
                    err.set(&[
                        b"volume \"",
                        vname,
                        b"\": a memory-backed emptyDir is bounded at 1Gi on this node",
                    ]);
                    return Some(());
                }
                out.lit(b"@m/");
                out.lit(vname);
                out.byte(b'/');
                out.dec(size);
            }
            medium => {
                err.set(&[
                    b"volume \"",
                    vname,
                    b"\": emptyDir medium \"",
                    medium,
                    b"\" is not supported by this node",
                ]);
                return Some(());
            }
        }
        if x.fsg_set {
            pr_fsg_tail(x, out);
        }
    } else if pr_m(vol, b"downwardAPI").is_some() || pr_m(vol, b"projected").is_some() {
        pr_projected(x, pod, ns, vname, vol, err, out);
        // Projected and downward-API volumes are always mounted read-only.
        ro = true;
    } else {
        let (kind, src, name): (&[u8], &[u8], &[u8]) = if let Some(c) = pr_m(vol, b"configMap") {
            (b"@c/", c, pr_ms(c, b"name"))
        } else if let Some(s) = pr_m(vol, b"secret") {
            (b"@s/", s, pr_ms(s, b"secretName"))
        } else {
            err.set(&[
                b"volume \"",
                vname,
                b"\": its type is not supported by this node",
            ]);
            return Some(());
        };
        if !pr_name_ok(name) {
            err.set(&[
                b"volume \"",
                vname,
                b"\": \"",
                name,
                b"\" is not an object name",
            ]);
            return Some(());
        }
        out.lit(kind);
        out.lit(vname);
        out.byte(b'/');
        out.lit(ns);
        out.byte(b'/');
        out.lit(name);
        out.byte(b'/');
        if !pr_mode(pr_ms(src, b"defaultMode"), out) {
            err.set(&[b"volume \"", vname, b"\": defaultMode is not a file mode"]);
            return Some(());
        }
        out.lit(if pr_true(src, b"optional") {
            b"/1"
        } else {
            b"/0"
        });
        // The group the projection is given: the fsGroup, else none.
        out.byte(b'/');
        if x.fsg_set {
            out.dec(u64::from(x.fsg));
        }
        if let Some(items) = pr_m(src, b"items") {
            let mut k = 0usize;
            while let Some(it) = pr_at(items, k) {
                let key = pr_ms(it, b"key");
                let path = pr_ms(it, b"path");
                if !pr_path_ok(path, false)
                    || key.is_empty()
                    || !key
                        .iter()
                        .all(|&c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
                {
                    err.set(&[
                        b"volume \"",
                        vname,
                        b"\": item \"",
                        key,
                        b"\" cannot be projected by this node",
                    ]);
                    return Some(());
                }
                out.byte(if k == 0 { b'/' } else { b'|' });
                out.lit(key);
                out.byte(b'=');
                out.lit(path);
                let m = pr_ms(it, b"mode");
                if !m.is_empty() {
                    out.byte(b'=');
                    if !pr_mode(m, out) {
                        err.set(&[b"volume \"", vname, b"\": item mode is not a file mode"]);
                        return Some(());
                    }
                }
                k += 1;
            }
        }
        // ConfigMap and Secret volumes are always mounted read-only.
        ro = true;
    }
    out.byte(b':');
    out.lit(mp);
    if ro {
        out.lit(b":ro");
    }
    Some(())
}

/// The first member of the object `obj` whose name `known` does not
/// accept; None when every one is known (or `obj` is no object).
fn pr_unknown_key(obj: &[u8], known: fn(&[u8]) -> bool) -> Option<&[u8]> {
    let mut i = j_ws(obj, 0);
    if obj.get(i) != Some(&b'{') {
        return None;
    }
    i = j_ws(obj, i + 1);
    while obj.get(i) == Some(&b'"') {
        let ks = i + 1;
        let mut ke = ks;
        while let Some(&c) = obj.get(ke) {
            if c == b'"' {
                break;
            }
            ke += if c == b'\\' { 2 } else { 1 };
        }
        let k = obj.get(ks..ke).unwrap_or(&[]);
        if !known(k) {
            return Some(k);
        }
        i = j_ws(obj, ke + 1);
        if obj.get(i) != Some(&b':') {
            return None;
        }
        i = j_ws(obj, j_skip(obj, j_ws(obj, i + 1)));
        if obj.get(i) == Some(&b',') {
            i = j_ws(obj, i + 1);
        }
    }
    None
}

/// The annotation `<prefix><container>` of the Pod (its `metadata.annotations`
/// `ann`), its string decoded into `val`: its length, 0 when the Pod has
/// none. None (said) when it does not fit.
fn pr_annotation(
    ann: &[u8],
    prefix: &[u8],
    cname: &[u8],
    val: &mut [u8],
    err: &mut PrErr,
) -> Option<usize> {
    let mut key = [0u8; 128];
    let mut kl = 0usize;
    for &c in prefix.iter().chain(cname) {
        *key.get_mut(kl)? = c;
        kl += 1;
    }
    let Some(raw) = pr_m(ann, key.get(..kl).unwrap_or(&[])) else {
        return Some(0);
    };
    if raw.first() != Some(&b'"') {
        err.set(&[key.get(..kl).unwrap_or(&[]), b": an annotation is a string"]);
        return None;
    }
    match pr_unescape(pr_s(Some(raw)), val) {
        Some(n) => Some(n),
        None => {
            err.set(&[
                key.get(..kl).unwrap_or(&[]),
                b": larger than this node carries",
            ]);
            None
        }
    }
}

/// Whether the Pod's annotations `ann` name `<prefix><container>`.
fn pr_has_annotation(ann: &[u8], prefix: &[u8], cname: &[u8]) -> bool {
    let mut key = [0u8; 128];
    let mut kl = 0usize;
    for &c in prefix.iter().chain(cname) {
        match key.get_mut(kl) {
            Some(d) => *d = c,
            None => return false,
        }
        kl += 1;
    }
    pr_m(ann, key.get(..kl).unwrap_or(&[])).is_some()
}

/// The annotation naming a container's network declarations.
const PR_NET_ANN: &[u8] = b"network.nanocloud.io/";
/// The annotation naming a container's rendered files.
const PR_FILES_ANN: &[u8] = b"files.nanocloud.io/";
/// Rendered files one container states at most.
const PR_MAX_FILES: usize = 16;

/// A container's network declarations (`network.nanocloud.io/<container>`:
/// a JSON object of `interfaces`, `routes` and `egress`) as the host-process
/// source's net part (_shared/netdecl.rs) into `part`: its length, 0 when
/// the container declares none (or a config error was said). What is
/// malformed, or what the workload provider would refuse, is the
/// container's config error:
///
///   interfaces  `{"kind": "tun"|"tap", "name": <ifname>, "mtu": <68..65535>?,
///               "address": "<a.b.c.d>/<1..32>"?}`
///   routes      `{"prefix": "<network>/<n>", "via": <a declared interface>}`
///   egress      `{"from": "<network>/<n>", "translate": "masquerade"}`
fn pr_net(
    ann: &[u8],
    cname: &[u8],
    val: &mut [u8],
    part: &mut [u8; ND_PART_MAX],
    err: &mut PrErr,
) -> usize {
    let Some(n) = pr_annotation(ann, PR_NET_ANN, cname, val, err) else {
        return 0;
    };
    if n == 0 {
        return 0;
    }
    let doc = val.get(..n).unwrap_or(&[]);
    let bad = |what: &[u8], err: &mut PrErr| {
        err.set(&[PR_NET_ANN, cname, b": ", what]);
        0usize
    };
    if doc.get(j_ws(doc, 0)) != Some(&b'{') {
        return bad(b"not a JSON object", err);
    }
    if let Some(k) = pr_unknown_key(doc, |k| matches!(k, b"interfaces" | b"routes" | b"egress")) {
        err.set(&[PR_NET_ANN, cname, b": unknown member \"", k, b"\""]);
        return 0;
    }
    let mut p = 1usize;
    let mut count = 0usize;
    // One entry's head; its body follows, its length written at the end.
    for kind in [ND_INTERFACE, ND_ROUTE, ND_EGRESS] {
        let list: &[u8] = match kind {
            ND_INTERFACE => b"interfaces",
            ND_ROUTE => b"routes",
            _ => b"egress",
        };
        let arr = pr_m(doc, list).unwrap_or(b"[]");
        if arr.first() != Some(&b'[') {
            return bad(b"interfaces, routes and egress are lists", err);
        }
        let mut i = 0usize;
        while let Some(e) = pr_at(arr, i) {
            i += 1;
            count += 1;
            if count > ND_MAX_ENTRIES {
                return bad(b"more than 16 declarations", err);
            }
            let start = p;
            let mut put = |b: &[u8]| -> bool {
                for &c in b {
                    match part.get_mut(p) {
                        Some(d) => *d = c,
                        None => return false,
                    }
                    p += 1;
                }
                true
            };
            if !put(&[kind, 0]) {
                return bad(b"larger than this node carries", err);
            }
            let ok = match kind {
                ND_INTERFACE => {
                    if pr_unknown_key(e, |k| matches!(k, b"kind" | b"name" | b"mtu" | b"address"))
                        .is_some()
                    {
                        return bad(
                            b"an interface has a member other than kind, name, mtu, address",
                            err,
                        );
                    }
                    let ty = match pr_ms(e, b"kind") {
                        b"tun" => ND_TUN,
                        b"tap" => ND_TAP,
                        _ => return bad(b"an interface's kind is not tun or tap", err),
                    };
                    let mtu_raw = pr_ms(e, b"mtu");
                    let mtu: u32 = if mtu_raw.is_empty() {
                        0
                    } else if mtu_raw.len() <= 5 && mtu_raw.iter().all(u8::is_ascii_digit) {
                        mtu_raw
                            .iter()
                            .fold(0u32, |v, &c| v * 10 + u32::from(c - b'0'))
                    } else {
                        u32::MAX
                    };
                    if mtu != 0 && !(68..=65535).contains(&mtu) {
                        return bad(b"an interface's mtu is not 68..65535", err);
                    }
                    let addr = pr_ms(e, b"address");
                    let (a, pl) = if addr.is_empty() {
                        ([0u8; 4], 0u8)
                    } else {
                        match nd_parse_cidr(addr) {
                            Some((a, pl)) if pl > 0 => (a, pl),
                            _ => return bad(b"an interface's address is not a.b.c.d/1-32", err),
                        }
                    };
                    let name = pr_ms(e, b"name");
                    let m = (mtu as u16).to_le_bytes();
                    put(&[
                        ty,
                        m[0],
                        m[1],
                        pl,
                        a[0],
                        a[1],
                        a[2],
                        a[3],
                        name.len().min(255) as u8,
                    ]) && put(name)
                }
                ND_ROUTE => {
                    if pr_unknown_key(e, |k| matches!(k, b"prefix" | b"via")).is_some() {
                        return bad(b"a route has a member other than prefix, via", err);
                    }
                    let Some((a, pl)) = nd_parse_cidr(pr_ms(e, b"prefix")) else {
                        return bad(b"a route's prefix is not a.b.c.d/n", err);
                    };
                    let via = pr_ms(e, b"via");
                    put(&[a[0], a[1], a[2], a[3], pl, via.len().min(255) as u8]) && put(via)
                }
                _ => {
                    if pr_unknown_key(e, |k| matches!(k, b"from" | b"translate")).is_some() {
                        return bad(b"an egress has a member other than from, translate", err);
                    }
                    let Some((a, pl)) = nd_parse_cidr(pr_ms(e, b"from")) else {
                        return bad(b"an egress's from is not a.b.c.d/n", err);
                    };
                    if pr_ms(e, b"translate") != b"masquerade" {
                        return bad(b"an egress's translate is not masquerade", err);
                    }
                    put(&[a[0], a[1], a[2], a[3], pl, ND_MASQUERADE])
                }
            };
            if !ok {
                return bad(b"larger than this node carries", err);
            }
            let len = p - start - 2;
            match (part.get_mut(start + 1), u8::try_from(len)) {
                (Some(l), Ok(v)) => *l = v,
                _ => return bad(b"larger than this node carries", err),
            }
        }
    }
    if count == 0 {
        return 0;
    }
    part[0] = count as u8;
    let part = part.get(..p).unwrap_or(&[]);
    if let Err(why) = nd_check(part) {
        return bad(why, err);
    }
    p
}

/// The container a rendered file is a volume of: the Pod's annotations, its
/// name, which list and place it has, the Pod's namespace, its
/// volumeMounts.
struct PrCtr<'a> {
    ann: &'a [u8],
    cname: &'a [u8],
    init: bool,
    idx: usize,
    ns: &'a [u8],
    mounts: &'a [u8],
}

/// A rendered file's mode: a string of octal digits (`"0600"`) or a JSON
/// number (decimal, as Kubernetes writes a mode), 0644 when unstated, as
/// the three octal digits `chmod` takes.
fn pr_file_mode(raw: Option<&[u8]>, out: &mut PrOut) -> bool {
    match raw {
        Some(r) if r.first() == Some(&b'"') => {
            let s = pr_s(Some(r));
            if s.is_empty() || s.len() > 4 || !s.iter().all(|c| (b'0'..=b'7').contains(c)) {
                return false;
            }
            let v = s.iter().fold(0u32, |v, &c| (v << 3) | u32::from(c - b'0'));
            if v > 0o777 {
                return false;
            }
            out.byte(b'0' + ((v >> 6) & 7) as u8);
            out.byte(b'0' + ((v >> 3) & 7) as u8);
            out.byte(b'0' + (v & 7) as u8);
            true
        }
        Some(r) => pr_mode(r, out),
        None => pr_mode(&[], out),
    }
}

/// A container's rendered files (`files.nanocloud.io/<container>`: a JSON
/// list of `{"path", "mode", "template", "from": {"configMapKeyRef" |
/// "secretKeyRef": {"name", "key", "optional"}}}`) appended to the volume
/// list `o` already holds `k` entries of, one each, as volume_files
/// renders it on the node:
/// `@f/<vol>/<ns>/<mode>/<fsGroup>/<t>/<c|s>/<name>/<key>/<optional>/<file>:<path>:ro`
/// — `<vol>` the container's own (`f.<c|i><index>.<n>`, a name no Pod
/// volume can have), `<t>` `1` to expand `$(VAR)` against the container's
/// environment and its network declarations, `<file>` the path's last
/// component. Only the reference travels: a Secret's content is read on the
/// node. The entries written, and whether one is `/etc/resolv.conf`.
fn pr_files(
    c: &PrCtr,
    x: &mut PrScratch,
    k: usize,
    err: &mut PrErr,
    o: &mut PrOut,
) -> (usize, bool) {
    let (cname, init, idx, ns, mounts) = (c.cname, c.init, c.idx, c.ns, c.mounts);
    let Some(n) = pr_annotation(c.ann, PR_FILES_ANN, cname, &mut x.val2, err) else {
        return (0, false);
    };
    if n == 0 {
        return (0, false);
    }
    let doc = x.val2.get(..n).unwrap_or(&[]);
    let bad = |what: &[u8], path: &[u8], err: &mut PrErr| {
        err.set(&[PR_FILES_ANN, cname, b": ", what, b" ", path]);
    };
    if doc.get(j_ws(doc, 0)) != Some(&b'[') {
        bad(b"not a JSON list", &[], err);
        return (0, false);
    }
    let mut i = 0usize;
    let mut resolv = false;
    while let Some(f) = pr_at(doc, i) {
        if i >= PR_MAX_FILES {
            bad(b"more than 16 files", &[], err);
            return (i, resolv);
        }
        if pr_unknown_key(f, |k| {
            matches!(k, b"path" | b"mode" | b"template" | b"from")
        })
        .is_some()
        {
            bad(
                b"a file has a member other than path, mode, template, from",
                &[],
                err,
            );
            return (i, resolv);
        }
        let path = pr_ms(f, b"path");
        let file = path.rsplit(|&c| c == b'/').next().unwrap_or(&[]);
        if !pr_path_ok(path, true)
            || !path.iter().all(|&c| c != b'\\')
            || file.is_empty()
            || file.len() > 63
            || file.starts_with(b"..")
            || !file
                .iter()
                .all(|&c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-'))
        {
            bad(b"a path this node cannot render:", path, err);
            return (i, resolv);
        }
        // A path no mount of the container and no other file takes.
        let mut m = 0usize;
        while let Some(mt) = pr_at(mounts, m) {
            m += 1;
            if pr_ms(mt, b"mountPath") == path {
                bad(b"a path a volumeMount takes:", path, err);
                return (i, resolv);
            }
        }
        let mut j = 0usize;
        while j < i {
            if pr_at(doc, j).map(|g| pr_ms(g, b"path")) == Some(path) {
                bad(b"a path two files take:", path, err);
                return (i, resolv);
            }
            j += 1;
        }
        let from = pr_m(f, b"from").unwrap_or(b"{}");
        let (kind, r) = match (pr_m(from, b"configMapKeyRef"), pr_m(from, b"secretKeyRef")) {
            (Some(r), None) => (b'c', r),
            (None, Some(r)) => (b's', r),
            _ => {
                bad(
                    b"from is not one configMapKeyRef or secretKeyRef:",
                    path,
                    err,
                );
                return (i, resolv);
            }
        };
        let (name, key) = (pr_ms(r, b"name"), pr_ms(r, b"key"));
        if !pr_name_ok(name)
            || key.is_empty()
            || !key
                .iter()
                .all(|&c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
        {
            bad(b"a source this node cannot read:", path, err);
            return (i, resolv);
        }
        let tpl = match pr_ms(f, b"template") {
            b"" | b"false" => b'0',
            b"true" => b'1',
            _ => {
                bad(b"template is not true or false:", path, err);
                return (i, resolv);
            }
        };
        if k + i > 0 {
            o.byte(b',');
        }
        o.lit(b"@f/f.");
        o.byte(if init { b'i' } else { b'c' });
        o.dec(idx as u64);
        o.byte(b'.');
        o.dec(i as u64);
        o.byte(b'/');
        o.lit(ns);
        o.byte(b'/');
        if !pr_file_mode(pr_m(f, b"mode"), o) {
            bad(b"mode is not a file mode:", path, err);
            return (i, resolv);
        }
        o.byte(b'/');
        if x.fsg_set {
            o.dec(u64::from(x.fsg));
        }
        o.byte(b'/');
        o.byte(tpl);
        o.byte(b'/');
        o.byte(kind);
        o.byte(b'/');
        o.lit(name);
        o.byte(b'/');
        o.lit(key);
        o.lit(if pr_true(r, b"optional") {
            b"/1/"
        } else {
            b"/0/"
        });
        o.lit(file);
        o.byte(b':');
        o.lit(path);
        o.lit(b":ro");
        resolv |= path == b"/etc/resolv.conf";
        i += 1;
    }
    (i, resolv)
}

/// What [`pr_spec`] made of a container.
#[derive(Debug, PartialEq, Eq)]
pub enum PrRes {
    /// The node's record, this long.
    Built(usize),
    /// The Pod has no such container.
    NoContainer,
    /// A read is not answered yet: ask again later.
    Pending,
    /// The Pod gets an address of its own from its node's Pod CIDR
    /// (`x.net_cidr`), and has none yet: its request is the caller's to make
    /// (`/ipam-request/<uid>`), and the Pod resolved again once it is leased.
    NeedLease,
}

/// Which container of which Pod a record is asked for: init container
/// `idx` (`init`) or app container `idx` of the Pod `pod` (`<ns>/<name>` at
/// `key`), its desired state `deleted` once `deleting`. `graph`: the Pod is
/// graph-backed (`runtimeClassName: fluxor`), its one container a module
/// subgraph — [`pr_graph`]'s record.
pub struct PrAsk<'a> {
    pub pod: &'a [u8],
    pub key: &'a [u8],
    pub init: bool,
    pub idx: usize,
    pub deleting: bool,
    pub graph: bool,
}

/// The node's record (`/pod-specs/<uid>[~<container>]`) for the container
/// `ask` names.
pub fn pr_spec<W: PrWorld>(w: &mut W, x: &mut PrScratch, ask: &PrAsk, out: &mut [u8]) -> PrRes {
    let (pod, key, init, idx, deleting) = (ask.pod, ask.key, ask.init, ask.idx, ask.deleting);
    let graph = ask.graph;
    if graph && (init || idx > 0) {
        // A graph-backed Pod is its first container: the subgraph.
        return PrRes::NoContainer;
    }
    let slash = key.iter().position(|&c| c == b'/').unwrap_or(0);
    let ns = key.get(..slash).unwrap_or(&[]);
    let spec = pr_m(pod, b"spec").unwrap_or(b"{}");
    let list: &[u8] = if init {
        b"initContainers"
    } else {
        b"containers"
    };
    let Some(ctr) = pr_m(spec, list).and_then(|l| pr_at(l, idx)) else {
        return PrRes::NoContainer;
    };
    let node = pr_ms(spec, b"nodeName");
    let mut err = PrErr {
        msg: [0; 192],
        n: 0,
    };
    x.env.clear();
    x.svc.clear();
    x.claims_len = 0;
    x.tokens_len = 0;
    x.again = false;

    // The node: its address (the downward API's hostIP/podIP) and allocatable.
    let mut node_len = 0usize;
    let mut node_found = false;
    match w.object(b"nodes", b"", node, &mut x.obj) {
        PrLook::Pending => return PrRes::Pending,
        PrLook::Found(n) => {
            node_len = n;
            node_found = true;
        }
        PrLook::Absent => {}
    }
    // Whether it makes volumes (podvol.rs): a Pod that needs them on a node
    // that makes none, or on no node at all, is refused with why — never
    // left waiting for binds no chain writes. A Pod being deleted is not.
    let makes = {
        let nobj = x.obj.get(..node_len).unwrap_or(&[]);
        let labels = pr_m(pr_m(nobj, b"metadata").unwrap_or(b"{}"), b"labels").unwrap_or(b"{}");
        node_found && pv_makes(labels)
    };
    if !makes && !deleting && pv_needs(pod) {
        if node_found {
            err.set(&[b"node \"", node, b"\" makes no volumes"]);
        } else {
            err.set(&[b"node \"", node, b"\" not found"]);
        }
    }
    let mut host_ip = [0u8; 64];
    let mut hl = 0usize;
    let mut node_alloc = [0u8; 512];
    let nal = {
        let nobj = x.obj.get(..node_len).unwrap_or(&[]);
        let status = pr_m(nobj, b"status").unwrap_or(b"{}");
        let addrs = pr_m(status, b"addresses").unwrap_or(b"[]");
        let mut k = 0usize;
        while let Some(a) = pr_at(addrs, k) {
            if pr_ms(a, b"type") == b"InternalIP" {
                let ip = pr_ms(a, b"address");
                hl = ip.len().min(host_ip.len());
                for (d, &c) in host_ip.iter_mut().zip(ip) {
                    *d = c;
                }
                break;
            }
            k += 1;
        }
        // Keep only `status.allocatable`/`capacity` for resourceFieldRef.
        let mut o = PrOut {
            b: &mut node_alloc,
            n: 0,
            over: false,
        };
        o.lit(b"{\"status\":{");
        if let Some(v) = pr_m(status, b"allocatable") {
            o.lit(b"\"allocatable\":");
            o.lit(v);
            o.byte(b',');
        }
        if let Some(v) = pr_m(status, b"capacity") {
            o.lit(b"\"capacity\":");
            o.lit(v);
            o.byte(b',');
        }
        o.lit(b"\"_\":0}}");
        if o.over {
            0
        } else {
            o.n
        }
    };
    let host_ip = host_ip.get(..hl).unwrap_or(&[]);
    let node_obj = node_alloc.get(..nal).unwrap_or(&[]);
    for (d, &c) in x.node_obj.iter_mut().zip(node_obj) {
        *d = c;
    }
    x.node_obj_len = nal.min(x.node_obj.len());

    // The Pod's own network: an address of its own from its node's Pod CIDR
    // (`net=own`), once the node says its segment is in place (/node-net/,
    // node_routes's `seg=1`) — the Pod's IP then, what its probes dial and the
    // downward API's podIP. A hostNetwork Pod shares its node's, as does one
    // on a node that has no segment (none written: a node without node_routes;
    // or not in effect: its runtime cannot attach workloads), and a Pod of
    // more than one container: each container is a workload of its own,
    // and the runtime gives no two workloads one network.
    let mut pod_ip = [0u8; 64];
    let mut pil = 0usize;
    let mut own = false;
    x.net_cidr_len = 0;
    let uid = pr_ms(pr_m(pod, b"metadata").unwrap_or(b"{}"), b"uid");
    let single = pr_m(spec, b"containers")
        .and_then(|l| pr_at(l, 1))
        .is_none()
        && pr_m(spec, b"initContainers")
            .and_then(|l| pr_at(l, 0))
            .is_none();
    // A graph-backed Pod's address is its node's to ask for (node_routes, once
    // its sandbox joins the node's segment): its lease when it has one.
    if graph && !uid.is_empty() {
        let mut lk = [0u8; 160];
        let mut kl2 = PrOut {
            b: &mut lk,
            n: 0,
            over: false,
        };
        kl2.lit(b"/ipam-lease/");
        kl2.lit(uid);
        let ll = if kl2.over { 0 } else { kl2.n };
        match w.raw(lk.get(..ll).unwrap_or(&[]), &mut pod_ip) {
            PrLook::Pending => return PrRes::Pending,
            PrLook::Found(n) if n > 0 => {
                pil = n;
                own = true;
            }
            _ => {}
        }
    }
    if !graph
        && pr_ms(spec, b"hostNetwork") != b"true"
        && single
        && !uid.is_empty()
        && !node.is_empty()
    {
        let mut nk = [0u8; 160];
        let mut kn = PrOut {
            b: &mut nk,
            n: 0,
            over: false,
        };
        kn.lit(b"/node-net/");
        kn.lit(node);
        let kl = if kn.over { 0 } else { kn.n };
        let mut nv = [0u8; 512];
        let found = match w.raw(nk.get(..kl).unwrap_or(&[]), &mut nv) {
            PrLook::Pending => return PrRes::Pending,
            PrLook::Found(n) => n,
            PrLook::Absent => 0,
        };
        let nv = nv.get(..found).unwrap_or(&[]);
        let cidr = pr_flat(nv, b"cidr");
        if pr_flat(nv, b"seg") == b"1" && !cidr.is_empty() && cidr.len() <= x.net_cidr.len() {
            let mut lk = [0u8; 160];
            let mut kl2 = PrOut {
                b: &mut lk,
                n: 0,
                over: false,
            };
            kl2.lit(b"/ipam-lease/");
            kl2.lit(uid);
            let ll = if kl2.over { 0 } else { kl2.n };
            match w.raw(lk.get(..ll).unwrap_or(&[]), &mut pod_ip) {
                PrLook::Pending => return PrRes::Pending,
                PrLook::Found(n) if n > 0 => {
                    pil = n;
                    own = true;
                }
                _ if deleting => {}
                _ => {
                    for (d, &c) in x.net_cidr.iter_mut().zip(cidr) {
                        *d = c;
                    }
                    x.net_cidr_len = cidr.len();
                    return PrRes::NeedLease;
                }
            }
        }
    }
    let pod_ip: &[u8] = if own {
        pod_ip.get(..pil).unwrap_or(&[])
    } else {
        host_ip
    };

    // Service links: the namespace's (unless enableServiceLinks: false), and
    // the default namespace's `kubernetes` always.
    // A graph-backed Pod's environment is what it states (its graph binds
    // params by name, never to the namespace's Services).
    let links = !graph && pr_ms(spec, b"enableServiceLinks") != b"false";
    if links {
        let svc = &mut x.svc;
        let r = w.services(ns, &mut x.sbuf, |s| pr_svc_env(s, svc));
        if r == PrLook::Pending {
            return PrRes::Pending;
        }
    }
    if !graph && (!links || ns != b"default") {
        match w.object(b"services", b"default", b"kubernetes", &mut x.sbuf) {
            PrLook::Pending => return PrRes::Pending,
            PrLook::Found(n) => pr_svc_env(x.sbuf.get(..n).unwrap_or(&[]), &mut x.svc),
            PrLook::Absent => {}
        }
    }

    // envFrom.
    let env_from = pr_m(ctr, b"envFrom").unwrap_or(b"[]");
    let mut k = 0usize;
    while let Some(src) = pr_at(env_from, k) {
        k += 1;
        let prefix = pr_ms(src, b"prefix");
        let (secret, r) = match (pr_m(src, b"configMapRef"), pr_m(src, b"secretRef")) {
            (Some(r), _) => (false, r),
            (None, Some(r)) => (true, r),
            _ => continue,
        };
        let name = pr_ms(r, b"name");
        let coll: &[u8] = if secret { b"secrets" } else { b"configmaps" };
        let n = match w.object(coll, ns, name, &mut x.obj) {
            PrLook::Pending => return PrRes::Pending,
            PrLook::Found(n) => n,
            PrLook::Absent => {
                if !pr_true(r, b"optional") {
                    err.set(&[
                        if secret {
                            b"secret \""
                        } else {
                            b"configmap \""
                        },
                        name,
                        b"\" not found",
                    ]);
                }
                continue;
            }
        };
        let obj_len = n;
        for pass in 0..2u8 {
            if pass == 1 && !secret {
                continue;
            }
            let obj = x.obj.get(..obj_len).unwrap_or(&[]);
            let member: &[u8] = if pass == 0 { b"data" } else { b"stringData" };
            let Some(data) = pr_m(obj, member) else {
                continue;
            };
            let mut i = j_ws(data, 1);
            while data.get(i) == Some(&b'"') {
                let ks = i + 1;
                let mut ke = ks;
                while let Some(&c) = data.get(ke) {
                    if c == b'"' {
                        break;
                    }
                    ke += if c == b'\\' { 2 } else { 1 };
                }
                let dkey = data.get(ks..ke).unwrap_or(&[]);
                i = j_ws(data, ke + 1);
                if data.get(i) != Some(&b':') {
                    break;
                }
                let vs = j_ws(data, i + 1);
                let ve = j_skip(data, vs);
                let raw = j_scalar(data, vs);
                let decoded = if secret && pass == 0 {
                    pr_unescape(raw, &mut x.val2).and_then(|m| pr_b64(x.val2.get(..m)?, &mut x.val))
                } else {
                    pr_unescape(raw, &mut x.val)
                };
                let mut nm = [0u8; 256];
                let mut nl = 0usize;
                for &c in prefix.iter().chain(dkey.iter()) {
                    if let Some(s) = nm.get_mut(nl) {
                        *s = c;
                        nl += 1;
                    }
                }
                let nmv = nm.get(..nl).unwrap_or(&[]);
                if let Some(vl) = decoded {
                    if pr_env_name_ok(nmv) {
                        x.env.push(nmv, x.val.get(..vl).unwrap_or(&[]));
                    }
                }
                i = j_ws(data, ve);
                if data.get(i) == Some(&b',') {
                    i = j_ws(data, i + 1);
                }
            }
        }
    }

    // env.
    let envs = pr_m(ctr, b"env").unwrap_or(b"[]");
    let mut k = 0usize;
    while let Some(e) = pr_at(envs, k) {
        k += 1;
        let name = pr_ms(e, b"name");
        if name.is_empty() {
            continue;
        }
        let value = pr_ms(e, b"value");
        if let Some(from) = pr_m(e, b"valueFrom") {
            if value.is_empty() {
                if let Some(fr) = pr_m(from, b"fieldRef") {
                    let path = pr_ms(fr, b"fieldPath");
                    let mut fv = [0u8; 512];
                    match pr_field(pod, path, host_ip, pod_ip, &mut fv) {
                        Some(v) => {
                            let n = v.len();
                            let mut tmp = [0u8; 512];
                            for (d, &c) in tmp.iter_mut().zip(v) {
                                *d = c;
                            }
                            x.env.push(name, tmp.get(..n).unwrap_or(&[]));
                        }
                        None => err.set(&[
                            b"env \"",
                            name,
                            b"\": fieldRef \"",
                            path,
                            b"\" is not supported",
                        ]),
                    }
                    continue;
                }
                if let Some(rf) = pr_m(from, b"resourceFieldRef") {
                    let mut vb = [0u8; 32];
                    let mut o = PrOut {
                        b: &mut vb,
                        n: 0,
                        over: false,
                    };
                    if pr_resource(pod, ctr, rf, node_obj, &mut o) {
                        let n = o.n;
                        x.env.push(name, vb.get(..n).unwrap_or(&[]));
                    } else {
                        err.set(&[
                            b"env \"",
                            name,
                            b"\": resourceFieldRef \"",
                            pr_ms(rf, b"resource"),
                            b"\" is not supported",
                        ]);
                    }
                    continue;
                }
                let (secret, r) =
                    match (pr_m(from, b"configMapKeyRef"), pr_m(from, b"secretKeyRef")) {
                        (Some(r), _) => (false, r),
                        (None, Some(r)) => (true, r),
                        _ => continue,
                    };
                let oname = pr_ms(r, b"name");
                let okey = pr_ms(r, b"key");
                let optional = pr_true(r, b"optional");
                let coll: &[u8] = if secret { b"secrets" } else { b"configmaps" };
                let n = match w.object(coll, ns, oname, &mut x.obj) {
                    PrLook::Pending => return PrRes::Pending,
                    PrLook::Found(n) => n,
                    PrLook::Absent => {
                        if !optional {
                            err.set(&[
                                if secret {
                                    b"secret \""
                                } else {
                                    b"configmap \""
                                },
                                oname,
                                b"\" not found",
                            ]);
                        }
                        continue;
                    }
                };
                let obj = x.obj.get(..n).unwrap_or(&[]);
                match pr_data_value(obj, secret, okey, &mut x.val) {
                    Some(Some(vl)) => x.env.push(name, x.val.get(..vl).unwrap_or(&[])),
                    Some(None) => {
                        if !optional {
                            err.set(&[
                                b"couldn't find key ",
                                okey,
                                if secret {
                                    b" in Secret "
                                } else {
                                    b" in ConfigMap "
                                },
                                ns,
                                b"/",
                                oname,
                            ]);
                        }
                    }
                    None => err.set(&[
                        b"env \"",
                        name,
                        b"\": the value of ",
                        okey,
                        b" cannot be read",
                    ]),
                }
                continue;
            }
        }
        // A value, `$(VAR)` expanded against what is defined so far.
        let Some(un) = pr_unescape(value, &mut x.val2) else {
            err.set(&[b"env \"", name, b"\": its value is too long"]);
            continue;
        };
        let (env, svc) = (&x.env, &x.svc);
        let look = |n: &[u8]| env.get(n).or_else(|| svc.get(n));
        match pr_expand(x.val2.get(..un).unwrap_or(&[]), look, &mut x.val) {
            Some(vl) => {
                let mut tmp = [0u8; PR_VAL];
                for (d, &c) in tmp.iter_mut().zip(x.val.get(..vl).unwrap_or(&[])) {
                    *d = c;
                }
                x.env.push(name, tmp.get(..vl).unwrap_or(&[]));
            }
            None => err.set(&[b"env \"", name, b"\": its value is too long"]),
        }
    }
    if x.env.over || x.svc.over {
        err.set1(b"the container's environment is larger than this node carries");
    }
    // A container's network declarations and rendered files are a host
    // process's: a graph-backed Pod's subgraph has neither.
    let ann = pr_m(pr_m(pod, b"metadata").unwrap_or(b"{}"), b"annotations").unwrap_or(b"{}");
    let cname = pr_ms(ctr, b"name");
    if graph
        && (pr_has_annotation(ann, PR_NET_ANN, cname)
            || pr_has_annotation(ann, PR_FILES_ANN, cname))
    {
        err.set1(b"network.nanocloud.io and files.nanocloud.io are a container's, not a graph-backed Pod's");
    }
    if graph {
        return pr_graph(w, x, pod, key, ctr, deleting, makes, &mut err, out);
    }

    // The record.
    let meta = pr_m(pod, b"metadata").unwrap_or(b"{}");
    let mut o = PrOut {
        b: out,
        n: 0,
        over: false,
    };
    o.lit(b"node=");
    o.lit(node);
    o.lit(b";image=");
    o.esc(pr_ms(ctr, b"image"));
    o.lit(b";pull=");
    o.esc(pr_ms(ctr, b"imagePullPolicy"));
    let restart = pr_ms(spec, b"restartPolicy");
    let mut rl = [0u8; 16];
    let rn = restart.len().min(16);
    for (d, &c) in rl.iter_mut().zip(restart) {
        *d = c.to_ascii_lowercase();
    }
    let restart = rl.get(..rn).unwrap_or(&[]);
    if !deleting {
        o.lit(b";restart=");
        if init {
            o.lit(if restart == b"never" {
                b"never"
            } else {
                b"onfailure"
            });
        } else if restart.is_empty() {
            o.lit(b"always");
        } else {
            o.lit(restart);
        }
    }
    // The grace: a delete under way's (`deletionGracePeriodSeconds`, what
    // its DeleteOptions asked: _shared/podlive.rs), else the Pod's own,
    // else upstream's default.
    o.lit(b";grace=");
    let asked = pr_ms(meta, b"deletionGracePeriodSeconds");
    let grace = if deleting && !asked.is_empty() {
        asked
    } else {
        pr_ms(spec, b"terminationGracePeriodSeconds")
    };
    o.lit(if grace.is_empty() { b"30" } else { grace });
    o.lit(if deleting {
        b";desired=deleted"
    } else {
        b";desired=running"
    });

    // command and args, against the container's environment.
    for pass in 0..2u8 {
        o.lit(if pass == 0 { b";cmd=" } else { b";args=" });
        let member: &[u8] = if pass == 0 { b"command" } else { b"args" };
        let Some(arr) = pr_m(ctr, member) else {
            continue;
        };
        let start = o.n;
        let mut full = false;
        {
            let rest = o.b.get_mut(start..).unwrap_or(&mut []);
            let mut aw = ArgvOut::new(rest);
            let mut i = 0usize;
            while let Some(el) = pr_at(arr, i) {
                i += 1;
                let raw = pr_s(Some(el));
                let Some(un) = pr_unescape(raw, &mut x.val2) else {
                    full = true;
                    break;
                };
                let (env, svc) = (&x.env, &x.svc);
                let look = |n: &[u8]| env.get(n).or_else(|| svc.get(n));
                let Some(vl) = pr_expand(x.val2.get(..un).unwrap_or(&[]), look, &mut x.val) else {
                    full = true;
                    break;
                };
                for &c in x.val.get(..vl).unwrap_or(&[]) {
                    aw.byte(c);
                }
                aw.next_token();
            }
            if aw.full || full || aw.len() > PR_ARGV_MAX {
                full = true;
            } else {
                o.n = start + aw.len();
            }
        }
        if full {
            o.n = start;
            o.lit(b"%00");
        }
    }

    // env: the Service links the container does not define, then its own.
    o.lit(b";env=");
    let mut first = true;
    for (tab, links) in [(&x.svc, true), (&x.env, false)] {
        for i in 0..tab.n {
            if tab.shadowed(i) || (links && x.env.get(tab.name(i)).is_some()) {
                continue;
            }
            if !first {
                o.byte(b',');
            }
            first = false;
            o.esc(tab.name(i));
            o.byte(b'=');
            o.esc(tab.value(i));
        }
    }

    o.lit(b";workdir=");
    if let Some(un) = pr_unescape(pr_ms(ctr, b"workingDir"), &mut x.val) {
        o.esc(x.val.get(..un).unwrap_or(&[]));
    }
    let limits = pr_m(pr_m(ctr, b"resources").unwrap_or(b"{}"), b"limits").unwrap_or(b"{}");
    o.lit(b";cpu=");
    if let Some(v) = pm_quantity(pr_ms(limits, b"cpu"), 3) {
        o.dec(v);
    }
    o.lit(b";mem=");
    if let Some(v) = pm_quantity(pr_ms(limits, b"memory"), 0) {
        o.dec(v);
    }
    o.lit(b";eph=");
    if let Some(v) = pm_quantity(pr_ms(limits, b"ephemeral-storage"), 0) {
        o.dec(v);
    }
    // A cgroup of its own for every container, as upstream's runtime gives
    // it — what the limits and the freezer (nanocloud's pause) act on. The
    // runtime makes one for a workload with an envelope, so the envelope
    // always has pids.max: the kernel's own ceiling (pid_max at most
    // 4194304), which bounds nothing.
    o.lit(b";tasks=4194304");
    o.lit(b";pod=");
    o.lit(key);
    // Its own network: the sandbox is created in a network domain of its
    // own, holding its lease (sandbox.plan).
    if own {
        o.lit(b";net=own");
    }
    // Its network declarations (`netd=`, the host-process source's net part
    // as hex: pr_net), which its own network namespace is given before it
    // starts. A hostNetwork Pod shares its node's (`hostnet=true`), and so
    // has no namespace to declare them in; nor has a Pod of more than one
    // container, which gets no network of its own.
    let host_net = pr_ms(spec, b"hostNetwork") == b"true";
    let mut part = [0u8; ND_PART_MAX];
    let pl = pr_net(ann, cname, &mut x.val2, &mut part, &mut err);
    if pl > 0 {
        if host_net {
            err.set(&[
                PR_NET_ANN,
                cname,
                b": a hostNetwork Pod has no network of its own to declare it in",
            ]);
        } else if !single {
            err.set(&[
                PR_NET_ANN,
                cname,
                b": a Pod of more than one container gets no network of its own",
            ]);
        }
        let mut hex = [0u8; 2 * ND_PART_MAX];
        let hl = nd_hex(part.get(..pl).unwrap_or(&[]), &mut hex).unwrap_or(0);
        o.lit(b";netd=");
        o.lit(hex.get(..hl).unwrap_or(&[]));
    }
    if host_net {
        o.lit(b";hostnet=true");
    }
    if !deleting {
        // The readiness gate the node's status reads (`rp_cmd`: whether the
        // probe chain's `ready` says it): the readiness probe, else the
        // startup probe — a container with one is not ready until it passed.
        // A probe dials the Pod's IP: its own address, else its node's.
        o.lit(b";rp_cmd=");
        let at = o.n;
        pr_probe_cmd(
            ctr,
            pr_m(ctr, b"readinessProbe").unwrap_or(b"{}"),
            pod_ip,
            &mut o,
        );
        if o.n == at {
            pr_probe_cmd(
                ctr,
                pr_m(ctr, b"startupProbe").unwrap_or(b"{}"),
                pod_ip,
                &mut o,
            );
        }
    }
    // The container's probes, for its own record (pr_probes).
    x.probes_len = if deleting {
        0
    } else {
        let mut po = PrOut {
            b: &mut x.probes,
            n: 0,
            over: false,
        };
        pr_probes(ctr, pod_ip, &mut po);
        if po.over {
            0
        } else {
            po.n
        }
    };

    // securityContext: the container's over the Pod's.
    let psc = pr_m(spec, b"securityContext").unwrap_or(b"{}");
    let csc = pr_m(ctr, b"securityContext").unwrap_or(b"{}");
    let pick = |k: &[u8]| -> &[u8] {
        let c = pr_ms(csc, k);
        if c.is_empty() {
            pr_ms(psc, k)
        } else {
            c
        }
    };
    let ruid = pick(b"runAsUser");
    let rgid = pick(b"runAsGroup");
    let nonroot = pick(b"runAsNonRoot") == b"true";
    let digits = |s: &[u8]| s.iter().all(|c| c.is_ascii_digit());
    if !digits(ruid) || !digits(rgid) {
        err.set(&[
            b"container \"",
            cname,
            b"\": runAsUser/runAsGroup is not a number",
        ]);
    } else if (!ruid.is_empty() && !pr_gid_ok(ruid)) || (!rgid.is_empty() && !pr_gid_ok(rgid)) {
        err.set(&[
            b"container \"",
            cname,
            b"\": runAsUser/runAsGroup must be between 0 and 2147483647, inclusive",
        ]);
    }
    if nonroot && ruid == b"0" {
        err.set(&[
            b"container's runAsUser breaks non-root policy (pod: \"",
            key,
            b"\", container: ",
            cname,
            b")",
        ]);
    }
    let ro_root = pr_true(csc, b"readOnlyRootFilesystem");
    // seccompProfile, the container's over the Pod's. Unstated, the node's
    // default: the runtime's filter (RuntimeDefault), wherever the host
    // installs one.
    let sec = {
        let c = pr_m(csc, b"seccompProfile")
            .map(|m| pr_ms(m, b"type"))
            .unwrap_or(&[]);
        if c.is_empty() {
            pr_m(psc, b"seccompProfile")
                .map(|m| pr_ms(m, b"type"))
                .unwrap_or(&[])
        } else {
            c
        }
    };
    let sec_flag = match sec {
        b"" => 0u8,
        b"RuntimeDefault" => b'f',
        b"Unconfined" => b'u',
        b"Localhost" => {
            err.set(&[
                b"container \"",
                pr_ms(ctr, b"name"),
                b"\": Localhost seccomp profiles are not supported by this node's runtime",
            ]);
            0
        }
        _ => {
            err.set(&[
                b"seccompProfile type \"",
                sec,
                b"\" is not RuntimeDefault, Unconfined or Localhost",
            ]);
            0
        }
    };
    // capabilities: what is added beyond the runtime's defaults, and what is
    // dropped (the node checks a drop against the user it runs as).
    let capsj = pr_m(csc, b"capabilities").unwrap_or(b"{}");
    let cap_add = pr_cap_mask(
        pr_m(capsj, b"add").unwrap_or(b"[]"),
        &mut err,
        pr_ms(ctr, b"name"),
    );
    let cap_drop = pr_cap_mask(
        pr_m(capsj, b"drop").unwrap_or(b"[]"),
        &mut err,
        pr_ms(ctr, b"name"),
    );
    if pr_true(csc, b"privileged") {
        err.set(&[
            b"container \"",
            cname,
            b"\": privileged containers are not supported by this node's runtime",
        ]);
    }
    // The Pod's groups (PodSecurityContext only): fsGroup, then
    // supplementalGroups, as upstream's runtime lists them; their policy.
    let fsg = pr_ms(psc, b"fsGroup");
    let mut groups = [0u8; PR_GROUPS_TEXT];
    let mut go = PrOut {
        b: &mut groups,
        n: 0,
        over: false,
    };
    let mut ng = 0usize;
    let mut bad_gid = !fsg.is_empty() && !pr_gid_ok(fsg);
    if !fsg.is_empty() {
        go.lit(fsg);
        ng += 1;
    }
    let sgs = pr_m(psc, b"supplementalGroups").unwrap_or(b"[]");
    let mut k = 0usize;
    while let Some(g) = pr_at(sgs, k) {
        k += 1;
        let g = pr_s(Some(g));
        bad_gid |= !pr_gid_ok(g);
        if ng > 0 {
            go.byte(b',');
        }
        go.lit(g);
        ng += 1;
    }
    let (gn, gover) = (go.n, go.over);
    if bad_gid {
        err.set1(b"fsGroup/supplementalGroups must be group IDs between 0 and 2147483647");
    }
    if ng > PR_MAX_GROUPS || gover {
        err.set1(b"the Pod has more supplementalGroups than this node carries");
    }
    let policy = pr_ms(psc, b"supplementalGroupsPolicy");
    let strict = policy == b"Strict";
    if !matches!(policy, b"" | b"Merge" | b"Strict") {
        err.set(&[
            b"supplementalGroupsPolicy \"",
            policy,
            b"\" is not Merge or Strict",
        ]);
    }
    let gtext = groups.get(..gn).unwrap_or(&[]);
    o.lit(b";ruid=");
    o.lit(ruid);
    o.lit(b";rgid=");
    o.lit(rgid);
    // The identity's tail the node composes with the user (workload_effect):
    // `/<groups>/<flags>`, only when there is one.
    if ng > 0 || strict || ro_root || sec_flag != 0 || cap_add != 0 || cap_drop != 0 {
        o.byte(b'/');
        o.lit(gtext);
        o.byte(b'/');
        if strict {
            o.byte(b's');
        }
        if ro_root {
            o.byte(b'r');
        }
        if sec_flag != 0 {
            o.byte(sec_flag);
        }
        if cap_drop != 0 {
            o.byte(b'd');
            pr_hex16(&mut o, cap_drop);
        }
        if cap_add != 0 {
            o.byte(b'c');
            pr_hex16(&mut o, cap_add);
        }
    }
    o.lit(b";nonroot=");
    if nonroot {
        o.byte(b'1');
    }

    // volumes, with the Pod's fsGroup and its change policy.
    let change = pr_ms(psc, b"fsGroupChangePolicy");
    if !matches!(change, b"" | b"Always" | b"OnRootMismatch") {
        err.set(&[
            b"fsGroupChangePolicy \"",
            change,
            b"\" is not Always or OnRootMismatch",
        ]);
    }
    x.fsg_set = pr_gid_ok(fsg);
    x.fsg = if x.fsg_set { pr_gid(fsg) } else { 0 };
    x.fsg_policy = if change == b"OnRootMismatch" {
        b'r'
    } else {
        b'a'
    };
    // Its binds, every one the volume chain's: none on a node that makes no
    // volumes (a Pod needing one there is refused above).
    o.lit(b";volumes=");
    let vols_at = o.n;
    let mounts = if makes {
        pr_m(ctr, b"volumeMounts").unwrap_or(b"[]")
    } else {
        b"[]"
    };
    let mut k = 0usize;
    while let Some(m) = pr_at(mounts, k) {
        if k > 0 {
            o.byte(b',');
        }
        k += 1;
        let start = o.n;
        if pr_volume(w, x, pod, key, m, &mut err, &mut o).is_none() {
            return PrRes::Pending;
        }
        if o.n.saturating_sub(start) > PR_VOL_MAX {
            err.set(&[
                b"volume \"",
                pr_ms(m, b"name"),
                b"\": larger than this node carries",
            ]);
        }
    }

    // Its rendered files, each a volume of its own (pr_files).
    let (nf, file_resolv) = if !makes {
        (0, false)
    } else {
        pr_files(
            &PrCtr {
                ann,
                cname,
                init,
                idx,
                ns,
                mounts,
            },
            x,
            k,
            &mut err,
            &mut o,
        )
    };
    k += nf;

    // The Pod's /etc/resolv.conf by its dnsPolicy (_shared/poddns.rs), unless
    // a mount of the container's own puts one there: the node's own file
    // (Default), or the file the policy and dnsConfig make (ClusterFirst:
    // the cluster DNS at /cluster-dns, the search path of the namespace) —
    // a container of an image only (a host command has no root of its own
    // to bind into).
    let mut has_resolv = file_resolv;
    // The same context as the runtime's resolver context for the workload
    // (`dns=<server> <search>…`, which workload_effect gives the node's net
    // provider as the owner's `OWNER_RESOLVER` context):
    // where a runtime resolves for its workloads (bare metal), the same
    // server and search list the file names.
    let mut resolver = [0u8; 512];
    let mut rvl = 0usize;
    let mut k2 = 0usize;
    while let Some(m) = pr_at(mounts, k2) {
        has_resolv |= pr_ms(m, b"mountPath") == b"/etc/resolv.conf";
        k2 += 1;
    }
    if makes && !has_resolv && !pr_ms(ctr, b"image").is_empty() {
        let mut dns = [0u8; 64];
        let dl = match w.raw(b"/cluster-dns", &mut dns) {
            PrLook::Pending => return PrRes::Pending,
            PrLook::Found(n) => n,
            PrLook::Absent => 0,
        };
        let mut rc = [0u8; 1024];
        let sep = k > 0;
        // No cluster DNS to name: a ClusterFirst Pod gets the node's own
        // file, as upstream's kubelet falls back (MissingClusterDNS).
        let pol = pr_ms(spec, b"dnsPolicy");
        let fallback = dl == 0 && matches!(pol, b"" | b"ClusterFirst" | b"ClusterFirstWithHostNet");
        let made = if fallback {
            PodDns::Node
        } else {
            pod_dns(
                pod,
                ns,
                dns.get(..dl).unwrap_or(&[]),
                b"cluster.local",
                &mut rc,
            )
        };
        match made {
            PodDns::Node => {
                if sep {
                    o.byte(b',');
                }
                o.lit(b"/etc/resolv.conf:/etc/resolv.conf:ro");
            }
            PodDns::File(n) => {
                rvl = pod_resolver(rc.get(..n).unwrap_or(&[]), &mut resolver);
                if sep {
                    o.byte(b',');
                }
                o.lit(b"@d/resolv/");
                for &c in rc.get(..n).unwrap_or(&[]) {
                    match c {
                        b'%' => o.lit(b"%25"),
                        b',' => o.lit(b"%2C"),
                        b';' => o.lit(b"%3B"),
                        b':' => o.lit(b"%3A"),
                        b'\n' => o.lit(b"%0A"),
                        b'\t' => o.lit(b"%09"),
                        _ => o.byte(c),
                    }
                }
                o.lit(b":/etc/resolv.conf:ro");
            }
            PodDns::Refused => err.set(&[
                b"dnsPolicy \"",
                pr_ms(spec, b"dnsPolicy"),
                b"\" is not a policy this node writes",
            ]),
        }
    }

    // The ServiceAccount's token, the authority and the namespace, in a
    // container of an image (as resolv.conf: a host command has no root of
    // its own to bind into).
    if makes && !pr_ms(ctr, b"image").is_empty() {
        let sep = o.n > vols_at;
        if pr_sa_mount(w, x, pod, ns, mounts, sep, &mut o).is_none() {
            return PrRes::Pending;
        }
    }

    if rvl > 0 {
        o.lit(b";dns=");
        o.esc(resolver.get(..rvl).unwrap_or(&[]));
    }

    // Ordering: an init container waits for the ones before it, an app
    // container for all of them.
    o.lit(b";gate=");
    if init {
        o.dec(idx as u64);
    } else {
        let n = pr_m(spec, b"initContainers")
            .map(|l| {
                let mut c = 0usize;
                while pr_at(l, c).is_some() {
                    c += 1;
                }
                c
            })
            .unwrap_or(0);
        o.dec(n as u64);
    }
    // An init container's place in the order, counted from 1 (the node
    // records how many have completed: /pod-init/).
    o.lit(b";ord=");
    if init {
        o.dec(idx as u64 + 1);
    }
    o.lit(b";ctr=");
    o.esc(cname);
    o.lit(b";paused=");
    let ann = pr_m(meta, b"annotations").unwrap_or(b"{}");
    if pr_ms(ann, b"nanocloud.io/paused") == b"true" {
        o.lit(b"true");
    }
    o.lit(b";cfgerr=");
    o.esc(err.get());
    if o.over {
        return PrRes::Built(pm_overflow(o.b));
    }
    PrRes::Built(o.n)
}

/// `esc` (an entry of a `%`-escaped list: `%25`, `%2C`, `%3B`) spells `raw`.
fn pr_pct_eq(esc: &[u8], raw: &[u8]) -> bool {
    let (mut i, mut k) = (0usize, 0usize);
    while let Some(&c) = esc.get(i) {
        let (b, w) = match (c, esc.get(i + 1..i + 3)) {
            (b'%', Some(b"25")) => (b'%', 3),
            (b'%', Some(b"2C")) => (b',', 3),
            (b'%', Some(b"3B")) => (b';', 3),
            _ => (c, 1),
        };
        if raw.get(k) != Some(&b) {
            return false;
        }
        i += w;
        k += 1;
    }
    k == raw.len()
}

/// A pulled workload image's env bindings checked against the container's
/// environment (`x.env`): its node's `/~node/<node>/pod-resolved/<uid>`
/// names the pack its pull resolved to (`rootfs=pack:<manifest>`), and
/// `/~node/<node>/image-config/<manifest>` that image's bindings
/// (`kind=workload;names=;required=;modules=;params=`, aligned `%`-escaped
/// lists: image.plan from the image's config blob). A required name the
/// container does not set is `err`. `Found(n)`: the pack, `pack:<manifest>`,
/// in `envok[..n]` — what was checked; `Absent` while either is not
/// recorded yet.
fn pr_image_env<W: PrWorld>(
    w: &mut W,
    x: &mut PrScratch,
    pod: &[u8],
    image: &[u8],
    err: &mut PrErr,
    envok: &mut [u8; 80],
) -> PrLook {
    let spec = pr_m(pod, b"spec").unwrap_or(b"{}");
    let node = pr_ms(spec, b"nodeName");
    let uid = pr_ms(pr_m(pod, b"metadata").unwrap_or(b"{}"), b"uid");
    if node.is_empty() || uid.is_empty() {
        return PrLook::Absent;
    }
    let mut kb = [0u8; 256];
    let mut k = PrOut {
        b: &mut kb,
        n: 0,
        over: false,
    };
    k.lit(b"/~node/");
    k.lit(node);
    k.lit(b"/pod-resolved/");
    k.lit(uid);
    if k.over {
        return PrLook::Absent;
    }
    let kl = k.n;
    let mut rv = [0u8; 512];
    let rl = match w.raw(kb.get(..kl).unwrap_or(&[]), &mut rv) {
        PrLook::Pending => return PrLook::Pending,
        PrLook::Found(n) => n,
        PrLook::Absent => return PrLook::Absent,
    };
    let pack = pr_flat(rv.get(..rl).unwrap_or(&[]), b"rootfs");
    let Some(hex) = pack.strip_prefix(b"pack:") else {
        return PrLook::Absent;
    };
    if hex.is_empty() || pack.len() > envok.len() {
        return PrLook::Absent;
    }
    let mut k = PrOut {
        b: &mut kb,
        n: 0,
        over: false,
    };
    k.lit(b"/~node/");
    k.lit(node);
    k.lit(b"/image-config/");
    k.lit(hex);
    if k.over {
        return PrLook::Absent;
    }
    let kl = k.n;
    let cl = match w.raw(kb.get(..kl).unwrap_or(&[]), &mut x.obj) {
        PrLook::Pending => return PrLook::Pending,
        PrLook::Found(n) => n,
        PrLook::Absent => return PrLook::Absent,
    };
    let cfg = x.obj.get(..cl).unwrap_or(&[]);
    // An image config that is not a workload image's binds nothing.
    if pr_flat(cfg, b"kind") == b"workload" {
        let list = |k: &[u8]| {
            let l = pr_flat(cfg, k);
            l.split(|&c| c == b',').filter(move |_| !l.is_empty())
        };
        let mut req = list(b"required");
        let mut mods = list(b"modules");
        let mut params = list(b"params");
        for name in list(b"names") {
            let (r, m, p) = (
                req.next().unwrap_or(b""),
                mods.next().unwrap_or(b""),
                params.next().unwrap_or(b""),
            );
            if r != b"true" || name.is_empty() || name == b"-" {
                continue;
            }
            let set = (0..x.env.n).any(|i| pr_pct_eq(name, x.env.name(i)));
            if !set {
                err.set(&[
                    b"the image \"",
                    image,
                    b"\" binds ",
                    m,
                    b".",
                    p,
                    b" to env \"",
                    name,
                    b"\" but the container does not set it",
                ]);
            }
        }
    }
    for (d, &c) in envok.iter_mut().zip(pack) {
        *d = c;
    }
    PrLook::Found(pack.len())
}

/// A graph-backed Pod's node record (`runtimeClassName: fluxor`): its one
/// container is a module subgraph — a Graph object's (`image` a name) or a
/// pulled workload image's (`image` a reference: `image=` beside it) — run
/// with no SIGTERM window (`grace=0`). The container's environment as the
/// graph's (`env=`: what it states, `envFrom` then `env`, `valueFrom` and
/// the downward API resolved — no Service links, which its graph does not
/// bind), each `NAME=VALUE` a Tier-2 `env`/`var` entry of its CREATE, and
/// its volumes (`volumes=`, the same list a container's is) lent as
/// `mount`/`bind` entries once bound. Its `ports` (`protocols=`/`ports=`,
/// aligned) are endpoints its node grants the workload beside those its
/// image or Graph declares. A Graph that binds a param to a name
/// the container does not set (`spec.env`, the build's `workload-image.json`
/// list: `name`, `required`) is a config error: the node refuses it with
/// why rather than have its CREATE fail on it. So is a pulled image's
/// required name the container does not set: the image's config blob
/// lists its bindings, which its node's pull records at
/// `/~node/<node>/image-config/<manifest>` (image.plan) once the Pod's
/// pull resolved to that pack (`/~node/<node>/pod-resolved/<uid>`
/// `rootfs=pack:<manifest>`); the record names the pack it was checked
/// against (`envok=pack:<manifest>`), and its node makes no sandbox for a
/// pack the plane has not checked (pod_project.plan `mtl`).
/// Why a Graph's `spec.endpoints` (`eps`, its raw member) cannot be stated,
/// or None when it can (or is absent): a list of at most 8 entries
/// `{protocol: TCP|UDP, port: 1..=65535, name?}`, each once — what the
/// node's workload_effect grants as `net`/`endpoint` options. A container's
/// `ports` are the same list with the port at `containerPort`
/// (`port_key`).
fn pr_graph_endpoints_refusal(eps: Option<&[u8]>, port_key: &[u8]) -> Option<&'static [u8]> {
    let eps = eps?;
    if eps.first() != Some(&b'[') {
        return Some(b"is not a list");
    }
    let mut seen = [(0u8, 0u16); 8];
    let mut n = 0usize;
    while let Some(e) = pr_at(eps, n) {
        if n == seen.len() {
            return Some(b"lists more than 8");
        }
        if e.first() != Some(&b'{') {
            return Some(b"lists an entry that is not an object");
        }
        let p = pr_ms(e, b"protocol");
        let proto = if p.is_empty() || p.eq_ignore_ascii_case(b"tcp") {
            6
        } else if p.eq_ignore_ascii_case(b"udp") {
            17
        } else {
            return Some(b"names a protocol other than TCP or UDP");
        };
        let port = pr_ms(e, port_key);
        if port.is_empty() || port.len() > 5 || !port.iter().all(u8::is_ascii_digit) {
            return Some(b"names a port outside 1..65535");
        }
        let v = port.iter().fold(0u32, |a, &c| a * 10 + u32::from(c - b'0'));
        if v == 0 || v > 65535 {
            return Some(b"names a port outside 1..65535");
        }
        if seen[..n].contains(&(proto, v as u16)) {
            return Some(b"names a port twice");
        }
        seen[n] = (proto, v as u16);
        n += 1;
    }
    None
}

/// A graph Pod's container `ports` (already found statable) as its node
/// record's aligned `;protocols=tcp,udp;ports=8883,53` lists, the shape a
/// workload image's config is recorded in (`/image-config/`); nothing when
/// it states none.
fn pr_graph_ports(ports: &[u8], o: &mut PrOut) {
    if pr_at(ports, 0).is_none() {
        return;
    }
    o.lit(b";protocols=");
    let mut k = 0usize;
    while let Some(e) = pr_at(ports, k) {
        if k > 0 {
            o.byte(b',');
        }
        k += 1;
        o.lit(if pr_ms(e, b"protocol").eq_ignore_ascii_case(b"udp") {
            b"udp"
        } else {
            b"tcp"
        });
    }
    o.lit(b";ports=");
    let mut k = 0usize;
    while let Some(e) = pr_at(ports, k) {
        if k > 0 {
            o.byte(b',');
        }
        k += 1;
        o.lit(pr_ms(e, b"containerPort"));
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "the transcription's world, scratch, Pod, container, error and output, as pr_spec holds them"
)]
fn pr_graph<W: PrWorld>(
    w: &mut W,
    x: &mut PrScratch,
    pod: &[u8],
    key: &[u8],
    ctr: &[u8],
    deleting: bool,
    makes: bool,
    err: &mut PrErr,
    out: &mut [u8],
) -> PrRes {
    let spec = pr_m(pod, b"spec").unwrap_or(b"{}");
    let meta = pr_m(pod, b"metadata").unwrap_or(b"{}");
    let image = pr_ms(ctr, b"image");
    let pulled = image.iter().any(|&c| c == b'/' || c == b':');
    // The pulled image's bindings, once its node has them: the pack its pull
    // resolved to, then that pack's image config.
    let mut envok = [0u8; 80];
    let mut envok_len = 0usize;
    if pulled && !deleting {
        match pr_image_env(w, x, pod, image, err, &mut envok) {
            PrLook::Pending => return PrRes::Pending,
            PrLook::Found(n) => envok_len = n,
            PrLook::Absent => x.again = true,
        }
    }
    // The names its Graph binds.
    if !pulled && !image.is_empty() {
        let n = match w.object(b"graphs.nanocloud.io", b"", image, &mut x.obj) {
            PrLook::Pending => return PrRes::Pending,
            PrLook::Found(n) => n,
            PrLook::Absent => 0,
        };
        let g = x.obj.get(..n).unwrap_or(&[]);
        // The ports it listens on, which every replica's CREATE grants:
        // one the node cannot state is a config error, said before the
        // CREATE refuses it.
        if let Some(why) = pr_graph_endpoints_refusal(
            pr_m(pr_m(g, b"spec").unwrap_or(b"{}"), b"endpoints"),
            b"port",
        ) {
            err.set(&[b"the graph \"", image, b"\": spec.endpoints ", why]);
        }
        let binds = pr_m(pr_m(g, b"spec").unwrap_or(b"{}"), b"env").unwrap_or(b"[]");
        let mut k = 0usize;
        while let Some(b) = pr_at(binds, k) {
            k += 1;
            let name = pr_ms(b, b"name");
            if name.is_empty() || pr_ms(b, b"required") == b"false" || x.env.get(name).is_some() {
                continue;
            }
            err.set(&[
                b"the graph \"",
                image,
                b"\" binds ",
                pr_ms(b, b"module"),
                b".",
                pr_ms(b, b"param"),
                b" to env \"",
                name,
                b"\" but the container does not set it",
            ]);
        }
    }
    let mut o = PrOut {
        b: out,
        n: 0,
        over: false,
    };
    o.lit(b"node=");
    o.lit(pr_ms(spec, b"nodeName"));
    o.lit(b";graph=");
    o.esc(image);
    if pulled {
        o.lit(b";image=");
        o.esc(image);
    }
    // The ports the container states (`containerPort`, `protocol`): the
    // node's workload_effect grants them to this Pod's workload beside what
    // its image or Graph declares, so one image serves on a port each Pod
    // names (a namespace's device broker). One the node cannot state is a
    // config error, said before the CREATE refuses it.
    let ports = pr_m(ctr, b"ports");
    if let Some(why) = pr_graph_endpoints_refusal(ports, b"containerPort") {
        err.set(&[b"the container's ports ", why]);
    } else if !deleting {
        pr_graph_ports(ports.unwrap_or(b"[]"), &mut o);
    }
    if !deleting {
        o.lit(b";restart=");
        let restart = pr_ms(spec, b"restartPolicy");
        if restart.is_empty() {
            o.lit(b"always");
        } else {
            for &c in restart.iter().take(16) {
                o.byte(c.to_ascii_lowercase());
            }
        }
    }
    o.lit(if deleting {
        b";grace=0;desired=deleted;cmd="
    } else {
        b";grace=0;desired=running;cmd="
    });
    o.lit(b";env=");
    let mut first = true;
    for i in 0..x.env.n {
        if x.env.shadowed(i) {
            continue;
        }
        if !first {
            o.byte(b',');
        }
        first = false;
        o.esc(x.env.name(i));
        o.byte(b'=');
        o.esc(x.env.value(i));
    }
    let limits = pr_m(pr_m(ctr, b"resources").unwrap_or(b"{}"), b"limits").unwrap_or(b"{}");
    o.lit(b";cpu=");
    if let Some(v) = pm_quantity(pr_ms(limits, b"cpu"), 3) {
        o.dec(v);
    }
    o.lit(b";mem=");
    if let Some(v) = pm_quantity(pr_ms(limits, b"memory"), 0) {
        o.dec(v);
    }
    o.lit(b";eph=");
    if let Some(v) = pm_quantity(pr_ms(limits, b"ephemeral-storage"), 0) {
        o.dec(v);
    }
    o.lit(b";pod=");
    o.lit(key);
    o.lit(b";paused=");
    let ann = pr_m(meta, b"annotations").unwrap_or(b"{}");
    if pr_ms(ann, b"nanocloud.io/paused") == b"true" {
        o.lit(b"true");
    }
    // hostNetwork: the node's network, no address of its own (node_routes and
    // the metal sandbox read hostnet=true).
    o.lit(b";hostnet=");
    if pr_ms(spec, b"hostNetwork") == b"true" {
        o.lit(b"true");
    }
    // Its volumes, as a container's are (the Pod's fsGroup over them).
    let psc = pr_m(spec, b"securityContext").unwrap_or(b"{}");
    let fsg = pr_ms(psc, b"fsGroup");
    x.fsg_set = pr_gid_ok(fsg);
    x.fsg = if x.fsg_set { pr_gid(fsg) } else { 0 };
    x.fsg_policy = if pr_ms(psc, b"fsGroupChangePolicy") == b"OnRootMismatch" {
        b'r'
    } else {
        b'a'
    };
    // On a node that makes no volumes, none (a Pod needing one there is
    // refused: pr_spec).
    o.lit(b";volumes=");
    let mounts = if makes {
        pr_m(ctr, b"volumeMounts").unwrap_or(b"[]")
    } else {
        b"[]"
    };
    let mut k = 0usize;
    while let Some(m) = pr_at(mounts, k) {
        if k > 0 {
            o.byte(b',');
        }
        k += 1;
        let start = o.n;
        if pr_volume(w, x, pod, key, m, err, &mut o).is_none() {
            return PrRes::Pending;
        }
        if o.n.saturating_sub(start) > PR_VOL_MAX {
            err.set(&[
                b"volume \"",
                pr_ms(m, b"name"),
                b"\": larger than this node carries",
            ]);
        }
    }
    // The ServiceAccount's token, lent as the other volumes are, where the
    // node makes volumes.
    let slash = key.iter().position(|&c| c == b'/').unwrap_or(0);
    let ns = key.get(..slash).unwrap_or(&[]);
    if makes && pr_sa_mount(w, x, pod, ns, mounts, k > 0, &mut o).is_none() {
        return PrRes::Pending;
    }
    // A subgraph has no exec seam: no probes.
    x.probes_len = 0;
    if pulled {
        o.lit(b";envok=");
        o.lit(envok.get(..envok_len).unwrap_or(&[]));
    }
    o.lit(b";cfgerr=");
    o.esc(err.get());
    if o.over {
        return PrRes::Built(pm_overflow(o.b));
    }
    PrRes::Built(o.n)
}
