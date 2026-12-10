// device_enroll's core: what it asks the cell API, in which order, and what
// it does with each answer. No syscalls, no channels and no clock: `mod.rs`
// moves the bytes and keeps the time, and the host suite
// (`tests/harness/tests/device_enroll.rs`) drives this file against recorded
// answers. Mounted by `include!`, so no inner attributes and no `crate::`.
//
// The sequence (Acorn `docs/design/device-provisioning.md`, "Enrollment on
// the board"; the API is nanocloud `docs/design/devices.md`):
//
//   1. RE-ENROLL  POST …/certificatesigningrequests  `device-<fp16>`, no bearer
//                 201 → the certificate.  401/403 → 2 when a token is held.
//   2. REDEEM     POST …/certificatesigningrequests  `device-<token id>`,
//                 `Authorization: Bearer <token>`
//                 201 → the certificate.  409 → 3.
//   3. READ BACK  GET  …/certificatesigningrequests/device-<token id>, Bearer
//                 200 → the certificate.
//
// 401, or 403 with no token left to try, is "this board cannot be adopted":
// said once, and the sequence starts again in ten minutes. 503, any other
// answer the API gives under load (429, 5xx), a broken answer or a failed
// connection backs off from 2 s, doubling, to 5 min. Every retry starts at
// step 1: a redemption whose answer was lost has bound the key, and the key
// re-enrolls.

/// The collection every request names.
pub const CSR_PATH: &[u8] = b"/apis/certificates.k8s.io/v1/certificatesigningrequests";
/// The signer a device's request names.
pub const SIGNER: &[u8] = b"nanocloud.io/device";

/// Largest PKCS#10 taken: `tls` builds at most 288 bytes (identity.rs
/// `ID_CSR_MAX`). Its PEM must fit the request's `PEM_ROOM`.
pub const CSR_MAX: usize = 320;
/// Largest certificate chain `tls` takes on `identity_cert`
/// (`MAX_CERT_CHAIN_BYTES`).
pub const CHAIN_MAX: usize = 3072;
/// Largest anchor DER `ca` may hold.
pub const CA_MAX: usize = 1536;
/// `<id>.<secret>`: 6 + 1 + 16 in the bootstrap shape; room for longer.
pub const TOKEN_MAX: usize = 64;
/// The Host header's value: a DNS name, or an authority.
pub const HOST_MAX: usize = 128;
/// One whole request, headers and body: the buffer `request` writes into.
/// Laid out while it is built as `[headers | body | the CSR's PEM]`.
pub const REQ_MAX: usize = 2048;
const HEAD_ROOM: usize = 512;
const BODY_ROOM: usize = 1024;

/// Backoff after a transient failure: the first delay and the ceiling.
pub const BACKOFF_FIRST_MS: u32 = 2_000;
pub const BACKOFF_MAX_MS: u32 = 300_000;
/// Between attempts once the API has said this board cannot be adopted.
pub const REFUSED_RETRY_MS: u32 = 600_000;
/// Between dials while the stream provider answers them `RETRY`.
pub const DEFERRED_RETRY_MS: u32 = 1_000;

/// The request the sequence is on.
pub const STEP_REENROLL: u8 = 0;
pub const STEP_REDEEM: u8 = 1;
pub const STEP_READBACK: u8 = 2;

/// What an answer leads to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// A chain of `n` bytes is ready to deliver on `identity_cert`.
    Certified(usize),
    /// Send the next request at once (the step has moved on).
    Next,
    /// The API refused this board (401, or 403 with no token left):
    /// `Why` says what to log; retry after `REFUSED_RETRY_MS`.
    Refused(Why),
    /// A transient failure; retry after the backoff.
    Backoff(Why),
    /// The stream provider answered the dial `RETRY`: it cannot open the
    /// connection yet (no trusted clock, no certificate of its own). No
    /// request went out, so the step and the backoff stay as they are;
    /// dial again after `DEFERRED_RETRY_MS`.
    Deferred,
}

/// Why an attempt did not produce a certificate, for the log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Why {
    /// 401: the token is unknown, withdrawn, wrong or expired.
    Unauthorized,
    /// 403 on re-enrollment with no token: the key is not the Device's, the
    /// Device is revoked or recreated, or `maxOffline` has passed.
    NotAdopted,
    /// 403 on redemption or read-back: another key holds the token, or the
    /// Device was recreated or revoked.
    Forbidden,
    /// 400: the API refused the request itself.
    BadRequest,
    /// 409 on a step that does not expect it.
    Conflict,
    /// 503, 429 or another 5xx.
    Unavailable,
    /// Any other status.
    Unexpected,
    /// A 2xx whose body holds no certificate this module can deliver.
    NoCertificate,
    /// The connection failed, closed early, or the answer did not parse.
    Transport,
    /// The stream provider is not ready to dial.
    NotReady,
}

/// The enrollment state: configuration, the CSR in hand and where the
/// sequence is.
pub struct Enroll {
    pub token: [u8; TOKEN_MAX],
    pub token_len: usize,
    /// Bytes of `token` before its `.`: the token id.
    pub token_id_len: usize,
    pub host: [u8; HOST_MAX],
    pub host_len: usize,
    pub ca: [u8; CA_MAX],
    pub ca_len: usize,
    pub csr: [u8; CSR_MAX],
    pub csr_len: usize,
    /// First 16 hex digits of SHA-256 of the CSR's 65-byte P-256 point.
    pub fp16: [u8; 16],
    pub step: u8,
    /// The delay the next transient failure waits.
    pub backoff_ms: u32,
    /// The last refusal said, so a repeat is not logged again.
    pub said: Option<Why>,
}

impl Enroll {
    pub const fn new() -> Enroll {
        Enroll {
            token: [0; TOKEN_MAX],
            token_len: 0,
            token_id_len: 0,
            host: [0; HOST_MAX],
            host_len: 0,
            ca: [0; CA_MAX],
            ca_len: 0,
            csr: [0; CSR_MAX],
            csr_len: 0,
            fp16: [0; 16],
            step: STEP_REENROLL,
            backoff_ms: BACKOFF_FIRST_MS,
            said: None,
        }
    }

    /// Back to the state `new` makes, in place (an instance block is not
    /// built on the stack).
    pub fn init(&mut self) {
        self.token_len = 0;
        self.token_id_len = 0;
        self.host_len = 0;
        self.ca_len = 0;
        self.csr_len = 0;
        self.step = STEP_REENROLL;
        self.backoff_ms = BACKOFF_FIRST_MS;
        self.said = None;
    }

    /// Take `<id>.<secret>`. An empty value is "no token" (a board whose
    /// claim was redeemed). `false` for anything else not of that shape:
    /// the module refuses to construct rather than send a token it
    /// misread.
    pub fn set_token(&mut self, t: &[u8]) -> bool {
        self.token_len = 0;
        self.token_id_len = 0;
        if t.is_empty() {
            return true;
        }
        let Some(dot) = t.iter().position(|&c| c == b'.') else {
            return false;
        };
        let ok = |c: &u8| c.is_ascii_alphanumeric();
        if t.len() > TOKEN_MAX
            || dot == 0
            || dot + 1 >= t.len()
            || !t[..dot].iter().all(ok)
            || !t[dot + 1..].iter().all(ok)
        {
            return false;
        }
        self.token[..t.len()].copy_from_slice(t);
        self.token_len = t.len();
        self.token_id_len = dot;
        true
    }

    pub fn has_token(&self) -> bool {
        self.token_len > 0
    }

    /// The Host header's value. `false` when it does not fit or is not
    /// printable without spaces.
    pub fn set_host(&mut self, h: &[u8]) -> bool {
        if h.len() > HOST_MAX || !h.iter().all(|&c| c > 0x20 && c < 0x7F) {
            return false;
        }
        self.host[..h.len()].copy_from_slice(h);
        self.host_len = h.len();
        true
    }

    /// The anchor appended to each delivered leaf, from PEM text. `false`
    /// when it holds no certificate or does not fit.
    pub fn set_ca_pem(&mut self, pem: &[u8]) -> bool {
        match pem_certs_der(pem, &mut self.ca) {
            Some(n) => {
                self.ca_len = n;
                true
            }
            None => {
                self.ca_len = 0;
                false
            }
        }
    }

    /// A request from `identity_req` (`[0x5D][len LE][PKCS#10 DER]`'s
    /// payload). `false` when it carries no P-256 key. Taking a request
    /// whose key differs from the one held restarts the sequence.
    pub fn take_csr(&mut self, der: &[u8]) -> bool {
        let Some(point) = csr_point(der) else {
            return false;
        };
        if der.len() > CSR_MAX {
            return false;
        }
        let fp = fp16_of(point);
        if self.csr_len == 0 || fp != self.fp16 {
            self.step = STEP_REENROLL;
            self.said = None;
        }
        self.fp16 = fp;
        self.csr[..der.len()].copy_from_slice(der);
        self.csr_len = der.len();
        true
    }

    pub fn has_csr(&self) -> bool {
        self.csr_len > 0
    }

    /// The request for the current step into `out` (at least `REQ_MAX`
    /// bytes); its length. The body is built in `out`'s tail, its PEM
    /// past that, and moved up behind the headers, so nothing of the
    /// request lives on the stack.
    pub fn request(&self, out: &mut [u8]) -> Option<usize> {
        let bearer = self.step != STEP_REENROLL;
        if (bearer && !self.has_token()) || !self.has_csr() || out.len() < REQ_MAX {
            return None;
        }
        let token_id = &self.token[..self.token_id_len];
        if self.step == STEP_READBACK {
            let mut w = Writer { out, at: 0 };
            w.put(b"GET ")?;
            w.put(CSR_PATH)?;
            w.put(b"/device-")?;
            w.put(token_id)?;
            w.put(b" HTTP/1.1\r\n")?;
            self.headers(&mut w, None)?;
            return Some(w.at);
        }
        let (head, tail) = out.split_at_mut(HEAD_ROOM);
        let (body, pem) = tail.split_at_mut(BODY_ROOM);
        let plen = pem_wrap(b"CERTIFICATE REQUEST", &self.csr[..self.csr_len], pem)?;
        let blen = self.body(&pem[..plen], body)?;
        let mut w = Writer { out: head, at: 0 };
        w.put(b"POST ")?;
        w.put(CSR_PATH)?;
        w.put(b" HTTP/1.1\r\n")?;
        self.headers(&mut w, Some(blen))?;
        let hlen = w.at;
        // Down over the gap; `hlen < HEAD_ROOM`, so a forward copy is safe.
        // (Not `copy_within`, whose panic message is relocated data.)
        for i in 0..blen {
            out[hlen + i] = out[HEAD_ROOM + i];
        }
        Some(hlen + blen)
    }

    fn headers(&self, w: &mut Writer<'_>, body: Option<usize>) -> Option<()> {
        w.put(b"Host: ")?;
        w.put(&self.host[..self.host_len])?;
        w.put(b"\r\nUser-Agent: nanocloud-device/1\r\nAccept: application/json\r\n")?;
        if self.step != STEP_REENROLL {
            w.put(b"Authorization: Bearer ")?;
            w.put(&self.token[..self.token_len])?;
            w.put(b"\r\n")?;
        }
        if let Some(n) = body {
            w.put(b"Content-Type: application/json\r\nContent-Length: ")?;
            let mut d = [0u8; 10];
            let k = dec(n as u32, &mut d);
            w.put(&d[..k])?;
            w.put(b"\r\n")?;
        }
        w.put(b"Connection: close\r\n\r\n")
    }

    /// The CertificateSigningRequest this step posts, its `request` the
    /// base64 of `pem` (as kubectl sends it).
    fn body(&self, pem: &[u8], out: &mut [u8]) -> Option<usize> {
        let mut w = Writer { out, at: 0 };
        w.put(b"{\"apiVersion\":\"certificates.k8s.io/v1\",\"kind\":\"CertificateSigningRequest\",\"metadata\":{\"name\":\"device-")?;
        if self.step == STEP_REENROLL {
            w.put(&self.fp16)?;
        } else {
            w.put(&self.token[..self.token_id_len])?;
        }
        w.put(b"\"},\"spec\":{\"signerName\":\"")?;
        w.put(SIGNER)?;
        w.put(b"\",\"request\":\"")?;
        let at = w.at;
        let n = b64_encode(pem, w.out.get_mut(at..)?)?;
        w.at += n;
        w.put(b"\"}}")?;
        Some(w.at)
    }

    /// What `status` and `body` (a whole answer) lead to. A certificate is
    /// written to `chain` as `[leaf DER ‖ … ‖ ca DER]`.
    /// `body` is decoded in place.
    pub fn answer(&mut self, status: u16, body: &mut [u8], chain: &mut [u8]) -> Outcome {
        match (self.step, status) {
            (STEP_REENROLL | STEP_REDEEM, 201) | (STEP_READBACK, 200) => {}
            (STEP_REENROLL, 401 | 403) if self.has_token() => {
                self.step = STEP_REDEEM;
                return Outcome::Next;
            }
            (STEP_REDEEM, 409) => {
                self.step = STEP_READBACK;
                return Outcome::Next;
            }
            (STEP_REENROLL, 401 | 403) => return self.refused(Why::NotAdopted),
            (_, 401) => return self.refused(Why::Unauthorized),
            (_, 403) => return self.refused(Why::Forbidden),
            (_, 400) => return self.refused(Why::BadRequest),
            (_, 409) => return self.refused(Why::Conflict),
            (_, 429 | 500..=599) => return self.backoff(Why::Unavailable),
            _ => return self.backoff(Why::Unexpected),
        }
        match self.chain_of(body, chain) {
            Some(n) => {
                self.step = STEP_REENROLL;
                self.backoff_ms = BACKOFF_FIRST_MS;
                self.said = None;
                Outcome::Certified(n)
            }
            None => self.backoff(Why::NoCertificate),
        }
    }

    /// The connection failed, closed before a whole answer, or the answer
    /// did not parse.
    pub fn transport_failed(&mut self) -> Outcome {
        self.backoff(Why::Transport)
    }

    /// The stream provider answered the dial `RETRY`.
    pub fn deferred(&mut self) -> Outcome {
        Outcome::Deferred
    }

    fn refused(&mut self, why: Why) -> Outcome {
        self.step = STEP_REENROLL;
        self.backoff_ms = BACKOFF_FIRST_MS;
        Outcome::Refused(why)
    }

    fn backoff(&mut self, why: Why) -> Outcome {
        self.step = STEP_REENROLL;
        Outcome::Backoff(why)
    }

    /// The delay before the next attempt after `o`, advancing the backoff.
    /// `None`: no wait (a certificate was delivered, or the next step goes
    /// at once).
    pub fn delay(&mut self, o: Outcome) -> Option<u32> {
        match o {
            Outcome::Certified(_) | Outcome::Next => None,
            Outcome::Refused(_) => Some(REFUSED_RETRY_MS),
            Outcome::Deferred => Some(DEFERRED_RETRY_MS),
            Outcome::Backoff(_) => {
                let d = self.backoff_ms;
                self.backoff_ms = d.saturating_mul(2).min(BACKOFF_MAX_MS);
                Some(d)
            }
        }
    }

    /// Whether `o` should be logged: a refusal or a deferral once until
    /// something changes, every other outcome always.
    pub fn should_say(&mut self, o: Outcome) -> bool {
        match o {
            Outcome::Refused(w) => {
                let first = self.said != Some(w);
                self.said = Some(w);
                first
            }
            Outcome::Deferred => {
                let first = self.said != Some(Why::NotReady);
                self.said = Some(Why::NotReady);
                first
            }
            _ => true,
        }
    }

    /// `status.certificate` (base64 PEM) as DER, the anchor appended unless
    /// the issued chain already ends in it. The base64 is decoded in place
    /// (its PEM is shorter), so no copy of the answer is made.
    fn chain_of(&self, body: &mut [u8], chain: &mut [u8]) -> Option<usize> {
        let (at, len) = json_status_certificate(body)?;
        let text = body.get_mut(at..at + len)?;
        let plen = b64_decode_in_place(text)?;
        let n = pem_certs_der(&text[..plen], chain)?;
        let ca = &self.ca[..self.ca_len];
        if ca.is_empty() || chain[..n].ends_with(ca) {
            return Some(n);
        }
        let end = n.checked_add(ca.len())?;
        chain.get_mut(n..end)?.copy_from_slice(ca);
        Some(end)
    }
}

impl Default for Enroll {
    fn default() -> Enroll {
        Enroll::new()
    }
}

// ── The key's fingerprint ────────────────────────────────────────────────

/// SubjectPublicKeyInfo for an id-ecPublicKey on prime256v1, up to the
/// BIT STRING's unused-bits octet: what precedes the 65-byte point.
const SPKI_P256_PREFIX: [u8; 26] = [
    0x30, 0x59, 0x30, 0x13, 0x06, 0x07, 0x2A, 0x86, 0x48, 0xCE, 0x3D, 0x02, 0x01, 0x06, 0x08, 0x2A,
    0x86, 0x48, 0xCE, 0x3D, 0x03, 0x01, 0x07, 0x03, 0x42, 0x00,
];

/// The uncompressed P-256 point in a PKCS#10's SubjectPublicKeyInfo.
pub fn csr_point(der: &[u8]) -> Option<&[u8]> {
    let at = der
        .windows(SPKI_P256_PREFIX.len())
        .position(|w| w == SPKI_P256_PREFIX)?
        + SPKI_P256_PREFIX.len();
    let point = der.get(at..at + 65)?;
    (point[0] == 0x04).then_some(point)
}

/// First 16 hex digits of SHA-256 of `point`: the re-enrollment name's
/// suffix, and the start of the Device's `keyFingerprint`.
pub fn fp16_of(point: &[u8]) -> [u8; 16] {
    let h = sha256(point);
    let mut out = [0u8; 16];
    for (i, b) in h.iter().take(8).enumerate() {
        out[2 * i] = HEX[(b >> 4) as usize];
        out[2 * i + 1] = HEX[(b & 15) as usize];
    }
    out
}

const HEX: &[u8; 16] = b"0123456789abcdef";

// ── HTTP/1.1 answers ─────────────────────────────────────────────────────

/// An answer's parts, once whole.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Answer {
    pub status: u16,
    pub body_at: usize,
    pub body_len: usize,
}

/// Parse an answer read so far. `Ok(Some)` when it is whole (its
/// `Content-Length` met, or, with none, the peer closed: `closed`);
/// `Ok(None)` while more is due; `Err` when it is not HTTP/1.x or cannot
/// complete.
#[allow(
    clippy::result_unit_err,
    reason = "a malformed answer has one remedy, which the caller applies"
)]
pub fn parse_answer(buf: &[u8], closed: bool) -> Result<Option<Answer>, ()> {
    let Some(end) = find(buf, b"\r\n\r\n") else {
        return if closed || buf.len() >= REQ_MAX * 2 {
            Err(())
        } else {
            Ok(None)
        };
    };
    let head = &buf[..end];
    if !head.starts_with(b"HTTP/1.") || head.len() < 12 || head[8] != b' ' {
        return Err(());
    }
    let mut status = 0u16;
    for &c in &head[9..12] {
        if !c.is_ascii_digit() {
            return Err(());
        }
        status = status * 10 + u16::from(c - b'0');
    }
    let body_at = end + 4;
    let mut length: Option<usize> = None;
    for line in head.split(|&c| c == b'\n').skip(1) {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        let Some(colon) = line.iter().position(|&c| c == b':') else {
            continue;
        };
        let (name, value) = (&line[..colon], trim(&line[colon + 1..]));
        if name.eq_ignore_ascii_case(b"content-length") {
            let mut n = 0usize;
            if value.is_empty() {
                return Err(());
            }
            for &c in value {
                if !c.is_ascii_digit() {
                    return Err(());
                }
                n = n
                    .checked_mul(10)
                    .and_then(|n| n.checked_add(usize::from(c - b'0')))
                    .ok_or(())?;
            }
            length = Some(n);
        } else if name.eq_ignore_ascii_case(b"transfer-encoding") {
            // One request, one response with a length: a chunked answer is
            // not one this module reads.
            return Err(());
        }
    }
    let have = buf.len() - body_at;
    match length {
        Some(n) if have >= n => Ok(Some(Answer {
            status,
            body_at,
            body_len: n,
        })),
        Some(_) if closed => Err(()),
        Some(_) => Ok(None),
        None if closed => Ok(Some(Answer {
            status,
            body_at,
            body_len: have,
        })),
        None => Ok(None),
    }
}

fn trim(mut s: &[u8]) -> &[u8] {
    while let [b' ' | b'\t', rest @ ..] = s {
        s = rest;
    }
    while let [rest @ .., b' ' | b'\t'] = s {
        s = rest;
    }
    s
}

fn find(hay: &[u8], needle: &[u8]) -> Option<usize> {
    hay.windows(needle.len()).position(|w| w == needle)
}

// ── JSON: the one field read ─────────────────────────────────────────────

/// Where the raw text of `status.certificate`'s string value lies in a
/// CertificateSigningRequest, escapes intact. A CSR object names
/// `certificate` nowhere else; the key is still looked for only past
/// `"status"`.
pub fn json_status_certificate(body: &[u8]) -> Option<(usize, usize)> {
    let st = find(body, b"\"status\"")?;
    let rest = &body[st..];
    let k = find(rest, b"\"certificate\"")? + b"\"certificate\"".len();
    let mut i = k;
    while matches!(rest.get(i), Some(b' ' | b'\t' | b'\r' | b'\n')) {
        i += 1;
    }
    if rest.get(i) != Some(&b':') {
        return None;
    }
    i += 1;
    while matches!(rest.get(i), Some(b' ' | b'\t' | b'\r' | b'\n')) {
        i += 1;
    }
    if rest.get(i) != Some(&b'"') {
        return None;
    }
    let start = i + 1;
    let mut j = start;
    loop {
        match rest.get(j)? {
            b'\\' => j += 2,
            b'"' => break,
            _ => j += 1,
        }
    }
    (j > start).then_some((st + start, j - start))
}

/// Decode base64 held as a JSON string's raw text in place: `\/` is `/`,
/// escaped whitespace (`\n`, `\r`, `\t`), whitespace and `=` are skipped.
/// Every four characters read write three bytes, so the write never passes
/// the read. The decoded length; `None` on any other character.
pub fn b64_decode_in_place(buf: &mut [u8]) -> Option<usize> {
    let mut acc = 0u32;
    let mut bits = 0u32;
    let mut at = 0usize;
    let mut i = 0usize;
    while i < buf.len() {
        let mut c = buf[i];
        i += 1;
        if c == b'\\' {
            let e = *buf.get(i)?;
            i += 1;
            match e {
                b'/' => c = b'/',
                b'n' | b'r' | b't' => continue,
                _ => return None,
            }
        }
        if c.is_ascii_whitespace() || c == b'=' {
            continue;
        }
        acc = (acc << 6) | u32::from(b64_val(c)?);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            buf[at] = (acc >> bits) as u8;
            at += 1;
        }
    }
    Some(at)
}

/// Decode base64 (whitespace and `=` skipped) from `text` into `out`.
fn b64_decode_ws(text: &[u8], out: &mut [u8]) -> Option<usize> {
    let mut acc = 0u32;
    let mut bits = 0u32;
    let mut at = 0usize;
    for &c in text {
        if c.is_ascii_whitespace() || c == b'=' {
            continue;
        }
        acc = (acc << 6) | u32::from(b64_val(c)?);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            *out.get_mut(at)? = (acc >> bits) as u8;
            at += 1;
        }
    }
    Some(at)
}

// ── PEM ──────────────────────────────────────────────────────────────────

const PEM_BEGIN_CERT: &[u8] = b"-----BEGIN CERTIFICATE-----";
const PEM_END_CERT: &[u8] = b"-----END CERTIFICATE-----";

/// Every PEM `CERTIFICATE` block in `pem` as DER, concatenated into `out`.
/// `None` when there is none, one is unclosed or not base64, or `out` is
/// too small.
pub fn pem_certs_der(pem: &[u8], out: &mut [u8]) -> Option<usize> {
    let mut at = 0usize;
    let mut rest = pem;
    let mut blocks = 0usize;
    while let Some(b) = find(rest, PEM_BEGIN_CERT) {
        let body = &rest[b + PEM_BEGIN_CERT.len()..];
        let e = find(body, PEM_END_CERT)?;
        let n = b64_decode_ws(&body[..e], out.get_mut(at..)?)?;
        if n == 0 {
            return None;
        }
        at += n;
        rest = &body[e + PEM_END_CERT.len()..];
        blocks += 1;
    }
    (blocks > 0).then_some(at)
}

/// `der` as one PEM block labelled `label`, 64 columns.
pub fn pem_wrap(label: &[u8], der: &[u8], out: &mut [u8]) -> Option<usize> {
    let mut w = Writer { out, at: 0 };
    w.put(b"-----BEGIN ")?;
    w.put(label)?;
    w.put(b"-----\n")?;
    for line in der.chunks(48) {
        let at = w.at;
        let n = b64_encode(line, w.out.get_mut(at..)?)?;
        w.at += n;
        w.put(b"\n")?;
    }
    w.put(b"-----END ")?;
    w.put(label)?;
    w.put(b"-----\n")?;
    Some(w.at)
}

// ── Writing ──────────────────────────────────────────────────────────────

struct Writer<'a> {
    out: &'a mut [u8],
    at: usize,
}

impl Writer<'_> {
    fn put(&mut self, b: &[u8]) -> Option<()> {
        let end = self.at.checked_add(b.len())?;
        self.out.get_mut(self.at..end)?.copy_from_slice(b);
        self.at = end;
        Some(())
    }
}

/// Decimal digits of `v` into `out`; how many. No 64-bit divide (the
/// Cortex-M33 PIC build links none).
pub fn dec(v: u32, out: &mut [u8; 10]) -> usize {
    let mut w = v;
    let mut d = [0u8; 10];
    let mut n = 0;
    loop {
        d[n] = b'0' + (w % 10) as u8;
        n += 1;
        w /= 10;
        if w == 0 {
            break;
        }
    }
    for i in 0..n {
        out[i] = d[n - 1 - i];
    }
    n
}
