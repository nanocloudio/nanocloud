// One call at a time to an exchange provider, without I/O: the requester
// half every connector here shares when a chain's record becomes a request
// to another module (kagi's typed operations, an HTTP endpoint, wave's HTTP
// client) and the answer becomes the record the chain goes on with. Mounted
// by the connectors and by `tests/harness`; the records are the SDK's
// exchange contract (`abi::contracts::exchange`) under its HTTP binding
// (`abi::contracts::exchange_http`): a call is a CALL with an HTTP verb, and
// its answer's status is the HTTP status of the response HEAD.
//
// A call is one exchange. Its id is the call's counter (bytes 0..8) and the
// connector's own request port (bytes 8..12), so two connectors fanned into
// one provider never choose the same id and each takes only its own
// answers. The request is held whole until the call ends: a request the
// channel has no room for is owed and written again on the next step, and a
// call the provider loses to `LINK DOWN` is issued again, under the same id,
// once the provider says `LINK UP`. The first call does not wait for an UP —
// LINK reports a change, never a precondition.
//
// The answer is collected whole, up to `CALL_BODY` bytes, which is also the
// response credit every call grants: an answer past it is refused rather
// than cut (the provider is told with an ABORT, the connector sees a 502).

pub use abi::contracts::exchange as exch;
pub use abi::contracts::exchange_http as exh;

/// The largest answer body a call collects, and the response credit it
/// grants.
const CALL_BODY: usize = exch::PAYLOAD_MAX;

/// What one response-direction record meant to the call.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum CallEvent {
    /// Nothing that ends the call: another exchange's record, a CREDIT, an
    /// answer still arriving, a record that does not parse.
    Nothing,
    /// The answer is whole: [`Call::answer`] reads it.
    Answered,
    /// The call ended without an answer: the provider's ABORT, or an answer
    /// past `CALL_BODY` (502). The status says which.
    Failed(u16),
    /// The provider's backend link dropped: an open call is owed again.
    LinkDown,
    /// The provider is (re)connected: owed calls go out.
    LinkUp,
}

pub struct Call {
    /// A call is open: issued and not yet answered or failed.
    pub open: bool,
    /// Its request is still to be written: never placed, or lost to a
    /// `LINK DOWN`.
    pub owed: bool,
    /// The provider said `LINK DOWN` and has not said `UP` since.
    pub down: bool,
    /// The request has reached the provider at least once.
    pub placed: bool,
    /// An ABORT is owed to the provider, for a call given up on: an answer
    /// it refused, or one it stopped waiting for. Its reason.
    pub abort_owed: bool,
    pub abort_reason: u8,
    pub head: bool,
    pub n: u64,
    pub id: exch::ExchangeId,
    pub req: [u8; exch::RECORD_MAX],
    pub req_len: u16,
    pub status: u16,
    pub body: [u8; CALL_BODY],
    pub body_len: u16,
}

impl Default for Call {
    fn default() -> Self {
        Self::new()
    }
}

impl Call {
    pub const fn new() -> Self {
        Call {
            open: false,
            owed: false,
            down: false,
            placed: false,
            abort_owed: false,
            abort_reason: 0,
            head: false,
            n: 0,
            id: exch::ExchangeId::NONE,
            req: [0; exch::RECORD_MAX],
            req_len: 0,
            status: 0,
            body: [0; CALL_BODY],
            body_len: 0,
        }
    }

    /// Reset in place: a module's state is zeroed memory, never `new()`.
    pub fn reset(&mut self) {
        self.open = false;
        self.owed = false;
        self.down = false;
        self.placed = false;
        self.abort_owed = false;
        self.abort_reason = 0;
        self.head = false;
        self.n = 0;
        self.id = exch::ExchangeId::NONE;
        self.req_len = 0;
        self.status = 0;
        self.body_len = 0;
    }

    /// No call is open and no ABORT is owed: a new call may begin. An
    /// ABORT names the call it ends, so the next call waits until it is
    /// placed.
    pub fn idle(&self) -> bool {
        !self.open && !self.abort_owed
    }

    /// The id of call `n` from the connector whose request port is `port`.
    fn id_for(n: u64, port: i32) -> exch::ExchangeId {
        let mut id = exch::ExchangeId::from_u64(n);
        let p = port.to_le_bytes();
        id.0[8] = p[0];
        id.0[9] = p[1];
        id.0[10] = p[2];
        id.0[11] = p[3];
        id
    }

    /// Open a call: `write` lays its request record (a request HEAD under the
    /// id it is given, granting `CALL_BODY` of response credit) and answers
    /// its length. False, and nothing opened, when no call can open (one is
    /// already, or an ABORT for the last one is still owed) or the request
    /// does not fit one record.
    pub fn begin<F>(&mut self, port: i32, write: F) -> bool
    where
        F: FnOnce(&exch::ExchangeId, &mut [u8]) -> Option<usize>,
    {
        if !self.idle() {
            return false;
        }
        let n = self.n.wrapping_add(1);
        let id = Self::id_for(n, port);
        let Some(len) = write(&id, &mut self.req) else {
            return false;
        };
        if len == 0 || len > exch::RECORD_MAX {
            return false;
        }
        self.n = n;
        self.id = id;
        self.req_len = len as u16;
        self.open = true;
        self.owed = true;
        self.placed = false;
        self.abort_owed = false;
        self.head = false;
        self.status = 0;
        self.body_len = 0;
        true
    }

    /// The request record owed to the provider, if one is and the provider
    /// is not down.
    pub fn outgoing(&self) -> Option<&[u8]> {
        if !self.open || !self.owed || self.down {
            return None;
        }
        self.req.get(..self.req_len as usize)
    }

    /// The owed request was placed.
    pub fn sent(&mut self) {
        self.owed = false;
        self.placed = true;
    }

    /// Stop waiting for the open call (the connector's own deadline passed):
    /// it ends here, and a provider that has the request is told with an
    /// ABORT, so it frees what it holds and answers nothing more.
    pub fn cancel(&mut self) {
        if !self.open {
            return;
        }
        self.open = false;
        self.owed = false;
        if self.placed {
            self.abort_owed = true;
            self.abort_reason = exch::abort::STALLED;
        }
    }

    /// An ABORT owed to the provider for a call given up on, laid into
    /// `out`; the length. Owed until [`abort_placed`](Self::abort_placed)
    /// says the channel took it.
    pub fn abort_record(&self, out: &mut [u8]) -> Option<usize> {
        if !self.abort_owed {
            return None;
        }
        exch::write_abort(&self.id, self.abort_reason, out)
    }

    /// The owed ABORT was placed.
    pub fn abort_placed(&mut self) {
        self.abort_owed = false;
    }

    fn collect(&mut self, data: &[u8]) -> bool {
        let at = self.body_len as usize;
        let Some(end) = at.checked_add(data.len()) else {
            return false;
        };
        let Some(dst) = self.body.get_mut(at..end) else {
            return false;
        };
        dst.copy_from_slice(data);
        self.body_len = end as u16;
        true
    }

    /// The answer was larger than a call takes: refused, and the provider
    /// told.
    fn refuse_answer(&mut self) -> CallEvent {
        self.open = false;
        self.abort_owed = true;
        self.abort_reason = exch::abort::TOO_LARGE;
        CallEvent::Failed(exh::status::BAD_GATEWAY)
    }

    /// Take one record from the provider.
    pub fn take(&mut self, record: &[u8]) -> CallEvent {
        let Ok(rec) = exch::parse_response::<exh::Http>(record) else {
            return CallEvent::Nothing;
        };
        match rec {
            exch::Record::Link { state } => {
                if state == exch::link::DOWN {
                    self.down = true;
                    // Unknowable now: asked again, whole, after the UP.
                    if self.open {
                        self.owed = true;
                        self.head = false;
                        self.status = 0;
                        self.body_len = 0;
                    }
                    CallEvent::LinkDown
                } else if state == exch::link::UP {
                    self.down = false;
                    CallEvent::LinkUp
                } else {
                    CallEvent::Nothing
                }
            }
            exch::Record::Head(h) => {
                if !self.open || h.id != self.id || self.head {
                    return CallEvent::Nothing;
                }
                // An answer to the request as first sent settles it, even
                // while a re-issue is owed.
                self.owed = false;
                self.head = true;
                self.status = exh::status_of(&h);
                if !self.collect(h.body) {
                    return self.refuse_answer();
                }
                if h.flags & exch::flag::MORE == 0 {
                    self.open = false;
                    return CallEvent::Answered;
                }
                CallEvent::Nothing
            }
            exch::Record::Body { id, flags, data } => {
                if !self.open || id != self.id || !self.head {
                    return CallEvent::Nothing;
                }
                if !self.collect(data) {
                    return self.refuse_answer();
                }
                if flags & exch::flag::MORE == 0 {
                    self.open = false;
                    return CallEvent::Answered;
                }
                CallEvent::Nothing
            }
            exch::Record::Abort { id, .. } => {
                if !self.open || id != self.id {
                    return CallEvent::Nothing;
                }
                self.open = false;
                CallEvent::Failed(exh::status::BAD_GATEWAY)
            }
            exch::Record::Credit { .. } | exch::Record::Datagram { .. } => CallEvent::Nothing,
        }
    }

    /// The whole answer: its status and body.
    pub fn answer(&self) -> (u16, &[u8]) {
        (
            self.status,
            self.body.get(..self.body_len as usize).unwrap_or(&[]),
        )
    }
}

/// Lay a request HEAD — a CALL with HTTP verb `verb` (`exh::method`) and
/// `meta` (`exch::MetaWriter` fields) — that carries `body` whole, granting
/// `CALL_BODY` of response credit. The caller's `write` for [`Call::begin`].
pub fn call_head(
    id: &exch::ExchangeId,
    verb: u8,
    target: &[u8],
    meta: &[u8],
    body: &[u8],
    out: &mut [u8],
) -> Option<usize> {
    exch::write_request_head::<exh::Http>(
        &exch::RequestHead {
            id: *id,
            flags: 0,
            op: exch::op::CALL,
            verb,
            target,
            meta,
            peer: &[],
            resp_credit: CALL_BODY as u32,
            body,
        },
        // The body goes inline whole, never as BODY records: these ports
        // declare no `inline_body_param`, so the composer wires them only
        // to providers that take `PAYLOAD_MAX` inline.
        exch::PAYLOAD_MAX,
        out,
    )
}
