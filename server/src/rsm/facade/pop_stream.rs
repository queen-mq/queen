//! A pop's answer in bounded memory (2.12).
//!
//! Until 2.12 the node that got a pop built its whole answer in one `String`
//! that grew by doubling: a 60 MB pop peaked at ~143 MiB, and 40 of them at
//! once killed a 6 GiB node (2026-11-30). Now:
//!
//! - an answer that fits in one piece ([`piece_bytes`], 4 MiB) is built and
//!   sent as before: one buffer with `Content-Length`, byte for byte what 2.11
//!   sends. Its buffer never grows past the piece, and from 16 KiB on it is
//!   paid from the answers budget ([`crate::membudget::answers`]);
//! - a larger answer goes out in pieces (chunked): a piece is paid BEFORE its
//!   buffer grows, and waits in a channel of one, so a pop holds about three
//!   pieces (one written, one waiting, one being built), not the whole batch.
//!
//! An answer never waits for room while it holds some: answers that each hold a
//! part and wait for the rest wait for each other. Until 2026-12-23 the first
//! piece, and an answer sent whole, did: with the budget full of them nothing
//! moved for two seconds, then most were refused. One that can be cut sends
//! what it has instead; one that cannot gives its room back, waits for twice as
//! much and starts over ([`Sink::start_over`]).
//!
//! The render thread drives a [`Sink`]; the route reads a [`PopStream`].

use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::{mpsc, oneshot};

use crate::config::{env_positive, env_u64};
use crate::membudget::{charged, ByteBudget, Permit};

/// A budget a caller hands a pop ([`super::ReqCtx::answers`]): tests use
/// their own instead of the node's.
#[derive(Clone)]
pub struct Budget(pub ByteBudget);

impl std::fmt::Debug for Budget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Budget({})", self.0.name())
    }
}

/// An answer under this many bytes is not charged to the budget: the small
/// pop (one message, thousands a second) pays no atomic for its bytes.
pub const FREE_BYTES: usize = 16 * 1024;

/// The first permit an answer takes when it passes [`FREE_BYTES`]; it then
/// grows with its buffer.
const FIRST_PERMIT: usize = 64 * 1024;

/// The longest the first piece waits for room in the budget (and never more
/// than a quarter of what the pop has left, nor past its answer margin).
const FIRST_WAIT_MAX: Duration = Duration::from_secs(2);

/// `QUEEN_POP_PIECE_BYTES` (default 4 MiB, at least 1 KiB): the largest piece
/// of a pop's answer. An answer that fits is sent as one buffer with
/// `Content-Length`, exactly as 2.11 did; a larger one is streamed in pieces of
/// this size. It protects the node from whole 64 MiB answers held at once; a
/// smaller piece costs more chunks (Alice judged 256 KiB too small).
pub fn piece_bytes() -> usize {
    static V: OnceLock<usize> = OnceLock::new();
    *V.get_or_init(|| {
        env_u64("QUEEN_POP_PIECE_BYTES")
            .map(|n| n.max(1024))
            .unwrap_or(4 << 20)
            .min(usize::MAX as u64 / 4) as usize
    })
}

/// `QUEEN_POP_PIECE_STALL_MS` (default 30,000): how long a later piece of a
/// streamed pop waits for room in the budget, or for the client to take the
/// piece before it. Past it the answer is cut without its end (the client
/// gets a read error, never a short JSON) and the claims are handed back. It
/// protects the budget from a client that stops reading; it costs nothing
/// to a client that reads.
pub fn piece_stall() -> Duration {
    static V: OnceLock<Duration> = OnceLock::new();
    *V.get_or_init(|| Duration::from_millis(env_positive("QUEEN_POP_PIECE_STALL_MS", 30_000)))
}

// ---------------------------------------------------------------------------
// Counters (the gauges in `metrics.rs`)
// ---------------------------------------------------------------------------

/// What the pop answers did since boot.
#[derive(Default)]
pub struct Counters {
    pub one_piece: AtomicU64,
    pub streamed: AtomicU64,
    pub pieces: AtomicU64,
    /// Refused `429` for the budget before anything was sent; their claims
    /// were handed back.
    pub refused: AtomicU64,
    /// Cut after the head (a stalled or gone client, a read error); their
    /// claims were handed back.
    pub cut: AtomicU64,
    /// autoAck pops sent without room in the budget (refusing them would
    /// lose their messages: the cursor moved at the claim).
    pub auto_ack_over: AtomicU64,
    /// Client connections closed because they did not take written bytes
    /// (`QUEEN_HTTP_WRITE_STALL_MS`).
    pub write_stall_cuts: AtomicU64,
}

pub fn counters() -> &'static Counters {
    static C: OnceLock<Counters> = OnceLock::new();
    C.get_or_init(Counters::default)
}

fn inc(c: &AtomicU64) {
    c.fetch_add(1, Ordering::Relaxed);
}

// ---------------------------------------------------------------------------
// The body the route sends
// ---------------------------------------------------------------------------

/// One message from the render thread to the body.
pub enum Piece {
    Data(Bytes),
    /// The answer is complete. A channel closed WITHOUT it is a cut answer.
    End,
}

/// The pieces of a streamed answer, as a byte stream for the HTTP body.
pub struct PopStream {
    first: Option<Bytes>,
    rx: mpsc::Receiver<Piece>,
    done: bool,
}

impl std::fmt::Debug for PopStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PopStream")
    }
}

impl PopStream {
    pub fn new(first: Bytes, rx: mpsc::Receiver<Piece>) -> PopStream {
        PopStream {
            first: Some(first),
            rx,
            done: false,
        }
    }

    /// Every piece, concatenated (tests, and callers that want the whole
    /// body). `Err` when the answer was cut.
    pub async fn collect(mut self) -> std::io::Result<Vec<u8>> {
        use futures_util::StreamExt;
        let mut all = Vec::new();
        while let Some(b) = self.next().await {
            all.extend_from_slice(&b?);
        }
        Ok(all)
    }
}

impl futures_util::Stream for PopStream {
    type Item = std::io::Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(b) = self.first.take() {
            return Poll::Ready(Some(Ok(b)));
        }
        if self.done {
            return Poll::Ready(None);
        }
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(Piece::Data(b))) => Poll::Ready(Some(Ok(b))),
            Poll::Ready(Some(Piece::End)) => {
                self.done = true;
                Poll::Ready(None)
            }
            // Ended without its end: an error, so hyper drops the connection
            // instead of writing the last chunk. A client never gets a short
            // answer that parses.
            Poll::Ready(None) => {
                self.done = true;
                Poll::Ready(Some(Err(std::io::Error::other("the pop's answer was cut"))))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

// ---------------------------------------------------------------------------
// The render side
// ---------------------------------------------------------------------------

/// Why a render stopped early.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    /// No room to grow now, and nothing was sent: [`Sink::start_over`].
    Again,
    /// No room for the first piece within its wait: nothing was sent, the
    /// pop answers `429`.
    Overloaded,
    /// After the head: a later piece found no room, or the client did not
    /// take the piece before it, within [`piece_stall`].
    Stalled,
    /// The requester went away (the body or the head was dropped).
    Gone,
}

/// The text of the error a stopped render returns (never shown to a client).
pub const STOPPED: &str = "pop render stopped";

/// The head of an answer, for the requester waiting on it: the whole answer,
/// or its first piece with the rest to come.
pub type HeadTx = oneshot::Sender<Result<super::PopOut, super::RsmError>>;

/// What a render writes its answer through.
pub struct Sink {
    budget: ByteBudget,
    /// The largest piece; `usize::MAX` when the caller wants the whole body
    /// in one buffer (in-process callers).
    piece: usize,
    auto_ack: bool,
    deadline: super::Deadline,
    margin: Duration,
    stall: Duration,
    /// Pays for the current buffer's capacity (none under [`FREE_BYTES`]).
    permit: Option<Permit>,
    /// The requester, when it can take a streamed answer.
    head: Option<HeadTx>,
    tx: Option<mpsc::Sender<Piece>>,
    rt: Option<tokio::runtime::Handle>,
    /// The answer's flags, for a streamed head (`PopOut`'s own).
    pub flags: (bool, bool, bool),
    msgs_in_piece: usize,
    pieces_sent: usize,
    sent_bytes: usize,
    /// autoAck without room: the rest of this answer is not charged.
    unbudgeted: bool,
    /// The room this answer asked for when it stopped to start over.
    again_with: usize,
    pub stop: Option<Stop>,
}

impl Sink {
    /// A sink for a requester that wants the whole answer in one buffer: it
    /// pays the budget for all of it (wait, then `429`).
    pub fn whole(
        budget: ByteBudget,
        auto_ack: bool,
        deadline: super::Deadline,
        margin: Duration,
    ) -> Sink {
        Sink {
            budget,
            piece: usize::MAX,
            auto_ack,
            deadline,
            margin,
            stall: piece_stall(),
            permit: None,
            head: None,
            tx: None,
            rt: None,
            flags: (false, false, false),
            msgs_in_piece: 0,
            pieces_sent: 0,
            sent_bytes: 0,
            unbudgeted: false,
            again_with: 0,
            stop: None,
        }
    }

    /// A sink that streams an answer larger than `piece` to `head`.
    pub fn pieces(
        budget: ByteBudget,
        piece: usize,
        auto_ack: bool,
        deadline: super::Deadline,
        margin: Duration,
        head: HeadTx,
    ) -> Sink {
        let mut s = Sink::whole(budget, auto_ack, deadline, margin);
        s.piece = piece.max(1024);
        s.head = Some(head);
        s
    }

    /// The runtime the render thread blocks on to send a piece (a blocking
    /// thread of the runtime), looked up at the first piece only: a pop of
    /// one piece never needs it.
    fn runtime(&mut self) -> tokio::runtime::Handle {
        self.rt
            .get_or_insert_with(tokio::runtime::Handle::current)
            .clone()
    }

    /// Bytes of this answer rendered so far (sent pieces and the buffer).
    pub fn total(&self, out: &str) -> usize {
        self.sent_bytes + out.len()
    }

    /// Before a message of about `est` bytes is written into `out`: end the
    /// piece when it would not fit, and make room for it, paid. `Err` = stop
    /// (see [`Sink::stop`]).
    #[inline]
    pub fn reserve(&mut self, out: &mut String, est: usize) -> Result<(), ()> {
        if out.len() + est > self.piece && self.msgs_in_piece > 0 {
            self.flush(out)?;
        }
        let need = out.len() + est;
        if need > out.capacity() {
            // Grow as `String` would (doubling), but never past the piece
            // unless one message needs more: the buffer the 2.11 render let
            // double to 128 MiB for a 64 MiB answer.
            let mut cap = need.max(out.capacity().saturating_mul(2).min(self.piece));
            if !self.try_charge(cap) {
                // A piece with messages in it goes out as it is rather than
                // wait while holding part of the budget (eight renders each
                // holding half a piece and waiting for the other half would
                // wait for each other). An answer that holds nothing yet
                // waits for its first room below, and may still be refused.
                if self.can_cut() && (self.pieces_sent > 0 || self.permit.is_some()) {
                    self.flush(out)?;
                    cap = est.max(FREE_BYTES);
                }
                self.charge(cap)?;
            }
            out.reserve_exact(cap.saturating_sub(out.len()));
        }
        self.msgs_in_piece += 1;
        Ok(())
    }

    /// [`Sink::reserve`] for a stored-records answer (`frames=true`): its
    /// counts are written in front, so it is never cut in pieces; its buffer
    /// is paid as it grows (no room: [`Sink::start_over`]).
    pub fn reserve_vec(&mut self, out: &mut Vec<u8>, est: usize) -> Result<(), ()> {
        let need = out.len() + est;
        if need > out.capacity() {
            let cap = need.max(out.capacity().saturating_mul(2));
            self.charge(cap)?;
            out.reserve_exact(cap - out.len());
        }
        Ok(())
    }

    /// After a write: a message that came out longer than its estimate (JSON
    /// escapes) may have grown the buffer on its own; pay for it.
    #[inline]
    pub fn settle(&mut self, out: &mut String) -> Result<(), ()> {
        let cap = out.capacity();
        if cap > FREE_BYTES && cap as u64 > self.permit.as_ref().map_or(0, |p| p.bytes()) {
            if self.can_cut() && !self.try_charge(cap) {
                // As in `reserve`: out as it is, without the spare half its
                // buffer got when it doubled.
                out.shrink_to_fit();
                return self.flush(out);
            }
            return self.charge(cap);
        }
        Ok(())
    }

    /// Whether what is written so far can go out as a piece.
    fn can_cut(&self) -> bool {
        self.piece != usize::MAX && self.msgs_in_piece > 0
    }

    /// After a render that stopped: whether to render again, from the start.
    /// It stopped because it could not grow ([`Stop::Again`]): what it held
    /// goes back, and it waits here, holding nothing, for all it asked for,
    /// which is twice what it had. So answers take turns, and a large one
    /// starts over a few times at most. No room within the wait: `false`,
    /// the pop is refused (an autoAck one is written without the budget).
    pub fn start_over(&mut self) -> bool {
        if self.stop != Some(Stop::Again) {
            return false;
        }
        self.stop = None;
        self.permit = None;
        self.msgs_in_piece = 0;
        self.charge(self.again_with).is_ok()
    }

    /// The wait the budget gets now.
    fn wait(&self) -> Duration {
        if self.pieces_sent > 0 {
            return self.stall;
        }
        let left = self.deadline.remaining();
        let usable = left.saturating_sub(self.margin.min(left / 4));
        if self.auto_ack {
            // autoAck claims cannot be handed back: wait as long as the pop
            // may, then send anyway.
            usable
        } else {
            FIRST_WAIT_MAX.min(left / 4).min(usable)
        }
    }

    /// Make the permit cover `cap` bytes of buffer if the room is free now
    /// (never waits). The permit grows in steps, as the buffer doubles: the
    /// first one is [`FIRST_PERMIT`] (or the buffer), never a whole piece, so
    /// a 50 KB answer holds 64 KiB of the budget, not 4 MiB.
    fn try_charge(&mut self, cap: usize) -> bool {
        if self.unbudgeted || (self.permit.is_none() && cap <= FREE_BYTES) {
            return true;
        }
        // A buffer larger than the whole budget holds all of it: it runs alone.
        let cap = cap.min(self.budget.cap_bytes() as usize);
        let held = self.permit.as_ref().map_or(0, |p| p.bytes() as usize);
        if cap <= held {
            return true;
        }
        match &mut self.permit {
            Some(p) => p.try_grow(cap - held),
            None => {
                let first = cap
                    .max(FIRST_PERMIT.min(self.piece))
                    .min(self.budget.cap_bytes() as usize);
                match self
                    .budget
                    .try_acquire(first)
                    .or_else(|| self.budget.try_acquire(cap))
                {
                    Some(p) => {
                        self.permit = Some(p);
                        true
                    }
                    None => false,
                }
            }
        }
    }

    /// [`Sink::try_charge`], else wait: the first piece waits its short wait
    /// and then refuses (`429`), or sends anyway for autoAck; a later piece
    /// waits up to [`piece_stall`] and then is cut. One that holds room does
    /// not wait for more: it starts over ([`Sink::start_over`]).
    fn charge(&mut self, cap: usize) -> Result<(), ()> {
        if self.try_charge(cap) {
            return Ok(());
        }
        let cap = cap.min(self.budget.cap_bytes() as usize);
        if self.permit.is_some() {
            // Only before anything was sent: a later piece can always be cut.
            debug_assert_eq!(self.pieces_sent, 0);
            self.again_with = cap;
            self.stop = Some(Stop::Again);
            return Err(());
        }
        match self.budget.acquire_blocking(cap, self.wait()) {
            Ok(p) => {
                self.permit = Some(p);
                Ok(())
            }
            Err(_) if self.pieces_sent == 0 && self.auto_ack => {
                inc(&counters().auto_ack_over);
                self.unbudgeted = true;
                Ok(())
            }
            Err(_) => {
                self.stop = Some(if self.pieces_sent == 0 {
                    Stop::Overloaded
                } else {
                    Stop::Stalled
                });
                Err(())
            }
        }
    }

    /// The buffer and its permit as one chunk of the body.
    fn chunk(&mut self, buf: String) -> Bytes {
        self.sent_bytes += buf.len();
        match self.permit.take() {
            Some(mut p) => {
                // The allocation is what is held until it is written, not
                // only the bytes in it.
                p.shrink_to(buf.capacity());
                charged(buf, p)
            }
            None => Bytes::from(buf),
        }
    }

    /// Send the piece in `out` and start the next one.
    fn flush(&mut self, out: &mut String) -> Result<(), ()> {
        if self.piece == usize::MAX {
            return Ok(()); // a whole-answer sink never flushes
        }
        let rt = self.runtime();
        let buf = std::mem::take(out);
        let bytes = self.chunk(buf);
        if self.pieces_sent == 0 {
            let Some(head) = self.head.take() else {
                self.stop = Some(Stop::Gone);
                return Err(());
            };
            let (tx, rx) = mpsc::channel(1);
            let (conflation, conflation_conflict, filtered) = self.flags;
            let po = super::PopOut {
                body: String::new(),
                empty: false,
                conflation,
                conflation_conflict,
                filtered,
                frames: None,
                permit: None,
                stream: Some(PopStream::new(bytes, rx)),
            };
            if head.send(Ok(po)).is_err() {
                self.stop = Some(Stop::Gone);
                return Err(());
            }
            self.tx = Some(tx);
            inc(&counters().streamed);
        } else {
            self.send(&rt, Piece::Data(bytes))?;
        }
        inc(&counters().pieces);
        self.pieces_sent += 1;
        self.msgs_in_piece = 0;
        Ok(())
    }

    fn send(&mut self, rt: &tokio::runtime::Handle, piece: Piece) -> Result<(), ()> {
        let Some(tx) = self.tx.as_ref() else {
            self.stop = Some(Stop::Gone);
            return Err(());
        };
        // The render runs on a blocking thread, so it may block on the
        // runtime: back-pressure from a client that reads slowly.
        match rt.block_on(tokio::time::timeout(self.stall, tx.send(piece))) {
            Ok(Ok(())) => Ok(()),
            Ok(Err(_)) => {
                self.stop = Some(Stop::Gone);
                Err(())
            }
            Err(_) => {
                self.stop = Some(Stop::Stalled);
                Err(())
            }
        }
    }

    /// The end of a render. Returns what the requester still has to get (the
    /// whole answer or an error; `None` when it already has the head of a
    /// streamed one), and whether the pop's claims must be handed back
    /// (nobody will get them).
    pub fn finish(
        mut self,
        res: Result<super::PopOut, String>,
    ) -> (Option<Result<super::PopOut, super::RsmError>>, bool) {
        let streamed = self.pieces_sent > 0;
        let out = match (res, self.stop) {
            (Ok(mut po), None) if !streamed => {
                if let Some(mut p) = self.permit.take() {
                    // The allocation is what is held until it is written.
                    p.shrink_to(
                        po.frames
                            .as_ref()
                            .map_or(po.body.capacity(), |f| f.capacity()),
                    );
                    po.permit = Some(p);
                }
                inc(&counters().one_piece);
                Some(Ok(po))
            }
            (Ok(po), None) => {
                let last = self.chunk(po.body);
                let rt = self.runtime();
                let ok =
                    self.send(&rt, Piece::Data(last)).is_ok() && self.send(&rt, Piece::End).is_ok();
                if ok {
                    return (None, false);
                }
                inc(&counters().cut);
                return (None, true);
            }
            (_, Some(Stop::Overloaded | Stop::Again)) => {
                inc(&counters().refused);
                Some(Err(super::RsmError::Overloaded {
                    retry_after_s: crate::memguard::retry_after_s(),
                }))
            }
            (_, Some(_)) => {
                // Dropping the channel without `End` cuts the body.
                inc(&counters().cut);
                return (None, true);
            }
            (Err(e), None) if streamed => {
                tracing::warn!(target: "pop", error = %e, "pop render failed after its head; the answer is cut");
                inc(&counters().cut);
                return (None, true);
            }
            (Err(e), None) => Some(Err(super::RsmError::Internal(e))),
        };
        // Overloaded: nothing was sent, hand the claims back.
        let refused = matches!(out, Some(Err(super::RsmError::Overloaded { .. })));
        match self.head.take() {
            Some(head) => match head.send(out.expect("an answer to deliver")) {
                Ok(()) => (None, refused),
                // The requester went away: nobody gets these claims.
                Err(_) => (None, true),
            },
            None => (out, refused),
        }
    }
}

#[cfg(all(test, feature = "server"))]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A body over hyper: `End` writes the last chunk; a channel closed
    /// without it drops the connection with no last chunk, so a client never
    /// takes a short answer for a whole one.
    async fn serve_one(end: bool) -> Vec<u8> {
        use hyper_util::rt::{TokioExecutor, TokioIo};
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let app = axum::Router::new().route(
            "/pop",
            axum::routing::get(move || async move {
                let (tx, rx) = mpsc::channel(1);
                tokio::spawn(async move {
                    let _ = tx.send(Piece::Data(Bytes::from_static(b"\"b\","))).await;
                    if end {
                        let _ = tx.send(Piece::Data(Bytes::from_static(b"\"c\"]}"))).await;
                        let _ = tx.send(Piece::End).await;
                    }
                });
                axum::body::Body::from_stream(PopStream::new(
                    Bytes::from_static(b"{\"m\":[\"a\","),
                    rx,
                ))
            }),
        );
        tokio::spawn(async move {
            let (s, _) = l.accept().await.unwrap();
            let svc = hyper_util::service::TowerToHyperService::new(app);
            let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                .serve_connection_with_upgrades(TokioIo::new(s), svc)
                .await;
        });
        let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
        c.write_all(b"GET /pop HTTP/1.1\r\nhost: x\r\n\r\n")
            .await
            .unwrap();
        let mut got = Vec::new();
        let _ = tokio::time::timeout(Duration::from_secs(5), async {
            let mut buf = [0u8; 4096];
            loop {
                match c.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        got.extend_from_slice(&buf[..n]);
                        if got.ends_with(b"0\r\n\r\n") {
                            break;
                        }
                    }
                }
            }
        })
        .await;
        got
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_ended_stream_is_a_whole_chunked_answer() {
        let got = String::from_utf8(serve_one(true).await).unwrap();
        assert!(got.contains("transfer-encoding: chunked"), "{got}");
        assert!(!got.contains("content-length"), "{got}");
        assert!(got.ends_with("0\r\n\r\n"), "{got}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cut_stream_has_no_last_chunk() {
        let got = String::from_utf8(serve_one(false).await).unwrap();
        assert!(got.contains("{\"m\":[\"a\","), "the head went out: {got}");
        assert!(!got.ends_with("0\r\n\r\n"), "no last chunk: {got}");
    }
}
