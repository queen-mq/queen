//! A client connection that does not take its answer is closed (2.12).
//!
//! Until 2.12 the client listener had only a header-read timeout: a client
//! that asked for a large answer and then stopped reading held it in memory
//! for as long as it liked (six such clients held 884 MB, 2026-11-30).
//! [`StallIo`] wraps the accepted socket and fails a write with `TimedOut`
//! when bytes have waited for the client with NO progress for
//! [`write_stall`]. A long poll waiting for data has nothing to write, so it
//! is never cut; a slow client that keeps reading keeps resetting the clock.
//! hyper then drops the connection, and with it the answer's bytes (each
//! piece gives its permit back to the answers budget).

use std::io;
use std::pin::Pin;
use std::sync::OnceLock;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// `QUEEN_HTTP_WRITE_STALL_MS` (default 30,000; 0 = off): how long an answer
/// may wait for its client to take ANY of its bytes before the connection is
/// closed. It protects the node's memory from clients that stop reading (or
/// that read nothing at all); it never cuts a long poll that is waiting for
/// data, nor a slow client that keeps reading. A client stuck longer than
/// this (a full receive window for 30 s) is disconnected.
pub fn write_stall() -> Option<Duration> {
    static V: OnceLock<Option<Duration>> = OnceLock::new();
    *V.get_or_init(|| {
        let ms = std::env::var("QUEEN_HTTP_WRITE_STALL_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(30_000);
        (ms > 0).then(|| Duration::from_millis(ms))
    })
}

/// A socket whose writes fail after [`write_stall`] without progress.
pub struct StallIo<T> {
    inner: T,
    limit: Option<Duration>,
    /// Armed while a write is pending with no byte taken; allocated at the
    /// first stall of the connection, reused after.
    timer: Option<Pin<Box<tokio::time::Sleep>>>,
    armed: bool,
}

impl<T> StallIo<T> {
    pub fn new(inner: T, limit: Option<Duration>) -> StallIo<T> {
        StallIo {
            inner,
            limit,
            timer: None,
            armed: false,
        }
    }

    /// A write returned `Pending`: arm the clock (if it is not running) and
    /// say whether it ran out.
    fn stalled(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<usize>> {
        let Some(limit) = self.limit else {
            return Poll::Pending;
        };
        if !self.armed {
            let at = tokio::time::Instant::now() + limit;
            match self.timer.as_mut() {
                Some(t) => t.as_mut().reset(at),
                None => self.timer = Some(Box::pin(tokio::time::sleep_until(at))),
            }
            self.armed = true;
        }
        let t = self.timer.as_mut().expect("armed");
        match t.as_mut().poll(cx) {
            Poll::Ready(()) => {
                crate::rsm::facade::pop_stream::counters()
                    .write_stall_cuts
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "the client took none of its answer: connection closed",
                )))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    #[inline]
    fn progressed(
        &mut self,
        r: Poll<io::Result<usize>>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<usize>> {
        match r {
            Poll::Pending => self.stalled(cx),
            other => {
                self.armed = false;
                other
            }
        }
    }
}

use std::future::Future;

impl<T: AsyncRead + Unpin> AsyncRead for StallIo<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for StallIo<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let r = Pin::new(&mut self.inner).poll_write(cx, buf);
        self.progressed(r, cx)
    }

    // Forwarded, or hyper would copy every chunk into its own buffer (and
    // drop the charged bytes, and their permit, before a byte is sent).
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let r = Pin::new(&mut self.inner).poll_write_vectored(cx, bufs);
        self.progressed(r, cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn pair() -> (tokio::net::TcpStream, tokio::net::TcpStream) {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let c = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (s, _) = l.accept().await.unwrap();
        (s, c)
    }

    #[tokio::test]
    async fn a_client_that_reads_nothing_is_cut_after_the_stall() {
        let (s, _c) = pair().await;
        let mut io = StallIo::new(s, Some(Duration::from_millis(200)));
        assert!(io.is_write_vectored() == io.inner.is_write_vectored());
        let chunk = vec![7u8; 1 << 20];
        let t0 = std::time::Instant::now();
        let err = loop {
            if let Err(e) = io.write_all(&chunk).await {
                break e;
            }
            assert!(t0.elapsed() < Duration::from_secs(10), "never cut");
        };
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert!(t0.elapsed() >= Duration::from_millis(200));
    }

    #[tokio::test]
    async fn a_slow_reader_gets_everything() {
        let (s, mut c) = pair().await;
        // The writer sees progress in steps, not per read: with a client
        // reading 64 KiB every 100 ms, macOS let the writer wait more than a
        // second between two writes (measured 2026-12-01). A limit of 3 s is
        // still shorter than the slow phase below (5 s).
        let mut io = StallIo::new(s, Some(Duration::from_millis(3000)));
        let total = 6 << 20;
        let w = tokio::spawn(async move {
            let chunk = vec![1u8; 256 * 1024];
            let mut sent = 0;
            while sent < total {
                io.write_all(&chunk).await?;
                sent += chunk.len();
            }
            io.shutdown().await?;
            io::Result::Ok(())
        });
        // 64 KiB every 100 ms is far slower than the writer: the socket's
        // buffers fill and stay full, but every read makes progress.
        let mut got = 0usize;
        let mut buf = vec![0u8; 64 * 1024];
        let mut ticks = 0;
        while got < total {
            tokio::time::sleep(Duration::from_millis(100)).await;
            ticks += 1;
            let mut want = 64 * 1024;
            while want > 0 {
                let n = c.read(&mut buf[..want]).await.unwrap();
                assert!(n > 0, "cut after {got} bytes");
                got += n;
                want -= n;
            }
            if ticks > 50 {
                // Then read the rest at speed: the test proves the slow part.
                c.read_to_end(&mut Vec::new()).await.unwrap();
                break;
            }
        }
        w.await.unwrap().expect("never cut while the client reads");
    }

    /// End to end through hyper: a large answer whose client never reads it
    /// is dropped after the stall, and its permit goes back to the budget.
    #[cfg(feature = "server")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stalled_answer_gives_its_budget_back() {
        use hyper_util::rt::{TokioExecutor, TokioIo};
        let budget = crate::membudget::ByteBudget::new("t", 64 << 20);
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let b2 = budget.clone();
        let app = axum::Router::new().route(
            "/big",
            axum::routing::get(move || {
                let b = b2.clone();
                async move {
                    let p = b.try_acquire(32 << 20).unwrap();
                    axum::body::Body::from(crate::membudget::charged(vec![b'x'; 32 << 20], p))
                }
            }),
        );
        tokio::spawn(async move {
            let (s, _) = l.accept().await.unwrap();
            let svc = hyper_util::service::TowerToHyperService::new(app);
            let builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
            let io = TokioIo::new(StallIo::new(s, Some(Duration::from_millis(300))));
            let _ = builder.serve_connection_with_upgrades(io, svc).await;
        });
        let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
        c.write_all(b"GET /big HTTP/1.1\r\nhost: x\r\n\r\n")
            .await
            .unwrap();
        // Never read. The answer is held, then dropped with the connection.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(budget.stats().held_bytes > 0, "the answer is in flight");
        let mut freed = false;
        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            if budget.stats().held_bytes == 0 {
                freed = true;
                break;
            }
        }
        assert!(freed, "the budget came back after the stall");
        drop(c);
    }
}
