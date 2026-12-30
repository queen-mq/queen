//! The calls whose token did not pass its check (`auth.rs`), for whoever turns
//! authentication on: how many, by reason (`queen_auth_failures_total`), and
//! who sends them, in one log line a minute for each address.
//!
//! With `JWT_REPORT_ONLY` every call of a service that sends no token yet comes
//! through here, so a call takes no lock and writes no line of its own: a
//! connection looks up the line of its address at its first failure, and
//! counts on atomics from then on.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, OnceLock};

use axum::extract::Request;
use axum::http::{header, StatusCode};

use crate::obs::Sampler;

/// The two refusals that have a reason of their own, as `auth.rs` words them.
pub(super) const NO_TOKEN: &str = "Authentication required";
pub(super) const EXPIRED: &str = "Token has expired";

/// The `reason` labels, in the order of [`counts`].
pub(crate) const REASONS: [&str; 4] = ["missing", "expired", "invalid", "role"];
static COUNTS: [AtomicU64; 4] = [const { AtomicU64::new(0) }; 4];

/// Failures since the start, by [`REASONS`].
pub(crate) fn counts() -> [u64; 4] {
    std::array::from_fn(|i| COUNTS[i].load(Ordering::Relaxed))
}

/// Which of [`REASONS`] a refusal is.
fn reason_of(code: StatusCode, msg: &str) -> usize {
    match msg {
        NO_TOKEN => 0,
        EXPIRED => 1,
        _ if code != StatusCode::FORBIDDEN => 2,
        _ => 3,
    }
}

/// How often one address may have a line.
const LINE_EVERY_MS: i64 = 60_000;
/// How many addresses have a line of their own; the others share one.
const MAX_ADDRESSES: usize = 4096;

/// The connection a request came on, an extension of each request while auth
/// is on (`main.rs`, `serve_port`).
pub struct Conn {
    pub(crate) ip: IpAddr,
    line: OnceLock<Arc<Sampler>>,
}

impl Conn {
    pub fn new(ip: IpAddr) -> Arc<Conn> {
        Arc::new(Conn {
            ip: ip.to_canonical(),
            line: OnceLock::new(),
        })
    }
}

/// The line of each address that failed.
struct Lines {
    of: Mutex<HashMap<IpAddr, Arc<Sampler>>>,
    shared: Arc<Sampler>,
    cleaned: Sampler,
    max: usize,
}

impl Lines {
    fn new(max: usize) -> Lines {
        Lines {
            of: Mutex::new(HashMap::new()),
            shared: Arc::new(Sampler::new(LINE_EVERY_MS)),
            cleaned: Sampler::new(LINE_EVERY_MS),
            max,
        }
    }

    /// The line of `ip`. Full, the table forgets the addresses that have no
    /// connection left, once a minute at most: so there are never more than
    /// `max` lines and the shared one in a minute, however many addresses call.
    fn of(&self, ip: IpAddr, now_ms: i64) -> Arc<Sampler> {
        let mut of = self.of.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(line) = of.get(&ip) {
            return Arc::clone(line);
        }
        if of.len() >= self.max && self.cleaned.tick(now_ms).is_some() {
            of.retain(|_, line| Arc::strong_count(line) > 1);
        }
        if of.len() >= self.max {
            return Arc::clone(&self.shared);
        }
        let line = Arc::new(Sampler::new(LINE_EVERY_MS));
        of.insert(ip, Arc::clone(&line));
        line
    }
}

static LINES: LazyLock<Lines> = LazyLock::new(|| Lines::new(MAX_ADDRESSES));

/// Count a call the check refused with (`code`, `msg`), and log it when its
/// address has had no line for a minute. `served`: the call goes on anyway
/// (`JWT_REPORT_ONLY`).
pub(super) fn note_request(req: &Request, (code, msg): (StatusCode, &str), served: bool) {
    COUNTS[reason_of(code, msg)].fetch_add(1, Ordering::Relaxed);
    let now_ms = crate::util::now_epoch_ms();
    let Some(conn) = req.extensions().get::<Arc<Conn>>() else {
        return say_in_process(req.method().as_str(), req.uri().path(), msg, served, now_ms);
    };
    let line = conn.line.get_or_init(|| LINES.of(conn.ip, now_ms));
    let Some(before) = line.tick(now_ms) else {
        return;
    };
    let agent = req
        .headers()
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    tracing::warn!(
        target: "auth",
        caller = %conn.ip,
        // Its caller is another broker then, which passed the call on.
        forwarded = req.headers().contains_key(crate::handlers::raft::FORWARDED_HEADER),
        calls = before + 1,
        served,
        reason = msg,
        method = %req.method(),
        path = loggable(req.uri().path()),
        user_agent = clip(agent),
        "calls whose token does not pass"
    );
}

/// [`note_request`] for a call that came on no connection of the HTTP port: a
/// Kafka client's, or a connector's of this broker.
pub(super) fn note_in_process(
    method: &str,
    path: &str,
    (code, msg): (StatusCode, &str),
    served: bool,
) {
    COUNTS[reason_of(code, msg)].fetch_add(1, Ordering::Relaxed);
    say_in_process(method, path, msg, served, crate::util::now_epoch_ms());
}

fn say_in_process(method: &str, path: &str, msg: &str, served: bool, now_ms: i64) {
    static LINE: Sampler = Sampler::new(LINE_EVERY_MS);
    if let Some(before) = LINE.tick(now_ms) {
        tracing::warn!(
            target: "auth",
            caller = "the Kafka port, or a connector of this broker",
            calls = before + 1,
            served,
            reason = msg,
            method,
            path = loggable(path),
            "calls whose token does not pass"
        );
    }
}

/// A path as the log may have it. A partition, a KV key, a timer's key or a
/// message's id can be a customer's: those paths end before it.
fn loggable(path: &str) -> &str {
    const HOLD_A_KEY: [&str; 4] = [
        "/api/v1/kv/",
        "/api/v1/timers/",
        "/api/v1/messages/",
        "/api/v1/traces/",
    ];
    let end = match HOLD_A_KEY.iter().any(|p| path.starts_with(p)) {
        true => path.match_indices('/').nth(4).map(|(i, _)| i),
        false => path.find("/partition/"),
    };
    clip(&path[..end.unwrap_or(path.len())])
}

/// At most 200 characters of what a client wrote.
fn clip(s: &str) -> &str {
    match s.char_indices().nth(200) {
        Some((i, _)) => &s[..i],
        None => s,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(n: u32) -> IpAddr {
        IpAddr::V4(std::net::Ipv4Addr::from(0x0a00_0000 + n))
    }

    /// Every connection of an address shares its line: the first call has one,
    /// and the next one, a minute later, says how many there were. Another
    /// address waits for nobody.
    #[test]
    fn an_address_has_one_line_a_minute() {
        let lines = Lines::new(8);
        let t0 = 1_000_000;
        let (first, second) = (lines.of(ip(1), t0), lines.of(ip(1), t0));
        assert_eq!(first.tick(t0), Some(0), "the first call is said at once");
        assert_eq!(
            second.tick(t0 + 1),
            None,
            "another connection, same address"
        );
        assert_eq!(first.tick(t0 + 59_999), None);
        assert_eq!(lines.of(ip(2), t0 + 1).tick(t0 + 1), Some(0));
        assert_eq!(second.tick(t0 + 60_000), Some(2), "with what it kept quiet");
    }

    /// The table stays small whatever calls: full, it forgets the addresses
    /// with no connection left, once a minute, and what does not fit shares
    /// one line.
    #[test]
    fn the_addresses_that_have_a_line_are_bounded() {
        let lines = Lines::new(4);
        let t0 = 1_000_000;
        let live = lines.of(ip(0), t0);
        for n in 1..4 {
            lines.of(ip(n), t0);
        }
        // Full: the three that nothing holds go.
        lines.of(ip(4), t0 + 1);
        assert_eq!(lines.of.lock().unwrap().len(), 2);
        assert!(
            Arc::ptr_eq(&live, &lines.of(ip(0), t0 + 1)),
            "still its line"
        );
        for n in 5..7 {
            lines.of(ip(n), t0 + 2);
        }
        // Full again in the same minute.
        assert!(Arc::ptr_eq(&lines.of(ip(7), t0 + 3), &lines.shared));
        assert_eq!(lines.of.lock().unwrap().len(), 4);
        assert!(!Arc::ptr_eq(&lines.of(ip(8), t0 + 60_001), &lines.shared));
    }

    /// The line says who calls, with what and for what, so that the owner of
    /// the service can be found from it.
    #[cfg(feature = "server")]
    #[test]
    fn the_line_says_who_calls() {
        #[derive(Clone, Default)]
        struct Out(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Out {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let out = Out::default();
        let sink = out.clone();
        let log = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || sink.clone())
            .finish();
        // As a port open to IPv6 names an IPv4 caller.
        let conn = Conn::new("::ffff:10.9.8.7".parse().unwrap());
        let mut req = axum::http::Request::builder()
            .method("PUT")
            .uri("/api/v1/kv/customers/a@b.example?ttl=5")
            .header("user-agent", "queen-php-client/2.12.3")
            .body(axum::body::Body::empty())
            .unwrap();
        req.extensions_mut().insert(conn);
        tracing::subscriber::with_default(log, || {
            for _ in 0..3 {
                note_request(&req, (StatusCode::UNAUTHORIZED, NO_TOKEN), true);
            }
        });
        let said = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
        assert_eq!(said.lines().count(), 1, "{said}");
        for part in [
            "caller=10.9.8.7 ",
            "calls=1 ",
            "served=true ",
            "reason=\"Authentication required\"",
            "method=PUT ",
            "path=\"/api/v1/kv/customers\"",
            "user_agent=\"queen-php-client/2.12.3\"",
        ] {
            assert!(said.contains(part), "{part} in: {said}");
        }
    }

    /// The log gets the queue or the namespace, never a key or an id.
    #[test]
    fn a_key_stays_out_of_the_log() {
        for (path, said) in [
            ("/api/v1/kv/customers/a@b.example", "/api/v1/kv/customers"),
            (
                "/api/v1/timers/invoices/customer-7/due",
                "/api/v1/timers/invoices",
            ),
            ("/api/v1/messages/p1/order-9", "/api/v1/messages/p1"),
            ("/api/v1/pop/queue/orders", "/api/v1/pop/queue/orders"),
            (
                "/api/v1/pop/queue/orders/partition/customer-7",
                "/api/v1/pop/queue/orders",
            ),
            ("/api/v1/kv", "/api/v1/kv"),
        ] {
            assert_eq!(loggable(path), said);
        }
        assert_eq!(clip(&"é".repeat(300)).chars().count(), 200);
    }
}
