//! Routing without copies (PLAN_ROUTING.md).
//!
//! - [`cond`]: the `where` language, shared with the tenant feed.
//! - [`link`]: reading a link frame back as the message it stands for.
//!
//! The rest is what the planner, the facade and retention share: the names of
//! a filtered group's hidden queue, the compiled conditions of a reader, and
//! the partition a message of a source lands in.
//!
//! A READING QUEUE (`config({ from, where, partitionBy })`) reads other queues
//! of its tenant: when a push to a source commits, the same entry appends a
//! link frame for every message a reader's `where` takes. A FILTERED GROUP
//! (`.group(g).where(...)`) is a hidden reading queue of its own, named
//! [`hidden_queue`], with the source's partitions and the source's settings;
//! the API keeps naming the source and the group. The source keeps every
//! message: a reader counts as one more consumer group of it for its
//! completed retention ([`crate::rsm::maintenance`]).

pub mod cond;
pub mod link;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use serde_json::Value;

use crate::rsm::effect::{QueueConfig, RouteCfg};

/// The separator of a hidden queue's name: a control character nobody types.
pub const HIDDEN_SEP: char = '\u{1}';

/// The hidden queue of group `group` filtering `queue`.
pub fn hidden_queue(queue: &str, group: &str) -> String {
    format!("{queue}{HIDDEN_SEP}{group}")
}

/// `(queue, group)` of a hidden queue's name; `None` for any other name.
pub fn split_hidden(name: &str) -> Option<(&str, &str)> {
    name.split_once(HIDDEN_SEP)
}

/// Whether `name` is a hidden queue's.
pub fn is_hidden(name: &str) -> bool {
    name.contains(HIDDEN_SEP)
}

/// The leader's refusal of a pop that names the queue itself while its group
/// filters it: the group reads its [`hidden_queue`], which the node that sent
/// the pop has not applied yet. That node catches up, and sends the pop there.
/// One of an older release answers a 503: its client sends the pop again, and
/// the node has caught up by then.
pub const GROUP_FILTERS: &str = "group_filters";

/// Whether what is kept under queue `name` is `queue`'s, as a client names
/// it: the queue's own, or a filtered group's, kept under its hidden queue
/// (its dead letters).
pub fn belongs_to(name: &str, queue: &str) -> bool {
    name == queue || split_hidden(name).is_some_and(|(q, _)| q == queue)
}

/// The name a client sees for a queue: a hidden queue's source.
pub fn shown_name(name: &str) -> &str {
    split_hidden(name).map_or(name, |(q, _)| q)
}

/// Whether `source` passes its messages on to `reader`. A queue that names a
/// source is not always one of its readers: a source that was deleted (`force`)
/// and made again is a new queue, and lists nobody.
pub fn lists_reader(source: &QueueConfig, reader: &str) -> bool {
    source
        .route()
        .is_some_and(|r| r.readers.iter().any(|q| q == reader))
}

/// A queue that keeps links to another queue's messages ([`keepers`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Keeper {
    pub queue: String,
    /// It got links through a transaction's `link`, at any time after their
    /// messages.
    pub late: bool,
    /// It reads history now.
    pub reading: bool,
    /// [`RouteCfg::history_us`](crate::rsm::effect::RouteCfg).
    pub history_us: i64,
}

/// The queues that keep links to the messages of a queue whose route is `of`:
/// its readers and its holders. A reader's own readers are not among them,
/// though a link made from a link names the first queue's message: the reader
/// keeps its link for as long as they keep theirs, and is asked for that.
/// `config` reads a queue's row.
pub fn keepers<E>(
    of: &crate::rsm::effect::RouteCfg,
    config: &mut dyn FnMut(&str) -> Result<Option<QueueConfig>, E>,
) -> Result<Vec<Keeper>, E> {
    let readers = of.readers.iter().map(|q| (q, false));
    let holders = of.holders.iter().map(|q| (q, true));
    let mut found = Vec::with_capacity(of.readers.len() + of.holders.len());
    for (queue, late) in readers.chain(holders) {
        let cfg = config(queue)?;
        let route = cfg.as_ref().and_then(QueueConfig::route);
        found.push(Keeper {
            queue: queue.clone(),
            late,
            reading: route.is_some_and(|r| r.catching_up),
            history_us: route.map_or(0, |r| r.history_us),
        });
    }
    Ok(found)
}

/// Every queue of `tenant` a client can see, in name order, into `cb`, and
/// how many it saw. A filtered group's hidden queue is part of its group,
/// never a queue of its own: a listing, a count or a walk over "every queue"
/// skips it. The figures of its source count it, as the group's.
pub fn scan_visible<R: crate::rsm::store::TypedReads + ?Sized>(
    r: &R,
    tenant: &str,
    cb: &mut dyn FnMut(&str, QueueConfig) -> bool,
) -> crate::rsm::store::Result<usize> {
    let mut n = 0usize;
    // A namespace whose rows sleep here (arriving, or kept after a move) is
    // its owner's to show.
    crate::rsm::moving::scan_awake_queues(r, tenant, usize::MAX, &mut |name, cfg| {
        if is_hidden(name) {
            return true;
        }
        n += 1;
        cb(name, cfg)
    })?;
    Ok(n)
}

/// The most queues reading one source, by default (`QUEEN_MAX_READERS_PER_QUEUE`):
/// each costs an evaluation of its `where` on every push.
pub fn max_readers_per_queue() -> usize {
    static V: OnceLock<usize> = OnceLock::new();
    *V.get_or_init(|| crate::config::env_positive("QUEEN_MAX_READERS_PER_QUEUE", 64))
}

/// The most sources one reading queue reads, by default (`QUEEN_MAX_SOURCES_PER_QUEUE`).
pub fn max_sources_per_queue() -> usize {
    static V: OnceLock<usize> = OnceLock::new();
    *V.get_or_init(|| crate::config::env_positive("QUEEN_MAX_SOURCES_PER_QUEUE", 16))
}

/// The deepest chain of readers (a reader read by a reader...). Loops are
/// refused when a reader is configured; this bounds the planner anyway.
pub const MAX_CHAIN_DEPTH: usize = 8;

/// A reader's conditions on one source, compiled from the catalogue's list
/// once and shared (a reader is evaluated on every push to its source).
pub fn compiled(where_json: &str) -> Arc<Vec<cond::Cond>> {
    static CACHE: OnceLock<Mutex<HashMap<String, Arc<Vec<cond::Cond>>>>> = OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    if let Some(c) = cache.lock().expect("where cache").get(where_json) {
        return c.clone();
    }
    // The catalogue only holds lists the receiver checked; a list that does not
    // parse (a damaged row) takes nothing rather than everything.
    let conds = serde_json::from_str::<Value>(where_json)
        .ok()
        .and_then(|v| cond::parse_value(&v, &cond::Rules::FEED).ok());
    let conds = Arc::new(conds.unwrap_or_else(|| vec![never()]));
    let mut g = cache.lock().expect("where cache");
    if g.len() >= 4096 {
        g.clear();
    }
    g.insert(where_json.to_string(), conds.clone());
    conds
}

/// A condition no message meets.
fn never() -> cond::Cond {
    cond::Cond {
        field: cond::Field::Header(String::new()),
        op: cond::Op::Exists,
        value: Value::Null,
    }
}

/// The partition a message of `source_partition` lands in at a reader that
/// names its partitions by `partition_by` (`""`: the same name). `None` when
/// the field is missing, empty or not a string or a number: such a message is
/// not routed (and counted as `unrouted`).
pub fn target_partition(
    partition_by: &str,
    source_partition: &str,
    doc: Option<&Value>,
    headers: Option<&[u8]>,
) -> Option<String> {
    if partition_by.is_empty() {
        return Some(source_partition.to_string());
    }
    if let Some(key) = partition_by.strip_prefix("headers.") {
        let v = headers.and_then(|b| crate::frames::header_get(b, key))?;
        return (!v.is_empty()).then(|| v.to_string());
    }
    let path = partition_by.strip_prefix("data.")?;
    let mut cur = doc?;
    for key in path.split('.') {
        cur = match cur {
            Value::Object(m) => m.get(key)?,
            Value::Array(a) => a.get(key.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    match cur {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

/// Whether `partition_by` is one a reader may name its partitions by.
pub fn partition_by_valid(partition_by: &str) -> bool {
    if partition_by.is_empty() {
        return true;
    }
    if let Some(k) = partition_by.strip_prefix("headers.") {
        return crate::frames::header_key_valid(k);
    }
    match partition_by.strip_prefix("data.") {
        Some(p) => {
            let parts: Vec<&str> = p.split('.').collect();
            !parts.iter().any(|s| s.is_empty()) && parts.len() <= cond::MAX_FIELD_DEPTH
        }
        None => false,
    }
}

/// Whether any of a reader's sources reads the payload, for one source.
pub fn reads_payload(route: &RouteCfg, source: &str) -> bool {
    route.partition_by.starts_with("data.")
        || route
            .sources
            .iter()
            .filter(|s| s.queue == source)
            .any(|s| cond::wants_payload(&compiled(&s.where_json)))
}

/// The consume settings a filtered group's hidden queue takes from its
/// source (lease, retries, DLQ, priority, delays), with its keep settings:
/// it keeps what the source keeps.
pub fn follow_source(hidden: &mut QueueConfig, source: &QueueConfig) {
    hidden.namespace = source.namespace.clone();
    hidden.task = source.task.clone();
    hidden.priority = source.priority;
    hidden.lease_time = source.lease_time;
    hidden.retry_limit = source.retry_limit;
    hidden.retry_delay = source.retry_delay;
    hidden.ttl = source.ttl;
    hidden.dead_letter_queue = source.dead_letter_queue;
    hidden.dlq_after_max_retries = source.dlq_after_max_retries;
    hidden.delayed_processing = source.delayed_processing;
    hidden.window_buffer = source.window_buffer;
    hidden.min_pop_wait_time = source.min_pop_wait_time;
    keep_like(hidden, &[source]);
}

/// A reading queue's keep settings, from its sources: it never keeps a link
/// longer than the longest of them would keep the message (a link whose
/// message a shorter source dropped reads as gone). Retention off at any
/// source keeps everything; `0` in a time setting is no limit.
pub fn keep_like(reader: &mut QueueConfig, sources: &[&QueueConfig]) {
    if sources.is_empty() {
        return;
    }
    let longest = |f: &dyn Fn(&QueueConfig) -> i32| -> i32 {
        if sources.iter().any(|s| f(s) <= 0) {
            0
        } else {
            sources.iter().map(|s| f(s)).max().unwrap_or(0)
        }
    };
    let enabled = sources.iter().all(|s| s.retention_enabled);
    reader.retention_enabled = enabled;
    reader.retention_seconds = if enabled {
        longest(&|s| s.retention_seconds)
    } else {
        0
    };
    reader.completed_retention_seconds = if enabled {
        longest(&|s| s.completed_retention_seconds)
    } else {
        0
    };
    reader.max_wait_time_seconds = longest(&|s| s.max_wait_time_seconds);
    // A link is never encrypted (it holds an address); dedup follows the
    // longest window, so a link retried within any source's window is found.
    reader.encryption_enabled = false;
    reader.dedup_window_seconds = sources
        .iter()
        .map(|s| s.dedup_window_seconds)
        .max()
        .unwrap_or(0);
    reader.max_queue_size = 0;
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn hidden_names_round_trip() {
        let h = hidden_queue("orders", "billing");
        assert!(is_hidden(&h));
        assert_eq!(split_hidden(&h), Some(("orders", "billing")));
        assert_eq!(shown_name(&h), "orders");
        assert_eq!(shown_name("orders"), "orders");
        assert!(!is_hidden("orders~billing"));
    }

    #[test]
    fn target_partitions_follow_the_field() {
        let doc = json!({"customerId": "c-42", "n": 7, "nested": {"k": "v"}, "empty": ""});
        let h = crate::frames::encode_headers([("customer", "c-9")]);
        assert_eq!(
            target_partition("", "order-1", Some(&doc), None).as_deref(),
            Some("order-1")
        );
        assert_eq!(
            target_partition("data.customerId", "o", Some(&doc), None).as_deref(),
            Some("c-42")
        );
        assert_eq!(
            target_partition("data.n", "o", Some(&doc), None).as_deref(),
            Some("7")
        );
        assert_eq!(
            target_partition("data.nested.k", "o", Some(&doc), None).as_deref(),
            Some("v")
        );
        assert_eq!(target_partition("data.empty", "o", Some(&doc), None), None);
        assert_eq!(
            target_partition("data.missing", "o", Some(&doc), None),
            None
        );
        assert_eq!(
            target_partition("headers.customer", "o", None, Some(&h)).as_deref(),
            Some("c-9")
        );
        assert_eq!(target_partition("headers.other", "o", None, Some(&h)), None);
        assert!(
            partition_by_valid("data.a.b")
                && partition_by_valid("headers.x-y")
                && partition_by_valid("")
        );
        assert!(
            !partition_by_valid("partition")
                && !partition_by_valid("data..a")
                && !partition_by_valid("headers.X")
        );
    }

    #[test]
    fn a_damaged_list_takes_nothing() {
        let c = compiled("not json");
        assert!(!cond::all_hold(&c, &cond::Subject::default()));
        let all = compiled("[]");
        assert!(cond::all_hold(&all, &cond::Subject::default()));
    }
}
