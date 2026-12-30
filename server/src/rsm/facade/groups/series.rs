//! The dashboard lists with one point for each step of time, joined over the
//! groups. Every group answers for its own nodes, so a step comes once from
//! each: the point of the whole cluster is one, with the counts and rates
//! added, the greatest `max*`, the smallest `min*` and the averages averaged.
//! Until 2026-12-28 the lists were put one after another: 20 sub-clusters
//! answered 20 points for every minute.
//!
//! An answer to a dashboard read can be megabytes long, and most of it is a
//! list that is only put after those of the other sub-clusters. That stays
//! text ([`join_texts`]).

use std::collections::{BTreeMap, BTreeSet};

use serde_json::value::RawValue;
use serde_json::{json, Map, Value};

use super::nsroute::merge_json;
use crate::membudget::{ByteBudget, Permit};
use crate::rsm::dashboard::gather;
use crate::rsm::facade::{ApiOut, RsmError};

/// The lists, the field that names a point's step, and whether the newest
/// step comes first: `timeSeries` of `/analytics/worker-metrics`, `throughput`
/// of `/status`, `backlog` of `/analytics/queue-ops`.
const LISTS: [(&str, &str, bool); 3] = [
    ("timeSeries", "timestamp", true),
    ("throughput", "timestamp", true),
    ("backlog", "bucket", false),
];

/// Every group's answer to one read, joined: [`merge_json`], and the lists of
/// points joined step by step. They are joined all at once, not two by two:
/// an average of averages would weigh the last group as much as all the
/// others.
pub(super) fn merge_answers(mut answers: Vec<Value>) -> Option<Value> {
    let mut joined = Vec::new();
    if answers.len() > 1 {
        for (list, step, newest_first) in LISTS {
            if !answers.iter().any(|a| is_points(&a[list], step)) {
                continue;
            }
            let mut points = Vec::new();
            for a in &mut answers {
                if is_points(&a[list], step) {
                    if let Value::Array(p) = a[list].take() {
                        points.extend(p);
                    }
                }
            }
            joined.push((list, join_points(points, step, newest_first)));
        }
    }
    let mut merged = answers.into_iter().reduce(|a, b| merge_json(a, b, ""))?;
    for (list, points) in joined {
        if merged.get("pointCount").is_some() {
            merged["pointCount"] = json!(points.len());
        }
        merged[list] = Value::Array(points);
    }
    Some(merged)
}

/// The answers of several sub-clusters to one read, joined.
pub(super) struct Joined<'a> {
    /// All of it but [`Joined::lists`]: an empty list when each answer is a
    /// list itself.
    pub rest: Value,
    /// By key, the items of each answer's list as text; under "" when each
    /// answer is a list itself.
    pub lists: BTreeMap<String, Vec<&'a str>>,
    /// Pays for `rest`.
    _room: Option<Permit>,
}

impl From<Value> for Joined<'_> {
    fn from(rest: Value) -> Self {
        Joined {
            rest,
            lists: BTreeMap::new(),
            _room: None,
        }
    }
}

impl Joined<'_> {
    pub fn text(&self) -> String {
        if self.lists.is_empty() {
            return self.rest.to_string();
        }
        let mut len = 0;
        self.write(&mut |piece| len += piece.len());
        let mut text = String::with_capacity(len);
        self.write(&mut |piece| text.push_str(piece));
        text
    }

    /// The keys come in the order they have in every other answer.
    fn write(&self, out: &mut dyn FnMut(&str)) {
        let Some(rest) = self.rest.as_object() else {
            return match self.lists.get("") {
                Some(items) => write_items(items, out),
                None => out(&self.rest.to_string()),
            };
        };
        let keys: BTreeSet<&String> = rest.keys().chain(self.lists.keys()).collect();
        out("{");
        for (i, key) in keys.into_iter().enumerate() {
            out(if i == 0 { "" } else { "," });
            out(&Value::from(key.as_str()).to_string());
            out(":");
            match self.lists.get(key) {
                Some(items) => write_items(items, out),
                None => out(&rest[key].to_string()),
            }
        }
        out("}");
    }
}

fn write_items(items: &[&str], out: &mut dyn FnMut(&str)) {
    out("[");
    for (i, some) in items.iter().enumerate() {
        out(if i == 0 { "" } else { "," });
        out(some);
    }
    out("]");
}

/// What values take in memory for each byte of their text, while those of
/// several answers are joined.
const VALUES: u64 = 12;

/// What [`merge_answers`] says of these answers to a dashboard read. A list
/// that it only puts after the one of the sub-cluster before stays text: as
/// values it would take many times as much. The rest becomes values, paid from
/// `budget` on top of what the answers hold of it.
pub(super) fn join_texts<'a>(
    answers: &'a [ApiOut],
    budget: &ByteBudget,
) -> Result<Joined<'a>, RsmError> {
    // One that cannot be read counts as nothing, as in `nsroute::json_of`.
    let read = |a: &'a ApiOut| serde_json::from_str::<&'a RawValue>(&a.body).ok();
    let texts: Vec<&'a RawValue> = answers
        .iter()
        .filter_map(read)
        .filter(|t| t.get() != "null")
        .collect();
    let mut joined = Joined::from(json!([]));
    // The first one says what they all are, as in `nsroute::merge_json`.
    if texts.first().is_some_and(|t| items_of(t).is_some()) {
        let lists = texts.iter().filter_map(|t| items_of(t));
        let items = lists.filter(|items| !items.is_empty()).collect();
        joined.lists.insert(String::new(), items);
        return Ok(joined);
    }

    // `None`: it is no object.
    let keys_of = |t: &&'a RawValue| -> Option<BTreeMap<String, &'a RawValue>> {
        serde_json::from_str(t.get()).ok()
    };
    let mut parts: Vec<Option<BTreeMap<String, &'a RawValue>>> =
        texts.iter().map(keys_of).collect();
    let keys: BTreeSet<String> = parts
        .iter()
        .flatten()
        .flat_map(|p| p.keys().cloned())
        .collect();
    for key in keys {
        // Lists of points, one for each step of time, are joined step by step.
        if key == "dataPoints" || LISTS.iter().any(|(list, ..)| *list == key) {
            continue;
        }
        let lists: Option<Vec<&str>> = parts
            .iter()
            .flatten()
            .filter_map(|p| p.get(&key))
            .map(|v| items_of(v))
            .collect();
        if let Some(mut items) = lists {
            items.retain(|items| !items.is_empty());
            joined.lists.insert(key.clone(), items);
            for p in parts.iter_mut().flatten() {
                p.remove(&key);
            }
        }
    }

    let len_of = |(p, text): (&Option<BTreeMap<_, &RawValue>>, &&RawValue)| match p {
        Some(p) => p.values().map(|v| v.get().len()).sum(),
        None => text.get().len(),
    };
    let long: usize = parts.iter().zip(&texts).map(len_of).sum();
    let held = answers.iter().filter_map(|a| a.permit.as_ref());
    let held = held.map(|p| p.bytes()).sum();
    joined._room = gather::more_room(budget, held, VALUES * long as u64)?;
    let value = |v: &RawValue| serde_json::from_str(v.get()).unwrap_or(Value::Null);
    let values = parts.into_iter().zip(texts).map(|(p, text)| match p {
        Some(p) => Value::Object(p.into_iter().map(|(k, v)| (k, value(v))).collect()),
        None => value(text),
    });
    joined.rest = merge_answers(values.collect()).unwrap_or(Value::Null);
    Ok(joined)
}

/// The items of a list as text. `None`: it is no list.
fn items_of(value: &RawValue) -> Option<&str> {
    let items = value.get().strip_prefix('[')?.strip_suffix(']')?;
    Some(items.trim())
}

fn is_points(list: &Value, step: &str) -> bool {
    list.as_array()
        .is_some_and(|l| l.iter().all(|p| p[step].is_string()))
}

fn join_points(points: Vec<Value>, step: &str, newest_first: bool) -> Vec<Value> {
    // The stamps have one format, so their order as text is the order in time.
    let mut steps: BTreeMap<String, Vec<Map<String, Value>>> = BTreeMap::new();
    for p in points {
        if let Value::Object(p) = p {
            let at = p[step].as_str().unwrap_or_default().to_string();
            steps.entry(at).or_default().push(p);
        }
    }
    let joined = steps.into_values().map(|parts| Value::Object(join(parts)));
    if newest_first {
        joined.rev().collect()
    } else {
        joined.collect()
    }
}

/// One step's point from the groups' points of that step. A `null` (not
/// measured there) takes no part.
fn join(parts: Vec<Map<String, Value>>) -> Map<String, Value> {
    let mut whole = parts[0].clone();
    if parts.len() == 1 {
        return whole;
    }
    for (key, value) in &mut whole {
        let of: Vec<(&Value, f64, f64)> = parts
            .iter()
            .filter_map(|p| {
                let v = p.get(key)?;
                Some((v, v.as_f64()?, weight(p, key)))
            })
            .collect();
        if of.is_empty() {
            continue;
        }
        let ints = of.iter().all(|(v, ..)| v.is_i64() || v.is_u64());
        let numbers = of.iter().map(|&(_, n, _)| n);
        let n = if key.starts_with("max") {
            numbers.fold(f64::MIN, f64::max)
        } else if key.starts_with("min") {
            numbers.fold(f64::MAX, f64::min)
        } else if is_average(key) {
            let all: f64 = of.iter().map(|&(_, _, w)| w).sum();
            if all > 0.0 {
                of.iter().map(|&(_, n, w)| n * w).sum::<f64>() / all
            } else {
                0.0
            }
        } else {
            numbers.sum()
        };
        *value = if ints {
            json!(n.round() as i64)
        } else {
            json!((n * 100.0).round() / 100.0)
        };
    }
    whole
}

/// The averages: over what was popped (`avgLagMs`), else over the nodes (the
/// event loop, the process' CPU and memory, the pool).
fn is_average(key: &str) -> bool {
    ["avg", "queen", "dbPool"]
        .iter()
        .any(|a| key.starts_with(a))
}

/// How much a group's average counts for: a lag for the pops it was measured
/// on, the others the same for each group, which has as many nodes as the
/// next one on a cluster set up evenly.
fn weight(point: &Map<String, Value>, key: &str) -> f64 {
    if key != "avgLagMs" {
        return 1.0;
    }
    ["lagCount", "popMessages"]
        .iter()
        .find_map(|k| point.get(*k).and_then(Value::as_f64))
        .unwrap_or(1.0)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::rsm::dashboard::model::{
        BacklogRow, ParkedRow, QueueRow, RetentionRow, SystemRow, WorkerRow,
    };
    use crate::rsm::dashboard::node_views::whole::{status_json, worker_metrics_json};
    use crate::rsm::dashboard::node_views::{StatusQueue, StatusState};
    use crate::rsm::dashboard::queue_views::whole::{
        backlog_json, parked_replicas_json, queue_lag_json, queue_ops_json, retention_json,
        workload_json,
    };
    use crate::rsm::dashboard::queue_views::{QueueMeta, QueueNow};

    const MIN: i64 = 60_000_000;
    const T0: i64 = 1_798_463_160_000_000; // 2026-12-28T13:06:00Z
    const GROUPS: usize = 3;

    /// Four minutes of three groups of three nodes, no two alike; the last
    /// group has no row in the first minute.
    fn workers(g: usize) -> Vec<WorkerRow> {
        workers_of(g, 4)
    }

    fn workers_of(g: usize, minutes: i64) -> Vec<WorkerRow> {
        let mut rows = Vec::new();
        for m in 0..minutes {
            for n in 0..3i64 {
                if g == GROUPS - 1 && m == 0 {
                    continue;
                }
                let k = (g as i64 + 1) * 10 + n + m;
                rows.push(WorkerRow {
                    at_us: T0 + m * MIN,
                    hostname: format!("n{}", g * 3 + n as usize + 1),
                    pid: 7,
                    push_requests: k,
                    push_messages: k * 600,
                    pop_requests: k * 2,
                    pop_messages: k * 60,
                    ack_requests: k * 3,
                    ack_messages: k * 120,
                    ack_success: k * 120 - 1,
                    ack_failed: 1,
                    dlq: n,
                    db_errors: m,
                    avg_event_loop_lag_ms: 4 + 2 * g as i32,
                    max_event_loop_lag_ms: k as i32,
                    avg_lag_ms: 100 * (g as i64 + 1),
                    max_lag_ms: 1_000 - k,
                    lag_count: k * 60,
                    ..Default::default()
                });
            }
        }
        rows
    }

    fn systems(g: usize) -> Vec<SystemRow> {
        systems_of(g, 4)
    }

    fn systems_of(g: usize, minutes: i64) -> Vec<SystemRow> {
        let of = |v: f64| json!({"avg": v, "min": v, "max": v, "last": v});
        workers_of(g, minutes)
            .iter()
            .map(|w| SystemRow {
                at_us: w.at_us,
                hostname: w.hostname.clone(),
                port: 6632,
                worker_id: "worker-0".into(),
                sample_count: 60,
                metrics_json: json!({
                    "cpu": {"user_us": of(100.0 * (g as f64 + 2.0)), "system_us": of(200.0)},
                    "memory": {"rss_bytes": of(1_048_576.0 * (g as f64 + 8.0))},
                })
                .to_string(),
            })
            .collect()
    }

    /// The same numbers, whatever way the average was taken.
    fn same(joined: &Value, whole: &Value, list: &str) {
        assert_eq!(joined["pointCount"], whole["pointCount"], "{list}");
        let (j, w) = (&joined[list], &whole[list]);
        let len = w.as_array().map(Vec::len);
        assert_eq!(len, Some(4), "{list}: the whole cluster has four minutes");
        assert_eq!(
            j.as_array().map(Vec::len),
            len,
            "{list}: one point a minute"
        );
        for (p, q) in j.as_array().unwrap().iter().zip(w.as_array().unwrap()) {
            for (k, v) in q.as_object().unwrap() {
                match (p[k].as_f64(), v.as_f64()) {
                    // An average joined from rounded ones: within one.
                    (Some(x), Some(y)) if k.starts_with("avg") => {
                        assert!((x - y).abs() <= 1.0, "{list} {k}: {x}, not {y}");
                    }
                    (Some(x), Some(y)) => {
                        assert!((x - y).abs() < 0.05, "{list} {k}: {x}, not {y}");
                    }
                    _ => assert_eq!(&p[k], v, "{list} {k}"),
                }
            }
        }
    }

    /// What the groups' answers join to is what one group with all the nodes
    /// would have answered.
    #[test]
    fn a_minute_of_every_group_is_one_point_of_the_whole_cluster() {
        let (f, now) = (Map::new(), T0 + 4 * MIN);
        let all_w: Vec<_> = (0..GROUPS).flat_map(workers).collect();
        let all_s: Vec<_> = (0..GROUPS).flat_map(systems).collect();
        let state = StatusState::default();

        let whole = worker_metrics_json(&f, now, &all_w, &[]);
        let parts = (0..GROUPS).map(|g| worker_metrics_json(&f, now, &workers(g), &[]));
        same(
            &merge_answers(parts.collect()).unwrap(),
            &whole,
            "timeSeries",
        );

        let whole = status_json(&f, now, &all_w, &all_s, &state);
        let parts = (0..GROUPS).map(|g| status_json(&f, now, &workers(g), &systems(g), &state));
        same(
            &merge_answers(parts.collect()).unwrap(),
            &whole,
            "throughput",
        );
    }

    #[test]
    fn a_backlog_reading_is_the_sum_of_the_groups_oldest_first() {
        let rows = |g: i64| -> Vec<BacklogRow> {
            (0..4)
                .map(|m| BacklogRow {
                    bucket_us: T0 + m * MIN,
                    at_us: T0 + m * MIN + 1,
                    tenant: "t".into(),
                    pending: 100 * (g + 1) + m,
                    processing: g,
                    ..Default::default()
                })
                .collect()
        };
        let answer = |g| {
            json!({"series": [{"queueName": format!("q{g}")}], "bucketMinutes": 1,
                   "backlog": backlog_json(&Map::new(), T0 + 4 * MIN, &rows(g))})
        };
        let m = merge_answers((0..3).map(answer).collect()).unwrap();
        assert_eq!(m["bucketMinutes"], 1);
        assert_eq!(m["series"].as_array().map(Vec::len), Some(3));
        let b = m["backlog"].as_array().unwrap();
        let pending: Vec<_> = b.iter().map(|p| p["pending"].as_i64().unwrap()).collect();
        assert_eq!(pending, [600, 603, 606, 609]);
        assert!(b.iter().all(|p| p["processing"] == 3));
        assert!(b[0]["bucket"].as_str() < b[3]["bucket"].as_str());
    }

    /// What each sub-cluster answers about `minutes` minutes, for every
    /// dashboard read. Each has one queue, whose name is full of what JSON is
    /// made of.
    fn answers(minutes: i64) -> Vec<(&'static str, Vec<Value>)> {
        let (f, now) = (Map::new(), T0 + minutes * MIN);
        let name = |g: usize| format!("q{g}],\"[{{\\ }},");
        let times = || (0..minutes).map(|m| T0 + m * MIN);
        let rows = |g: usize| -> Vec<QueueRow> {
            let row = |at| QueueRow {
                bucket_us: at,
                tenant: "t".into(),
                queue: name(g),
                push_messages: 60 * (g as i64 + 1),
                pop_messages: 120,
                avg_lag_ms: 3 + g as i64,
                max_lag_ms: 40,
                lag_count: 5,
                ..Default::default()
            };
            times().map(row).collect()
        };
        let parked = |g: usize| -> Vec<ParkedRow> {
            let row = |at| ParkedRow {
                bucket_us: at,
                tenant: "t".into(),
                queue: name(g),
                hostname: format!("n{g}"),
                worker_id: 0,
                parked_count: 2,
            };
            times().map(row).collect()
        };
        let backlog = |g: usize| -> Vec<BacklogRow> {
            let row = |at| BacklogRow {
                bucket_us: at,
                at_us: at + 1,
                tenant: "t".into(),
                pending: 100 * (g as i64 + 1),
                processing: 1,
                ..Default::default()
            };
            times().map(row).collect()
        };
        let retained = |g: usize| -> Vec<RetentionRow> {
            let row = |at| RetentionRow {
                at_us: at,
                tenant: "t".into(),
                queue: name(g),
                partition_id: 1,
                retention_msgs: 5 + g as i64,
                ..Default::default()
            };
            times().map(row).collect()
        };
        let meta = |g: usize| QueueMeta {
            name: name(g),
            namespace: Some(format!("ns{g}")),
            task: None,
            created_us: T0 - MIN,
        };
        let queue_now = |g: usize| QueueNow {
            meta: meta(g),
            pending: 7,
            processing: 2,
            dead_letter: 1,
            retained_bytes: 900,
            partitions: 3,
            groups: 1,
        };
        let state = |g: usize| StatusState {
            queues: vec![StatusQueue {
                id: format!("id-{g}"),
                tenant: "t".into(),
                name: name(g),
                namespace: Some(format!("ns{g}")),
                task: None,
                partitions: 3,
                total_messages: 10 + g as i64,
                pending_messages: 7,
                processing_messages: 2,
                completed_messages: 1,
            }],
            ..Default::default()
        };
        let each = |view: &dyn Fn(usize) -> Value| -> Vec<Value> {
            let one = |g: usize| {
                let mut v = view(g);
                if let Some(o) = v.as_object_mut() {
                    o.insert("nodesMissing".into(), json!([g + 1]));
                }
                v
            };
            (0..GROUPS).map(one).collect()
        };
        vec![
            (
                "status",
                each(&|g| {
                    let (w, s) = (workers_of(g, minutes), systems_of(g, minutes));
                    status_json(&f, now, &w, &s, &state(g))
                }),
            ),
            (
                "worker-metrics",
                each(&|g| worker_metrics_json(&f, now, &workers_of(g, minutes), &[])),
            ),
            (
                "queue-ops",
                each(&|g| {
                    let mut v = queue_ops_json(&f, now, &rows(g), &[], &[meta(g)]);
                    v["backlog"] = backlog_json(&f, now, &backlog(g));
                    v
                }),
            ),
            (
                "workload",
                each(&|g| workload_json(&f, now, &rows(g), &[], &[queue_now(g)]).expect("a view")),
            ),
            (
                "queue-lag",
                each(&|g| queue_lag_json(None, None, None, now, &rows(g), &[], &[meta(g)])),
            ),
            (
                "queue-parked-replicas",
                each(&|g| parked_replicas_json(&f, now, &parked(g))),
            ),
            (
                "retention",
                each(&|g| retention_json(&f, now, &retained(g), &[meta(g)]).expect("a view")),
            ),
        ]
    }

    fn texts(answers: &[Value]) -> Vec<String> {
        answers.iter().map(Value::to_string).collect()
    }

    fn outs(bodies: &[String]) -> Vec<ApiOut> {
        let out = |body: &String| ApiOut::json(200, body.clone());
        bodies.iter().map(out).collect()
    }

    /// To the letter, whatever one of the answers has under a key, and whatever
    /// it is itself.
    #[test]
    fn texts_put_together_say_what_values_put_together_say() {
        fn check(what: &str, bodies: &[String]) {
            let value = |b: &String| serde_json::from_str(b).unwrap_or(Value::Null);
            let want = merge_answers(bodies.iter().map(value).collect());
            let budget = ByteBudget::new("t", 64 << 20);
            let outs = outs(bodies);
            let said = join_texts(&outs, &budget).expect("room").text();
            assert_eq!(said, want.expect("answers").to_string(), "{what}");
        }
        let odd = [
            Some(Value::Null),
            Some(json!([])),
            Some(json!([1, "]"])),
            Some(json!(5)),
            Some(json!({"a": [1]})),
            None,
        ];
        for (view, answers) in answers(4) {
            let bodies = texts(&answers);
            check(view, &bodies);
            for g in 0..GROUPS {
                check(view, &bodies[g..=g]);
                for other in ["not json", "null", "{}", "[]", "7", "[1,2]"] {
                    // Points beside a first answer that is no object are no
                    // answer of any node, and `merge_answers` has none to them.
                    let odd = matches!(other, "[]" | "7" | "[1,2]");
                    if odd && g == 0 && answers[0].is_object() {
                        continue;
                    }
                    let mut bodies = bodies.clone();
                    bodies[g] = other.into();
                    check(&format!("{view}, sub-cluster {g} says {other}"), &bodies);
                }
                let Some(all) = answers[g].as_object() else {
                    continue;
                };
                for (key, value) in all.keys().flat_map(|k| odd.iter().map(move |v| (k, v))) {
                    let mut o = all.clone();
                    match value {
                        Some(v) => o.insert(key.clone(), v.clone()),
                        None => o.remove(key),
                    };
                    let mut bodies = bodies.clone();
                    bodies[g] = Value::Object(o).to_string();
                    check(
                        &format!("{view}, sub-cluster {g}: {key} is {value:?}"),
                        &bodies,
                    );
                }
            }
        }
    }

    /// [`VALUES`] covers what is read into values, and the copy of the longest
    /// list of them while the whole is written.
    #[test]
    fn joining_uses_no_more_than_it_pays_for() {
        for (view, answers) in answers(60) {
            let outs = outs(&texts(&answers));
            let budget = ByteBudget::new("t", 256 << 20);
            let ((len, paid), peak) = crate::test_alloc::peak_during(|| {
                let joined = join_texts(&outs, &budget).expect("room");
                let paid = budget.stats().held_bytes;
                (joined.text().len(), paid as usize)
            });
            let Some(peak) = peak else { return };
            // The parts pay for the text of the whole. A little needs no room.
            let most = paid + len + crate::rsm::facade::pop_stream::FREE_BYTES;
            assert!(peak <= most, "{view}: {peak}, not {paid} and {len}");
        }
    }

    /// A list that is put after the others takes no room but its parts': as
    /// values it would take many times as much. Points are values while they are
    /// joined, and what they take counts for the read as what its parts hold.
    #[test]
    fn a_long_list_stays_text_and_points_are_paid_for() {
        let budget = ByteBudget::new("t", 4 << 20);
        let parts = |list: &str, items: i64| -> Vec<ApiOut> {
            let one = |i| json!({"timestamp": format!("{i:06}"), "pushMessages": i});
            let items: Vec<Value> = (0..items).map(one).collect();
            let mut outs = outs(&texts(&[json!({ list: items }), json!({ list: items })]));
            for out in &mut outs {
                let room = budget.try_acquire(2 * out.body.len()).expect("room");
                out.permit = Some(Arc::new(room));
            }
            outs
        };
        let held = || budget.stats().held_bytes;

        let long = parts("series", 4_000);
        let before = held();
        let whole = join_texts(&long, &budget).expect("room");
        assert_eq!(held(), before);
        let v: Value = serde_json::from_str(&whole.text()).expect("json");
        assert_eq!(v["series"].as_array().map(Vec::len), Some(8_000));
        drop(whole);
        drop(long);

        let long = parts("timeSeries", 4_000);
        match join_texts(&long, &budget) {
            Err(RsmError::Rejected { code, .. }) => assert_eq!(code, "read_too_large"),
            other => panic!("{:?}", other.map(|whole| whole.text().len())),
        }
        drop(long);

        let fits = parts("timeSeries", 600);
        let before = held();
        let whole = join_texts(&fits, &budget).expect("room");
        assert!(held() > before);
        drop(whole);
        assert_eq!(held(), before);
        let others = budget.try_acquire(5 << 19).expect("room");
        let none = join_texts(&fits, &budget).map(|whole| whole.text().len());
        assert!(matches!(none, Err(RsmError::Overloaded { .. })), "{none:?}");
        assert_eq!(held(), before + others.bytes());
    }

    #[test]
    fn other_answers_are_joined_as_before() {
        let one = json!({"timeSeries": [{"timestamp": "a"}, {"timestamp": "a"}], "pointCount": 9});
        assert_eq!(merge_answers(vec![one.clone()]), Some(one));
        assert_eq!(merge_answers(vec![]), None);
        // A `backlog` that is a number, a list of something else.
        let m = merge_answers(vec![
            json!({"backlog": 2, "throughput": ["x"]}),
            json!({"backlog": 3, "throughput": ["y"]}),
        ]);
        assert_eq!(m, Some(json!({"backlog": 2, "throughput": ["x", "y"]})));
    }
}
