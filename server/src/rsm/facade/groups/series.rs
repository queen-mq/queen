//! The dashboard lists with one point for each step of time, joined over the
//! groups. Every group answers for its own nodes, so a step comes once from
//! each: the point of the whole cluster is one, with the counts and rates
//! added, the greatest `max*`, the smallest `min*` and the averages averaged.
//! Until 2026-12-28 the lists were put one after another: 20 sub-clusters
//! answered 20 points for every minute.

use std::collections::BTreeMap;

use serde_json::{json, Map, Value};

use super::nsroute::merge_json;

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
    use super::*;
    use crate::rsm::dashboard::model::{BacklogRow, SystemRow, WorkerRow};
    use crate::rsm::dashboard::node_views::whole::{status_json, worker_metrics_json};
    use crate::rsm::dashboard::node_views::StatusState;
    use crate::rsm::dashboard::queue_views::whole::backlog_json;

    const MIN: i64 = 60_000_000;
    const T0: i64 = 1_798_463_160_000_000; // 2026-12-28T13:06:00Z
    const GROUPS: usize = 3;

    /// Four minutes of three groups of three nodes, no two alike; the last
    /// group has no row in the first minute.
    fn workers(g: usize) -> Vec<WorkerRow> {
        let mut rows = Vec::new();
        for m in 0..4i64 {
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
        let of = |v: f64| json!({"avg": v, "min": v, "max": v, "last": v});
        workers(g)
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
