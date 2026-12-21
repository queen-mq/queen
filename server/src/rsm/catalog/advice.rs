//! Advice (PLAN_GROUPS_AND_MOVES.md, part 6): from the node reports, the
//! catalog leader writes what a person could do when a sub-cluster is hot.
//! It looks at the busiest node, not only the leader (with clients on the
//! followers, a follower is usually the busiest). It never proposes to part
//! two namespaces that transactions touch together above a line, and it says
//! so when only bigger machines help. Nothing is ever started by the cluster.

use std::collections::{BTreeMap, HashMap};

use serde_json::{json, Value};

use super::overview::iso;
use super::{CatalogCopy, NodeReport, NsLoad, SubState};

/// The knobs of advice.
#[derive(Clone, Debug)]
pub struct AdviceCfg {
    /// A node is hot at this share of its cores (`QUEEN_ADVICE_HOT_PCT`,
    /// default 85).
    pub hot_share: f64,
    /// For this long without a break (`QUEEN_ADVICE_HOT_MINUTES`, default 10).
    pub hot_minutes: usize,
    /// Two namespaces touched together this many times a second are never
    /// parted (`QUEEN_ADVICE_CROSS_LINE`, default 1).
    pub cross_line: f64,
    /// Bytes a move copies per second, for its cost (`QUEEN_ADVICE_COPY_MBPS`,
    /// default 100 MB/s).
    pub copy_bytes_per_s: f64,
}

impl AdviceCfg {
    pub fn from_env() -> AdviceCfg {
        let f = |k: &str, d: f64| {
            std::env::var(k)
                .ok()
                .and_then(|v| v.trim().parse::<f64>().ok())
                .unwrap_or(d)
        };
        AdviceCfg {
            hot_share: f("QUEEN_ADVICE_HOT_PCT", 85.0) / 100.0,
            hot_minutes: f("QUEEN_ADVICE_HOT_MINUTES", 10.0).max(1.0) as usize,
            cross_line: f("QUEEN_ADVICE_CROSS_LINE", 1.0),
            copy_bytes_per_s: f("QUEEN_ADVICE_COPY_MBPS", 100.0) * 1e6,
        }
    }
}

/// A node's share of its cores in a report.
fn share(r: &NodeReport) -> Option<f64> {
    Some(r.cpu_cores? / r.cpus? as f64)
}

/// The pieces of advice as they should be now, by id: the ones still
/// waiting when their reason holds, new ones, and the waiting ones whose
/// reason went away as `expired`. Started and dismissed pieces are left as
/// they are. `history`: each node's reports by minute, oldest first.
pub fn advise(
    copy: &CatalogCopy,
    history: &HashMap<u64, Vec<NodeReport>>,
    existing: &BTreeMap<String, Value>,
    now_us: i64,
    cfg: &AdviceCfg,
) -> BTreeMap<String, Value> {
    let mut out: BTreeMap<String, Value> = BTreeMap::new();
    // Each node: hot for the whole window, and its last report.
    let hot_node = |id: u64| -> Option<(f64, &NodeReport)> {
        let h = history.get(&id)?;
        if h.len() < cfg.hot_minutes {
            return None;
        }
        let window = &h[h.len() - cfg.hot_minutes..];
        let min = window
            .iter()
            .map(|r| share(r).unwrap_or(0.0))
            .fold(f64::MAX, f64::min);
        (min >= cfg.hot_share).then(|| (min, window.last().expect("not empty")))
    };
    let last = |id: u64| history.get(&id).and_then(|h| h.last());
    // How busy each active sub-cluster's busiest node is now.
    let busiest: BTreeMap<usize, (u64, f64)> = copy
        .subs
        .iter()
        .filter(|(_, s)| s.state == SubState::Active)
        .filter_map(|(n, _)| {
            copy.nodes
                .values()
                .filter(|x| x.sub_cluster == *n)
                .filter_map(|x| last(x.gid()).and_then(|r| share(r).map(|s| (x.gid(), s))))
                .max_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal))
                .map(|b| (*n, b))
        })
        .collect();
    let name = |id: u64| {
        copy.nodes
            .get(&id)
            .map(|n| n.name.clone())
            .unwrap_or_else(|| format!("node {id}"))
    };
    for (s, _) in copy
        .subs
        .iter()
        .filter(|(_, x)| x.state == SubState::Active)
    {
        // Its hottest node, when one stayed over the line the whole window.
        let hot = copy
            .nodes
            .values()
            .filter(|x| x.sub_cluster == *s)
            .filter_map(|x| hot_node(x.gid()).map(|h| (x.gid(), h)))
            .max_by(|a, b| {
                a.1 .0
                    .partial_cmp(&b.1 .0)
                    .unwrap_or(std::cmp::Ordering::Equal)
            });
        let Some((node, (_, rep))) = hot else {
            continue;
        };
        let cores = rep.cpus.unwrap_or(0) as f64;
        let used = rep.cpu_cores.unwrap_or(0.0);
        let why = format!(
            "{} has used {:.1} of its {} cores for {} minutes",
            name(node),
            used,
            cores,
            cfg.hot_minutes
        );
        // The sub-cluster's namespaces, from its leader's last report.
        let loads: Vec<&NsLoad> = copy
            .nodes
            .values()
            .filter(|x| x.sub_cluster == *s)
            .filter_map(|x| last(x.gid()))
            .find(|r| r.role == "leader")
            .map(|r| r.namespaces.iter().collect())
            .unwrap_or_default();
        let total: f64 = loads.iter().map(|l| l.push_per_s).sum();
        // Pairs over the line, with both ends here: never parted.
        let pairs: Vec<(String, String, String, f64)> = history
            .values()
            .filter_map(|h| h.last())
            .flat_map(|r| r.pairs.iter())
            .filter(|p| p.steps_per_s >= cfg.cross_line)
            .map(|p| (p.tenant.clone(), p.a.clone(), p.b.clone(), p.steps_per_s))
            .collect();
        let bound = |l: &NsLoad| {
            pairs.iter().any(|(t, a, b, _)| {
                *t == l.tenant
                    && (a == &l.namespace || b == &l.namespace)
                    && loads.iter().any(|o| {
                        o.tenant == *t
                            && o.namespace != l.namespace
                            && (o.namespace == *a || o.namespace == *b)
                    })
            })
        };
        // The coolest other active sub-cluster, not hot itself.
        let target = busiest
            .iter()
            .filter(|(n, (_, sh))| **n != *s && *sh < cfg.hot_share)
            .min_by(|a, b| {
                a.1 .1
                    .partial_cmp(&b.1 .1)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .map(|(n, _)| *n);
        // The namespace to move: the smallest whose share brings the node
        // under the line, else the busiest that may move.
        let free: Vec<&&NsLoad> = loads.iter().filter(|l| !bound(l)).collect();
        let need = used - cfg.hot_share * cores;
        let pick = if total > 0.0 && loads.len() > 1 {
            let mut by_load = free.clone();
            by_load.sort_by(|a, b| {
                a.push_per_s
                    .partial_cmp(&b.push_per_s)
                    .unwrap_or(std::cmp::Ordering::Equal)
            });
            by_load
                .iter()
                .find(|l| l.push_per_s / total * used >= need)
                .or_else(|| by_load.last())
                .copied()
                .copied()
        } else {
            None
        };
        let piece = match (pick, target) {
            (Some(l), Some(to)) => {
                let saved = if total > 0.0 {
                    l.push_per_s / total * used
                } else {
                    0.0
                };
                let id = format!("a-{s}-{}-{}", l.tenant, l.namespace);
                (
                    id.clone(),
                    json!({
                        "id": id, "kind": "move",
                        "what": format!("Move {} from sub-cluster {s} to sub-cluster {to}", l.namespace),
                        "why": why,
                        "move": {"tenant": l.tenant, "namespaces": [l.namespace], "from": s, "to": to},
                        "cost": {"bytesToCopy": l.bytes, "pauseMs": 2000,
                                 "estimatedSeconds": (l.bytes as f64 / cfg.copy_bytes_per_s).ceil() as u64,
                                 "crossStepsPerSecondDelta": 0},
                        "after": format!("{} at about {:.1} cores", name(node), (used - saved).max(0.0)),
                    }),
                )
            }
            _ => {
                let id = format!("a-{s}-resize");
                let reason = if loads.len() <= 1 {
                    "it holds one namespace"
                } else if target.is_none() {
                    "no other sub-cluster has room"
                } else {
                    "what it holds must stay together"
                };
                (
                    id.clone(),
                    json!({
                        "id": id, "kind": "resize",
                        "what": format!("Give sub-cluster {s} bigger machines"),
                        "why": format!("{why}, and {reason}"),
                        "move": Value::Null, "cost": Value::Null, "after": Value::Null,
                    }),
                )
            }
        };
        let (id, mut v) = piece;
        let kept = existing.get(&id);
        let state = kept
            .and_then(|k| k["state"].as_str())
            .unwrap_or("waiting")
            .to_string();
        if state != "waiting" && state != "expired" {
            // Started or dismissed: as it is.
            continue;
        }
        v["state"] = json!("waiting");
        v["createdAt"] = kept
            .filter(|k| k["state"] == "waiting")
            .map(|k| k["createdAt"].clone())
            .unwrap_or_else(|| json!(iso(now_us)));
        v["endedAt"] = Value::Null;
        v["startedMove"] = Value::Null;
        out.insert(id, v);
    }
    // Waiting pieces whose reason went away.
    for (id, v) in existing {
        if v["state"] == "waiting" && !out.contains_key(id) {
            let mut v = v.clone();
            v["state"] = json!("expired");
            v["endedAt"] = json!(iso(now_us));
            out.insert(id.clone(), v);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rsm::catalog::{NodeRow, PairLoad, SubClusterRow};

    fn cluster() -> CatalogCopy {
        let mut c = CatalogCopy::default();
        for (id, sub) in [(1, 0), (2, 0), (3, 0), (4, 1), (5, 1), (6, 1)] {
            c.nodes.insert(
                crate::rsm::catalog::gid(sub, id),
                NodeRow {
                    id,
                    name: format!("queen-{sub}-{id}"),
                    sub_cluster: sub,
                    raft: String::new(),
                    http: String::new(),
                    kafka: None,
                    zone: None,
                    catalog_member: sub == 0,
                },
            );
        }
        for s in [0, 1] {
            c.subs.insert(
                s,
                SubClusterRow {
                    id: s,
                    state: SubState::Active,
                    created_us: 0,
                    retired_us: None,
                },
            );
        }
        c
    }

    fn g(id: u64) -> u64 {
        crate::rsm::catalog::gid(if id <= 3 { 0 } else { 1 }, id)
    }

    fn minutes(
        id: u64,
        sub: usize,
        role: &str,
        cores: f64,
        ns: &[(&str, f64)],
        pairs: &[(&str, &str, f64)],
    ) -> Vec<NodeReport> {
        (0..12)
            .map(|m| NodeReport {
                node: id,
                sub_cluster: sub,
                at_us: m * 60_000_000,
                role: role.into(),
                cpu_cores: Some(cores),
                cpus: Some(8),
                namespaces: ns
                    .iter()
                    .map(|(n, rate)| NsLoad {
                        tenant: "".into(),
                        namespace: n.to_string(),
                        bytes: 1_000_000_000,
                        push_per_s: *rate,
                        ..NsLoad::default()
                    })
                    .collect(),
                pairs: pairs
                    .iter()
                    .map(|(a, b, r)| PairLoad {
                        tenant: "".into(),
                        a: a.to_string(),
                        b: b.to_string(),
                        steps_per_s: *r,
                    })
                    .collect(),
                ..NodeReport::default()
            })
            .collect()
    }

    fn cfg() -> AdviceCfg {
        AdviceCfg {
            hot_share: 0.85,
            hot_minutes: 10,
            cross_line: 1.0,
            copy_bytes_per_s: 1e8,
        }
    }

    #[test]
    fn a_hot_follower_gets_one_move_with_its_cost() {
        let c = cluster();
        let mut h = HashMap::new();
        h.insert(
            g(1),
            minutes(
                1,
                0,
                "leader",
                5.0,
                &[("orders", 900.0), ("analytics", 600.0), ("audit", 10.0)],
                &[],
            ),
        );
        h.insert(g(2), minutes(2, 0, "follower", 7.4, &[], &[]));
        h.insert(g(3), minutes(3, 0, "follower", 6.0, &[], &[]));
        for id in [4, 5, 6] {
            h.insert(
                g(id),
                minutes(
                    id,
                    1,
                    if id == 4 { "leader" } else { "follower" },
                    2.0,
                    &[],
                    &[],
                ),
            );
        }
        let a = advise(&c, &h, &BTreeMap::new(), 1, &cfg());
        assert_eq!(a.len(), 1, "{a:?}");
        let piece = a.values().next().unwrap();
        assert_eq!(piece["kind"], "move");
        assert_eq!(piece["move"]["to"], 1);
        assert!(
            piece["why"]
                .as_str()
                .unwrap()
                .starts_with("queen-0-2 has used 7.4"),
            "{piece}"
        );
        // The smallest that brings it under the line: 7.4 - 0.85*8 = 0.6 cores;
        // analytics is 600/1510 of 7.4 = 2.9 cores.
        assert_eq!(piece["move"]["namespaces"][0], "analytics");
        assert_eq!(piece["cost"]["estimatedSeconds"], 10);
        assert_eq!(piece["state"], "waiting");
    }

    #[test]
    fn it_never_parts_a_pair_over_the_line_and_says_when_only_machines_help() {
        let c = cluster();
        let mut h = HashMap::new();
        h.insert(
            g(1),
            minutes(
                1,
                0,
                "leader",
                7.5,
                &[("orders", 900.0), ("stock", 600.0)],
                &[("orders", "stock", 40.0)],
            ),
        );
        for id in [2, 3] {
            h.insert(g(id), minutes(id, 0, "follower", 6.0, &[], &[]));
        }
        for id in [4, 5, 6] {
            h.insert(g(id), minutes(id, 1, "follower", 2.0, &[], &[]));
        }
        let a = advise(&c, &h, &BTreeMap::new(), 1, &cfg());
        let piece = a.values().next().unwrap();
        assert_eq!(piece["kind"], "resize", "{piece}");
        assert!(piece["why"]
            .as_str()
            .unwrap()
            .contains("must stay together"));
        // A sub-cluster with one namespace: bigger machines too.
        let mut h1 = h.clone();
        h1.insert(
            g(1),
            minutes(1, 0, "leader", 7.5, &[("orders", 900.0)], &[]),
        );
        let a = advise(&c, &h1, &BTreeMap::new(), 1, &cfg());
        assert!(a.values().next().unwrap()["why"]
            .as_str()
            .unwrap()
            .contains("one namespace"));
    }

    #[test]
    fn a_cool_cluster_gets_nothing_and_waiting_advice_expires_started_stays() {
        let c = cluster();
        let mut h = HashMap::new();
        for id in 1..=6 {
            h.insert(
                g(id),
                minutes(id, if id <= 3 { 0 } else { 1 }, "follower", 3.0, &[], &[]),
            );
        }
        let mut existing = BTreeMap::new();
        existing.insert(
            "a-0-resize".to_string(),
            json!({"id": "a-0-resize", "state": "waiting"}),
        );
        existing.insert(
            "a-1-resize".to_string(),
            json!({"id": "a-1-resize", "state": "started"}),
        );
        let a = advise(&c, &h, &existing, 5, &cfg());
        assert_eq!(a["a-0-resize"]["state"], "expired");
        assert!(
            !a.contains_key("a-1-resize"),
            "a started piece is left as it is"
        );
        // A node hot for less than the window gets nothing.
        let mut short = h.clone();
        short.insert(g(2), minutes(2, 0, "follower", 7.9, &[], &[])[..5].to_vec());
        assert!(advise(&c, &short, &BTreeMap::new(), 1, &cfg()).is_empty());
    }
}
