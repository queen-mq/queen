//! `GET /api/v1/cluster` and its history (PLAN_GROUPS_AND_MOVES_API.md),
//! made by a catalog member from its catalog rows and the node reports it
//! holds: no call to the data nodes.

use std::collections::{BTreeMap, HashMap};

use serde_json::{json, Value};

use super::{CatalogCopy, MoveRow, NodeReport, NsLoad, SubState, TakeBackRow};

/// A node whose last report is older than this is `notReporting`.
pub const NOT_REPORTING_US: i64 = 30_000_000;

/// What the overview is made of.
pub struct OverviewIn<'a> {
    pub copy: &'a CatalogCopy,
    /// Each node's last report.
    pub reports: Vec<NodeReport>,
    pub now_us: i64,
    /// The node that leads the catalog group, when known.
    pub catalog_leader: Option<u64>,
    pub has_majority: bool,
    /// The pieces of advice (part 6), already in their JSON shape.
    pub advice: Vec<Value>,
    /// `QUEEN_SINGLE_NODE_CROSS_STEPS`: a sub-cluster of one node takes part
    /// in steps across namespaces.
    pub single_node_cross_steps: bool,
}

/// An instant as the API writes it: ISO-8601 UTC with milliseconds.
pub fn iso(us: i64) -> String {
    let secs = us.div_euclid(1_000_000);
    let ms = us.rem_euclid(1_000_000) / 1000;
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    // Civil from days (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{ms:03}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

fn name_of(copy: &CatalogCopy, gid: u64) -> Value {
    copy.nodes
        .get(&gid)
        .map(|n| Value::String(n.name.clone()))
        .unwrap_or(Value::Null)
}

/// Whether another sub-cluster took back what a report of sub-cluster `sub`
/// says of namespace `n`: it is served there. The last report of a lost
/// sub-cluster stays, and one that comes back reports what it had until it gave
/// it up.
fn is_taken_back(copy: &CatalogCopy, sub: usize, n: &NsLoad) -> bool {
    copy.take_backs.values().any(|t| {
        let itself = t.namespace == n.namespace && n.version.is_none_or(|v| v < t.version);
        // A part of a home has no version of its own, and went with the home.
        let part = t.namespace.is_empty() && n.version.is_none();
        t.from == sub && t.tenant == n.tenant && (itself || part) && copy.shuts_out(t)
    })
}

/// A move in the contract's shape. `back`: how it was taken back, when a person
/// did that. `silent`: no node of its target reports.
pub fn move_json(m: &MoveRow, back: Option<&TakeBackRow>, silent: bool, now_us: i64) -> Value {
    let given = matches!(
        m.step.as_str(),
        "givenAway" | "taken" | "keeping" | "cleaning" | "done"
    );
    let error = m.error.as_ref().map(|e| match e.split_once(": ") {
        Some((code, message)) => json!({"code": code, "message": message}),
        None => json!({"code": "failed", "message": e}),
    });
    let keep = m.keep_until_us.is_some_and(|k| now_us < k);
    // The source's copy: being deleted, or gone.
    let whole = !matches!(m.step.as_str(), "cleaning" | "done");
    json!({
        "id": m.id,
        "home": m.home,
        "skipConsumed": m.skip_consumed,
        "tenant": m.tenant,
        "namespaces": [m.namespace],
        "from": m.from,
        "to": m.to,
        "step": m.step,
        "startedBy": if m.undoes.is_some() { "undo" } else { "person" },
        "startedAt": iso(m.started_us),
        "endedAt": m.ended().then(|| iso(m.updated_us)),
        "messages": {"bytesCopied": m.bytes_copied, "bytesTotal": Value::Null},
        "rows": {"copied": m.rows_copied, "total": m.rows_total, "passes": m.passes,
                 "lastPassRows": Value::Null},
        "estimatedPauseMs": m.estimated_pause_ms,
        "frozenAt": m.steps.iter().find(|s| s.step == "frozen").map(|s| iso(s.at_us)),
        "freezeDeadlineAt": Value::Null,
        "pausedMs": m.paused_ms,
        "keepUntil": m.keep_until_us.map(iso),
        "error": error,
        "steps": m.steps.iter().map(|s| json!({"step": s.step, "at": iso(s.at_us)})).collect::<Vec<_>>(),
        "canCancel": !given && !m.ended(),
        "canUndo": given && keep && whole && back.is_none(),
        "canTakeBack": given && silent && back.is_none() && (m.keeps_copy(now_us) || !m.ended()),
        "waitsForTargetSince": m.unconfirmed_us.map(iso),
        "takeBack": back.map(|t| json!({
            "at": iso(t.at_us),
            "from": t.from,
            "to": t.to,
            "version": t.version,
            "doneAt": t.done_us.map(iso),
        })),
    })
}

/// What a node's row says of its log, store, Raft traffic, work and disk
/// gate, from its last report's [`NodeLive`](super::NodeLive), and when the
/// leader last heard it (`heard`, ms; null on the leader's own row). Every
/// value is null when the node did not say it: a node of an older release,
/// or one that is not reporting.
fn node_live(row: &mut Value, r: Option<&NodeReport>, heard: Option<u64>) {
    let l = r.and_then(|r| r.live.as_ref());
    let leads = r.is_some_and(|r| r.role == "leader");
    let Some(o) = row.as_object_mut() else { return };
    o.insert("applied".into(), json!(r.map(|r| r.applied)));
    o.insert(
        "heartbeatAgeMs".into(),
        json!(if leads || r.is_none() { None } else { heard }),
    );
    o.insert(
        "log".into(),
        json!({"bytes": l.and_then(|l| l.log_bytes), "files": l.and_then(|l| l.log_files)}),
    );
    o.insert(
        "store".into(),
        json!({
            "mapBytes": l.and_then(|l| l.map_bytes),
            "usedBytes": l.and_then(|l| l.map_used_bytes),
            "mapUsedPct": l.and_then(|l| l.map_used_pct),
            "readers": l.and_then(|l| l.readers),
            "maxReaders": l.and_then(|l| l.max_readers),
        }),
    );
    o.insert(
        "raft".into(),
        json!({
            "sentBytesPerSecond": l.and_then(|l| l.raft_sent_per_s),
            "receivedBytesPerSecond": l.and_then(|l| l.raft_received_per_s),
            "snapshotSentBytesPerSecond": l.and_then(|l| l.snapshot_sent_per_s),
            "snapshotReceivedBytesPerSecond": l.and_then(|l| l.snapshot_received_per_s),
            "windowSeconds": l.and_then(|l| l.traffic_window_s),
        }),
    );
    o.insert(
        "work".into(),
        json!({
            "commitsPerSecond": l.and_then(|l| l.commits_per_s),
            "commandsPerSecond": l.and_then(|l| l.commands_per_s),
            "transactionsPerSecond": l.and_then(|l| l.transactions_per_s),
            "connections": l.and_then(|l| l.connections),
            "windowSeconds": l.and_then(|l| l.work_window_s),
        }),
    );
    if let Some(d) = o.get_mut("disk").and_then(Value::as_object_mut) {
        d.insert("gate".into(), json!(l.and_then(|l| l.disk_gate)));
        d.insert("lowPct".into(), json!(l.and_then(|l| l.disk_low_pct)));
        d.insert("highPct".into(), json!(l.and_then(|l| l.disk_high_pct)));
        d.insert(
            "writesRefused".into(),
            json!(l.and_then(|l| l.writes_refused)),
        );
    }
}

/// The whole overview.
pub fn overview(i: &OverviewIn<'_>) -> Value {
    let copy = i.copy;
    let last: HashMap<u64, &NodeReport> = i.reports.iter().map(|r| (r.gid(), r)).collect();
    let fresh = |r: &NodeReport| i.now_us - r.at_us <= NOT_REPORTING_US;
    let silent = |sub: usize| !i.reports.iter().any(|r| r.sub_cluster == sub && fresh(r));
    // Nodes.
    let lead_applied: HashMap<usize, u64> = i
        .reports
        .iter()
        .filter(|r| r.role == "leader" && fresh(r))
        .map(|r| (r.sub_cluster, r.applied))
        .collect();
    // Each follower as its sub-cluster's leader sees it, as
    // `GET /api/v1/raft/members` says it: how long ago it last answered,
    // and how many of the leader's log entries it lacks (the leader's last
    // entry less the follower's match).
    let seen: HashMap<(usize, u64), (Option<u64>, Option<u64>)> = i
        .reports
        .iter()
        .filter(|r| r.role == "leader" && fresh(r))
        .flat_map(|r| {
            r.live.iter().flat_map(move |l| {
                l.followers.iter().map(move |f| {
                    let behind = l
                        .last_log_index
                        .zip(f.match_index)
                        .map(|(last, m)| last.saturating_sub(m));
                    ((r.sub_cluster, f.node), (f.heartbeat_age_ms, behind))
                })
            })
        })
        .collect();
    // Lag in entries: the leader's view when it says it; else the leader's
    // applied index less the node's, from reports up to an interval apart.
    let lag_of = |r: &NodeReport| {
        let by_leader = (r.role != "leader")
            .then(|| seen.get(&(r.sub_cluster, r.node)).and_then(|s| s.1))
            .flatten();
        by_leader.or_else(|| {
            lead_applied
                .get(&r.sub_cluster)
                .map(|l| l.saturating_sub(r.applied))
        })
    };
    let mut nodes = Vec::new();
    let mut up = 0;
    for n in copy.nodes.values() {
        let r: Option<&NodeReport> = last.get(&n.gid()).copied().filter(|r| fresh(r));
        let state = match r {
            None => "notReporting",
            Some(r) if r.role == "catchingUp" || r.role == "unknown" => "joining",
            Some(_) => "up",
        };
        if state == "up" {
            up += 1;
        }
        let mut row = json!({
            "name": n.name,
            "subCluster": n.sub_cluster,
            "id": n.id,
            "zone": n.zone,
            "state": state,
            "role": r.map(|r| r.role.clone()),
            "term": r.map(|r| r.term),
            "lagEntries": r.and_then(lag_of),
            "lagMs": r.map(|r| r.lag_ms),
            "holdsCatalog": n.catalog_member,
            "version": r.map(|r| r.version.clone()),
            "clientAddress": n.http,
            "raftAddress": n.raft,
            "reportedAt": last.get(&n.gid()).map(|r| iso(r.at_us)),
            "uptimeSeconds": r.map(|r| r.uptime_seconds),
            "cpu": {"cores": r.and_then(|r| r.cpus), "usedCores": r.and_then(|r| r.cpu_cores)},
            "memory": {"limitBytes": r.and_then(|r| r.mem_limit_bytes),
                       "usedBytes": r.and_then(|r| r.mem_bytes), "anonBytes": r.and_then(|r| r.mem_bytes)},
            "disk": {"totalBytes": r.and_then(|r| r.disk_total_bytes),
                     "usedBytes": r.and_then(|r| r.disk_used_bytes),
                     "readBytesPerSecond": Value::Null, "writeBytesPerSecond": Value::Null},
            "network": {"receivedBytesPerSecond": r.and_then(|r| r.net_in_per_s),
                        "sentBytesPerSecond": r.and_then(|r| r.net_out_per_s)},
        });
        node_live(
            &mut row,
            r,
            seen.get(&(n.sub_cluster, n.id)).and_then(|s| s.0),
        );
        nodes.push(row);
    }
    // Moves, running first; those that ended for a day, and for as long as their
    // source waits for a word of their target.
    let lately = |at_us: i64| i.now_us - at_us < 86_400_000_000;
    let shown_still = |m: &MoveRow| {
        let back = copy.take_backs.get(&m.id);
        !m.ended()
            || lately(m.updated_us)
            || m.unconfirmed_us.is_some()
            || back.is_some_and(|t| t.done_us.is_none_or(lately))
    };
    let mut moves: Vec<&MoveRow> = copy.moves.values().filter(|m| shown_still(m)).collect();
    moves.sort_by_key(|m| (m.ended(), std::cmp::Reverse(m.started_us)));
    let running: Vec<&MoveRow> = moves.iter().copied().filter(|m| !m.ended()).collect();
    // Namespaces, from each sub-cluster leader's report.
    let mut shown = Vec::new();
    let mut where_ns: HashMap<(String, String), usize> = HashMap::new();
    let mut rest: Option<super::NsLoad> = None;
    for r in i.reports.iter().filter(|r| r.role == "leader") {
        for n in &r.namespaces {
            if is_taken_back(copy, r.sub_cluster, n) {
                continue;
            }
            where_ns.insert((n.tenant.clone(), n.namespace.clone()), r.sub_cluster);
            let mv = running
                .iter()
                .find(|m| m.tenant == n.tenant && m.namespace == n.namespace);
            let frozen = mv.is_some_and(|m| m.step == "frozen");
            let crossing: f64 = i
                .reports
                .iter()
                .flat_map(|r| r.pairs.iter())
                .filter(|p| p.tenant == n.tenant && (p.a == n.namespace || p.b == n.namespace))
                .map(|p| p.steps_per_s)
                .sum();
            shown.push(json!({
                "tenant": n.tenant,
                "name": n.namespace,
                "subCluster": r.sub_cluster,
                "placementVersion": n.version,
                "state": if frozen { "frozen" } else { "active" },
                "move": mv.map(|m| m.id.clone()),
                "queues": n.queues,
                "partitions": Value::Null,
                "storedBytes": n.bytes,
                "stateRows": Value::Null,
                "pushPerSecond": n.push_per_s,
                "popPerSecond": n.pop_per_s,
                "ackPerSecond": n.ack_per_s,
                "deadLetters": n.dead_letters,
                "crossStepsPerSecond": crossing,
            }));
        }
        if let Some(x) = &r.rest {
            let sum = rest.get_or_insert_with(super::NsLoad::default);
            sum.queues += x.queues;
            sum.bytes += x.bytes;
            sum.push_per_s += x.push_per_s;
            sum.pop_per_s += x.pop_per_s;
            sum.ack_per_s += x.ack_per_s;
            sum.messages += 1;
        }
    }
    let rest_json = rest.as_ref().map(|r| {
        json!({"count": r.messages, "pushPerSecond": r.push_per_s, "popPerSecond": r.pop_per_s,
               "ackPerSecond": r.ack_per_s, "storedBytes": r.bytes})
    });
    // Pairs: summed over the nodes that counted them.
    let mut pairs: BTreeMap<(String, String, String), f64> = BTreeMap::new();
    for r in &i.reports {
        for p in &r.pairs {
            *pairs
                .entry((p.tenant.clone(), p.a.clone(), p.b.clone()))
                .or_default() += p.steps_per_s;
        }
    }
    let pairs: Vec<Value> = pairs
        .into_iter()
        .map(|((t, a, b), rate)| {
            let wa = where_ns.get(&(t.clone(), a.clone()));
            let wb = where_ns.get(&(t.clone(), b.clone()));
            json!({"tenant": t, "a": a, "b": b,
                   "sameSubCluster": wa.is_some() && wa == wb, "stepsPerSecond": rate})
        })
        .collect();
    // Sub-clusters.
    let mut subs = Vec::new();
    for (n, s) in &copy.subs {
        let members: Vec<&super::NodeRow> = copy
            .nodes
            .values()
            .filter(|x| x.sub_cluster == *n)
            .collect();
        let reps: Vec<&&NodeReport> = members
            .iter()
            .filter_map(|m| last.get(&m.gid()))
            .filter(|r| fresh(r))
            .collect();
        let leader = reps.iter().find(|r| r.role == "leader");
        let busiest = reps
            .iter()
            .filter(|r| r.cpu_cores.is_some())
            .max_by(|a, b| {
                a.cpu_cores
                    .partial_cmp(&b.cpu_cores)
                    .unwrap_or(std::cmp::Ordering::Equal)
            });
        let ns: Vec<&super::NsLoad> = leader
            .map(|l| l.namespaces.iter().collect())
            .unwrap_or_default();
        let explicit_homes = copy.homes.values().filter(|h| h.sub_cluster == *n).count();
        let implicit_default = usize::from(
            super::HOME_WITHOUT_A_ROW == *n
                && !copy.homes.contains_key(crate::config::DEFAULT_TENANT),
        );
        subs.push(json!({
            "id": n,
            "state": match s.state { SubState::Joining => "joining", SubState::Active => "active", SubState::Retired => "retired" },
            "nodes": members.iter().map(|m| m.name.clone()).collect::<Vec<_>>(),
            "leader": leader.map(|l| name_of(copy, l.gid())),
            "term": leader.map(|l| l.term),
            "lagEntriesMax": reps.iter().filter_map(|r| lag_of(r)).max(),
            "clusterVersion": leader.and_then(|l| l.cluster_version),
            "tenantsAtHome": explicit_homes + implicit_default,
            "namespaces": leader.map(|l| l.namespaces.len() + usize::from(l.rest.is_some())),
            "queues": leader.map(|_| ns.iter().map(|x| x.queues).sum::<u64>()),
            "partitions": Value::Null,
            "storedBytes": leader.map(|_| ns.iter().map(|x| x.bytes).sum::<u64>()),
            "stateRows": Value::Null,
            "pushPerSecond": leader.map(|_| ns.iter().map(|x| x.push_per_s).sum::<f64>()),
            "popPerSecond": leader.map(|_| ns.iter().map(|x| x.pop_per_s).sum::<f64>()),
            "ackPerSecond": leader.map(|_| ns.iter().map(|x| x.ack_per_s).sum::<f64>()),
            "pending": Value::Null, "processing": Value::Null,
            "deadLetters": leader.map(|_| ns.iter().map(|x| x.dead_letters).sum::<u64>()),
            "busiestNode": busiest.map(|b| json!({"name": name_of(copy, b.gid()),
                                                  "usedCores": b.cpu_cores, "cores": b.cpus})),
            "hot": false,
            "crossSteps": members.len() > 1 || i.single_node_cross_steps,
            "crossStepsWaiting": Value::Null,
            "movesRunning": running.iter().filter(|m| m.from == *n || m.to == *n).count(),
            "holdsHistoryFor": [],
        }));
    }
    let members: Vec<Value> = copy
        .nodes
        .values()
        .filter(|n| n.catalog_member)
        .map(|n| Value::String(n.name.clone()))
        .collect();
    json!({
        "catalogVersion": copy.version,
        "defaultHome": super::HOME_WITHOUT_A_ROW,
        "at": iso(i.now_us),
        "catalog": {"members": members,
                    "leader": i.catalog_leader.and_then(|l| copy.nodes.values().find(|n| n.catalog_member && n.id == l)).map(|n| n.name.clone()),
                    "hasMajority": i.has_majority},
        "totals": {"nodes": copy.nodes.len(), "nodesUp": up, "subClusters": copy.subs.len(),
                   "namespaces": shown.len() + rest.as_ref().map_or(0, |r| r.messages as usize),
                   "movesRunning": running.len(),
                   "adviceWaiting": i.advice.iter().filter(|a| a["state"] == "waiting").count()},
        "nodes": nodes,
        "subClusters": subs,
        "namespaces": {"total": shown.len() + rest.as_ref().map_or(0, |r| r.messages as usize),
                       "shown": shown, "rest": rest_json},
        "pairs": pairs,
        "moves": moves
            .iter()
            .map(|m| move_json(m, copy.take_backs.get(&m.id), silent(m.to), i.now_us))
            .collect::<Vec<_>>(),
        "advice": i.advice,
    })
}

/// The history between two instants: one value per minute per node and per
/// sub-cluster, `null` where no report covers the minute.
pub fn history(
    copy: &CatalogCopy,
    by_node: &HashMap<u64, Vec<NodeReport>>,
    from_us: i64,
    to_us: i64,
) -> Value {
    let step = 60_000_000i64;
    let first = from_us.div_euclid(step);
    let last = to_us.div_euclid(step);
    let n = (last - first + 1).clamp(0, 24 * 60) as usize;
    let slot = |at: i64| -> Option<usize> {
        let m = at.div_euclid(step) - first;
        (m >= 0 && (m as usize) < n).then_some(m as usize)
    };
    let mut nodes = serde_json::Map::new();
    // Per sub-cluster: pushes, the busiest node's cores, pops, acks.
    type Lines = (Vec<Value>, Vec<Value>, Vec<Value>, Vec<Value>);
    let mut subs: BTreeMap<usize, Lines> = BTreeMap::new();
    for node in copy.nodes.values() {
        let mut cpu = vec![Value::Null; n];
        let mut mem = vec![Value::Null; n];
        let mut disk = vec![Value::Null; n];
        let mut sent = vec![Value::Null; n];
        let mut recv = vec![Value::Null; n];
        let (push, busiest, pops, acks) = subs.entry(node.sub_cluster).or_insert_with(|| {
            let none = vec![Value::Null; n];
            (none.clone(), none.clone(), none.clone(), none)
        });
        for r in by_node.get(&node.gid()).into_iter().flatten() {
            let Some(k) = slot(r.at_us) else { continue };
            cpu[k] = json!(r.cpu_cores);
            mem[k] = json!(r.mem_bytes);
            disk[k] = json!(r.disk_used_bytes);
            sent[k] = json!(r.net_out_per_s);
            recv[k] = json!(r.net_in_per_s);
            if r.role == "leader" {
                push[k] = json!(r.namespaces.iter().map(|x| x.push_per_s).sum::<f64>());
                pops[k] = json!(r.namespaces.iter().map(|x| x.pop_per_s).sum::<f64>());
                acks[k] = json!(r.namespaces.iter().map(|x| x.ack_per_s).sum::<f64>());
            }
            let b = busiest[k].as_f64().unwrap_or(f64::MIN);
            if let Some(c) = r.cpu_cores {
                if c > b {
                    busiest[k] = json!(c);
                }
            }
        }
        nodes.insert(
            node.name.clone(),
            json!({"cpuUsedCores": cpu, "memoryUsedBytes": mem, "diskUsedBytes": disk,
                   "diskWriteBytesPerSecond": vec![Value::Null; n],
                   "networkSentBytesPerSecond": sent, "networkReceivedBytesPerSecond": recv}),
        );
    }
    let subs: serde_json::Map<String, Value> = subs
        .into_iter()
        .map(|(k, (push, busiest, pops, acks))| {
            (
                k.to_string(),
                json!({"pushPerSecond": push, "popPerSecond": pops,
                       "ackPerSecond": acks, "pending": vec![Value::Null; n],
                       "busiestNodeUsedCores": busiest}),
            )
        })
        .collect();
    json!({
        "stepSeconds": 60,
        "from": iso(first * step),
        "to": iso(last * step),
        "nodes": nodes,
        "subClusters": subs,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rsm::catalog::{NodeRow, NsLoad, PairLoad, SubClusterRow};

    fn node(id: u64, sub: usize) -> NodeRow {
        NodeRow {
            id,
            name: format!("queen-{sub}-{id}"),
            sub_cluster: sub,
            raft: format!("10.0.0.{id}:6633"),
            http: format!("10.0.0.{id}:6632"),
            kafka: None,
            zone: None,
            catalog_member: sub == 0,
        }
    }

    #[test]
    fn iso_writes_milliseconds_in_utc() {
        assert_eq!(iso(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(iso(1_766_048_405_123_456), "2025-12-18T09:00:05.123Z");
    }

    #[test]
    fn the_overview_names_leaders_busiest_nodes_pairs_and_silent_nodes() {
        let mut copy = CatalogCopy::default();
        for (id, sub) in [(1, 0), (2, 0), (3, 1), (4, 1)] {
            copy.nodes
                .insert(crate::rsm::catalog::gid(sub, id), node(id, sub));
        }
        for s in [0, 1] {
            copy.subs.insert(
                s,
                SubClusterRow {
                    id: s,
                    state: SubState::Active,
                    created_us: 1,
                    retired_us: None,
                },
            );
        }
        let now = 1_000_000_000_000;
        let rep = |id: u64, sub: usize, role: &str, cores: f64| NodeReport {
            node: id,
            sub_cluster: sub,
            at_us: now - 1_000_000,
            role: role.into(),
            cpu_cores: Some(cores),
            cpus: Some(8),
            ..NodeReport::default()
        };
        let mut l0 = rep(1, 0, "leader", 2.0);
        l0.namespaces = vec![
            NsLoad {
                tenant: "".into(),
                namespace: "orders".into(),
                queues: 3,
                bytes: 10,
                push_per_s: 5.0,
                pop_per_s: 4.0,
                ack_per_s: 3.0,
                dead_letters: 2,
                version: Some(7),
                ..NsLoad::default()
            },
            NsLoad {
                tenant: "".into(),
                namespace: "stock".into(),
                queues: 1,
                bytes: 2,
                push_per_s: 1.0,
                ..NsLoad::default()
            },
        ];
        l0.pairs = vec![PairLoad {
            tenant: "".into(),
            a: "orders".into(),
            b: "stock".into(),
            steps_per_s: 4.0,
        }];
        let mut l1 = rep(3, 1, "leader", 3.0);
        l1.namespaces = vec![NsLoad {
            tenant: "".into(),
            namespace: "billing".into(),
            ..NsLoad::default()
        }];
        l1.applied = 120;
        let mut f1 = rep(4, 1, "follower", 7.5);
        f1.applied = 100;
        let mut silent = rep(2, 0, "follower", 0.1);
        silent.at_us = now - NOT_REPORTING_US - 1;
        let o = overview(&OverviewIn {
            copy: &copy,
            reports: vec![l0, silent, l1, f1],
            now_us: now,
            catalog_leader: Some(1),
            has_majority: true,
            advice: Vec::new(),
            single_node_cross_steps: false,
        });
        assert_eq!(o["catalog"]["leader"], "queen-0-1");
        assert_eq!(o["totals"]["nodesUp"], 3);
        let n2 = o["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|n| n["id"] == 2)
            .unwrap();
        assert_eq!(n2["state"], "notReporting");
        let s1 = o["subClusters"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["id"] == 1)
            .unwrap();
        assert_eq!(s1["leader"], "queen-1-3");
        assert_eq!(
            s1["busiestNode"]["name"], "queen-1-4",
            "a follower is the busiest"
        );
        let pair = &o["pairs"][0];
        assert_eq!(pair["sameSubCluster"], true);
        assert_eq!(o["namespaces"]["total"], 3);
        let orders = o["namespaces"]["shown"]
            .as_array()
            .unwrap()
            .iter()
            .find(|n| n["name"] == "orders")
            .unwrap();
        assert_eq!(orders["crossStepsPerSecond"], 4.0);
        assert_eq!(orders["placementVersion"], 7);
        assert_eq!(orders["popPerSecond"], 4.0);
        assert_eq!(orders["ackPerSecond"], 3.0);
        assert_eq!(orders["deadLetters"], 2);
        let s0 = o["subClusters"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["id"] == 0)
            .unwrap();
        assert_eq!(s0["ackPerSecond"], 3.0);
        assert_eq!(s0["popPerSecond"], 4.0);
        assert_eq!(s0["deadLetters"], 2);
        // Lag in entries: the leader's applied index less the node's.
        let node = |id: u64| {
            o["nodes"]
                .as_array()
                .unwrap()
                .iter()
                .find(|n| n["id"] == id)
                .unwrap()
                .clone()
        };
        assert_eq!(node(4)["lagEntries"], 20);
        assert_eq!(node(3)["lagEntries"], 0);
        assert_eq!(
            node(2)["lagEntries"],
            Value::Null,
            "a silent node has no lag"
        );
        assert_eq!(s1["lagEntriesMax"], 20);
    }

    /// A sub-cluster is lost for good, and what a move had brought there is
    /// taken back. The last report of the lost one stays in memory, so without
    /// the take-back's row the overview showed the namespace in both, and only
    /// the later of the two reports decided which one its pairs went by. The
    /// move stays in the list while its source waits, whenever it ended.
    #[test]
    fn a_namespace_taken_back_is_shown_where_it_is_served() {
        let mut copy = CatalogCopy::default();
        for sub in [0, 1] {
            copy.nodes
                .insert(crate::rsm::catalog::gid(sub, 1), node(1, sub));
        }
        let now = 1_000_000_000_000;
        let two_days_ago = now - 2 * 86_400_000_000;
        let moved: MoveRow = serde_json::from_value(json!({
            "id": "m-1", "tenant": "", "namespace": "billing", "from": 0, "to": 1,
            "step": "keeping", "startedUs": two_days_ago, "updatedUs": two_days_ago,
            "keepUntilUs": two_days_ago, "unconfirmedUs": two_days_ago,
        }))
        .expect("a move row");
        copy.moves.insert("m-1".into(), moved);
        let report = |sub: usize, at_us: i64, billing: Option<u64>| NodeReport {
            node: 1,
            sub_cluster: sub,
            at_us,
            role: "leader".into(),
            namespaces: vec![NsLoad {
                namespace: "billing".into(),
                version: billing,
                ..NsLoad::default()
            }],
            ..NodeReport::default()
        };
        let silent_since = now - NOT_REPORTING_US - 1;
        let shown = |copy: &CatalogCopy, reports: Vec<NodeReport>| {
            overview(&OverviewIn {
                copy,
                reports,
                now_us: now,
                catalog_leader: None,
                has_majority: true,
                advice: Vec::new(),
                single_node_cross_steps: false,
            })
        };
        let o = shown(&copy, vec![report(1, silent_since, Some(2))]);
        let m = &o["moves"][0];
        assert_eq!(m["id"], "m-1", "{o}");
        assert_eq!(m["canTakeBack"], true, "{m}");
        assert_eq!(m["waitsForTargetSince"], iso(two_days_ago), "{m}");
        assert_eq!(m["takeBack"], Value::Null, "{m}");
        // While a node of the target reports, an undo or a move is right.
        let o = shown(&copy, vec![report(1, now, Some(2))]);
        assert_eq!(o["moves"][0]["canTakeBack"], false, "{o}");

        let back = TakeBackRow {
            move_id: "m-1".into(),
            tenant: String::new(),
            namespace: "billing".into(),
            from: 1,
            to: 0,
            version: 100,
            at_us: two_days_ago + 1,
            done_us: Some(now),
        };
        copy.take_backs.insert("m-1".into(), back);
        let o = shown(
            &copy,
            vec![report(0, now, Some(100)), report(1, silent_since, Some(2))],
        );
        let served = o["namespaces"]["shown"].as_array().unwrap();
        assert_eq!(served.len(), 1, "{o}");
        assert_eq!(served[0]["subCluster"], 0, "{o}");
        let m = &o["moves"][0];
        assert_eq!(m["takeBack"]["doneAt"], iso(now), "{m}");
        assert_eq!(m["canTakeBack"], false, "{m}");
    }

    /// Every node's row says its log, store, Raft traffic, work and disk
    /// gate, and how long ago its own sub-cluster's leader heard it: node
    /// ids repeat across sub-clusters (each numbers its nodes from 1).
    #[test]
    fn every_nodes_row_says_its_log_store_traffic_and_when_its_leader_heard_it() {
        use crate::rsm::catalog::{FollowerSeen, NodeLive};
        let mut copy = CatalogCopy::default();
        for (id, sub) in [(1, 0), (2, 0), (1, 1), (2, 1)] {
            copy.nodes
                .insert(crate::rsm::catalog::gid(sub, id), node(id, sub));
        }
        let now = 1_000_000_000_000;
        let rep = |id: u64, sub: usize, role: &str, live: Option<NodeLive>| NodeReport {
            node: id,
            sub_cluster: sub,
            at_us: now - 1_000_000,
            role: role.into(),
            applied: 85_428,
            live,
            ..NodeReport::default()
        };
        let lead = |hb: u64| NodeLive {
            log_bytes: Some(25_165_824),
            log_files: Some(8),
            map_bytes: Some(2 << 30),
            map_used_bytes: Some(6_710_886),
            map_used_pct: Some(0.3),
            readers: Some(1),
            max_readers: Some(126),
            raft_sent_per_s: Some(270_000.0),
            raft_received_per_s: Some(1_200.0),
            snapshot_sent_per_s: Some(0.0),
            snapshot_received_per_s: Some(0.0),
            traffic_window_s: Some(5),
            commits_per_s: Some(79.0),
            commands_per_s: Some(126.0),
            transactions_per_s: Some(0.0),
            work_window_s: Some(5),
            connections: Some(31),
            disk_gate: Some(true),
            disk_low_pct: Some(98.5),
            disk_high_pct: Some(99.0),
            writes_refused: Some(false),
            last_log_index: Some(85_431),
            followers: vec![FollowerSeen {
                node: 2,
                heartbeat_age_ms: Some(hb),
                match_index: Some(85_400),
            }],
        };
        let o = overview(&OverviewIn {
            copy: &copy,
            reports: vec![
                rep(1, 0, "leader", Some(lead(41))),
                rep(2, 0, "follower", Some(NodeLive::default())),
                rep(1, 1, "leader", Some(lead(900))),
                // A node of an older release says none of it.
                rep(2, 1, "follower", None),
            ],
            now_us: now,
            catalog_leader: Some(1),
            has_majority: true,
            advice: Vec::new(),
            single_node_cross_steps: false,
        });
        let node = |sub: usize, id: u64| {
            o["nodes"]
                .as_array()
                .unwrap()
                .iter()
                .find(|n| n["subCluster"] == sub && n["id"] == id)
                .unwrap()
                .clone()
        };
        let l0 = node(0, 1);
        assert_eq!(l0["applied"], 85_428);
        assert_eq!(l0["log"]["bytes"], 25_165_824);
        assert_eq!(l0["log"]["files"], 8);
        assert_eq!(l0["store"]["mapBytes"], 2u64 << 30);
        assert_eq!(l0["store"]["usedBytes"], 6_710_886);
        assert_eq!(l0["store"]["readers"], 1);
        assert_eq!(l0["store"]["maxReaders"], 126);
        assert_eq!(l0["raft"]["sentBytesPerSecond"], 270_000.0);
        assert_eq!(l0["work"]["commitsPerSecond"], 79.0);
        assert_eq!(l0["work"]["connections"], 31);
        assert_eq!(l0["disk"]["gate"], true);
        assert_eq!(l0["disk"]["highPct"], 99.0);
        assert_eq!(l0["disk"]["lowPct"], 98.5);
        assert_eq!(
            l0["heartbeatAgeMs"],
            Value::Null,
            "a leader is not heard by a leader"
        );
        assert_eq!(node(0, 2)["heartbeatAgeMs"], 41);
        assert_eq!(
            node(1, 2)["heartbeatAgeMs"],
            900,
            "node 2 of sub-cluster 1 is heard by its own leader"
        );
        // Behind, as the leader sees it: its last entry less the follower's
        // match (the applied indexes, read at different instants, say 0).
        assert_eq!(node(0, 2)["lagEntries"], 31);
        assert_eq!(node(0, 1)["lagEntries"], 0);
        let old = node(1, 2);
        assert_eq!(old["lagEntries"], 31, "its leader says it");
        assert_eq!(old["log"]["bytes"], Value::Null);
        assert_eq!(old["work"]["commitsPerSecond"], Value::Null);
        assert_eq!(old["disk"]["highPct"], Value::Null);
    }

    #[test]
    fn the_history_draws_each_sub_clusters_pops_and_acks() {
        let mut copy = CatalogCopy::default();
        copy.nodes
            .insert(crate::rsm::catalog::gid(0, 1), node(1, 0));
        let at = 600_000_000;
        let r = NodeReport {
            node: 1,
            sub_cluster: 0,
            at_us: at,
            role: "leader".into(),
            namespaces: vec![NsLoad {
                namespace: "orders".into(),
                push_per_s: 9.0,
                pop_per_s: 8.0,
                ack_per_s: 6.0,
                ..NsLoad::default()
            }],
            ..NodeReport::default()
        };
        let by: HashMap<u64, Vec<NodeReport>> = [(crate::rsm::catalog::gid(0, 1), vec![r])]
            .into_iter()
            .collect();
        let h = history(&copy, &by, at, at);
        assert_eq!(h["subClusters"]["0"]["pushPerSecond"][0], 9.0);
        assert_eq!(h["subClusters"]["0"]["popPerSecond"][0], 8.0);
        assert_eq!(h["subClusters"]["0"]["ackPerSecond"][0], 6.0);
    }
}
