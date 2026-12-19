//! The cluster's health score (2.12): one number from 0 to 100 that a person
//! reads at a glance, with every check behind it, for
//! `GET /api/v1/status/health`.
//!
//! **The number.** Four parts, each the WORST of its checks on 0..100:
//!
//! - cluster (weight 60): can the cluster keep serving and keep its data:
//!   leader, voters reachable, replication, each node's memory, disk and store
//!   map against the broker's own lines, refusals now, recent restarts, setup;
//! - capacity (weight 20): how close the nodes are to their ceiling: CPU over
//!   the last 10 minutes, connections and waiting pops against their caps;
//! - apps (weight 20): the asking tenant's queues: the oldest unread message,
//!   the backlog in minutes of work, ack failures (the console's lines,
//!   `app/src/composables/useSeverity.js`);
//! - data at risk: an unread message close to its queue's retention, which
//!   deletes messages whether they were read or not.
//!
//! `score = min(cluster, dataAtRisk, 0.6 cluster + 0.2 capacity + 0.2 apps)`.
//! The weighted sum gives capacity and apps their reserved share (each alone
//! can take the score to 80 at most: a reason to scale, or to look at an
//! application, not an outage); the minimum keeps a cluster problem or data
//! about to be lost from being diluted (a cluster with no leader reads 0, not
//! 40).
//!
//! **Bands.** 90..100 fine, 70..89 watch, 40..69 act today (no margin left),
//! 10..39 act now (some clients are refused, or data will be lost), 0..9 down
//! (nothing new commits). A check's level is placed by the same anchors: a
//! line the broker refuses at maps under 40, a line it only warns at maps
//! under 90.
//!
//! **Majority.** A node in trouble costs that node's clients (its memory past
//! the hard level refuses their writes: act now); a majority in trouble stops
//! every commit (the write gate's quorum, `rsm/facade/gate.rs`): down.
//!
//! **Where the facts come from.** Each node's block of `GET /api/v1/raft/members`
//! (`local_node_json`, gathered over `/raft/v1/local`) carries a `health`
//! object built here ([`local_facts_json`]); the tenant's queues come from the
//! same walk the overview reads, and the window's acks from every node's
//! dashboard rows. A node of an older release has no `health` object: the
//! checks that need it are listed under `notMeasured` for that node.
//!
//! Nothing here refuses, waits for or changes anything: it only reads.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde_json::{json, Map, Value};

/// Weight of the cluster part in the weighted sum.
pub const WEIGHT_CLUSTER: f64 = 0.6;
/// Weight of the capacity part.
pub const WEIGHT_CAPACITY: f64 = 0.2;
/// Weight of the apps part.
pub const WEIGHT_APPS: f64 = 0.2;

/// The window the counters are summed over (refusals, acks).
pub const WINDOW: Duration = Duration::from_secs(15 * 60);

/// The band of a score: `fine`, `watch`, `act_today`, `act_now`, `down`.
pub fn band(score: f64) -> &'static str {
    if score >= 90.0 {
        "fine"
    } else if score >= 70.0 {
        "watch"
    } else if score >= 40.0 {
        "act_today"
    } else if score >= 10.0 {
        "act_now"
    } else {
        "down"
    }
}

/// The level of `x` on the piecewise-linear line through `pts` (x ascending),
/// flat before the first point and after the last.
fn lin(x: f64, pts: &[(f64, f64)]) -> f64 {
    let Some(first) = pts.first() else {
        return 100.0;
    };
    if x <= first.0 {
        return first.1;
    }
    for w in pts.windows(2) {
        let ((a, la), (b, lb)) = (w[0], w[1]);
        if x <= b {
            if b <= a {
                return lb;
            }
            return la + (lb - la) * (x - a) / (b - a);
        }
    }
    pts.last().map_or(100.0, |p| p.1)
}

// ---------------------------------------------------------------------------
// This node's facts: the sampler and the `health` object
// ---------------------------------------------------------------------------

/// How often the sampler reads this process's CPU time and refusal counters.
const SAMPLE_EVERY: Duration = Duration::from_secs(10);
/// Samples kept: the window and one more.
const SAMPLES: usize = (WINDOW.as_secs() / SAMPLE_EVERY.as_secs()) as usize + 1;

#[derive(Clone, Copy, Debug)]
struct Sample {
    at: Instant,
    /// User + system CPU time of this process, in microseconds.
    cpu_us: u64,
    /// Every refusal this node answered so far ([`refused_total_now`]).
    refused: u64,
}

static RING: Mutex<VecDeque<Sample>> = Mutex::new(VecDeque::new());
static SAMPLER: AtomicBool = AtomicBool::new(false);

/// Every request this node refused so far for lack of room: the memory guard
/// (`memory_pressure`, `busy`), the push admission budget, the write gate
/// (memory, disk, the voters' quorum), the connection caps, the budget for
/// answers being written, and (2026-12-18) the pushes the dedup front had no
/// room for. Acks, renewals and deletes are never among them.
pub(crate) fn refused_total_now() -> u64 {
    let (pressure, busy) = crate::memguard::refused_totals();
    let gate: u64 = crate::rsm::facade::gate::stats()
        .refused
        .iter()
        .flatten()
        .sum();
    let conns: u64 = crate::metrics::listeners(false)
        .iter()
        .map(|l| l.refused)
        .sum();
    let answers: u64 = crate::membudget::all()
        .iter()
        .map(|b| b.stats().refused_total)
        .sum();
    let dedup = crate::rsm::dedup::front_stats_all().map_or(0, |f| f.refused);
    pressure + busy + gate + crate::rsm::admit::refused_total() + conns + answers + dedup
}

fn sample_now() -> Sample {
    let (user_us, sys_us, _) = crate::syscollect::rusage();
    Sample {
        at: Instant::now(),
        cpu_us: user_us + sys_us,
        refused: refused_total_now(),
    }
}

fn push_sample(s: Sample) {
    let mut ring = RING.lock().unwrap_or_else(|p| p.into_inner());
    ring.push_back(s);
    while ring.len() > SAMPLES {
        ring.pop_front();
    }
}

/// Start this process's sampler (once): every 10 s, its CPU time and its
/// refusal counters, the last 15 minutes kept. Costs one `getrusage` and a
/// few atomic loads every 10 s.
pub fn spawn_sampler_once() {
    if SAMPLER.swap(true, Ordering::SeqCst) {
        return;
    }
    push_sample(sample_now());
    tokio::spawn(async {
        let mut tick = tokio::time::interval(SAMPLE_EVERY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tick.tick().await;
        loop {
            tick.tick().await;
            push_sample(sample_now());
        }
    });
}

/// The newest sample at least `ago` old (else the oldest kept), and the
/// newest: `None` with fewer than two samples.
fn span_of(ring: &VecDeque<Sample>, ago: Duration) -> Option<(Sample, Sample)> {
    let newest = *ring.back()?;
    let cut = newest.at.checked_sub(ago);
    let from = ring
        .iter()
        .rev()
        .find(|s| cut.is_some_and(|c| s.at <= c))
        .or_else(|| ring.front())
        .copied()?;
    (newest.at > from.at).then_some((from, newest))
}

/// The CPU over the last 10 minutes of `ring` (less while it holds less):
/// percent of one core (4 busy cores = 400) and the seconds it covers.
fn cpu_10m_of(ring: &VecDeque<Sample>) -> Option<(f64, u64)> {
    let (from, to) = span_of(ring, Duration::from_secs(600))?;
    let secs = to.at.duration_since(from.at).as_secs_f64();
    (secs >= 1.0).then(|| {
        let busy = to.cpu_us.saturating_sub(from.cpu_us) as f64 / 1e6;
        (busy * 100.0 / secs, secs.round() as u64)
    })
}

/// Refusals over the last `ago` of `ring` (less while it holds less), and
/// the seconds that covers.
fn refused_over_of(ring: &VecDeque<Sample>, ago: Duration) -> Option<(u64, u64)> {
    let (from, to) = span_of(ring, ago)?;
    Some((
        to.refused.saturating_sub(from.refused),
        to.at.duration_since(from.at).as_secs(),
    ))
}

/// This node's `health` object in its block of the Raft view: what the score
/// needs beyond the `host`, `store` and replication fields already there.
pub fn local_facts_json() -> Value {
    let (cpu, r5, r15) = {
        let ring = RING.lock().unwrap_or_else(|p| p.into_inner());
        (
            cpu_10m_of(&ring),
            refused_over_of(&ring, Duration::from_secs(300)),
            refused_over_of(&ring, WINDOW),
        )
    };
    let cpu = cpu.or_else(crate::rsm::dashboard::cpu_pct);
    let front = crate::rsm::dedup::front_stats_all().map(|f| {
        json!({
            "usedBytes":f.bytes,
            "capBytes":f.cap_bytes,
            "fallbackPartitions":f.fallback_partitions,
        })
    });
    let listeners: Vec<Value> = crate::metrics::listeners(false)
        .iter()
        .map(|l| json!({"listener":l.name,"open":l.open,"cap":l.cap}))
        .collect();
    json!({
        "memGuard":{
            "limitBytes":crate::memguard::limit_bytes(),
            "level":crate::memguard::level(),
            "softPct":crate::memguard::soft_pct(),
            "hardPct":crate::memguard::hard_pct(),
        },
        "memoryPlanFits":crate::membudget::plan_fits(),
        "diskCriticalPct":crate::rsm::facade::gate::disk_critical_pct(),
        "mapLowPct":crate::rsm::store::MAP_LOW_PCT,
        "mapHighPct":crate::rsm::store::MAP_HIGH_PCT,
        "cpu":{"pct":cpu.map(|c| c.0),"windowSeconds":cpu.map(|c| c.1)},
        "connections":listeners,
        "parkedPops":crate::metrics::parked_pops(),
        "parkedPopsMax":crate::rsm::consume::max_parked_pops(),
        "refused":{
            "last5m":r5.map(|r| r.0),"last5mSeconds":r5.map(|r| r.1),
            "last15m":r15.map(|r| r.0),"last15mSeconds":r15.map(|r| r.1),
        },
        "dedupFront":front,
    })
}

// ---------------------------------------------------------------------------
// The inputs
// ---------------------------------------------------------------------------

/// One listener of a node: its connections open now and its cap.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Listener {
    pub name: String,
    pub open: f64,
    pub cap: f64,
}

/// One member, as its block of `GET /api/v1/raft/members` describes it.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct NodeFacts {
    pub node_id: u64,
    pub hostname: Option<String>,
    pub voter: bool,
    pub reachable: bool,
    /// `leader`, `follower`, `candidate`, `learner`, `shutdown`, `unreachable`.
    pub state: String,
    pub leader_id: Option<u64>,
    pub version: Option<String>,
    pub uptime_s: Option<f64>,
    /// The leader's view of this follower: entries behind, and how long ago
    /// it last answered.
    pub lag_entries: Option<f64>,
    pub heartbeat_age_ms: Option<f64>,
    /// Percent of one core, over `cpu_window_s` (10 minutes, or the
    /// collector's last minute on an older node).
    pub cpu_pct: Option<f64>,
    pub cpu_window_s: Option<f64>,
    pub cpus: Option<f64>,
    pub anon_bytes: Option<f64>,
    /// The resident set, for a platform that does not tell anonymous memory
    /// apart (macOS).
    pub rss_bytes: Option<f64>,
    /// The memory guard's limit (0: the guard is off); `None` on a node that
    /// does not say.
    pub guard_limit_bytes: Option<f64>,
    /// The limit the host block names (the cgroup's, else the machine's).
    pub mem_limit_bytes: Option<f64>,
    pub guard_soft_pct: Option<f64>,
    pub guard_hard_pct: Option<f64>,
    pub plan_fits: Option<bool>,
    pub disk_used_pct: Option<f64>,
    pub disk_low_pct: Option<f64>,
    pub disk_high_pct: Option<f64>,
    pub disk_critical_pct: Option<f64>,
    pub map_used_pct: Option<f64>,
    pub map_low_pct: Option<f64>,
    pub map_high_pct: Option<f64>,
    pub listeners: Vec<Listener>,
    pub parked: Option<f64>,
    pub parked_max: Option<f64>,
    pub refused_5m: Option<f64>,
    pub refused_15m: Option<f64>,
    /// The dedup front's filter bytes against its cap, and its partitions
    /// scanning their whole window for every push (2026-12-18): `None` on a
    /// node that does not say.
    pub dedup_used_bytes: Option<f64>,
    pub dedup_cap_bytes: Option<f64>,
    pub dedup_fallback: Option<f64>,
    /// Whether the block carries the `health` object (2.12 and later).
    pub has_health: bool,
    /// Its sub-cluster, in a cluster made of sub-clusters: node ids repeat
    /// across them (each numbers its nodes from 1).
    pub sub_cluster: Option<usize>,
}

fn f(v: &Value, ptr: &str) -> Option<f64> {
    v.pointer(ptr).and_then(Value::as_f64)
}

impl NodeFacts {
    /// Read a member's block (a peer that did not answer is a block with
    /// `reachable: false` and nothing else).
    pub fn from_member(m: &Value) -> NodeFacts {
        let listeners = m
            .pointer("/health/connections")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .map(|l| Listener {
                        name: l
                            .get("listener")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                        open: f(l, "/open").unwrap_or(0.0),
                        cap: f(l, "/cap").unwrap_or(0.0),
                    })
                    .collect()
            })
            .unwrap_or_default();
        NodeFacts {
            node_id: m.get("nodeId").and_then(Value::as_u64).unwrap_or(0),
            hostname: m
                .get("hostname")
                .and_then(Value::as_str)
                .map(str::to_string),
            voter: m.get("role").and_then(Value::as_str) != Some("learner"),
            reachable: m.get("reachable").and_then(Value::as_bool).unwrap_or(false),
            state: m
                .get("state")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            leader_id: m.get("leaderId").and_then(Value::as_u64),
            version: m.get("version").and_then(Value::as_str).map(str::to_string),
            uptime_s: f(m, "/uptimeSeconds"),
            lag_entries: f(m, "/lagEntries"),
            heartbeat_age_ms: f(m, "/heartbeatAgeMs"),
            cpu_pct: f(m, "/health/cpu/pct").or_else(|| f(m, "/host/cpuPct")),
            cpu_window_s: f(m, "/health/cpu/windowSeconds")
                .or_else(|| f(m, "/host/cpuWindowSeconds")),
            cpus: f(m, "/host/cpus"),
            anon_bytes: f(m, "/host/anonBytes"),
            rss_bytes: f(m, "/host/rssBytes"),
            guard_limit_bytes: f(m, "/health/memGuard/limitBytes"),
            mem_limit_bytes: f(m, "/host/memLimitBytes"),
            guard_soft_pct: f(m, "/health/memGuard/softPct"),
            guard_hard_pct: f(m, "/health/memGuard/hardPct"),
            plan_fits: m.pointer("/health/memoryPlanFits").and_then(Value::as_bool),
            disk_used_pct: f(m, "/host/disk/usedPct"),
            disk_low_pct: f(m, "/host/disk/lowPct"),
            disk_high_pct: f(m, "/host/disk/highPct"),
            disk_critical_pct: f(m, "/health/diskCriticalPct"),
            map_used_pct: f(m, "/store/mapUsedPct"),
            map_low_pct: f(m, "/health/mapLowPct"),
            map_high_pct: f(m, "/health/mapHighPct"),
            listeners,
            parked: f(m, "/health/parkedPops"),
            parked_max: f(m, "/health/parkedPopsMax"),
            refused_5m: f(m, "/health/refused/last5m"),
            refused_15m: f(m, "/health/refused/last15m"),
            dedup_used_bytes: f(m, "/health/dedupFront/usedBytes"),
            dedup_cap_bytes: f(m, "/health/dedupFront/capBytes"),
            dedup_fallback: f(m, "/health/dedupFront/fallbackPartitions"),
            has_health: m.get("health").is_some_and(Value::is_object),
            sub_cluster: None,
        }
    }

    /// How a reason names this node: `node 2 (queen-mq-v2-1)`.
    fn label(&self) -> String {
        match &self.hostname {
            Some(h) if !h.is_empty() => format!("node {} ({h})", self.node_id),
            _ => format!("node {}", self.node_id),
        }
    }

    fn subject(&self) -> Value {
        let mut v = json!({"nodeId":self.node_id,"hostname":self.hostname});
        if let Some(sc) = self.sub_cluster {
            v["subCluster"] = json!(sc);
        }
        v
    }

    /// This node's memory against its limit, in percent, and whether that
    /// limit is the guard's: `None` when the block does not say.
    fn memory_pct(&self) -> Option<(f64, bool)> {
        let anon = self.anon_bytes.or(self.rss_bytes)?;
        match self.guard_limit_bytes {
            Some(l) if l > 0.0 => Some((anon * 100.0 / l, true)),
            _ => {
                let l = self.mem_limit_bytes.filter(|l| *l > 0.0)?;
                Some((anon * 100.0 / l, false))
            }
        }
    }
}

/// One queue of the asking tenant.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct QueueFacts {
    pub name: String,
    /// Not consumed by its slowest cursor, leased ones included.
    pub pending: f64,
    /// The age in seconds of the oldest message one cursor has not consumed;
    /// 0 when every cursor is caught up.
    pub lag_age_s: f64,
    pub dead_letters: f64,
    /// `retentionSeconds` when the queue's retention is on.
    pub retention_s: Option<f64>,
    /// Over the window, summed over every node that served the queue.
    pub ack_ok: f64,
    pub ack_failed: f64,
    pub pushed: f64,
}

/// Everything one score reads.
#[derive(Clone, Debug, Default)]
pub struct Inputs {
    pub nodes: Vec<NodeFacts>,
    /// Voters in the membership.
    pub voters: usize,
    /// The leader the answering node knows.
    pub leader: Option<u64>,
    pub queues: Vec<QueueFacts>,
    /// The seconds the queues' counters cover.
    pub window_s: f64,
    /// False when the queue walk stopped at its read budget (figures may be
    /// from its last full walk).
    pub queues_exact: bool,
    /// A cluster made of sub-clusters: each one's Raft group, judged apart
    /// (its leader, its majority). Empty: one group, `voters` and `leader`
    /// over every node.
    pub groups: Vec<GroupFacts>,
}

/// One sub-cluster's Raft group: its number, the voters its membership
/// holds, the leader its members name. Its nodes are the [`NodeFacts`] whose
/// `sub_cluster` is its number.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GroupFacts {
    pub sub_cluster: usize,
    pub voters: usize,
    pub leader: Option<u64>,
}

/// One queue's counters over a window on one node (its dashboard rows).
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueSum {
    pub queue: String,
    pub pushed: i64,
    pub popped: i64,
    pub ack_ok: i64,
    pub ack_failed: i64,
}

impl QueueSum {
    fn add(&mut self, s: &QueueSum) {
        self.pushed += s.pushed;
        self.popped += s.popped;
        self.ack_ok += s.ack_ok;
        self.ack_failed += s.ack_failed;
    }
}

/// One queue as the group that holds it says it, before every node's acks
/// are added.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueStat {
    pub name: String,
    pub pending: f64,
    pub lag_age_s: f64,
    pub dead_letters: f64,
    pub retention_s: Option<f64>,
}

/// One Raft group's part of a score, as its facade gathers it
/// (`phase2/health.rs`): its `GET /api/v1/raft/members` answer, the asking
/// tenant's queues it holds, every member's ack counts of the tenant's
/// queues added up, the members whose counts did not come, whether the queue
/// walk was whole, and the answering node's uptime. A cluster made of
/// sub-clusters asks each one for its part (`?inputs=1`, [`asks_part`]) and
/// scores them together ([`inputs_of`]).
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupPart {
    pub members: Value,
    pub queues: Vec<QueueStat>,
    pub sums: Vec<QueueSum>,
    pub ack_rows_missing: Vec<u64>,
    pub queues_exact: bool,
    pub uptime_s: Option<f64>,
}

/// Whether a query asks a group for its part of the score rather than the
/// score: `inputs=1` without `view=tenant` (a tenant-view caller always gets
/// the whole cluster's scored view, never a group's raw inputs).
pub fn asks_part(query: Option<&str>) -> bool {
    let q = query.unwrap_or("");
    let mut part = false;
    for kv in q.split('&') {
        if kv == "view=tenant" {
            return false;
        }
        if kv == "inputs=1" {
            part = true;
        }
    }
    part
}

/// The score's inputs from each group's part, `(its sub-cluster, its part)`;
/// the sub-cluster is `None` for a cluster of one group. A queue counts once,
/// in the part that `owns` says holds it: after a move its old copy stays a
/// while where it was. Its acks are every node's, in whatever sub-cluster
/// the client's node is. The window is the shortest the parts allow (a node
/// that started since has fewer acks). Also the members whose ack counts did
/// not come, with their sub-cluster.
pub fn inputs_of(
    parts: &[(Option<usize>, GroupPart)],
    owns: &dyn Fn(Option<usize>, &str) -> bool,
) -> (Inputs, Vec<(Option<usize>, u64)>) {
    let mut inp = Inputs {
        window_s: WINDOW.as_secs_f64(),
        queues_exact: true,
        ..Inputs::default()
    };
    let mut sums: std::collections::BTreeMap<String, QueueSum> = Default::default();
    let mut missing = Vec::new();
    for (sc, p) in parts {
        let voters = p.members.get("voters").and_then(Value::as_u64).unwrap_or(0) as usize;
        let leader = p.members.get("leaderId").and_then(Value::as_u64);
        match sc {
            Some(n) => {
                inp.groups.push(GroupFacts {
                    sub_cluster: *n,
                    voters,
                    leader,
                });
                inp.voters += voters;
            }
            None => {
                inp.voters = voters;
                inp.leader = leader;
            }
        }
        if let Some(a) = p.members.get("members").and_then(Value::as_array) {
            inp.nodes.extend(a.iter().map(|m| NodeFacts {
                sub_cluster: *sc,
                ..NodeFacts::from_member(m)
            }));
        }
        for s in &p.sums {
            sums.entry(s.queue.clone())
                .or_insert_with(|| QueueSum {
                    queue: s.queue.clone(),
                    ..QueueSum::default()
                })
                .add(s);
        }
        missing.extend(p.ack_rows_missing.iter().map(|id| (*sc, *id)));
        inp.queues_exact &= p.queues_exact;
        let up = p.uptime_s.unwrap_or(WINDOW.as_secs_f64());
        inp.window_s = inp.window_s.min(up.max(60.0));
    }
    for (sc, p) in parts {
        for q in p.queues.iter().filter(|q| owns(*sc, &q.name)) {
            let sum = sums.get(&q.name);
            inp.queues.push(QueueFacts {
                name: q.name.clone(),
                pending: q.pending,
                lag_age_s: q.lag_age_s,
                dead_letters: q.dead_letters,
                retention_s: q.retention_s,
                ack_ok: sum.map_or(0.0, |x| x.ack_ok as f64),
                ack_failed: sum.map_or(0.0, |x| x.ack_failed as f64),
                pushed: sum.map_or(0.0, |x| x.pushed as f64),
            });
        }
    }
    (inp, missing)
}

// ---------------------------------------------------------------------------
// The checks
// ---------------------------------------------------------------------------

/// The part a check belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Part {
    Cluster,
    Capacity,
    Apps,
    DataAtRisk,
}

impl Part {
    fn key(self) -> &'static str {
        match self {
            Part::Cluster => "cluster",
            Part::Capacity => "capacity",
            Part::Apps => "apps",
            Part::DataAtRisk => "dataAtRisk",
        }
    }
}

/// One check: what it measured, the lines it judged by, its level.
#[derive(Clone, Debug)]
pub struct Check {
    pub part: Part,
    /// A stable id: `leader`, `voters`, `replication`, `memory`, ...
    pub check: &'static str,
    /// The node or queue it is about; null for the whole cluster.
    pub subject: Value,
    /// 0..100.
    pub score: f64,
    pub value: Value,
    pub unit: &'static str,
    pub lines: Value,
    pub text: String,
}

#[allow(clippy::too_many_arguments)]
fn check(
    part: Part,
    id: &'static str,
    subject: Value,
    score: f64,
    value: Value,
    unit: &'static str,
    lines: Value,
    text: String,
) -> Check {
    Check {
        part,
        check: id,
        subject,
        score: score.clamp(0.0, 100.0),
        value,
        unit,
        lines,
        text,
    }
}

/// Round to one decimal, for the JSON.
fn r1(x: f64) -> f64 {
    (x * 10.0).round() / 10.0
}

/// A check that could not be measured, and why.
#[derive(Clone, Debug)]
pub struct NotMeasured {
    pub check: &'static str,
    pub subject: Value,
    pub why: String,
}

/// Every check of `inp`, and the ones it could not measure.
pub fn checks(inp: &Inputs) -> (Vec<Check>, Vec<NotMeasured>) {
    let mut out = Vec::new();
    let mut nm = Vec::new();
    cluster_checks(inp, &mut out, &mut nm);
    capacity_checks(inp, &mut out, &mut nm);
    app_checks(inp, &mut out);
    (out, nm)
}

fn quorum(voters: usize) -> usize {
    voters / 2 + 1
}

fn cluster_checks(inp: &Inputs, out: &mut Vec<Check>, nm: &mut Vec<NotMeasured>) {
    use Part::Cluster as C;
    if inp.groups.is_empty() {
        let nodes: Vec<&NodeFacts> = inp.nodes.iter().collect();
        group_checks(None, inp.voters, inp.leader, &nodes, out, nm);
    } else {
        // A cluster made of sub-clusters: each one's group keeps its own
        // log, so each has its own leader and majority.
        for g in &inp.groups {
            let nodes: Vec<&NodeFacts> = inp
                .nodes
                .iter()
                .filter(|n| n.sub_cluster == Some(g.sub_cluster))
                .collect();
            group_checks(Some(g.sub_cluster), g.voters, g.leader, &nodes, out, nm);
        }
    }
    let versions: std::collections::BTreeSet<&str> = inp
        .nodes
        .iter()
        .filter_map(|n| n.version.as_deref())
        .collect();
    if versions.len() > 1 {
        out.push(check(
            C,
            "setup",
            Value::Null,
            85.0,
            json!(versions.iter().collect::<Vec<_>>()),
            "",
            json!({}),
            format!(
                "the nodes run {} releases ({}): finish the upgrade",
                versions.len(),
                versions.iter().copied().collect::<Vec<_>>().join(", ")
            ),
        ));
    }
}

/// The checks of one Raft group over its `nodes`: its leader, its voters and
/// their majority, each follower's replication, each node's room, refusals,
/// restart and setup. `sc`: the group's sub-cluster in a cluster made of
/// sub-clusters, named in the subject and the sentence of each check about
/// the whole group; `None` for a cluster of one group.
fn group_checks(
    sc: Option<usize>,
    voters: usize,
    leader: Option<u64>,
    nodes: &[&NodeFacts],
    out: &mut Vec<Check>,
    nm: &mut Vec<NotMeasured>,
) {
    use Part::Cluster as C;
    let voters = voters.max(nodes.iter().filter(|n| n.voter).count());
    let reachable: Vec<&NodeFacts> = nodes
        .iter()
        .copied()
        .filter(|n| n.voter && n.reachable)
        .collect();
    let q = quorum(voters.max(1));
    // What a check about the whole group is about, and how it says so.
    let whole = sc.map_or(Value::Null, |n| json!({ "subCluster": n }));
    let of = |t: String| match sc {
        Some(n) => format!("sub-cluster {n}: {t}"),
        None => t,
    };

    // A leader everyone can find: the answering node's view, else any
    // reachable node's.
    let leader = leader.or_else(|| reachable.iter().find_map(|n| n.leader_id));
    out.push(match leader {
        Some(id) => check(
            C,
            "leader",
            whole.clone(),
            100.0,
            json!(id),
            "node",
            json!({}),
            of(format!("node {id} leads")),
        ),
        None => check(
            C,
            "leader",
            whole.clone(),
            0.0,
            Value::Null,
            "node",
            json!({}),
            of("no leader is known: nothing new commits until one is elected".into()),
        ),
    });

    // Voters reachable: all of them, a majority with no more to lose, a
    // majority with some to spare, or fewer than a majority.
    let up = reachable.len();
    let spare = up.saturating_sub(q);
    let (lvl, text) = if up >= voters {
        (100.0, format!("{up} of {voters} voters answer"))
    } else if up < q {
        (
            0.0,
            format!("{up} of {voters} voters answer, a majority is {q}: nothing new commits"),
        )
    } else if spare == 0 {
        (
            55.0,
            format!("{up} of {voters} voters answer: one more failure stops every write"),
        )
    } else {
        (
            80.0,
            format!("{up} of {voters} voters answer: {spare} more can fail before writes stop"),
        )
    };
    out.push(check(
        C,
        "voters",
        whole.clone(),
        lvl,
        json!({"answering":up,"voters":voters,"majority":q}),
        "voters",
        json!({}),
        of(text),
    ));

    // Replication, as the leader sees each follower.
    for n in nodes
        .iter()
        .copied()
        .filter(|n| n.reachable && n.state != "leader")
    {
        if let Some(hb) = n.heartbeat_age_ms {
            let lvl = lin(hb, &[(500.0, 100.0), (500.001, 80.0), (2000.0, 60.0)]);
            if hb > 500.0 {
                out.push(check(
                    C,
                    "heartbeat",
                    n.subject(),
                    lvl,
                    json!(hb),
                    "ms",
                    json!({"watch":500,"actToday":2000}),
                    format!(
                        "{} last answered the leader {:.1} s ago (a heartbeat goes every 0.1 s)",
                        n.label(),
                        hb / 1000.0
                    ),
                ));
            }
        }
        if let Some(lag) = n.lag_entries {
            if lag > 5000.0 {
                out.push(check(
                    C,
                    "replication",
                    n.subject(),
                    80.0,
                    json!(lag),
                    "entries",
                    json!({"watch":5000}),
                    format!("{} is {lag:.0} log entries behind the leader", n.label()),
                ));
            }
        }
    }

    // Room: memory, disk, store map, per node; and the majority rule.
    let mut past_refusal = 0usize;
    for n in nodes.iter().copied().filter(|n| n.reachable) {
        let mut refusing = false;
        match n.memory_pct() {
            Some((pct, guarded)) => {
                let soft = n.guard_soft_pct.unwrap_or(70.0);
                let hard = n.guard_hard_pct.unwrap_or(80.0).max(soft);
                let lvl = lin(
                    pct,
                    &[
                        (soft - 10.0, 100.0),
                        (soft, 70.0),
                        (hard, 35.0),
                        (100.0, 0.0),
                    ],
                );
                refusing |= guarded && pct >= hard;
                let what = if !guarded {
                    "its memory guard is off: nothing is refused before the kernel stops it"
                } else if pct >= hard {
                    "it refuses writes that grow its state (429)"
                } else if pct >= soft {
                    "large reads go one at a time"
                } else if pct >= soft - 10.0 {
                    "close to the guard's soft level"
                } else {
                    "under the guard's lines"
                };
                out.push(check(
                    C,
                    "memory",
                    n.subject(),
                    lvl,
                    json!(r1(pct)),
                    "%",
                    json!({"soft":soft,"hard":hard}),
                    format!(
                        "{} memory at {pct:.0}% of its limit ({soft:.0}% soft, {hard:.0}% hard): {what}",
                        n.label()
                    ),
                ));
            }
            None => nm.push(NotMeasured {
                check: "memory",
                subject: n.subject(),
                why: "the node does not report its memory".into(),
            }),
        }
        match n.disk_used_pct {
            Some(pct) => {
                let low = n.disk_low_pct.unwrap_or(80.0);
                let high = n.disk_high_pct.unwrap_or(85.0).max(low);
                let crit = n.disk_critical_pct.unwrap_or(95.0).max(high);
                let lvl = lin(
                    pct,
                    &[
                        (low - 10.0, 100.0),
                        (low, 70.0),
                        (high, 35.0),
                        (crit, 15.0),
                        (100.0, 0.0),
                    ],
                );
                refusing |= pct >= crit;
                let what = if pct >= high {
                    "its clients' writes answer 507"
                } else if pct >= low {
                    "past the gate's low line"
                } else if pct >= low - 10.0 {
                    "close to the gate's low line"
                } else {
                    "under the disk gate's lines"
                };
                out.push(check(
                    C,
                    "disk",
                    n.subject(),
                    lvl,
                    json!(r1(pct)),
                    "%",
                    json!({"low":low,"high":high,"critical":crit}),
                    format!(
                        "{} disk at {pct:.1}% ({high:.0}% refuses its clients' writes): {what}",
                        n.label()
                    ),
                ));
            }
            None => nm.push(NotMeasured {
                check: "disk",
                subject: n.subject(),
                why: "the node does not report its disk".into(),
            }),
        }
        if let Some(pct) = n.map_used_pct {
            let low = n.map_low_pct.unwrap_or(80.0);
            let high = n.map_high_pct.unwrap_or(85.0).max(low);
            let lvl = lin(
                pct,
                &[(low - 10.0, 100.0), (low, 70.0), (high, 35.0), (100.0, 0.0)],
            );
            out.push(check(
                C,
                "storeMap",
                n.subject(),
                lvl,
                json!(r1(pct)),
                "%",
                json!({"low":low,"high":high}),
                format!(
                    "{} store map at {pct:.0}% ({high:.0}% refuses writes with 507)",
                    n.label()
                ),
            ));
        }
        if refusing && n.voter {
            past_refusal += 1;
        }

        // Refusals now.
        match (n.refused_5m, n.refused_15m) {
            (Some(r5), _) if r5 > 0.0 => out.push(check(
                C,
                "refusals",
                n.subject(),
                35.0,
                json!(r5),
                "requests",
                json!({"actNow":"any in the last 5 min"}),
                format!(
                    "{} refused {r5:.0} requests for lack of room in the last 5 minutes",
                    n.label()
                ),
            )),
            (_, Some(r15)) if r15 > 0.0 => out.push(check(
                C,
                "refusals",
                n.subject(),
                75.0,
                json!(r15),
                "requests",
                json!({"watch":"any in the last 15 min"}),
                format!(
                    "{} refused {r15:.0} requests for lack of room in the last 15 minutes",
                    n.label()
                ),
            )),
            (None, None) => nm.push(NotMeasured {
                check: "refusals",
                subject: n.subject(),
                why: "the node does not count them (an older release)".into(),
            }),
            _ => {}
        }

        // A restart in the last 10 minutes.
        if let Some(up) = n.uptime_s {
            if up < 600.0 {
                out.push(check(
                    C,
                    "restart",
                    n.subject(),
                    80.0,
                    json!(up),
                    "s",
                    json!({"watch":600}),
                    format!("{} started {:.0} min ago", n.label(), up / 60.0),
                ));
            }
        }
        if n.plan_fits == Some(false) {
            out.push(check(
                C,
                "memoryPlan",
                n.subject(),
                80.0,
                json!(false),
                "",
                json!({}),
                format!(
                    "{}: what it may still take on past the guard's hard level does not fit above it (its boot line \"memory plan\" has the sizes)",
                    n.label()
                ),
            ));
        }
    }
    if past_refusal >= q {
        out.push(check(
            C,
            "majority",
            whole.clone(),
            5.0,
            json!(past_refusal),
            "voters",
            json!({"majority":q}),
            of(format!(
                "{past_refusal} of {voters} voters are past the line where they refuse new data (memory past the hard level or disk critically full): nothing new commits"
            )),
        ));
    }

    // Setup.
    if voters < 3 {
        out.push(check(
            C,
            "setup",
            whole.clone(),
            80.0,
            json!(voters),
            "voters",
            json!({}),
            of(format!(
                "{voters} voter: one failure stops the cluster, and the data has no second copy"
            )),
        ));
    } else if voters % 2 == 0 {
        out.push(check(
            C,
            "setup",
            whole.clone(),
            85.0,
            json!(voters),
            "voters",
            json!({}),
            of(format!(
                "{voters} voters: an even number tolerates no more failures than {} would",
                voters - 1
            )),
        ));
    }
    for n in nodes.iter().copied().filter(|n| n.reachable) {
        if n.guard_limit_bytes == Some(0.0) {
            out.push(check(
                C,
                "setup",
                n.subject(),
                80.0,
                json!("memory guard off"),
                "",
                json!({}),
                format!(
                    "{} has no memory limit (no cgroup limit, no QUEEN_MEMORY_LIMIT_BYTES): its memory guard is off",
                    n.label()
                ),
            ));
        }
    }
    for n in nodes
        .iter()
        .copied()
        .filter(|n| n.reachable && !n.has_health)
    {
        nm.push(NotMeasured {
            check: "health",
            subject: n.subject(),
            why: "the node runs a release without the health facts: its refusals, guard lines and 10-minute CPU are not read".into(),
        });
    }
}

fn capacity_checks(inp: &Inputs, out: &mut Vec<Check>, nm: &mut Vec<NotMeasured>) {
    use Part::Capacity as K;
    for n in inp.nodes.iter().filter(|n| n.reachable) {
        match (n.cpu_pct, n.cpus.filter(|c| *c > 0.0)) {
            (Some(pct), Some(cpus)) => {
                let share = pct / cpus;
                let lvl = lin(
                    share,
                    &[(60.0, 100.0), (75.0, 70.0), (90.0, 30.0), (95.0, 0.0)],
                );
                let mins = n.cpu_window_s.map_or(0.0, |w| w / 60.0);
                out.push(check(
                    K,
                    "cpu",
                    n.subject(),
                    lvl,
                    json!(r1(share)),
                    "%",
                    json!({"watch":75,"actToday":90,"ceiling":95}),
                    format!(
                        "{} CPU at {share:.0}% of the {cpus:.0} CPUs it may use (average of {mins:.0} min)",
                        n.label()
                    ),
                ));
            }
            _ => nm.push(NotMeasured {
                check: "cpu",
                subject: n.subject(),
                why: "the node has not measured its CPU yet".into(),
            }),
        }
        for l in n.listeners.iter().filter(|l| l.cap > 0.0) {
            let pct = l.open * 100.0 / l.cap;
            let lvl = lin(pct, &[(50.0, 100.0), (80.0, 50.0), (100.0, 0.0)]);
            out.push(check(
                K,
                "connections",
                json!({"nodeId":n.node_id,"hostname":n.hostname,"listener":l.name}),
                lvl,
                json!(l.open),
                "connections",
                json!({"cap":l.cap}),
                format!(
                    "{} {} port: {:.0} connections open of {:.0}",
                    n.label(),
                    l.name,
                    l.open,
                    l.cap
                ),
            ));
        }
        if let (Some(p), Some(max)) = (n.parked, n.parked_max.filter(|m| *m > 0.0)) {
            let pct = p * 100.0 / max;
            let lvl = lin(pct, &[(50.0, 100.0), (80.0, 50.0), (100.0, 0.0)]);
            out.push(check(
                K,
                "waitingPops",
                n.subject(),
                lvl,
                json!(p),
                "pops",
                json!({"cap":max}),
                format!("{} has {p:.0} pops waiting of {max:.0}", n.label()),
            ));
        }
        // 2026-12-18: the dedup front at its cap refuses the pushes that need
        // more room (429) until older messages leave the dedup window; a VM
        // run at 600k msg/s with a 1 h window filled 7 GB in ~25 minutes.
        if let (Some(used), Some(cap)) =
            (n.dedup_used_bytes, n.dedup_cap_bytes.filter(|c| *c > 0.0))
        {
            let pct = used * 100.0 / cap;
            let fallback = n.dedup_fallback.unwrap_or(0.0);
            let lvl = lin(
                pct,
                &[(70.0, 100.0), (85.0, 60.0), (95.0, 25.0), (100.0, 0.0)],
            );
            let cap_mb = cap / 1_048_576.0;
            out.push(check(
                K,
                "dedupFilter",
                n.subject(),
                if fallback > 0.0 { lvl.min(10.0) } else { lvl },
                json!(r1(pct)),
                "%",
                json!({"watch":70,"actToday":85,"refusesAt":100}),
                if fallback > 0.0 {
                    format!(
                        "{} dedup filter at {pct:.0}% of its {cap_mb:.0} MB cap; {fallback:.0} \
                         partitions scan their whole dedup window for every push",
                        n.label()
                    )
                } else {
                    format!(
                        "{} dedup filter at {pct:.0}% of its {cap_mb:.0} MB cap \
                         (QUEEN_RAFT_DEDUP_FRONT_MB): at the cap, pushes that need more room \
                         are refused (429) until older messages leave the dedup window",
                        n.label()
                    )
                },
            ));
        }
    }
}

/// The console's lines for a queue (`useSeverity.js` THRESHOLDS).
const AGE_LINES: [(f64, f64); 5] = [
    (60.0, 100.0),
    (60.001, 70.0),
    (300.0, 40.0),
    (3600.0, 20.0),
    (86_400.0, 0.0),
];
const BACKLOG_FLOOR: f64 = 100.0;

fn age_text(s: f64) -> String {
    if s >= 86_400.0 {
        format!("{:.1} d", s / 86_400.0)
    } else if s >= 3600.0 {
        format!("{:.1} h", s / 3600.0)
    } else if s >= 300.0 {
        format!("{:.0} min", s / 60.0)
    } else {
        format!("{s:.0} s")
    }
}

fn app_checks(inp: &Inputs, out: &mut Vec<Check>) {
    use Part::{Apps as A, DataAtRisk as D};
    let window_min = (inp.window_s / 60.0).max(1.0);
    for q in &inp.queues {
        let subject = json!({"queue":q.name});
        // The oldest unread message.
        if q.lag_age_s > 0.0 {
            out.push(check(
                A,
                "unreadAge",
                subject.clone(),
                lin(q.lag_age_s, &AGE_LINES),
                json!(q.lag_age_s),
                "s",
                json!({"watch":60,"actToday":300}),
                format!(
                    "{}: oldest unread message is {} old ({:.0} waiting)",
                    q.name,
                    age_text(q.lag_age_s),
                    q.pending
                ),
            ));
        }
        // The backlog in minutes of work at the window's drain rate.
        if q.pending >= BACKLOG_FLOOR {
            let per_min = q.ack_ok / window_min;
            let minutes = if per_min > 0.0 {
                q.pending / per_min
            } else {
                f64::INFINITY
            };
            let lvl = lin(
                minutes.min(1e9),
                &[(5.0, 100.0), (5.001, 70.0), (30.0, 40.0), (120.0, 20.0)],
            );
            let text = if minutes.is_finite() {
                format!(
                    "{}: {:.0} waiting, {:.0} min of work at the last {:.0} min's pace",
                    q.name, q.pending, minutes, window_min
                )
            } else {
                format!(
                    "{}: {:.0} waiting and nothing acked in the last {:.0} min",
                    q.name, q.pending, window_min
                )
            };
            out.push(check(
                A,
                "backlog",
                subject.clone(),
                lvl,
                json!(if minutes.is_finite() {
                    json!(r1(minutes))
                } else {
                    Value::Null
                }),
                "minutes",
                json!({"watch":5,"actToday":30}),
                text,
            ));
        }
        // Ack failures: a share of the attempts, with the console's floors.
        let attempts = q.ack_ok + q.ack_failed;
        if attempts > 0.0 && q.ack_failed >= 10.0 {
            let share = q.ack_failed / attempts;
            let lvl = if share >= 0.05 && q.ack_failed >= 500.0 {
                40.0
            } else if share >= 0.01 {
                70.0
            } else {
                100.0
            };
            if lvl < 100.0 {
                out.push(check(
                    A,
                    "ackFailures",
                    subject.clone(),
                    lvl,
                    json!(r1(share * 100.0)),
                    "%",
                    json!({"watch":1,"actToday":5,"actTodayMinFailed":500}),
                    format!(
                        "{}: {:.0} of {:.0} acks failed in the last {:.0} min ({:.1}%)",
                        q.name,
                        q.ack_failed,
                        attempts,
                        window_min,
                        share * 100.0
                    ),
                ));
            }
        }
        // Data at risk: unread messages close to the queue's retention.
        if let Some(ret) = q.retention_s.filter(|r| *r > 0.0) {
            if q.lag_age_s > 0.0 {
                let ratio = q.lag_age_s / ret;
                let lvl = lin(ratio, &[(0.8, 100.0), (0.8001, 35.0), (1.0, 10.0)]);
                if lvl < 100.0 {
                    let left = (ret - q.lag_age_s).max(0.0);
                    out.push(check(
                        D,
                        "retention",
                        subject.clone(),
                        lvl,
                        json!(r1(ratio * 100.0)),
                        "%",
                        json!({"actNow":80}),
                        if left > 0.0 {
                            format!(
                                "{}: the oldest unread message is {} old, and retention deletes it unread in {}",
                                q.name,
                                age_text(q.lag_age_s),
                                age_text(left)
                            )
                        } else {
                            format!(
                                "{}: unread messages are older than the queue's retention ({}): retention is deleting them unread",
                                q.name,
                                age_text(ret)
                            )
                        },
                    ));
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// The score
// ---------------------------------------------------------------------------

/// The four parts (each the worst of its checks, 100 with none) and the
/// score.
pub fn parts(checks: &[Check]) -> (f64, f64, f64, f64, f64) {
    let worst = |p: Part| {
        checks
            .iter()
            .filter(|c| c.part == p)
            .map(|c| c.score)
            .fold(100.0_f64, f64::min)
    };
    let (cl, ca, ap, da) = (
        worst(Part::Cluster),
        worst(Part::Capacity),
        worst(Part::Apps),
        worst(Part::DataAtRisk),
    );
    let weighted = WEIGHT_CLUSTER * cl + WEIGHT_CAPACITY * ca + WEIGHT_APPS * ap;
    (cl, ca, ap, da, cl.min(da).min(weighted))
}

/// The score the cluster would have if `c` were its only problem: its own
/// level for the cluster and the data at risk (they cap the score), the
/// weighted sum for capacity and apps (each moves it by its weight).
pub fn impact(c: &Check) -> f64 {
    match c.part {
        Part::Cluster | Part::DataAtRisk => c.score,
        Part::Capacity => 100.0 - WEIGHT_CAPACITY * (100.0 - c.score),
        Part::Apps => 100.0 - WEIGHT_APPS * (100.0 - c.score),
    }
}

fn check_json(c: &Check) -> Value {
    let i = impact(c);
    json!({
        "part":c.part.key(),
        "check":c.check,
        "subject":c.subject,
        "score":r1(c.score),
        "impact":r1(i),
        "band":band(i),
        "value":c.value,
        "unit":c.unit,
        "lines":c.lines,
        "text":c.text,
    })
}

/// Who reads the answer. The cell's operator sees every node; anyone else (a
/// tenant behind the proxy, which marks the request, `config.rs`
/// `TENANT_VIEW_HEADER`) gets the same score and parts and its own queues'
/// reasons in full, but the cluster's and the capacity's without a node's
/// name, release or figures: the cell is shared, its nodes are not the
/// tenant's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum View {
    Operator,
    Tenant,
}

/// A setup reason as a tenant reads it: voter counts stay, a node or its
/// releases do not.
fn setup_text_for_tenant(c: &Check) -> String {
    match &c.value {
        Value::String(_) => "a node has no memory limit: its memory guard is off".into(),
        Value::Array(_) => "the nodes run more than one release: an upgrade is under way".into(),
        _ => c.text.clone(),
    }
}

/// A cluster or capacity check as a tenant reads it: no subject, no value, a
/// sentence that names no node, release or figure of the cell. Its level and
/// lines stay: they are the cell's health, which the tenant shares.
fn for_tenant(c: &Check) -> Check {
    if matches!(c.part, Part::Apps | Part::DataAtRisk) {
        return c.clone();
    }
    let s = c.score;
    let level = |hard: &str, soft: &str, close: &str, under: &str| -> String {
        if s <= 35.0 {
            hard
        } else if s <= 70.0 {
            soft
        } else if s < 100.0 {
            close
        } else {
            under
        }
        .to_string()
    };
    let text = match c.check {
        "leader" if s >= 100.0 => match c.subject.get("subCluster").and_then(Value::as_u64) {
            Some(n) => format!("sub-cluster {n} has a leader"),
            None => "the cluster has a leader".to_string(),
        },
        "voters" | "majority" | "leader" => c.text.clone(),
        "heartbeat" if s <= 60.0 => "a node has not answered the leader for 2 s or more".into(),
        "heartbeat" => "a node answers the leader late".into(),
        "replication" => "a node is far behind the leader".into(),
        "memory" => level(
            "a node's memory is past its hard level: it refuses writes that grow its state (429)",
            "a node's memory is past its soft level: large reads go one at a time",
            "a node's memory is close to its soft level",
            "the nodes' memory is under their lines",
        ),
        "disk" => level(
            "a node's disk is past its high line: its clients' writes answer 507",
            "a node's disk is past its low line",
            "a node's disk is close to its low line",
            "the nodes' disks are under their lines",
        ),
        "storeMap" => level(
            "a node's store map is past its high line: writes answer 507",
            "a node's store map is past its low line",
            "a node's store map is close to its low line",
            "the nodes' store maps are under their lines",
        ),
        "refusals" if s <= 35.0 => {
            "a node refused requests for lack of room in the last 5 minutes".into()
        }
        "refusals" => "a node refused requests for lack of room in the last 15 minutes".into(),
        "restart" => "a node started in the last 10 minutes".into(),
        "memoryPlan" => "a node's memory plan does not fit its limit".into(),
        "setup" => setup_text_for_tenant(c),
        "cpu" if s <= 30.0 => "a node's CPU is past 90% of what it may use".into(),
        "cpu" if s <= 70.0 => "a node's CPU is past 75% of what it may use".into(),
        "cpu" if s < 100.0 => "a node's CPU is past 60% of what it may use".into(),
        "cpu" => "the nodes' CPU is under 60% of what they may use".into(),
        "connections" if s < 100.0 => "a node is near its connection cap".into(),
        "connections" => "the nodes' connections are under half their cap".into(),
        "waitingPops" if s < 100.0 => "a node has many pops waiting".into(),
        "waitingPops" => "the nodes' waiting pops are under half their cap".into(),
        _ => "a node needs a look".into(),
    };
    Check {
        subject: Value::Null,
        value: Value::Null,
        unit: "",
        text,
        ..c.clone()
    }
}

/// The checks a tenant reads: its queues' as they are; the cluster's and the
/// capacity's without node details, one per check (the worst node's).
fn tenant_checks(all: &[Check]) -> Vec<Check> {
    let mut out: Vec<Check> = Vec::new();
    for c in all.iter().map(for_tenant) {
        let merge = matches!(c.part, Part::Cluster | Part::Capacity)
            && !matches!(c.check, "setup" | "voters" | "majority" | "leader");
        match out
            .iter_mut()
            .find(|o| merge && o.part == c.part && o.check == c.check)
        {
            Some(o) if c.score < o.score => *o = c,
            Some(_) => {}
            None => out.push(c),
        }
    }
    out
}

/// The answer of `GET /api/v1/status/health`: the score, its band and parts,
/// the reasons (every check under 100, the most urgent first), every check,
/// the nodes read, and what could not be measured; for a [`View::Tenant`],
/// the same score without node details. `extra` is merged in (who answered,
/// the tenant, when).
pub fn report(inp: &Inputs, view: View, extra: Map<String, Value>) -> Value {
    let (all, not_measured) = checks(inp);
    let (cl, ca, ap, da, score) = parts(&all);
    let all = match view {
        View::Operator => all,
        View::Tenant => tenant_checks(&all),
    };
    // The most urgent first: by what each alone would do to the score.
    let mut reasons: Vec<&Check> = all.iter().filter(|c| c.score < 100.0).collect();
    reasons.sort_by(|a, b| impact(a).total_cmp(&impact(b)));
    let not_measured: Vec<Value> = match view {
        View::Operator => not_measured
            .iter()
            .map(|n| json!({"check":n.check,"subject":n.subject,"why":n.why}))
            .collect(),
        View::Tenant => {
            let mut seen = std::collections::BTreeSet::new();
            not_measured
                .iter()
                .filter(|n| seen.insert((n.check, n.why.clone())))
                .map(|n| json!({"check":n.check,"subject":Value::Null,"why":n.why}))
                .collect()
        }
    };
    let nodes: Vec<Value> = inp
        .nodes
        .iter()
        .map(|n| {
            let mut v = json!({
                "nodeId":n.node_id,"hostname":n.hostname,"state":n.state,
                "voter":n.voter,"reachable":n.reachable,"version":n.version,
                "uptimeSeconds":n.uptime_s,
                "cpuPct":n.cpu_pct.zip(n.cpus.filter(|c| *c > 0.0)).map(|(p, c)| r1(p / c)),
                "memoryPct":n.memory_pct().map(|m| r1(m.0)),
                "diskPct":n.disk_used_pct.map(r1),
                "storeMapPct":n.map_used_pct.map(r1),
            });
            if let Some(sc) = n.sub_cluster {
                v["subCluster"] = json!(sc);
            }
            v
        })
        .collect();
    let mut v = json!({
        "score":score.round() as i64,
        "band":band(score.round()),
        "parts":{
            "cluster":r1(cl),"capacity":r1(ca),"apps":r1(ap),"dataAtRisk":r1(da),
        },
        "weights":{"cluster":WEIGHT_CLUSTER,"capacity":WEIGHT_CAPACITY,"apps":WEIGHT_APPS},
        "formula":"min(cluster, dataAtRisk, 0.6 * cluster + 0.2 * capacity + 0.2 * apps)",
        "bands":[
            {"band":"fine","from":90},{"band":"watch","from":70},
            {"band":"act_today","from":40},{"band":"act_now","from":10},
            {"band":"down","from":0}
        ],
        "reasons":reasons.iter().map(|c| check_json(c)).collect::<Vec<_>>(),
        "checks":all.iter().map(check_json).collect::<Vec<_>>(),
        "notMeasured":not_measured,
        "view":match view { View::Operator => "operator", View::Tenant => "tenant" },
        "voters":inp.voters,
        "windowSeconds":inp.window_s,
        "queuesExact":inp.queues_exact,
    });
    if let Some(o) = v.as_object_mut() {
        if view == View::Operator {
            o.insert("nodes".into(), Value::Array(nodes));
            o.insert("leaderId".into(), json!(inp.leader));
        }
        if !inp.groups.is_empty() {
            // Each sub-cluster's voters, for anyone; its leader, for the
            // operator.
            let subs: Vec<Value> = inp
                .groups
                .iter()
                .map(|g| {
                    let mut v = json!({"subCluster": g.sub_cluster, "voters": g.voters});
                    if view == View::Operator {
                        v["leaderId"] = json!(g.leader);
                    }
                    v
                })
                .collect();
            o.insert("subClusters".into(), Value::Array(subs));
        }
        o.extend(extra);
    }
    v
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: u64) -> NodeFacts {
        NodeFacts {
            node_id: id,
            hostname: Some(format!("queen-{id}")),
            voter: true,
            reachable: true,
            state: if id == 1 { "leader" } else { "follower" }.into(),
            leader_id: Some(1),
            version: Some("2.12.0".into()),
            uptime_s: Some(86_400.0),
            lag_entries: Some(0.0),
            heartbeat_age_ms: Some(50.0),
            cpu_pct: Some(100.0),
            cpu_window_s: Some(600.0),
            cpus: Some(8.0),
            anon_bytes: Some(2.0e9),
            rss_bytes: Some(2.5e9),
            guard_limit_bytes: Some(6.0e9),
            mem_limit_bytes: Some(6.0e9),
            guard_soft_pct: Some(70.0),
            guard_hard_pct: Some(80.0),
            plan_fits: Some(true),
            disk_used_pct: Some(10.0),
            disk_low_pct: Some(80.0),
            disk_high_pct: Some(85.0),
            disk_critical_pct: Some(95.0),
            map_used_pct: Some(10.0),
            map_low_pct: Some(80.0),
            map_high_pct: Some(85.0),
            listeners: vec![Listener {
                name: "broker".into(),
                open: 300.0,
                cap: 20_000.0,
            }],
            parked: Some(10.0),
            parked_max: Some(50_000.0),
            refused_5m: Some(0.0),
            refused_15m: Some(0.0),
            dedup_used_bytes: None,
            dedup_cap_bytes: None,
            dedup_fallback: None,
            has_health: true,
            sub_cluster: None,
        }
    }

    fn healthy() -> Inputs {
        Inputs {
            nodes: vec![node(1), node(2), node(3)],
            voters: 3,
            leader: Some(1),
            queues: vec![],
            window_s: 900.0,
            queues_exact: true,
            groups: Vec::new(),
        }
    }

    fn score(inp: &Inputs) -> f64 {
        parts(&checks(inp).0).4
    }

    fn worst(inp: &Inputs, id: &str) -> f64 {
        checks(inp)
            .0
            .iter()
            .filter(|c| c.check == id)
            .map(|c| c.score)
            .fold(100.0, f64::min)
    }

    /// 2026-12-18: the dedup front near its cap lowers capacity before it
    /// starts refusing pushes, and partitions in whole-window scans drag it
    /// down at once; the facts come from the node's `health.dedupFront`.
    #[test]
    fn a_dedup_filter_near_its_cap_lowers_capacity() {
        let mut i = healthy();
        assert_eq!(worst(&i, "dedupFilter"), 100.0, "no facts, no check");
        i.nodes[0].dedup_used_bytes = Some(3.0e9);
        i.nodes[0].dedup_cap_bytes = Some(7.0e9);
        i.nodes[0].dedup_fallback = Some(0.0);
        assert_eq!(worst(&i, "dedupFilter"), 100.0, "43% of the cap is fine");
        i.nodes[0].dedup_used_bytes = Some(6.9e9);
        let near = worst(&i, "dedupFilter");
        assert!(near < 30.0, "99% of the cap scored {near}");
        i.nodes[0].dedup_used_bytes = Some(3.0e9);
        i.nodes[0].dedup_fallback = Some(326.0);
        assert!(
            worst(&i, "dedupFilter") <= 10.0,
            "partitions in whole-window scans"
        );
        let m = json!({"nodeId":2,"reachable":true,"health":{"dedupFront":
            {"usedBytes":5.0e9,"capBytes":7.0e9,"fallbackPartitions":3}}});
        let n = NodeFacts::from_member(&m);
        assert_eq!(n.dedup_used_bytes, Some(5.0e9));
        assert_eq!(n.dedup_cap_bytes, Some(7.0e9));
        assert_eq!(n.dedup_fallback, Some(3.0));
    }

    #[test]
    fn a_healthy_cluster_scores_100_and_has_no_reason() {
        let v = report(&healthy(), View::Operator, Map::new());
        assert_eq!(v["score"], 100);
        assert_eq!(v["band"], "fine");
        assert_eq!(v["reasons"].as_array().unwrap().len(), 0);
        assert!(v["checks"].as_array().unwrap().len() > 10);
    }

    #[test]
    fn the_bands_follow_their_anchors() {
        for (s, b) in [
            (100.0, "fine"),
            (90.0, "fine"),
            (89.9, "watch"),
            (70.0, "watch"),
            (69.0, "act_today"),
            (40.0, "act_today"),
            (39.0, "act_now"),
            (10.0, "act_now"),
            (9.0, "down"),
            (0.0, "down"),
        ] {
            assert_eq!(band(s), b, "{s}");
        }
    }

    #[test]
    fn no_leader_is_down_whatever_else_is_fine() {
        let mut i = healthy();
        i.leader = None;
        for n in &mut i.nodes {
            n.leader_id = None;
        }
        assert_eq!(score(&i), 0.0);
    }

    #[test]
    fn a_voter_down_leaves_no_margin_and_a_majority_down_stops_writes() {
        let mut i = healthy();
        i.nodes[2].reachable = false;
        let s = score(&i);
        assert!((40.0..70.0).contains(&s), "{s}");
        i.nodes[1].reachable = false;
        assert_eq!(score(&i), 0.0);
        // Five voters with one down still have one to spare: watch.
        let mut five = healthy();
        five.nodes = (1..=5).map(node).collect();
        five.voters = 5;
        five.nodes[4].reachable = false;
        let s = score(&five);
        assert!((70.0..90.0).contains(&s), "{s}");
    }

    #[test]
    fn one_node_past_its_hard_memory_level_is_act_now_and_a_majority_is_down() {
        let mut i = healthy();
        i.nodes[1].anon_bytes = Some(0.82 * 6.0e9);
        let s = score(&i);
        assert!((10.0..40.0).contains(&s), "{s}");
        i.nodes[2].anon_bytes = Some(0.85 * 6.0e9);
        assert!(score(&i) < 10.0);
    }

    #[test]
    fn memory_follows_the_nodes_own_guard_lines() {
        let mut i = healthy();
        i.nodes[1].anon_bytes = Some(0.71 * 6.0e9);
        let at71 = worst(&i, "memory");
        assert!((60.0..70.0).contains(&at71), "{at71}");
        // The same memory with the guard's lines at 80/90 (a node set so).
        i.nodes[1].guard_soft_pct = Some(80.0);
        i.nodes[1].guard_hard_pct = Some(90.0);
        assert!(worst(&i, "memory") > 90.0);
    }

    #[test]
    fn disk_past_the_high_line_is_act_now_past_critical_on_a_majority_down() {
        let mut i = healthy();
        i.nodes[0].disk_used_pct = Some(81.0);
        let s = worst(&i, "disk");
        assert!((40.0..70.0).contains(&s), "{s}");
        i.nodes[0].disk_used_pct = Some(86.0);
        assert!(worst(&i, "disk") < 40.0);
        i.nodes[1].disk_used_pct = Some(96.0);
        i.nodes[2].disk_used_pct = Some(96.0);
        assert!(score(&i) < 10.0);
    }

    #[test]
    fn refusals_now_are_act_now_and_earlier_ones_watch() {
        let mut i = healthy();
        i.nodes[2].refused_15m = Some(12.0);
        let s = score(&i);
        assert!((70.0..90.0).contains(&s), "{s}");
        i.nodes[2].refused_5m = Some(3.0);
        let s = score(&i);
        assert!((10.0..40.0).contains(&s), "{s}");
    }

    #[test]
    fn cpu_alone_takes_the_score_to_watch_at_most() {
        let mut i = healthy();
        i.nodes[0].cpu_pct = Some(8.0 * 99.0);
        let (_, ca, _, _, s) = parts(&checks(&i).0);
        assert_eq!(ca, 0.0);
        assert!((79.9..=80.1).contains(&s), "{s}");
        i.nodes[0].cpu_pct = Some(8.0 * 80.0);
        let c = worst(&i, "cpu");
        assert!((30.0..70.0).contains(&c), "{c}");
    }

    #[test]
    fn apps_alone_take_the_score_to_watch_at_most_and_with_cpu_to_act_today() {
        let mut i = healthy();
        i.queues = vec![QueueFacts {
            name: "orders".into(),
            pending: 10.0,
            lag_age_s: 5.0 * 86_400.0,
            ..Default::default()
        }];
        let s = score(&i);
        assert!((79.9..=80.1).contains(&s), "{s}");
        i.nodes[0].cpu_pct = Some(8.0 * 99.0);
        let s = score(&i);
        assert!((59.9..=60.1).contains(&s), "{s}");
    }

    #[test]
    fn the_console_lines_judge_a_queue() {
        let q = |pending: f64, age: f64, ok: f64, failed: f64| {
            let mut i = healthy();
            i.queues = vec![QueueFacts {
                name: "q".into(),
                pending,
                lag_age_s: age,
                ack_ok: ok,
                ack_failed: failed,
                ..Default::default()
            }];
            i
        };
        // Oldest unread: under a minute is nothing, past it watch.
        assert_eq!(worst(&q(1.0, 30.0, 0.0, 0.0), "unreadAge"), 100.0);
        assert!(worst(&q(1.0, 61.0, 0.0, 0.0), "unreadAge") <= 70.0);
        assert!(worst(&q(1.0, 300.0, 0.0, 0.0), "unreadAge") <= 40.0);
        // Backlog: 1,000 waiting at 100 acks a minute is 10 minutes of work.
        let b = worst(&q(1000.0, 0.0, 1500.0, 0.0), "backlog");
        assert!((40.0..70.0).contains(&b), "{b}");
        // Nothing acked at all: as bad as the line goes.
        assert!(worst(&q(1000.0, 0.0, 0.0, 0.0), "backlog") <= 20.0);
        // Under the floor of 100 waiting, never judged.
        assert_eq!(worst(&q(99.0, 0.0, 0.0, 0.0), "backlog"), 100.0);
        // Ack failures: 2% is attention; 10% of 10,000 is bad; 9 failures are noise.
        assert_eq!(worst(&q(0.0, 0.0, 980.0, 20.0), "ackFailures"), 70.0);
        assert_eq!(worst(&q(0.0, 0.0, 9000.0, 1000.0), "ackFailures"), 40.0);
        assert_eq!(worst(&q(0.0, 0.0, 91.0, 9.0), "ackFailures"), 100.0);
    }

    #[test]
    fn unread_messages_near_retention_set_the_score_alone() {
        let mut i = healthy();
        i.queues = vec![QueueFacts {
            name: "billing".into(),
            pending: 10.0,
            lag_age_s: 0.85 * 604_800.0,
            retention_s: Some(604_800.0),
            ..Default::default()
        }];
        let s = score(&i);
        assert!((10.0..40.0).contains(&s), "{s}");
        // At 69% of the retention it is the apps part alone: watch.
        i.queues[0].lag_age_s = 0.69 * 604_800.0;
        let s = score(&i);
        assert!((70.0..90.0).contains(&s), "{s}");
    }

    #[test]
    fn a_node_of_an_older_release_is_scored_on_what_it_says() {
        let mut i = healthy();
        let old = &mut i.nodes[2];
        old.has_health = false;
        old.refused_5m = None;
        old.refused_15m = None;
        old.guard_limit_bytes = None;
        old.version = Some("2.11.0".into());
        let (all, nm) = checks(&i);
        assert!(nm.iter().any(|n| n.check == "refusals"));
        assert!(nm.iter().any(|n| n.check == "health"));
        // Mixed versions are a setup reason.
        assert!(all.iter().any(|c| c.check == "setup" && c.score == 85.0));
        // Its memory is still judged, against the host's limit.
        assert!(all
            .iter()
            .any(|c| c.check == "memory" && c.subject["nodeId"] == 3));
    }

    #[test]
    fn setup_reasons() {
        let mut one = healthy();
        one.nodes.truncate(1);
        one.voters = 1;
        assert_eq!(worst(&one, "setup"), 80.0);
        let mut four = healthy();
        four.nodes = (1..=4).map(node).collect();
        four.voters = 4;
        assert_eq!(worst(&four, "setup"), 85.0);
        let mut off = healthy();
        off.nodes[0].guard_limit_bytes = Some(0.0);
        assert_eq!(worst(&off, "setup"), 80.0);
    }

    #[test]
    fn the_reasons_are_the_checks_under_100_worst_first() {
        let mut i = healthy();
        i.nodes[0].disk_used_pct = Some(86.0);
        i.nodes[1].refused_15m = Some(1.0);
        let v = report(&i, View::Operator, Map::new());
        let r = v["reasons"].as_array().unwrap();
        assert_eq!(r.len(), 2);
        assert_eq!(r[0]["check"], "disk");
        assert_eq!(r[1]["check"], "refusals");
        assert!(r[0]["impact"].as_f64() <= r[1]["impact"].as_f64());
        for k in [
            "part", "check", "subject", "score", "impact", "band", "value", "unit", "lines", "text",
        ] {
            assert!(r[0].get(k).is_some(), "{k}");
        }
    }

    #[test]
    fn a_queue_at_its_worst_ranks_after_a_node_that_refuses_writes() {
        let mut i = healthy();
        i.queues = vec![QueueFacts {
            name: "orders".into(),
            pending: 10.0,
            lag_age_s: 5.0 * 86_400.0,
            ..Default::default()
        }];
        i.nodes[1].refused_5m = Some(4.0);
        let v = report(&i, View::Operator, Map::new());
        let r = v["reasons"].as_array().unwrap();
        // The queue's own level is 0, the refusals' 35; but the queue alone
        // would leave the score at 80, the refusals at 35.
        assert_eq!(r[0]["check"], "refusals");
        assert_eq!(r[1]["check"], "unreadAge");
        assert_eq!(r[1]["score"], 0.0);
        assert_eq!(r[1]["impact"], 80.0);
        assert_eq!(r[1]["band"], "watch");
        assert_eq!(v["score"], 35);
    }

    #[test]
    fn a_tenant_reads_the_same_score_without_a_node_release_or_figure() {
        let mut i = healthy();
        i.nodes[1].hostname = Some("cell-7-broker-b".into());
        i.nodes[1].anon_bytes = Some(0.82 * 6.0e9);
        i.nodes[2].version = Some("2.11.0".into());
        i.nodes[0].cpu_pct = Some(8.0 * 80.0);
        i.queues = vec![QueueFacts {
            name: "orders".into(),
            pending: 10.0,
            lag_age_s: 400.0,
            ..Default::default()
        }];
        let op = report(&i, View::Operator, Map::new());
        let t = report(&i, View::Tenant, Map::new());
        // The same number, band and parts.
        assert_eq!(op["score"], t["score"]);
        assert_eq!(op["band"], t["band"]);
        assert_eq!(op["parts"], t["parts"]);
        assert_eq!(t["view"], "tenant");
        assert_eq!(op["view"], "operator");
        // Nothing that names or measures a node of the cell.
        assert!(t.get("nodes").is_none() && t.get("leaderId").is_none());
        let text = t.to_string();
        for leak in [
            "cell-7-broker-b",
            "queen-1",
            "2.11.0",
            "2.12.0",
            "nodeId",
            "hostname",
            "node 2",
        ] {
            assert!(!text.contains(leak), "{leak} in {text}");
        }
        // The cluster's reasons say what is wrong, of "a node".
        let r = t["reasons"].as_array().unwrap();
        let mem = r
            .iter()
            .find(|x| x["check"] == "memory")
            .expect("memory reason");
        assert!(mem["text"]
            .as_str()
            .unwrap()
            .starts_with("a node's memory is past its hard level"));
        assert_eq!(mem["subject"], Value::Null);
        assert_eq!(mem["value"], Value::Null);
        // One memory check, not one per node.
        let checks = t["checks"].as_array().unwrap();
        assert_eq!(checks.iter().filter(|c| c["check"] == "memory").count(), 1);
        // Its own queue in full.
        let q = r
            .iter()
            .find(|x| x["check"] == "unreadAge")
            .expect("queue reason");
        assert_eq!(q["subject"]["queue"], "orders");
        assert_eq!(q["value"], 400.0);
        // The operator sees the node by name.
        assert!(op.to_string().contains("cell-7-broker-b"));
    }

    #[test]
    fn times_read_as_a_person_would_say_them() {
        assert_eq!(age_text(94.0), "94 s");
        assert_eq!(age_text(299.0), "299 s");
        assert_eq!(age_text(420.0), "7 min");
        assert_eq!(age_text(5400.0), "1.5 h");
        assert_eq!(age_text(419_664.0), "4.9 d");
    }

    #[test]
    fn a_member_block_reads_into_facts() {
        let m = json!({
            "nodeId":2,"hostname":"queen-mq-v2-1","role":"voter","state":"follower",
            "reachable":true,"leaderId":3,"version":"2.12.0","uptimeSeconds":5000,
            "lagEntries":12,"heartbeatAgeMs":40,
            "store":{"mapUsedPct":12.5},
            "host":{"cpuPct":150.0,"cpuWindowSeconds":60,"cpus":8,"anonBytes":1.0e9,
                    "memLimitBytes":4.0e9,"disk":{"usedPct":42.0,"lowPct":80.0,"highPct":85.0}},
            "health":{"memGuard":{"limitBytes":4.0e9,"level":0,"softPct":70,"hardPct":80},
                      "memoryPlanFits":true,"diskCriticalPct":95.0,"mapLowPct":80.0,"mapHighPct":85.0,
                      "cpu":{"pct":120.0,"windowSeconds":600},
                      "connections":[{"listener":"broker","open":10,"cap":20000}],
                      "parkedPops":3,"parkedPopsMax":50000,
                      "refused":{"last5m":0,"last15m":2}}
        });
        let n = NodeFacts::from_member(&m);
        assert_eq!(n.node_id, 2);
        assert!(n.reachable && n.voter && n.has_health);
        // The 10-minute CPU wins over the host block's last minute.
        assert_eq!(n.cpu_pct, Some(120.0));
        assert_eq!(n.cpu_window_s, Some(600.0));
        assert_eq!(n.memory_pct(), Some((25.0, true)));
        assert_eq!(n.listeners.len(), 1);
        assert_eq!(n.refused_15m, Some(2.0));
        let gone = NodeFacts::from_member(&json!({"nodeId":3,"role":"voter","reachable":false}));
        assert!(!gone.reachable && gone.voter);
    }

    #[test]
    fn the_sampler_windows_read_the_ring() {
        let now = Instant::now();
        let mut ring = VecDeque::new();
        for k in 0..=90u64 {
            ring.push_back(Sample {
                at: now - Duration::from_secs(900 - k * 10),
                // Two busy cores for the last 10 minutes, idle before.
                cpu_us: k.saturating_sub(30) * 20_000_000,
                refused: if k > 85 {
                    7
                } else if k > 20 {
                    2
                } else {
                    0
                },
            });
        }
        let (pct, secs) = cpu_10m_of(&ring).unwrap();
        assert!((199.0..=201.0).contains(&pct), "{pct}");
        assert_eq!(secs, 600);
        assert_eq!(
            refused_over_of(&ring, Duration::from_secs(300)).unwrap().0,
            5
        );
        assert_eq!(refused_over_of(&ring, WINDOW).unwrap().0, 7);
        // One sample is no window.
        let one: VecDeque<Sample> = ring.iter().take(1).copied().collect();
        assert!(cpu_10m_of(&one).is_none());
    }

    /// Six nodes in two sub-clusters of three: node ids repeat (each
    /// sub-cluster numbers its nodes from 1).
    fn two_sub_clusters() -> Inputs {
        let of = |sc: usize, id: u64| NodeFacts {
            sub_cluster: Some(sc),
            hostname: Some(format!("sc{sc}-node-{id}")),
            ..node(id)
        };
        Inputs {
            nodes: (1..=3)
                .map(|id| of(0, id))
                .chain((1..=3).map(|id| of(1, id)))
                .collect(),
            voters: 6,
            leader: None,
            groups: vec![
                GroupFacts {
                    sub_cluster: 0,
                    voters: 3,
                    leader: Some(1),
                },
                GroupFacts {
                    sub_cluster: 1,
                    voters: 3,
                    leader: Some(1),
                },
            ],
            ..healthy()
        }
    }

    /// Each sub-cluster keeps its own log: two of its three voters gone
    /// stop its writes, whatever the other sub-cluster's voters do. Judged
    /// as one group of six, four answering would read "2 more can fail".
    #[test]
    fn each_sub_cluster_is_judged_on_its_own_leader_and_majority() {
        let mut i = two_sub_clusters();
        assert_eq!(score(&i), 100.0, "{:?}", checks(&i).0);
        let (all, _) = checks(&i);
        let leaders: Vec<&Check> = all.iter().filter(|c| c.check == "leader").collect();
        assert_eq!(leaders.len(), 2, "one leader per sub-cluster");
        assert_eq!(leaders[1].subject, json!({"subCluster": 1}));
        assert_eq!(leaders[1].text, "sub-cluster 1: node 1 leads");
        // Sub-cluster 1 loses nodes 2 and 3, and with them its leader.
        for n in i
            .nodes
            .iter_mut()
            .filter(|n| n.sub_cluster == Some(1) && n.node_id > 1)
        {
            n.reachable = false;
            n.state = "unreachable".into();
        }
        i.groups[1].leader = None;
        for n in i.nodes.iter_mut().filter(|n| n.sub_cluster == Some(1)) {
            n.leader_id = None;
        }
        let (all, _) = checks(&i);
        let voters1 = all
            .iter()
            .find(|c| c.check == "voters" && c.subject == json!({"subCluster": 1}))
            .expect("sub-cluster 1's voters");
        assert_eq!(voters1.score, 0.0, "{}", voters1.text);
        assert_eq!(
            voters1.text,
            "sub-cluster 1: 1 of 3 voters answer, a majority is 2: nothing new commits"
        );
        let voters0 = all
            .iter()
            .find(|c| c.check == "voters" && c.subject == json!({"subCluster": 0}))
            .expect("sub-cluster 0's voters");
        assert_eq!(voters0.score, 100.0);
        assert_eq!(worst(&i, "leader"), 0.0, "sub-cluster 1 has no leader");
        assert_eq!(score(&i), 0.0);
    }

    /// A check about one node names its sub-cluster: node 1 of sub-cluster
    /// 1 is not node 1 of sub-cluster 0.
    #[test]
    fn a_node_check_names_the_nodes_sub_cluster() {
        let mut i = two_sub_clusters();
        i.nodes[4].disk_used_pct = Some(97.8);
        let (all, _) = checks(&i);
        let disk = all
            .iter()
            .filter(|c| c.check == "disk")
            .min_by(|a, b| a.score.total_cmp(&b.score))
            .unwrap();
        assert_eq!(
            disk.subject,
            json!({"nodeId": 2, "hostname": "sc1-node-2", "subCluster": 1})
        );
        assert!(
            disk.text.starts_with("node 2 (sc1-node-2) disk at 97.8%"),
            "{}",
            disk.text
        );
    }

    /// The report lists each sub-cluster's voters, and its leader for the
    /// operator only; a tenant reads which sub-cluster has a leader.
    #[test]
    fn the_report_lists_each_sub_cluster() {
        let i = two_sub_clusters();
        let op = report(&i, View::Operator, Map::new());
        assert_eq!(
            op["subClusters"],
            json!([{"subCluster": 0, "voters": 3, "leaderId": 1},
                   {"subCluster": 1, "voters": 3, "leaderId": 1}])
        );
        assert_eq!(op["nodes"][3]["subCluster"], 1);
        assert_eq!(op["voters"], 6);
        let t = report(&i, View::Tenant, Map::new());
        assert_eq!(
            t["subClusters"],
            json!([{"subCluster": 0, "voters": 3}, {"subCluster": 1, "voters": 3}])
        );
        let texts: Vec<&str> = t["checks"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["check"] == "leader")
            .map(|c| c["text"].as_str().unwrap())
            .collect();
        assert_eq!(
            texts,
            ["sub-cluster 0 has a leader", "sub-cluster 1 has a leader"]
        );
    }

    /// The parts of two sub-clusters: every node of each, with its
    /// sub-cluster; a queue once, in the sub-cluster that owns it (the old
    /// copy of a moved namespace stays a while where it was), with the acks
    /// of every node; the shortest window.
    #[test]
    fn the_parts_of_two_sub_clusters_score_as_one() {
        let members = |leader: u64, uptime: u64| {
            json!({"voters": 3, "leaderId": leader, "members": (1..=3).map(|id| json!({
                "nodeId": id, "hostname": format!("n{id}"), "role": "voter",
                "state": if id == leader { "leader" } else { "follower" },
                "reachable": true, "local": id == 1, "uptimeSeconds": uptime,
            })).collect::<Vec<_>>()})
        };
        let stat = |pending: f64| QueueStat {
            name: "channel.rates".into(),
            pending,
            ..QueueStat::default()
        };
        let sum = |ack_ok: i64| QueueSum {
            queue: "channel.rates".into(),
            ack_ok,
            pushed: ack_ok,
            ..QueueSum::default()
        };
        let parts = vec![
            (
                Some(0),
                GroupPart {
                    members: members(1, 86_400),
                    // The copy channel left behind when it moved.
                    queues: vec![stat(999.0)],
                    sums: vec![sum(10)],
                    queues_exact: true,
                    uptime_s: Some(86_400.0),
                    ..GroupPart::default()
                },
            ),
            (
                Some(1),
                GroupPart {
                    members: members(2, 120),
                    queues: vec![stat(4.0)],
                    sums: vec![sum(5)],
                    ack_rows_missing: vec![3],
                    queues_exact: true,
                    uptime_s: Some(120.0),
                },
            ),
        ];
        let owns =
            |sc: Option<usize>, q: &str| sc == Some(if q.starts_with("channel.") { 1 } else { 0 });
        let (inp, missing) = inputs_of(&parts, &owns);
        assert_eq!(inp.nodes.len(), 6);
        assert_eq!(inp.nodes[3].sub_cluster, Some(1));
        assert_eq!(inp.voters, 6);
        assert_eq!(
            inp.groups,
            vec![
                GroupFacts {
                    sub_cluster: 0,
                    voters: 3,
                    leader: Some(1)
                },
                GroupFacts {
                    sub_cluster: 1,
                    voters: 3,
                    leader: Some(2)
                },
            ]
        );
        assert_eq!(inp.queues.len(), 1, "a queue counts once");
        assert_eq!(inp.queues[0].pending, 4.0, "as its owner says");
        assert_eq!(inp.queues[0].ack_ok, 15.0, "with every node's acks");
        assert_eq!(inp.window_s, 120.0, "the shortest window");
        assert_eq!(missing, vec![(Some(1), 3)]);
        // A cluster of one group scores as it always did: its voters and
        // leader, no groups, every queue it holds.
        let single = vec![(None, parts[0].1.clone())];
        let (one, _) = inputs_of(&single, &|_, _| true);
        assert_eq!((one.voters, one.leader), (3, Some(1)));
        assert!(one.groups.is_empty());
        assert_eq!(one.nodes[0].sub_cluster, None);
        assert_eq!(one.queues[0].pending, 999.0);
        assert_eq!(one.window_s, WINDOW.as_secs_f64());
    }

    #[test]
    fn asks_part_ignores_inputs_flag_under_tenant_view() {
        assert!(!asks_part(None));
        assert!(!asks_part(Some("")));
        assert!(asks_part(Some("inputs=1")));
        assert!(asks_part(Some("foo=bar&inputs=1")));
        assert!(!asks_part(Some("inputs=1&view=tenant")));
        assert!(!asks_part(Some("view=tenant&inputs=1")));
    }
}
