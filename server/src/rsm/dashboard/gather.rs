//! One dashboard read over the rows of every node.
//!
//! Dashboard rows are node-local ([`super::store`]), so a read asks this
//! node's store and every peer (`POST /raft/v1/local`, `"kind":"rows"`). It
//! goes through its window in slices of time: every node is asked for one
//! slice, the rows are added to the sums of the view ([`Fold`]) and dropped,
//! then comes the next slice. So what a read holds grows with its sums (one
//! cell per bucket and queue, or replica), never with the rows of its window.
//!
//! * **Room.** All that a read holds is paid from the answers budget
//!   ([`crate::membudget::answers`]) before anyone is asked: [`PRICE`] times
//!   what the nodes may send of one slice, and twice the sums. One read holds
//!   at most half of the budget; one that needs more answers 400
//!   `read_too_large`. All of them together leave a quarter of the budget
//!   free ([`answer_permit::spare`]). A read waits for room only while it
//!   holds none: one that needs more in the middle gives back what it has and
//!   starts over, so two reads never wait for each other.
//! * **A node that would send more than it may** answers only how much it
//!   would be ([`Rows::too_large`]), and the slice gets shorter. A node of an
//!   older release sends every row it has: an answer that declares too much
//!   is not read at all (`NodeReplicator::call_peer_max`).
//! * **A node that does not answer** is left out whole: when it had given a
//!   slice already, the read starts over without it. The answer names it
//!   (`nodesMissing`).
//! * **Slices end at whole minutes.** Rows that are merged or that replace
//!   each other have the same minute, so no number depends on where the
//!   window was cut.
//! * **The points of the Cluster page** are made by the node that has the
//!   rows ([`Ask::points`]): a week of one node is 10,080 rows of 3 KB and 169
//!   points of 4 KB. They need whole buckets, so a slice inside a bucket
//!   brings rows, as every slice of an older release's node does.

use std::future::Future;
use std::time::{Duration, Instant};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::Value;

use super::model::{
    trunc_us, BacklogRow, ChurnRow, ParkedRow, QueueRow, SystemRow, WorkerRow, US_PER_MIN,
};
use super::node_views::{bucket_start, points_of};
use super::store::DashStore;
use crate::membudget::{ByteBudget, Permit};
use crate::rsm::facade::{answer_permit, pop_stream, RsmError};
use crate::rsm::local_metrics::LocalMetrics;

// ---------------------------------------------------------------------------
// What travels between two nodes
// ---------------------------------------------------------------------------

/// What a node is asked for: the body of `POST /raft/v1/local` with
/// `"kind":"rows"`. `kinds`, `tenant`, `queue` and `maxBytes` are absent when
/// a node of an older release asks: it gets every kind of row of every tenant,
/// whatever its size. A node of an older release does not read them either,
/// and sends as much.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Ask {
    pub kind: String,
    #[serde(default)]
    pub from_us: i64,
    /// Exclusive.
    #[serde(default = "to_the_end")]
    pub to_us: i64,
    /// Also one worker row with the sums of every older one
    /// ([`DashStore::rows`]).
    #[serde(default)]
    pub totals: bool,
    /// The lists of [`Rows`] that are wanted, by name; one that this node does
    /// not know is skipped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kinds: Option<Vec<String>>,
    /// Queue, parked and backlog rows of this tenant only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    /// And of this queue only. A backlog row without a queue comes too: it
    /// says that there was a reading.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue: Option<String>,
    /// The longest text the asker has room for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
    /// Points made of the system rows, instead of rows. The slice is of whole
    /// buckets then, and nothing else is asked for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub points: Option<PointsAsk>,
}

/// Which points of the Cluster page are asked for.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PointsAsk {
    pub bucket_minutes: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hostname: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_id: Option<String>,
}

impl PointsAsk {
    pub fn takes(&self, hostname: &str, worker_id: &str) -> bool {
        self.hostname.as_deref().is_none_or(|h| h == hostname)
            && self.worker_id.as_deref().is_none_or(|w| w == worker_id)
    }
}

/// One point of a replica `(hostname, port, workerId)`: what its rows of one
/// bucket make.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Point {
    pub hostname: String,
    pub port: i32,
    pub worker_id: String,
    pub bucket_us: i64,
    /// How many rows it is made of.
    pub rows: u32,
    /// The element of the answer, passed on as it is written here.
    pub json: Box<RawValue>,
}

impl Point {
    /// The most it takes as text in a [`Rows`].
    pub fn text_cost(&self) -> u64 {
        (110 + self.hostname.len() + self.worker_id.len() + self.json.get().len()) as u64
    }
}

fn to_the_end() -> i64 {
    i64::MAX
}

impl Ask {
    /// Every row stamped in `[from_us, to_us)`.
    pub fn all(from_us: i64, to_us: i64) -> Ask {
        Ask {
            kind: "rows".into(),
            from_us,
            to_us,
            totals: false,
            kinds: None,
            tenant: None,
            queue: None,
            max_bytes: None,
            points: None,
        }
    }

    /// The rows of the named lists stamped in `[from_us, to_us)`.
    pub fn of(kinds: &[&str], from_us: i64, to_us: i64) -> Ask {
        Ask {
            kinds: Some(kinds.iter().map(|k| k.to_string()).collect()),
            ..Ask::all(from_us, to_us)
        }
    }

    pub fn wants(&self, kind: &str) -> bool {
        self.kinds
            .as_ref()
            .is_none_or(|kinds| kinds.iter().any(|k| k == kind))
    }

    pub fn takes_queue(&self, r: &QueueRow) -> bool {
        self.wants("queue") && self.is_of(&r.tenant) && self.names(&r.queue)
    }

    pub fn takes_parked(&self, r: &ParkedRow) -> bool {
        self.wants("parked") && self.is_of(&r.tenant) && self.names(&r.queue)
    }

    pub fn takes_backlog(&self, r: &BacklogRow) -> bool {
        self.wants("backlog")
            && self.is_of(&r.tenant)
            && (r.queue.is_empty() || self.names(&r.queue))
    }

    fn is_of(&self, tenant: &str) -> bool {
        self.tenant.as_deref().is_none_or(|t| t == tenant)
    }

    fn names(&self, queue: &str) -> bool {
        self.queue.as_deref().is_none_or(|q| q == queue)
    }
}

/// The rows a node answers. The five lists are always written, as every
/// release does.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Rows {
    #[serde(default)]
    pub worker: Vec<WorkerRow>,
    #[serde(default)]
    pub system: Vec<SystemRow>,
    #[serde(default)]
    pub queue: Vec<QueueRow>,
    #[serde(default)]
    pub parked: Vec<ParkedRow>,
    #[serde(default)]
    pub backlog: Vec<BacklogRow>,
    /// Instead of `system`, for an ask with [`Ask::points`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub points: Vec<Point>,
    /// The rows would take about this many bytes, more than the ask allows:
    /// the lists are empty.
    #[serde(default, rename = "tooLarge", skip_serializing_if = "Option::is_none")]
    pub too_large: Option<u64>,
}

impl Rows {
    /// The text of an answer without a row.
    pub const EMPTY_TEXT: u64 = 64;

    /// About what these rows take as text ([`WorkerRow::text_cost`]).
    pub fn text_cost(&self) -> u64 {
        Rows::EMPTY_TEXT
            + self.worker.iter().map(WorkerRow::text_cost).sum::<u64>()
            + self.system.iter().map(SystemRow::text_cost).sum::<u64>()
            + self.queue.iter().map(QueueRow::text_cost).sum::<u64>()
            + self.parked.iter().map(ParkedRow::text_cost).sum::<u64>()
            + self.backlog.iter().map(BacklogRow::text_cost).sum::<u64>()
            + self.points.iter().map(Point::text_cost).sum::<u64>()
    }

    /// Only what was asked for: a node of an older release sends the rows of
    /// every kind and of every tenant.
    fn keep(&mut self, ask: &Ask) {
        if !ask.wants("worker") {
            self.worker = Vec::new();
        }
        if !ask.wants("system") {
            self.system = Vec::new();
        }
        self.queue.retain(|r| ask.takes_queue(r));
        self.parked.retain(|r| ask.takes_parked(r));
        self.backlog.retain(|r| ask.takes_backlog(r));
    }

    fn json(&self, capacity: u64) -> Result<Vec<u8>, String> {
        let mut text = Vec::with_capacity(usize::try_from(capacity).unwrap_or(0));
        serde_json::to_writer(&mut text, self).map_err(|e| format!("rows answer: {e}"))?;
        Ok(text)
    }
}

/// The rows of an ask that has a limit, or the points made of them.
fn rows_of(store: &DashStore, ask: &Ask, most: u64) -> Rows {
    match &ask.points {
        Some(of) => points_of(store, ask, of, most),
        None => store.rows(&Ask {
            max_bytes: Some(most),
            ..ask.clone()
        }),
    }
}

/// What this node answers to `POST /raft/v1/local` with `"kind":"rows"`.
///
/// An ask with a limit needs no room here: its asker paid for it, and a node
/// that waited for room to answer one that holds room could wait for itself
/// in a circle. One without a limit comes from a node of an older release and
/// can be a week of every row there is: it takes the room that is free, up to
/// `wait`, and is refused otherwise (the asker then names this node in
/// `nodesMissing`).
pub fn local_answer(
    store: Option<&DashStore>,
    budget: &ByteBudget,
    ask: &Ask,
    wait: Duration,
) -> Result<Bytes, String> {
    let Some(store) = store else {
        return Rows::default().json(Rows::EMPTY_TEXT).map(Bytes::from);
    };
    if let Some(most) = ask.max_bytes {
        let rows = rows_of(store, ask, most);
        return rows.json(rows.text_cost()).map(Bytes::from);
    }
    // Counted before a row is copied: nothing fits in no bytes at all.
    let cost = store
        .rows(&Ask {
            max_bytes: Some(0),
            ..ask.clone()
        })
        .too_large
        .unwrap_or_default();
    // The rows and their text are here at the same time.
    let need = 2 * cost;
    if need < pop_stream::FREE_BYTES as u64 {
        return store.rows(ask).json(cost).map(Bytes::from);
    }
    if need > budget.stats().room_bytes / 4 * 3 {
        return Err(format!(
            "these rows need about {} MB on this node",
            megabytes_up(need)
        ));
    }
    let mut permit =
        answer_permit::spare_within_blocking(budget, need, wait).map_err(|e| e.to_string())?;
    let text = store.rows(ask).json(cost)?;
    permit.shrink_to(text.capacity());
    Ok(crate::membudget::charged(text, permit))
}

/// This node's own share of a slice: its rows, and with `churn` its partition
/// churn, which every node records alike and none is asked for.
pub fn own_rows(store: Option<&DashStore>, churn: Option<&LocalMetrics>, ask: &Ask) -> NodeAnswer {
    let most = ask.max_bytes.unwrap_or(u64::MAX);
    let mut churn_rows = Vec::new();
    if let Some(local) = churn {
        let tenant = ask.tenant.as_deref().unwrap_or_default();
        match local.churn_slice(tenant, ask.from_us, ask.to_us, most) {
            Ok(rows) => churn_rows = rows,
            Err(cost) => return NodeAnswer::TooLarge(cost),
        }
    }
    let churn_cost: u64 = churn_rows.iter().map(ChurnRow::text_cost).sum();
    let rows = store.map_or_else(Rows::default, |s| {
        rows_of(s, ask, most.saturating_sub(churn_cost))
    });
    match rows.too_large {
        Some(cost) => NodeAnswer::TooLarge(cost.saturating_add(churn_cost)),
        None => NodeAnswer::Own {
            rows,
            churn: churn_rows,
        },
    }
}

// ---------------------------------------------------------------------------
// The sums of a view
// ---------------------------------------------------------------------------

/// The window of a view and the width of its buckets.
#[derive(Clone, Copy, Debug)]
pub struct Span {
    pub from_us: i64,
    /// Exclusive.
    pub to_us: i64,
    pub bucket_minutes: i64,
}

/// What the nodes said of one slice of the window.
pub struct Slice {
    pub from_us: i64,
    /// Exclusive.
    pub to_us: i64,
    /// This node's rows, then each peer's in the order of their ids: where two
    /// rows say the same thing, their order decides which one counts.
    pub nodes: Vec<Rows>,
    /// This node's, for the views that ask for it ([`own_rows`]).
    pub churn: Vec<ChurnRow>,
}

/// Why a read stops before its end.
#[derive(Debug)]
pub enum Stop {
    /// It needs this many bytes, more than one read may hold.
    TooLarge {
        need: u64,
    },
    /// It has to start over, and asks for this much room first.
    Again {
        want: u64,
    },
    Failed(RsmError),
}

/// Where a view writes its text, piece by piece.
pub type Out<'a> = dyn FnMut(&str) -> Result<(), Stop> + 'a;

/// The sums of one view: slices are added oldest first, then the answer is
/// written.
pub trait Fold: Send + 'static {
    fn add(&mut self, slice: Slice);

    /// The last slice was added.
    fn end(&mut self) {}

    /// The bytes the sums take in memory, and what writing them takes on top.
    fn held(&self) -> u64;

    /// The answer's text. Called twice, the first time only to count it: both
    /// times it says the same. `missing`: the nodes whose rows are not in it.
    fn write(&self, missing: &[u64], out: &mut Out) -> Result<(), Stop>;
}

/// An object that goes on: `small` without its closing brace. The long lists
/// of an answer come after its small keys, so that only one element of them is
/// a [`Value`] at a time.
pub fn open_object(out: &mut Out, small: &Value) -> Result<(), Stop> {
    let text = small.to_string();
    out(&text[..text.len() - 1])
}

/// `,"name":[item,item]`, one item at a time.
pub fn write_list<S: AsRef<str>>(
    out: &mut Out,
    name: &str,
    items: impl Iterator<Item = S>,
) -> Result<(), Stop> {
    out(",\"")?;
    out(name)?;
    out("\":")?;
    write_array(out, items)
}

/// `[item,item]`, one item at a time.
pub fn write_array<S: AsRef<str>>(
    out: &mut Out,
    items: impl Iterator<Item = S>,
) -> Result<(), Stop> {
    out("[")?;
    for (i, item) in items.enumerate() {
        if i > 0 {
            out(",")?;
        }
        out(item.as_ref())?;
    }
    out("]")
}

/// The answer of `fold` over `rows` in one go, as JSON. `nodesMissing` is
/// checked and taken off: it says that a whole read was complete.
#[cfg(test)]
pub(crate) fn in_one_slice<F: Fold>(mut fold: F, rows: Rows, churn: Vec<ChurnRow>) -> Value {
    fold.add(Slice {
        from_us: i64::MIN,
        to_us: i64::MAX,
        nodes: vec![rows],
        churn,
    });
    fold.end();
    let write = || {
        let mut text = String::new();
        fold.write(&[], &mut |piece| {
            text.push_str(piece);
            Ok(())
        })
        .expect("written");
        text
    };
    let text = write();
    assert_eq!(text, write(), "the second time it says the same");
    let mut v: Value = serde_json::from_str(&text).expect("an answer is JSON");
    if let Some(o) = v.as_object_mut() {
        assert_eq!(o.remove("nodesMissing"), Some(serde_json::json!([])));
    }
    v
}

/// The most memory a `BTreeMap` of `n` entries takes, without what its keys
/// and values point to: a node has room for 11 entries and holds at least 5.
pub fn tree_bytes<K, V>(n: usize) -> u64 {
    if n == 0 {
        return 0;
    }
    let entry = (std::mem::size_of::<K>() + std::mem::size_of::<V>()) as u64;
    let n = n as u64;
    (n * 9 / 4 + 11) * entry + 8 * n + 128
}

// ---------------------------------------------------------------------------
// Room
// ---------------------------------------------------------------------------

/// What a slice costs in memory for each byte of its text: the text, the rows
/// read from it, the rows being merged and the cells they open are never all
/// there at once, and take a little over three bytes at the worst moment.
const PRICE: u64 = 6;

/// What one read holds of the answers budget.
struct Room {
    budget: ByteBudget,
    permit: Permit,
}

impl Room {
    /// The most one read may hold.
    fn most(budget: &ByteBudget) -> u64 {
        budget.cap_bytes() / 2
    }

    /// The first room of a read, which holds none: it may wait.
    async fn take(budget: &ByteBudget, bytes: u64, wait: Duration) -> Result<Room, Stop> {
        Ok(Room {
            budget: budget.clone(),
            permit: room(budget, bytes, wait).await.map_err(Stop::Failed)?,
        })
    }

    /// Hold at least `bytes`. Never waits: the read holds room already.
    fn cover(&mut self, bytes: u64) -> Result<(), Stop> {
        let held = self.permit.bytes();
        if bytes <= held {
            return Ok(());
        }
        let most = Room::most(&self.budget);
        if bytes > most {
            return Err(Stop::TooLarge { need: bytes });
        }
        // Twice as much as before if it can be had, so that a read that grows
        // slowly does not come back at every slice.
        let want = bytes.max(2 * held).min(most);
        for to in [want, bytes] {
            if let Some(more) = answer_permit::spare(&self.budget, to - held) {
                self.permit.absorb(more);
                return Ok(());
            }
        }
        Err(Stop::Again { want })
    }
}

/// Room for `bytes` of a dashboard read that holds none yet, after `wait` at
/// the latest.
pub async fn room(budget: &ByteBudget, bytes: u64, wait: Duration) -> Result<Permit, RsmError> {
    if bytes > Room::most(budget) {
        return Err(too_large(budget, bytes));
    }
    answer_permit::spare_within(budget, bytes, wait).await
}

/// Room for `bytes` more of a read that holds `held`, here or on the node that
/// asks for it: at once, or not at all. A small answer needs none.
pub fn more_room(budget: &ByteBudget, held: u64, bytes: u64) -> Result<Option<Permit>, RsmError> {
    let need = held.saturating_add(bytes);
    if need > Room::most(budget) {
        return Err(too_large(budget, need));
    }
    if bytes < pop_stream::FREE_BYTES as u64 {
        return Ok(None);
    }
    answer_permit::spare_within_blocking(budget, bytes, Duration::ZERO).map(Some)
}

fn megabytes_up(bytes: u64) -> String {
    tenths(bytes.saturating_mul(10).div_ceil(1 << 20))
}

fn megabytes_down(bytes: u64) -> String {
    tenths(bytes.saturating_mul(10) >> 20)
}

fn tenths(n: u64) -> String {
    format!("{}.{}", n / 10, n % 10)
}

fn too_large(budget: &ByteBudget, need: u64) -> RsmError {
    RsmError::Rejected {
        code: "read_too_large".into(),
        message: format!(
            "this read needs at least {} MB on this node, and one read may hold {} MB: ask for a \
             shorter time or for one queue, or raise QUEEN_ANSWER_BUDGET_MB",
            megabytes_up(need),
            megabytes_down(Room::most(budget))
        ),
    }
}

// ---------------------------------------------------------------------------
// The read
// ---------------------------------------------------------------------------

/// A node of the sub-cluster.
#[derive(Clone, Debug)]
pub struct Node {
    pub id: u64,
    /// `None`: this node.
    pub addr: Option<String>,
}

/// What a node gave of one slice.
pub enum NodeAnswer {
    /// This node, from its own store ([`own_rows`]).
    Own { rows: Rows, churn: Vec<ChurnRow> },
    /// A peer: the text of its [`Rows`].
    Text(Bytes),
    /// It would be this many bytes, more than the ask allows.
    TooLarge(u64),
}

/// The nodes a read asks.
pub trait Nodes: Sync {
    /// This node, then its peers in the order of their ids.
    fn members(&self) -> Vec<Node>;

    fn ask(
        &self,
        node: &Node,
        ask: &Ask,
    ) -> impl Future<Output = Result<NodeAnswer, String>> + Send;

    /// `node` did not answer, and its rows will not be in this read.
    fn missed(&self, node: u64, error: &str);
}

/// One read: what to ask for, and what it may take.
pub struct Plan {
    /// The whole window. `totals` go to the first slice only, `points` to the
    /// slices of whole buckets.
    pub ask: Ask,
    pub bucket_minutes: i64,
    pub budget: ByteBudget,
    /// What the view loads before the first slice (the queue list): paid
    /// before it does.
    pub at_first: u64,
    /// How long the read may wait for room while it holds none.
    pub wait: Duration,
    /// Past it the read answers a timeout.
    pub end: Instant,
    /// The length of the first slice.
    pub first_us: i64,
    /// The most bytes one node may send of one slice. It grows when a single
    /// minute has more.
    pub most: u64,
    /// How often the text is in memory until it is sent, and paid for: a part
    /// of a list is copied once more, into the answer to the node that asked
    /// for it or into the whole list.
    pub copies: u64,
}

/// An hour: what the default window of every view asked of a node in one go
/// before the window was read in slices.
pub const FIRST_SLICE_US: i64 = 60 * US_PER_MIN;

/// [`Plan::most`] for a budget that can hand out `room` bytes now, in a
/// sub-cluster of `nodes`: a slice of them all takes a few hundredths of it.
pub fn most_per_node(room: u64, nodes: usize) -> u64 {
    (room / (64 * nodes as u64).max(512)).clamp(16 << 10, 1 << 20)
}

/// What a read did, for its log line and the tests.
#[derive(Clone, Copy, Debug, Default)]
pub struct ReadStats {
    pub slices: u32,
    pub restarts: u32,
    /// The longest text one node gave.
    pub largest_answer: u64,
    /// The most the read held of the budget.
    pub most_paid: u64,
    /// What the sums took at the end.
    pub sums: u64,
}

/// A finished read.
pub struct Read {
    pub text: String,
    /// Pays for `text`.
    pub permit: Permit,
    /// The nodes whose rows are not in it, in the order of their ids.
    pub missing: Vec<u64>,
    pub stats: ReadStats,
}

/// Read the window of `plan` into the sums that `make` begins, and write them.
/// `make` is asked again when the read starts over.
pub async fn read_in_slices<N, F, M, Fut>(nodes: &N, plan: &Plan, make: M) -> Result<Read, RsmError>
where
    N: Nodes,
    F: Fold,
    M: Fn() -> Fut,
    Fut: Future<Output = Result<F, RsmError>>,
{
    let mut stats = ReadStats::default();
    let mut lost: Vec<u64> = Vec::new();
    let mut want = 0u64;
    loop {
        match read_once(nodes, plan, &make, want, &mut lost, &mut stats).await {
            Ok((text, permit, missing)) => {
                tracing::debug!(
                    target: "rsm",
                    slices = stats.slices,
                    restarts = stats.restarts,
                    largest_answer = stats.largest_answer,
                    most_paid = stats.most_paid,
                    sums = stats.sums,
                    missing = ?missing,
                    "dashboard read"
                );
                return Ok(Read {
                    text,
                    permit,
                    missing,
                    stats,
                });
            }
            // All it held is given back here. Every turn asks for more room or
            // for fewer nodes, and `plan.end` ends them all.
            Err(Stop::Again { want: more }) => {
                want = more;
                stats.restarts += 1;
            }
            Err(Stop::TooLarge { need }) => return Err(too_large(&plan.budget, need)),
            Err(Stop::Failed(e)) => return Err(e),
        }
    }
}

/// The window once, from its beginning to its end. `lost`: the nodes that did
/// not answer, this time or before.
async fn read_once<N, F, M, Fut>(
    nodes: &N,
    plan: &Plan,
    make: &M,
    want: u64,
    lost: &mut Vec<u64>,
    stats: &mut ReadStats,
) -> Result<(String, Permit, Vec<u64>), Stop>
where
    N: Nodes,
    F: Fold,
    M: Fn() -> Fut,
    Fut: Future<Output = Result<F, RsmError>>,
{
    let (from, to) = (plan.ask.from_us, plan.ask.to_us);
    let members = nodes.members();
    // A window that is empty asks nobody.
    let mut asked: Vec<Node> = members
        .iter()
        .filter(|m| from < to && !lost.contains(&m.id))
        .cloned()
        .collect();
    let price = |nodes: usize, most: u64| PRICE.saturating_mul(most).saturating_mul(nodes as u64);
    let mut most = plan.most;
    let left = plan.end.saturating_duration_since(Instant::now());
    let mut room = Room::take(
        &plan.budget,
        want.max(price(asked.len(), most) + plan.at_first),
        plan.wait.min(left),
    )
    .await?;
    stats.most_paid = stats.most_paid.max(room.permit.bytes());
    let mut fold = make().await.map_err(Stop::Failed)?;
    let mut len = plan.first_us;
    let mut lo = from;
    while lo < to {
        in_time(plan)?;
        let first = lo == from;
        let (hi, whole) = cut(lo, to, len, plan.bucket_minutes, first);
        room.cover(price(asked.len(), most).saturating_add(2 * fold.held()))?;
        stats.most_paid = stats.most_paid.max(room.permit.bytes());
        let ask = Ask {
            from_us: lo,
            to_us: hi,
            totals: plan.ask.totals && first,
            points: plan.ask.points.clone().filter(|_| whole),
            max_bytes: Some(most),
            ..plan.ask.clone()
        };
        let began = Instant::now();
        let got = tokio::time::timeout_at(
            plan.end.into(),
            futures_util::future::join_all(asked.iter().map(|m| nodes.ask(m, &ask))),
        )
        .await
        .map_err(|_| Stop::Failed(RsmError::Timeout))?;

        let mut answers = Vec::with_capacity(got.len());
        let mut gone: Vec<(u64, String)> = Vec::new();
        for (node, answer) in asked.iter().zip(got) {
            match answer {
                Ok(a) => answers.push((node.id, a)),
                // This node's own store: there is no reading on without it.
                Err(e) if node.addr.is_none() => {
                    return Err(Stop::Failed(RsmError::Internal(format!(
                        "dashboard rows: {e}"
                    ))))
                }
                Err(e) => gone.push((node.id, e)),
            }
        }
        let mut over = answers
            .iter()
            .filter_map(|(_, a)| match a {
                NodeAnswer::TooLarge(bytes) => Some(*bytes),
                _ => None,
            })
            .max();
        let mut largest = 0;
        if over.is_none() && (first || gone.is_empty()) {
            let added = blocking(move || add(fold, room, answers, &ask, first)).await?;
            (fold, room) = (added.fold, added.room);
            over = added.over;
            largest = added.largest;
            gone.extend(added.unreadable);
        }
        if !gone.is_empty() {
            for (id, error) in &gone {
                nodes.missed(*id, error);
                lost.push(*id);
            }
            // The slices before this one hold rows of theirs: an answer has a
            // node's rows for the whole window, or not at all.
            if !first {
                return Err(Stop::Again {
                    want: room.permit.bytes(),
                });
            }
            asked.retain(|m| !lost.contains(&m.id));
        }
        let took = hi - lo;
        if let Some(bytes) = over {
            if took > US_PER_MIN {
                len = shorter(took, most, bytes);
            } else {
                most = most.max(bytes).saturating_mul(9) / 8;
            }
            continue;
        }
        stats.slices += 1;
        stats.largest_answer = stats.largest_answer.max(largest);
        if largest <= most / 2 && began.elapsed() < QUICK {
            len = len.max(took.saturating_mul(2));
        }
        lo = hi;
    }
    in_time(plan)?;
    let missing: Vec<u64> = members
        .iter()
        .map(|m| m.id)
        .filter(|id| lost.contains(id))
        .collect();
    let copies = plan.copies;
    let (text, mut permit, sums) = blocking({
        let missing = missing.clone();
        move || finish(fold, room, &missing, copies)
    })
    .await??;
    stats.sums = sums;
    stats.most_paid = stats.most_paid.max(permit.bytes());
    permit.shrink_to(text.capacity().saturating_mul(copies as usize));
    Ok((text, permit, missing))
}

/// A slice that was asked for and added in less than this may be followed by
/// a longer one.
const QUICK: Duration = Duration::from_millis(250);

fn in_time(plan: &Plan) -> Result<(), Stop> {
    if Instant::now() < plan.end {
        Ok(())
    } else {
        Err(Stop::Failed(RsmError::Timeout))
    }
}

/// `f` on the blocking pool. What it was given (the sums, the room) goes with
/// it: a caller that leaves in the middle frees both when `f` ends.
async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> Result<T, Stop> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| Stop::Failed(RsmError::Internal(format!("dashboard read: {e}"))))
}

struct Added<F> {
    fold: F,
    room: Room,
    /// The longest text of a node.
    largest: u64,
    /// A node said its rows are too large, this many bytes: nothing was added.
    over: Option<u64>,
    /// The nodes whose text is not what it should be. Unless this is the
    /// first slice, nothing was added.
    unreadable: Vec<(u64, String)>,
}

/// Read what the nodes sent of one slice, a text at a time, and add it.
fn add<F: Fold>(
    mut fold: F,
    room: Room,
    answers: Vec<(u64, NodeAnswer)>,
    ask: &Ask,
    first: bool,
) -> Added<F> {
    let mut nodes = Vec::with_capacity(answers.len());
    let mut own_churn = Vec::new();
    let mut largest = 0u64;
    let mut over = None;
    let mut unreadable = Vec::new();
    for (id, answer) in answers {
        match answer {
            NodeAnswer::Own { rows, churn } => {
                let churn_cost: u64 = churn.iter().map(ChurnRow::text_cost).sum();
                largest = largest.max(rows.text_cost() + churn_cost);
                nodes.push(rows);
                own_churn = churn;
            }
            NodeAnswer::Text(text) => {
                largest = largest.max(text.len() as u64);
                match serde_json::from_slice::<Rows>(&text) {
                    Ok(rows) if rows.too_large.is_some() => over = over.max(rows.too_large),
                    Ok(mut rows) => {
                        rows.keep(ask);
                        nodes.push(rows);
                    }
                    Err(e) => unreadable.push((id, e.to_string())),
                }
            }
            NodeAnswer::TooLarge(bytes) => over = over.max(Some(bytes)),
        }
    }
    if over.is_none() && (first || unreadable.is_empty()) {
        fold.add(Slice {
            from_us: ask.from_us,
            to_us: ask.to_us,
            nodes,
            churn: own_churn,
        });
    }
    Added {
        fold,
        room,
        largest,
        over,
        unreadable,
    }
}

/// Write the answer: counted first, so that its text is paid for before it is
/// made and is one string of its own size. With the text go all the room the
/// read had, and what the sums took: they are gone before the text is copied.
fn finish<F: Fold>(
    mut fold: F,
    mut room: Room,
    missing: &[u64],
    copies: u64,
) -> Result<(String, Permit, u64), Stop> {
    fold.end();
    let held = fold.held();
    let most = Room::most(&room.budget);
    let mut len = 0u64;
    fold.write(missing, &mut |piece| {
        len += piece.len() as u64;
        // No further than one read may go.
        if held + len > most {
            return Err(Stop::TooLarge { need: held + len });
        }
        Ok(())
    })?;
    room.cover((held + len).max(copies * len))?;
    let mut text = String::with_capacity(usize::try_from(len).unwrap_or(0));
    fold.write(missing, &mut |piece| {
        text.push_str(piece);
        Ok(())
    })?;
    Ok((text, room.permit, held))
}

/// The end of the slice that begins at `lo`: about `len` later, at the last
/// bucket that ends by then; when that is none, at a whole minute and never
/// past the end of the bucket. `first`: `lo` is the beginning of the window,
/// where the first bucket begins too, whatever the minute. With it, whether the
/// slice is of whole buckets: all that the window has of each bucket in it.
fn cut(lo: i64, to: i64, len: i64, bucket_minutes: i64, first: bool) -> (i64, bool) {
    let target = lo.saturating_add(len);
    let bucket = bucket_start(lo, bucket_minutes);
    let (last, minute) = if target < to {
        let last = bucket_start(target, bucket_minutes);
        (last, trunc_us(target, US_PER_MIN))
    } else {
        (to, to)
    };
    if (first || bucket == lo) && last > lo {
        return (last, true);
    }
    let bucket_end = bucket + bucket_minutes.clamp(1, 60) * US_PER_MIN;
    (minute.min(bucket_end), false)
}

/// The next length to try when a node had `bytes` in `took` and may send
/// `most`: what should fit with a quarter to spare, and at most half.
fn shorter(took: i64, most: u64, bytes: u64) -> i64 {
    let fits = i128::from(took) * i128::from(most) / i128::from(bytes.max(1)) * 3 / 4;
    i64::try_from(fits)
        .unwrap_or(i64::MAX)
        .min(took / 2)
        .max(US_PER_MIN)
}

#[cfg(test)]
mod tests {
    use std::future::ready;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    use serde_json::{json, Map};

    use super::*;
    use crate::rsm::dashboard::model::{iso_us, parse_ts_us, US_PER_SEC};
    use crate::rsm::dashboard::node_views::{
        StatusFilters, StatusFold, StatusQueue, StatusState, SystemMetricsFold, WorkerMetricsFold,
    };
    use crate::rsm::dashboard::queue_views::{
        Catalog, ParkedFold, QueueFilters, QueueLagFold, QueueMeta, QueueNow, QueueOpsFold,
        WorkloadFilters, WorkloadFold,
    };
    use crate::rsm::dashboard::store::{Flush, Retention};

    const HOUR: i64 = 60 * US_PER_MIN;
    const DAY: i64 = 24 * HOUR;

    /// The end of every window here.
    fn now() -> i64 {
        parse_ts_us("2026-12-28T12:34:56.789Z").expect("a time")
    }

    /// A small xorshift: the same rows for the same seed.
    struct Rng(u64);

    impl Rng {
        fn new(seed: u64) -> Rng {
            Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
        }

        fn below(&mut self, n: i64) -> i64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            ((x.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 1) % n.max(1) as u64) as i64
        }

        fn chance(&mut self, pct: i64) -> bool {
            self.below(100) < pct
        }

        fn of<T: Clone>(&mut self, all: &[T]) -> T {
            all[self.below(all.len() as i64) as usize].clone()
        }
    }

    /// A directory of the calling test's own, gone when it ends.
    struct Dir(PathBuf);

    impl Dir {
        fn new() -> Dir {
            static SEQ: AtomicU64 = AtomicU64::new(0);
            let d = std::env::temp_dir().join(format!(
                "queen-gather-{}-{}",
                std::process::id(),
                SEQ.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = std::fs::remove_dir_all(&d);
            std::fs::create_dir_all(&d).expect("a directory");
            Dir(d)
        }

        /// A store that drops nothing: the rows here have times of their own.
        fn store(&self, name: &str) -> Arc<DashStore> {
            let keep = Retention {
                node_us: 100 * 366 * DAY,
                queue_us: 100 * 366 * DAY,
                max_queue_rows: usize::MAX,
            };
            let path = self.0.join(name).join("dash.db");
            Arc::new(DashStore::open(path, keep).expect("a store"))
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// The nodes of a sub-cluster, each over a real store; node 1 is the one
    /// that reads.
    struct Fake {
        stores: Vec<Arc<DashStore>>,
        churn: Option<Arc<LocalMetrics>>,
        /// These answer as 2.12 does: they read three keys of the body and
        /// send every kind of row of every tenant.
        older: Vec<u64>,
        /// This node answers so many times, then never again.
        stops: Option<(u64, usize)>,
        /// It does answer then, but no rows.
        garbles: bool,
        /// Every ask, and the length of what was sent back.
        said: Mutex<Vec<(u64, Ask, u64)>>,
        missed: Mutex<Vec<u64>>,
        /// Called before each answer of this node's own store.
        before: Box<dyn Fn(usize) + Send + Sync>,
    }

    impl Fake {
        fn new(stores: Vec<Arc<DashStore>>, churn: Option<Arc<LocalMetrics>>) -> Fake {
            Fake {
                stores,
                churn,
                older: Vec::new(),
                stops: None,
                garbles: false,
                said: Mutex::new(Vec::new()),
                missed: Mutex::new(Vec::new()),
                before: Box::new(|_| {}),
            }
        }

        fn asks_of(&self, id: u64) -> Vec<(Ask, u64)> {
            let said = self.said.lock().expect("said");
            said.iter()
                .filter(|(n, _, _)| *n == id)
                .map(|(_, ask, len)| (ask.clone(), *len))
                .collect()
        }
    }

    impl Nodes for Fake {
        fn members(&self) -> Vec<Node> {
            (1..=self.stores.len() as u64)
                .map(|id| Node {
                    id,
                    addr: (id > 1).then(|| format!("n{id}")),
                })
                .collect()
        }

        async fn ask(&self, node: &Node, ask: &Ask) -> Result<NodeAnswer, String> {
            let store = &self.stores[node.id as usize - 1];
            let asked = self.asks_of(node.id).len();
            let said = |len: u64| {
                let mut all = self.said.lock().expect("said");
                all.push((node.id, ask.clone(), len));
            };
            if self.stops == Some((node.id, asked)) {
                return match self.garbles {
                    true => Ok(NodeAnswer::Text(Bytes::from_static(b"{\"worker\":7}"))),
                    false => Err("no answer".into()),
                };
            }
            if node.addr.is_none() {
                (self.before)(asked);
                said(0);
                let churn = self.churn.as_deref().filter(|_| ask.wants("queue"));
                return Ok(own_rows(Some(store), churn, ask));
            }
            let body = serde_json::to_vec(ask).expect("an ask");
            let text = if self.older.contains(&node.id) {
                let body: Value = serde_json::from_slice(&body).expect("json");
                let of = |k: &str| body.get(k).and_then(Value::as_i64);
                let old = Ask {
                    totals: body.get("totals").and_then(Value::as_bool) == Some(true),
                    ..Ask::all(of("fromUs").unwrap_or(0), of("toUs").unwrap_or(i64::MAX))
                };
                Bytes::from(serde_json::to_vec(&store.rows(&old)).expect("rows"))
            } else {
                let ask = serde_json::from_slice(&body).expect("an ask");
                local_answer(
                    Some(store),
                    &ByteBudget::new("peer", 1),
                    &ask,
                    Duration::ZERO,
                )?
            };
            let (len, most) = (text.len() as u64, ask.max_bytes.expect("a limit"));
            said(len);
            // As `NodeReplicator::call_peer_max` does with the length it declares.
            Ok(if len > most {
                NodeAnswer::TooLarge(len)
            } else {
                NodeAnswer::Text(text)
            })
        }

        fn missed(&self, node: u64, _error: &str) {
            self.missed.lock().expect("missed").push(node);
        }
    }

    /// How a window is read.
    #[derive(Clone)]
    struct Terms {
        budget: ByteBudget,
        first_us: i64,
        most: u64,
        wait: Duration,
        time: Duration,
    }

    impl Terms {
        /// The whole window in one slice, whatever is in it.
        fn whole() -> Terms {
            Terms {
                budget: ByteBudget::new("whole", 4 << 30),
                first_us: i64::MAX,
                most: 64 << 20,
                wait: Duration::ZERO,
                time: Duration::from_secs(120),
            }
        }

        fn slices(first_us: i64, most: u64) -> Terms {
            Terms {
                first_us,
                most,
                ..Terms::whole()
            }
        }

        fn plan(&self, ask: Ask, span: Span) -> Plan {
            Plan {
                ask,
                bucket_minutes: span.bucket_minutes,
                budget: self.budget.clone(),
                at_first: 0,
                wait: self.wait,
                end: Instant::now() + self.time,
                copies: 1,
                first_us: self.first_us,
                most: self.most,
            }
        }
    }

    const VIEWS: [&str; 10] = [
        "system-metrics",
        "worker-metrics",
        "status",
        "status of a queue",
        "status of a namespace",
        "queue-ops",
        "queue-ops of a queue",
        "workload",
        "queue-lag",
        "parked",
    ];

    fn queue_list() -> Vec<QueueNow> {
        let queue = |i: i64| QueueNow {
            meta: QueueMeta {
                name: format!("q{i}"),
                namespace: (i % 3 != 0).then(|| format!("ns{}", i % 2)),
                task: (i % 2 == 0).then(|| "task".to_string()),
                // One was made again in the middle of the rows of its name.
                created_us: if i == 3 { now() - 90 * US_PER_MIN } else { 0 },
            },
            pending: 10 * i,
            processing: i,
            partitions: 1 + i,
            groups: i % 3,
            ..Default::default()
        };
        (0..6).map(queue).collect()
    }

    fn status_state() -> StatusState {
        let queues = queue_list().into_iter().map(|q| StatusQueue {
            id: format!("id-{}", q.meta.name),
            tenant: "t1".into(),
            name: q.meta.name,
            namespace: q.meta.namespace,
            task: q.meta.task,
            total_messages: 100 + q.pending,
            pending_messages: q.pending,
            processing_messages: q.processing,
            ..Default::default()
        });
        StatusState {
            queues: queues.collect(),
            ..Default::default()
        }
    }

    /// One view over `nodes`, asking for what its route asks for.
    async fn read(
        view: &str,
        nodes: &Fake,
        window: &Map<String, Value>,
        terms: &Terms,
    ) -> Result<Read, RsmError> {
        let with = |k: &str, v: &str| {
            let mut f = window.clone();
            f.insert(k.into(), Value::from(v));
            f
        };
        let of = |kinds: &[&str], span: Span, queue: Option<&str>| Ask {
            tenant: Some("t1".into()),
            queue: queue.map(str::to_string),
            ..Ask::of(kinds, span.from_us, span.to_us)
        };
        let catalog = || Catalog::new(queue_list());
        match view {
            "system-metrics" | "system-metrics of rows" => {
                let fold = SystemMetricsFold::new(window, now()).expect("filters");
                let ask = Ask {
                    points: (view == "system-metrics").then(|| fold.points()),
                    ..of(&["system"], fold.span(), None)
                };
                let plan = terms.plan(ask, fold.span());
                read_in_slices(nodes, &plan, || ready(Ok(fold.clone()))).await
            }
            "worker-metrics" => {
                let fold = WorkerMetricsFold::new(window, now()).expect("filters");
                let ask = Ask {
                    totals: true,
                    tenant: None,
                    ..of(&["worker", "queue"], fold.span(), None)
                };
                let plan = terms.plan(ask, fold.span());
                read_in_slices(nodes, &plan, || ready(Ok(fold.clone()))).await
            }
            "status" | "status of a queue" | "status of a namespace" => {
                let f = match view {
                    "status" => window.clone(),
                    "status of a queue" => with("queue", "q3"),
                    _ => with("namespace", "ns1"),
                };
                let f = StatusFilters::of(&f, now()).expect("filters");
                let kinds: &[&str] = if f.of_queues() {
                    &["worker", "system", "queue"]
                } else {
                    &["worker", "system"]
                };
                let ask = Ask {
                    totals: true,
                    ..of(kinds, f.span(), f.queue())
                };
                let plan = terms.plan(ask, f.span());
                let make = || ready(Ok(StatusFold::new(f.clone(), status_state())));
                read_in_slices(nodes, &plan, make).await
            }
            "queue-ops" | "queue-ops of a queue" => {
                let f = match view {
                    "queue-ops" => window.clone(),
                    _ => with("queue", "q3"),
                };
                let f = QueueFilters::of(&f, now()).expect("filters");
                let ask = of(&["queue", "backlog"], f.span(), f.queue());
                let make = || ready(Ok(QueueOpsFold::new(f.clone(), catalog())));
                read_in_slices(nodes, &terms.plan(ask, f.span()), make).await
            }
            "workload" => {
                let f = WorkloadFilters::of(&with("groupBy", "queue"), now()).expect("filters");
                let ask = of(&["queue"], f.span(), None);
                let make = || ready(Ok(WorkloadFold::new(f.clone(), catalog())));
                read_in_slices(nodes, &terms.plan(ask, f.span()), make).await
            }
            "queue-lag" => {
                let f = QueueFilters::of_lag(window, now()).expect("filters");
                let ask = of(&["queue"], f.span(), None);
                let make = || ready(Ok(QueueLagFold::new(f.clone(), catalog())));
                read_in_slices(nodes, &terms.plan(ask, f.span()), make).await
            }
            "parked" => {
                let f = QueueFilters::of(window, now()).expect("filters");
                let ask = of(&["parked"], f.span(), None);
                let make = || ready(Ok(ParkedFold::new(f.clone())));
                read_in_slices(nodes, &terms.plan(ask, f.span()), make).await
            }
            other => panic!("no view {other}"),
        }
    }

    fn window(from_us: i64, to_us: i64) -> Map<String, Value> {
        let mut f = Map::new();
        f.insert("from".into(), Value::from(iso_us(from_us)));
        f.insert("to".into(), Value::from(iso_us(to_us)));
        f
    }

    /// Two texts are the same, or the place where they part.
    fn same(got: &str, want: &str, what: &str) {
        if got == want {
            return;
        }
        let at = got
            .bytes()
            .zip(want.bytes())
            .position(|(a, b)| a != b)
            .unwrap_or(got.len().min(want.len()));
        let near = |s: &str| {
            let b = s.as_bytes();
            let piece = &b[at.saturating_sub(300).min(b.len())..(at + 200).min(b.len())];
            String::from_utf8_lossy(piece).into_owned()
        };
        panic!("{what}\n got: ..{}..\nwant: ..{}..", near(got), near(want));
    }

    fn gauge(rng: &mut Rng) -> Value {
        let v = rng.below(1_000_000) as f64 / 7.0;
        json!({"avg": v, "min": v / 3.0, "max": v * 1.7, "last": v / 1.3})
    }

    /// The rows of one node over eight days: a flush a minute in the last
    /// hours, fewer before, some minutes missing, some restarts, two rows in
    /// one second and a while with a flush every second.
    fn node_rows(rng: &mut Rng, host: &str) -> Flush {
        let mut f = Flush::default();
        let mut pid = 100;
        let mut at = now() - 8 * DAY - 2 * HOUR;
        while at <= now() + 2 * US_PER_MIN {
            let twice = 1 + i64::from(rng.chance(4));
            for _ in 0..twice {
                pid += i32::from(rng.chance(5));
                f.worker.push(WorkerRow {
                    at_us: trunc_us(at, US_PER_SEC),
                    hostname: host.into(),
                    pid,
                    push_requests: rng.below(50),
                    push_messages: rng.below(5_000),
                    pop_requests: rng.below(50),
                    pop_messages: rng.below(5_000),
                    ack_requests: rng.below(50),
                    ack_messages: rng.below(5_000),
                    ack_success: rng.below(5_000),
                    ack_failed: rng.below(5),
                    transactions: rng.below(9),
                    dlq: rng.below(3),
                    db_errors: rng.below(2),
                    avg_event_loop_lag_ms: rng.below(30) as i32,
                    max_event_loop_lag_ms: rng.below(300) as i32,
                    avg_lag_ms: rng.below(900),
                    max_lag_ms: rng.below(9_000),
                    lag_count: rng.below(5_000),
                    worker_id: 0,
                });
                let metrics = json!({
                    "cpu": {"user_us": gauge(rng), "system_us": gauge(rng)},
                    "memory": {"rss_bytes": gauge(rng)},
                    "raft": {"inflight": gauge(rng)},
                });
                f.system.push(SystemRow {
                    at_us: trunc_us(at, US_PER_SEC),
                    hostname: host.into(),
                    port: 6632,
                    worker_id: "worker-0".into(),
                    sample_count: rng.of(&[1, 13, 60]),
                    metrics_json: metrics.to_string(),
                });
            }
            let ago = now() - at;
            at += if ago > 3 * HOUR {
                (1 + rng.below(40)) * US_PER_MIN
            } else if (2 * HOUR..2 * HOUR + 70 * US_PER_SEC).contains(&ago) {
                US_PER_SEC
            } else {
                (1 + i64::from(rng.chance(10))) * US_PER_MIN + rng.below(3) * US_PER_SEC
            };
        }
        f
    }

    /// The rows of one node's queues, of two tenants: some of a queue that is
    /// gone, some without a pop, some minutes with a reading of the backlog.
    fn queue_rows(rng: &mut Rng, host: &str) -> Flush {
        let mut f = Flush::default();
        let mut at = trunc_us(now() - 8 * DAY - HOUR, US_PER_MIN);
        while at <= now() + US_PER_MIN {
            for tenant in ["t1", "t2"] {
                for queue in ["q0", "q1", "q2", "q3", "q4", "gone"] {
                    if !rng.chance(60) {
                        continue;
                    }
                    let pops = rng.of(&[0, 1, 7, 900]);
                    f.queue.push(QueueRow {
                        bucket_us: at,
                        tenant: tenant.into(),
                        queue: queue.into(),
                        pop_messages: pops,
                        push_requests: rng.below(9),
                        push_messages: rng.below(900),
                        pop_empty: rng.below(9),
                        transactions: rng.below(3),
                        ack_requests: rng.below(9),
                        ack_success: rng.below(900),
                        ack_failed: rng.below(4),
                        avg_lag_ms: rng.below(700),
                        max_lag_ms: rng.below(7_000),
                        lag_count: pops,
                        parked_count: rng.below(20) as i32,
                        conflated: 0,
                        fetch_messages: rng.of(&[0, 0, 40]),
                    });
                    f.parked.push(ParkedRow {
                        bucket_us: at,
                        tenant: tenant.into(),
                        queue: queue.into(),
                        hostname: host.into(),
                        worker_id: 0,
                        parked_count: rng.below(20) as i32,
                    });
                }
                if rng.chance(50) {
                    let at_us = at + rng.below(60) * US_PER_SEC;
                    for queue in ["", "q1", "q3"] {
                        if queue.is_empty() || rng.chance(70) {
                            f.backlog.push(BacklogRow {
                                bucket_us: at,
                                at_us,
                                tenant: tenant.into(),
                                queue: queue.into(),
                                pending: rng.below(5_000),
                                processing: rng.below(50),
                            });
                        }
                    }
                }
            }
            at += US_PER_MIN
                * if now() - at > 3 * HOUR {
                    1 + rng.below(50)
                } else {
                    1
                };
        }
        f
    }

    /// Put `f` into `store` in two goes, the newer half first: the clock of
    /// that node was set back.
    fn append(store: &DashStore, f: Flush) {
        fn halves<T>(mut v: Vec<T>) -> (Vec<T>, Vec<T>) {
            let newer = v.split_off(v.len() / 2);
            (newer, v)
        }
        let (worker, system) = (halves(f.worker), halves(f.system));
        let (queue, parked) = (halves(f.queue), halves(f.parked));
        let backlog = halves(f.backlog);
        store.append(Flush {
            worker: worker.0,
            system: system.0,
            queue: queue.0,
            parked: parked.0,
            backlog: backlog.0,
        });
        store.append(Flush {
            worker: worker.1,
            system: system.1,
            queue: queue.1,
            parked: parked.1,
            backlog: backlog.1,
        });
    }

    /// Three nodes over a week of rows, and the first one's churn.
    fn three_nodes(dir: &Dir, seed: u64) -> (Vec<Arc<DashStore>>, Arc<LocalMetrics>) {
        let mut rng = Rng::new(seed);
        let stores: Vec<Arc<DashStore>> = (1..=3)
            .map(|i| {
                let host = format!("n{i}");
                let store = dir.store(&format!("{seed}-{host}"));
                append(&store, node_rows(&mut rng, &host));
                append(&store, queue_rows(&mut rng, &host));
                store
            })
            .collect();
        let path = dir.0.join(format!("{seed}-local.db"));
        let churn = crate::rsm::local_metrics::open(path).expect("local.db");
        let mut at = now() - 20 * HOUR;
        while at < now() {
            let queue = rng.of(&["q0", "q3", "q5", "gone"]);
            let tenant = rng.of(&["t1", "t2"]);
            churn.record_churn(at, tenant, queue, rng.below(9), rng.below(4));
            at += (1 + rng.below(20)) * US_PER_MIN;
        }
        (stores, churn)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn every_view_says_the_same_whatever_the_slices() {
        let dir = Dir::new();
        let mut rng = Rng::new(7);
        let windows = [
            (now() - 15 * US_PER_MIN, now()),
            (now() - HOUR, now()),
            // From the middle of a minute, and one that ended a while ago.
            (now() - 61 * US_PER_MIN - 17_500_000, now()),
            (now() - 9 * HOUR, now() - 3 * HOUR),
            (now() - DAY, now()),
            (now() - 7 * DAY, now()),
            (now() - 8 * DAY, now()),
        ];
        for seed in 1..=2 {
            let (stores, churn) = three_nodes(&dir, seed);
            // Each node its own rows, and then all of them the same ones, as
            // the nodes of one process have.
            for stores in [stores.clone(), vec![stores[0].clone(); 3]] {
                for (from, to) in windows {
                    let window = window(from, to);
                    for view in VIEWS {
                        let mut nodes = Fake::new(stores.clone(), Some(churn.clone()));
                        let terms = Terms::whole();
                        let whole = read(view, &nodes, &window, &terms)
                            .await
                            .unwrap_or_else(|e| panic!("{view}: {e}"));
                        assert_eq!(whole.stats.slices, 1, "{view}: one slice");
                        if view == "system-metrics" {
                            let rows = read("system-metrics of rows", &nodes, &window, &terms);
                            let rows = rows.await.expect("the rows themselves");
                            same(&whole.text, &rows.text, "points, and the rows themselves");
                        }
                        for _ in 0..2 {
                            let first = rng.of(&[1, 7, 61, 300, 4_000]) * US_PER_MIN;
                            let most = 6_000 + rng.below(150_000) as u64;
                            nodes.older = (2..=3).filter(|_| rng.chance(30)).collect();
                            let terms = Terms::slices(first, most);
                            let got = read(view, &nodes, &window, &terms)
                                .await
                                .unwrap_or_else(|e| panic!("{view}: {e}"));
                            let what = format!(
                                "{view} of seed {seed}, {} min, first {} min, {most} bytes, \
                                 older {:?}: {:?}",
                                (to - from) / US_PER_MIN,
                                first / US_PER_MIN,
                                nodes.older,
                                got.stats
                            );
                            same(&got.text, &whole.text, &what);
                            assert!(got.permit.bytes() >= got.text.len() as u64, "{what}");
                        }
                    }
                }
            }
        }
    }

    /// A mean of floats depends on the order they are added in. The status
    /// adds the samples of a bucket node by node, as it did when it had them
    /// all at once, however the slices bring them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_mean_has_the_same_last_digit_whatever_the_slices() {
        let dir = Dir::new();
        let begin = trunc_us(now(), HOUR) - DAY;
        let node = |name: &str, users: [f64; 2]| {
            let store = dir.store(name);
            let row = |minute: usize| SystemRow {
                hostname: name.into(),
                ..sample(begin + minute as i64 * US_PER_MIN, users[minute])
            };
            store.append(Flush {
                worker: vec![WorkerRow {
                    at_us: begin,
                    hostname: name.into(),
                    ..Default::default()
                }],
                system: vec![row(0), row(1)],
                ..Default::default()
            });
            store
        };
        // Their mean is 0.095. It comes out as 0.09 when they are added in this
        // order, and as 0.1 when they are added minute by minute.
        let stores = vec![node("n1", [1.0, 2.0]), node("n2", [30.0, 5.0])];
        let nodes = Fake::new(stores, None);
        let window = window(begin, begin + DAY);
        for terms in [Terms::whole(), Terms::slices(US_PER_MIN, 16 << 10)] {
            let got = read("status", &nodes, &window, &terms).await;
            let got = got.expect("a read");
            let v: Value = serde_json::from_str(&got.text).expect("json");
            let user = &v["throughput"][0]["queenCpuUserPct"];
            assert_eq!(*user, 0.09, "{:?}", got.stats);
        }
    }

    /// This node's rows and its churn share what one node may give of a slice.
    #[test]
    fn the_rows_and_the_churn_of_this_node_share_one_limit() {
        let dir = Dir::new();
        let store = dir.store("n1");
        let churn = crate::rsm::local_metrics::open(dir.0.join("local.db")).expect("local.db");
        let bucket_us = trunc_us(now() - HOUR, US_PER_MIN);
        let names: Vec<String> = (0..20).map(|i| format!("q{i}")).collect();
        for q in &names {
            churn.record_churn(bucket_us, "t1", q, 1, 0);
        }
        let row = |q: &String| QueueRow {
            bucket_us,
            tenant: "t1".into(),
            queue: q.clone(),
            ..Default::default()
        };
        store.append(Flush {
            queue: names.iter().map(row).collect(),
            ..Default::default()
        });
        let of = |most: u64| {
            let ask = Ask {
                tenant: Some("t1".into()),
                max_bytes: Some(most),
                ..Ask::of(&["queue"], now() - DAY, now())
            };
            own_rows(Some(&store), Some(&churn), &ask)
        };
        let NodeAnswer::Own { rows, churn: came } = of(1 << 20) else {
            panic!("forty rows are too large");
        };
        assert_eq!((rows.queue.len(), came.len()), (20, 20));
        let all = rows.text_cost() + came.iter().map(ChurnRow::text_cost).sum::<u64>();
        assert!(matches!(of(all), NodeAnswer::Own { .. }));
        assert!(matches!(of(all - 1), NodeAnswer::TooLarge(n) if n == all));
    }

    #[test]
    fn a_slice_ends_at_a_bucket_or_at_a_minute() {
        let mut rng = Rng::new(3);
        for _ in 0..20_000 {
            let bucket_minutes = rng.of(&[1, 5, 15, 60, 360]);
            let width = bucket_minutes.min(60) * US_PER_MIN;
            let from = now() - rng.below(9 * DAY);
            let to = from + 1 + rng.below(9 * DAY);
            let first = rng.chance(50);
            let lo = if first {
                from
            } else {
                trunc_us(from, US_PER_MIN) + US_PER_MIN
            };
            if lo >= to {
                continue;
            }
            let len = US_PER_MIN + rng.below(3 * DAY);
            let (hi, whole) = cut(lo, to, len, bucket_minutes, first);
            let what = format!("{lo} + {len} of {to}, {bucket_minutes}, first {first}: {hi}");
            assert!(lo < hi && hi <= to, "it goes on: {what}");
            assert!(hi - lo <= len, "no longer than asked: {what}");
            // All that the window has of a bucket is in one slice, or the slice
            // is inside it. Points are asked for in the first case only.
            let begins = first || lo % width == 0;
            let ends = hi == to || hi % width == 0;
            assert_eq!(whole, begins && ends, "whole buckets: {what}");
            assert!(whole || hi <= lo - lo % width + width, "one bucket: {what}");
            if hi < to {
                assert_eq!(hi % US_PER_MIN, 0, "a whole minute: {what}");
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_older_node_that_sends_everything_is_never_read_past_the_limit() {
        let dir = Dir::new();
        let (stores, churn) = three_nodes(&dir, 5);
        const M: u64 = 64 << 10;
        for (view, window) in [
            ("system-metrics", window(now() - 7 * DAY, now())),
            ("queue-ops", window(now() - DAY, now())),
        ] {
            let mut nodes = Fake::new(stores.clone(), Some(churn.clone()));
            let want = read(view, &nodes, &window, &Terms::whole())
                .await
                .expect("all of this release");
            nodes.older = vec![2];
            nodes.said.lock().expect("said").clear();
            let got = read(view, &nodes, &window, &Terms::slices(FIRST_SLICE_US, M))
                .await
                .expect("one is older");
            same(&got.text, &want.text, view);
            let asks = nodes.asks_of(2);
            assert!(
                asks.iter().any(|(_, len)| *len > M),
                "{view}: it had more than the limit at some point"
            );
            let limit = |ask: &Ask| ask.max_bytes.expect("a limit");
            assert!(asks.iter().all(|(ask, _)| limit(ask) == M), "{view}");
            assert!(got.stats.largest_answer <= M, "{view}: {:?}", got.stats);
            // It never had to read more for one ask than the default view of
            // its own release makes it read.
            let answered = asks.iter().position(|(_, len)| *len <= M);
            for (ask, _) in &asks[..=answered.expect("an answer")] {
                assert!(ask.to_us - ask.from_us <= HOUR, "{view}: {ask:?}");
            }
            // The price of a slice and the sums twice, whatever the nodes had
            // to send; `cover` takes at most twice what it needs.
            let need = PRICE * 3 * M + 2 * got.stats.sums + got.text.len() as u64;
            assert!(got.stats.most_paid <= 2 * need, "{view}: {:?}", got.stats);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_that_stops_answering_in_the_middle_is_left_out_whole() {
        let dir = Dir::new();
        let (stores, churn) = three_nodes(&dir, 6);
        let window = window(now() - DAY, now());
        let terms = Terms::slices(10 * US_PER_MIN, 200 << 10);
        for view in VIEWS {
            let two = Fake::new(stores[..2].to_vec(), Some(churn.clone()));
            let two = read(view, &two, &window, &terms).await.expect("two nodes");
            for (after, garbles) in [(0, false), (3, false), (0, true), (3, true)] {
                let mut nodes = Fake::new(stores.clone(), Some(churn.clone()));
                nodes.stops = Some((3, after));
                nodes.garbles = garbles;
                let got = read(view, &nodes, &window, &terms).await.expect("a read");
                let what = format!("{view}, {after} answers, {garbles}: {:?}", got.stats);
                assert_eq!(got.missing, [3], "{what}");
                assert_eq!(*nodes.missed.lock().expect("missed"), [3], "{what}");
                assert_eq!(got.stats.restarts, u32::from(after > 0), "{what}");
                if view != "queue-lag" {
                    let v: Value = serde_json::from_str(&got.text).expect("json");
                    assert_eq!(v["nodesMissing"], json!([3]), "{what}");
                }
                let got = got
                    .text
                    .replace("\"nodesMissing\":[3]", "\"nodesMissing\":[]");
                same(&got, &two.text, &what);
            }
            // This node's own rows are never missing: that is an error.
            for after in [0, 3] {
                let mut nodes = Fake::new(stores.clone(), Some(churn.clone()));
                nodes.stops = Some((1, after));
                let got = read(view, &nodes, &window, &terms).await;
                assert!(matches!(got, Err(RsmError::Internal(_))), "{view}");
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn reads_at_once_on_a_small_budget_take_turns() {
        let dir = Dir::new();
        let (stores, churn) = three_nodes(&dir, 8);
        let window = window(now() - DAY, now());
        let nodes = Arc::new(Fake::new(stores, Some(churn)));
        let mut terms = Terms::slices(HOUR, 40 << 10);
        let alone = read("queue-ops", &nodes, &window, &terms)
            .await
            .expect("a read");
        // Room for about two of them within the three quarters they may take.
        let one = alone.stats.most_paid;
        terms.budget = ByteBudget::new("small", one * 3);
        terms.wait = Duration::from_secs(60);
        let budget = terms.budget.clone();
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let watcher = std::thread::spawn({
            let (budget, done) = (budget.clone(), done.clone());
            move || {
                let mut most = 0;
                while !done.load(Ordering::Relaxed) {
                    // `spare` takes first and looks then: what it gives back
                    // at once is not held. Three looks do not all meet that.
                    let looks = [0; 3].map(|_| {
                        std::thread::sleep(Duration::from_micros(100));
                        budget.stats().held_bytes
                    });
                    most = looks.into_iter().min().unwrap_or(0).max(most);
                }
                most
            }
        });
        let reads = (0..8).map(|_| {
            let (nodes, window, terms) = (nodes.clone(), window.clone(), terms.clone());
            tokio::spawn(async move { read("queue-ops", &nodes, &window, &terms).await })
        });
        for r in futures_util::future::join_all(reads).await {
            let r = r.expect("no panic").expect("each gets its turn");
            same(&r.text, &alone.text, "a read among eight");
        }
        done.store(true, Ordering::Relaxed);
        let most = watcher.join().expect("the watcher");
        assert!(most >= one / 2, "the reads held room: {most} of {one}");
        let share = budget.stats().room_bytes / 4 * 3;
        assert!(most <= share, "{most} held, and they may take {share}");
        assert_eq!(budget.stats().held_bytes, 0, "all of it is back");
    }

    /// A read that has room asks for more only if it is free, and gives back
    /// all it has when it is not: it holds nothing while it waits.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_read_without_room_in_the_middle_gives_back_all_it_has() {
        let dir = Dir::new();
        let (stores, churn) = three_nodes(&dir, 9);
        let window = window(now() - DAY, now());
        let mut nodes = Fake::new(stores, Some(churn));
        let mut terms = Terms::slices(HOUR, 20 << 10);
        let alone = read("queue-ops", &nodes, &window, &terms)
            .await
            .expect("a read");

        nodes.said.lock().expect("said").clear();
        terms.budget = ByteBudget::new("shared", 16 << 20);
        terms.wait = Duration::from_secs(20);
        let budget = terms.budget.clone();
        // At its third ask another holder has taken all the room that a
        // dashboard read may get. It gives it back only when the read holds
        // nothing any more.
        let other: Arc<Mutex<Option<std::thread::JoinHandle<bool>>>> = Arc::default();
        nodes.before = Box::new({
            let (budget, other) = (budget.clone(), other.clone());
            move |asked| {
                if asked != 2 {
                    return;
                }
                let s = budget.stats();
                let mine = budget
                    .try_acquire((s.room_bytes / 4 * 3 - s.held_bytes) as usize)
                    .expect("free room");
                let budget = budget.clone();
                *other.lock().expect("other") = Some(std::thread::spawn(move || {
                    let until = Instant::now() + Duration::from_secs(10);
                    while budget.stats().held_bytes > mine.bytes() {
                        if Instant::now() > until {
                            return false;
                        }
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    true
                }));
            }
        });
        let got = read("queue-ops", &nodes, &window, &terms)
            .await
            .expect("it starts over");
        let other = other.lock().expect("other").take().expect("a holder");
        assert!(
            other.join().expect("no panic"),
            "the read held room while it waited"
        );
        assert!(got.stats.restarts >= 1, "{:?}", got.stats);
        same(&got.text, &alone.text, "after a new start");
        drop(got);
        assert_eq!(budget.stats().held_bytes, 0);

        // The other one keeps it now. The read waits for all that it was short
        // of before it begins again, and not for less, again and again.
        let kept: Arc<Mutex<Option<Permit>>> = Arc::default();
        nodes.before = Box::new({
            let (budget, kept) = (budget.clone(), kept.clone());
            move |asked| {
                if asked == 2 {
                    let s = budget.stats();
                    let rest = s.room_bytes / 4 * 3 - s.held_bytes;
                    *kept.lock().expect("kept") = budget.try_acquire(rest as usize);
                }
            }
        });
        nodes.said.lock().expect("said").clear();
        terms.wait = Duration::from_millis(200);
        terms.time = Duration::from_secs(10);
        let got = read("queue-ops", &nodes, &window, &terms).await;
        assert!(matches!(got, Err(RsmError::Overloaded { .. })));
        let kept = kept.lock().expect("kept").take().expect("its room");
        assert_eq!(budget.stats().held_bytes, kept.bytes());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_window_of_a_hundred_years_is_read_in_a_few_slices() {
        let dir = Dir::new();
        let mut rng = Rng::new(11);
        let hour = |f: Flush| Flush {
            worker: Vec::new(),
            system: f.system.into_iter().rev().take(60).rev().collect(),
            queue: f.queue.into_iter().rev().take(600).rev().collect(),
            parked: f.parked.into_iter().rev().take(600).rev().collect(),
            backlog: Vec::new(),
        };
        let stores: Vec<Arc<DashStore>> = ["n1", "n2", "n3"]
            .iter()
            .map(|host| {
                let store = dir.store(host);
                store.append(hour(node_rows(&mut rng, host)));
                store.append(hour(queue_rows(&mut rng, host)));
                store
            })
            .collect();
        let year = |y: i64| parse_ts_us(&format!("{y}-01-01T00:00:00Z")).expect("a year");
        let terms = Terms {
            time: Duration::from_secs(20),
            ..Terms::slices(FIRST_SLICE_US, 1 << 20)
        };
        for (view, list) in [
            ("system-metrics", "replicas"),
            ("queue-ops", "series"),
            ("parked", "series"),
        ] {
            let nodes = Fake::new(stores.clone(), None);
            let long = read(view, &nodes, &window(year(1970), year(2100)), &terms)
                .await
                .expect("a hundred years");
            // Wide enough for buckets of the same width.
            let near = window(now() - 8 * DAY, now() + HOUR);
            let near = read(view, &nodes, &near, &terms).await.expect("a week");
            let of = |r: &Read| {
                let v: Value = serde_json::from_str(&r.text).expect("json");
                assert_eq!(v["bucketMinutes"], 360);
                v[list].clone()
            };
            assert!(long.stats.slices <= 40, "{view}: {:?}", long.stats);
            assert_ne!(of(&long), json!([]), "{view}");
            assert_eq!(of(&long), of(&near), "{view}");

            // A window that ends before it begins: nobody has a row of it.
            let nodes = Fake::new(stores.clone(), None);
            let none = read(view, &nodes, &window(now(), now() - DAY), &terms)
                .await
                .expect("an empty answer");
            assert_eq!(none.stats.slices, 0, "{view}");
            assert!(nodes.said.lock().expect("said").is_empty(), "{view}");
            let v: Value = serde_json::from_str(&none.text).expect("json");
            assert_eq!(v[list], json!([]), "{view}");
            assert_eq!(v["nodesMissing"], json!([]), "{view}");
        }
    }

    /// The next slice stays as long as this one when the nodes took their time
    /// for it, or when one sent more than half of what it may: it would refuse
    /// twice as much, and be asked again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn no_longer_slice_follows_one_that_was_slow_or_large() {
        let dir = Dir::new();
        let store = dir.store("n1");
        let end = trunc_us(now(), HOUR);
        let row = |m: i64| ParkedRow {
            bucket_us: end - m * US_PER_MIN,
            tenant: "t1".into(),
            queue: "q1".into(),
            hostname: "n1".into(),
            worker_id: 0,
            parked_count: 1,
        };
        store.append(Flush {
            parked: (1..=4 * 60).rev().map(row).collect(),
            ..Default::default()
        });
        let hour = 60 * row(1).text_cost();
        let window = window(end - 4 * HOUR, end);
        for (what, slow, most) in [("slow", true, 16 * hour), ("large", false, hour * 3 / 2)] {
            let mut nodes = Fake::new(vec![store.clone()], None);
            if slow {
                nodes.before = Box::new(|_| std::thread::sleep(QUICK));
            }
            let got = read("parked", &nodes, &window, &Terms::slices(HOUR, most)).await;
            // Four hours, and the last instant of the window.
            assert_eq!(got.expect("a read").stats.slices, 5, "{what}");
            assert_eq!(nodes.asks_of(1).len(), 5, "{what}: asked again");
        }
    }

    /// What a view loads before the first slice (the list of the queues) is
    /// paid for before it loads it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_view_loads_nothing_before_there_is_room_for_it() {
        let dir = Dir::new();
        let nodes = Fake::new(vec![dir.store("n1")], None);
        let filters = QueueFilters::of(&Map::new(), now()).expect("filters");
        let (span, fold) = (filters.span(), ParkedFold::new(filters));
        let budget = ByteBudget::new("t", 8 << 20);
        let terms = Terms {
            budget: budget.clone(),
            ..Terms::slices(HOUR, 16 << 10)
        };
        for (at_first, fits) in [(3u64 << 20, true), (5 << 20, false)] {
            let mut plan = terms.plan(Ask::of(&["parked"], now() - HOUR, now()), span);
            plan.at_first = at_first;
            let held = Mutex::new(Vec::new());
            let make = || {
                let now = budget.stats().held_bytes;
                held.lock().expect("held").push(now);
                ready(Ok(fold.clone()))
            };
            let got = read_in_slices(&nodes, &plan, make).await;
            let held = held.into_inner().expect("held");
            if fits {
                assert!(got.is_ok());
                assert!(held.len() == 1 && held[0] >= at_first, "{held:?}");
            } else {
                let refused = got
                    .map(|r| r.text)
                    .expect_err("more than one read may hold");
                assert!(
                    matches!(&refused, RsmError::Rejected { code, .. } if code == "read_too_large")
                );
                assert!(held.is_empty(), "it was loaded: {held:?}");
            }
        }
    }

    /// The text is paid for before it is made, as often as it will be in
    /// memory, whatever the slices and the sums took.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_long_text_is_paid_for_before_it_is_made() {
        const LEN: u64 = 1 << 20;
        /// A view that keeps nothing and says a lot.
        #[derive(Clone)]
        struct Long {
            budget: ByteBudget,
            /// What the read held when each writing began.
            held: Arc<Mutex<Vec<u64>>>,
        }
        impl Fold for Long {
            fn add(&mut self, _: Slice) {}
            fn held(&self) -> u64 {
                0
            }
            fn write(&self, _: &[u64], out: &mut Out) -> Result<(), Stop> {
                let held = self.budget.stats().held_bytes;
                self.held.lock().expect("held").push(held);
                (0..1_024).try_for_each(|_| out(&" ".repeat(1_024)))
            }
        }
        let dir = Dir::new();
        let nodes = Fake::new(vec![dir.store("n1")], None);
        let span = Span {
            from_us: now() - HOUR,
            to_us: now(),
            bucket_minutes: 1,
        };
        for (size, copies, fits) in [(8 * LEN, 1, true), (8 * LEN, 2, true), (LEN, 1, false)] {
            let view = Long {
                budget: ByteBudget::new("t", size),
                held: Arc::default(),
            };
            let terms = Terms {
                budget: view.budget.clone(),
                ..Terms::slices(HOUR, 16 << 10)
            };
            let mut plan = terms.plan(Ask::of(&["parked"], span.from_us, span.to_us), span);
            plan.copies = copies;
            let got = read_in_slices(&nodes, &plan, || ready(Ok(view.clone()))).await;
            let held = view.held.lock().expect("held").clone();
            if fits {
                let got = got.expect("a read");
                assert_eq!(got.text.len() as u64, LEN);
                assert!(held.len() == 2 && held[1] >= copies * LEN, "{held:?}");
                assert_eq!(got.permit.bytes(), copies * LEN);
            } else {
                assert!(got.is_err() && held.len() == 1, "it was made: {held:?}");
            }
        }
    }

    /// Whatever the number of nodes, a slice of all of them is a small part of
    /// what the budget can hand out, down to the smallest budget there is.
    #[test]
    fn a_slice_of_every_node_is_a_small_part_of_the_budget() {
        for room in [32 << 20, 123 << 20, 2 << 30, 16 << 30] {
            for nodes in [1, 3, 8, 9, 50] {
                let all = PRICE * nodes as u64 * most_per_node(room, nodes);
                assert!(all <= room / 6, "{nodes} nodes, {room}: {all}");
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_read_ends_at_its_time() {
        /// This node, whose store never answers.
        struct Stuck;
        impl Nodes for Stuck {
            fn members(&self) -> Vec<Node> {
                vec![Node { id: 1, addr: None }]
            }
            async fn ask(&self, _: &Node, _: &Ask) -> Result<NodeAnswer, String> {
                std::future::pending().await
            }
            fn missed(&self, _: u64, _: &str) {}
        }
        let filters = QueueFilters::of(&Map::new(), now()).expect("filters");
        let (span, fold) = (filters.span(), ParkedFold::new(filters));
        let terms = Terms {
            time: Duration::from_millis(300),
            ..Terms::whole()
        };
        let plan = terms.plan(Ask::of(&["parked"], 0, now()), span);
        let began = Instant::now();
        let read_it = read_in_slices(&Stuck, &plan, || ready(Ok(fold.clone())));
        let got = tokio::time::timeout(Duration::from_secs(20), read_it).await;
        assert!(matches!(got, Ok(Err(RsmError::Timeout))));
        assert!(began.elapsed() >= Duration::from_millis(300));
        assert_eq!(terms.budget.stats().held_bytes, 0);

        // Its last rows come after that time.
        let dir = Dir::new();
        let mut late = Fake::new(vec![dir.store("n1")], None);
        late.before = Box::new(|_| std::thread::sleep(Duration::from_millis(400)));
        let got = read("parked", &late, &window(now() - HOUR, now()), &terms).await;
        assert!(matches!(got, Err(RsmError::Timeout)));
    }

    /// What a row of a real node looks like: every gauge of the collector.
    fn full_metrics(rng: &mut Rng) -> String {
        let mut all = Map::new();
        for family in [
            "cpu",
            "memory",
            "registries",
            "raft",
            "disk",
            "network",
            "work",
        ] {
            let leaves: Map<String, Value> = (0..4)
                .map(|i| (format!("a_gauge_of_it_{i}"), gauge(rng)))
                .collect();
            all.insert(family.into(), Value::Object(leaves));
        }
        all.insert(
            "cpu".into(),
            json!({"user_us": gauge(rng), "system_us": gauge(rng)}),
        );
        all.insert("memory".into(), json!({"rss_bytes": gauge(rng)}));
        Value::Object(all).to_string()
    }

    /// [`PRICE`] and [`Fold::held`] are true: a slice never takes more than was
    /// paid for it, and the sums never more than they say.
    #[test]
    fn the_price_of_a_slice_covers_what_it_uses() {
        const M: usize = 256 << 10;
        const NODES: usize = 3;
        let mut rng = Rng::new(12);
        // A row costs least with short names. Queues that are active in every
        // minute: each row is a cell of its own.
        let queues = 200;
        let minute = |i: usize| trunc_us(now(), US_PER_MIN) - i as i64 * US_PER_MIN;
        let texts = |kind: &str, rng: &mut Rng| -> Vec<Bytes> {
            (0..NODES)
                .map(|node| {
                    let mut rows = Rows::default();
                    let mut size = 0;
                    for i in 0.. {
                        let (at, q) = (minute(i / queues), format!("q{}", i % queues));
                        let (tenant, hostname) = ("t".to_string(), format!("n{node}"));
                        size += match kind {
                            "system" => {
                                rows.system.push(SystemRow {
                                    at_us: minute(i),
                                    hostname,
                                    port: 1,
                                    worker_id: "w".into(),
                                    sample_count: 1,
                                    metrics_json: full_metrics(rng),
                                });
                                rows.system[i].text_cost()
                            }
                            "worker" => {
                                rows.worker.push(WorkerRow {
                                    at_us: minute(i),
                                    hostname,
                                    ..Default::default()
                                });
                                rows.worker[i].text_cost()
                            }
                            "points" => {
                                rows.points.push(Point {
                                    hostname,
                                    port: 1,
                                    worker_id: "w".into(),
                                    bucket_us: minute(i),
                                    rows: 1,
                                    json: RawValue::from_string("{}".into()).expect("json"),
                                });
                                rows.points[i].text_cost()
                            }
                            "queue" => {
                                rows.queue.push(QueueRow {
                                    bucket_us: at,
                                    tenant,
                                    queue: q,
                                    ..Default::default()
                                });
                                rows.queue[i].text_cost()
                            }
                            "backlog" => {
                                rows.backlog.push(BacklogRow {
                                    bucket_us: minute(i),
                                    tenant,
                                    ..Default::default()
                                });
                                rows.backlog[i].text_cost()
                            }
                            _ => {
                                rows.parked.push(ParkedRow {
                                    bucket_us: at,
                                    tenant,
                                    queue: q,
                                    hostname,
                                    ..Default::default()
                                });
                                rows.parked[i].text_cost()
                            }
                        } as usize;
                        if size > M {
                            break;
                        }
                    }
                    let mut text = serde_json::to_vec(&rows).expect("json");
                    // As long as one may be: spaces are read over.
                    text.resize(M, b' ');
                    Bytes::from(text)
                })
                .collect()
        };
        // Narrow buckets: a cell for every minute.
        let hour = window(now() - HOUR, now());
        let week = window(now() - 7 * DAY, now());
        let list = |n: usize| {
            let queue = |i| QueueNow {
                meta: QueueMeta {
                    name: format!("q{i}"),
                    ..Default::default()
                },
                ..Default::default()
            };
            Catalog::new((0..n).map(queue).collect())
        };
        fn measure<F: Fold>(what: &str, make: impl Fn() -> F, texts: &[Bytes]) {
            let answers = || {
                let of = |(i, t): (usize, &Bytes)| (i as u64, NodeAnswer::Text(t.clone()));
                texts.iter().enumerate().map(of).collect::<Vec<_>>()
            };
            let ask = Ask::all(i64::MIN, i64::MAX);
            let room = || Room {
                budget: ByteBudget::new("t", 1 << 30),
                permit: ByteBudget::new("t", 1 << 30).try_acquire(1).expect("room"),
            };
            let (fold, r) = (make(), room());
            let base = fold.held();
            let given = answers();
            let (added, peak) = crate::test_alloc::peak_during(|| add(fold, r, given, &ask, true));
            assert!(
                added.over.is_none() && added.unreadable.is_empty(),
                "{what}"
            );
            let mut fold = added.fold;
            fold.end();
            // The texts themselves are not this thread's: they were there.
            let texts: usize = texts.iter().map(Bytes::len).sum();
            let paid = PRICE as usize * texts;
            if let Some(peak) = peak {
                let used = peak + texts;
                assert!(used <= paid, "{what}: {used} bytes used, {paid} paid");
            }
            // What a fold of its own keeps, made and filled under the counter.
            let given = answers();
            let (kept, held) = crate::test_alloc::held_during(|| {
                let mut fold = add(make(), room(), given, &ask, true).fold;
                fold.end();
                fold
            });
            let says = kept.held();
            assert_eq!(says, fold.held(), "{what}");
            if let Some(held) = held {
                assert!(says > base, "{what}: it says what it keeps");
                assert!(held as u64 <= says, "{what}: {held} kept, it says {says}");
            }
            // Writing: the text goes elsewhere here.
            let mut len = 0;
            let (_, peak) = crate::test_alloc::peak_during(|| {
                kept.write(&[], &mut |piece| {
                    len += piece.len();
                    Ok(())
                })
                .expect("written");
            });
            if let Some(peak) = peak {
                let more = says as usize - held.unwrap_or(0).max(0) as usize;
                assert!(
                    peak <= more + (128 << 10),
                    "{what}: writing took {peak} bytes, and {more} are paid beside the sums"
                );
            }
            assert!(len > 0, "{what}");
        }
        let (system, worker) = (texts("system", &mut rng), texts("worker", &mut rng));
        let (queue, parked) = (texts("queue", &mut rng), texts("parked", &mut rng));
        let (backlog, points) = (texts("backlog", &mut rng), texts("points", &mut rng));
        for (span, w) in [("an hour", &hour), ("a week", &week)] {
            let of = |view: &str| format!("{view}, {span}");
            let system_metrics = || SystemMetricsFold::new(w, now()).expect("filters");
            measure(&of("system-metrics"), system_metrics, &system);
            measure(&of("system-metrics, points"), system_metrics, &points);
            let worker_metrics = || WorkerMetricsFold::new(w, now()).expect("filters");
            measure(&of("worker-metrics"), worker_metrics, &worker);
            measure(&of("worker-metrics, queues"), worker_metrics, &queue);
            let status = || {
                let f = StatusFilters::of(w, now()).expect("filters");
                StatusFold::new(f, status_state())
            };
            measure(&of("status, workers"), status, &worker);
            measure(&of("status, systems"), status, &system);
            let ops = || {
                let f = QueueFilters::of(w, now()).expect("filters");
                QueueOpsFold::new(f, list(queues))
            };
            measure(&of("queue-ops"), ops, &queue);
            measure(&of("queue-ops, backlog"), ops, &backlog);
            let load = || {
                let f = WorkloadFilters::of(w, now()).expect("filters");
                WorkloadFold::new(f, list(queues))
            };
            measure(&of("workload"), load, &queue);
            let lag = || {
                let f = QueueFilters::of_lag(w, now()).expect("filters");
                QueueLagFold::new(f, list(queues))
            };
            measure(&of("queue-lag"), lag, &queue);
            let park = || ParkedFold::new(QueueFilters::of(w, now()).expect("filters"));
            measure(&of("parked"), park, &parked);
        }
    }

    /// A sample of the replica "n1": `user` is all it says.
    fn sample(at_us: i64, user: f64) -> SystemRow {
        let user = json!({"avg": user, "min": user, "max": user, "last": user});
        SystemRow {
            at_us,
            hostname: "n1".into(),
            port: 6632,
            worker_id: "worker-0".into(),
            sample_count: 1,
            metrics_json: json!({"cpu": {"user_us": user}}).to_string(),
        }
    }

    /// The points of the Cluster page are made on the node that has the rows,
    /// as far as its answer stays below the size that the asker gives and the
    /// rows are not too many for one ask.
    #[test]
    fn a_node_sends_the_points_of_its_rows() {
        const MIB: u64 = 1 << 20;
        let dir = Dir::new();
        let store = dir.store("n1");
        let end = trunc_us(now(), HOUR);
        let every = 20 * US_PER_MIN;
        let week = |i: i64| sample(end - 7 * DAY + i * every, i as f64);
        append(
            &store,
            Flush {
                system: (0..7 * DAY / every).map(week).collect(),
                ..node_rows(&mut Rng::new(17), "n1")
            },
        );
        let ask = |from: i64, to: i64, bytes: u64, host: Option<&str>| {
            let ask = Ask {
                points: Some(PointsAsk {
                    bucket_minutes: 60,
                    hostname: host.map(str::to_string),
                    worker_id: None,
                }),
                max_bytes: Some(bytes),
                ..Ask::of(&["system"], from, to)
            };
            // As it goes to another node and comes back.
            let ask = serde_json::from_slice(&serde_json::to_vec(&ask).expect("json"));
            let budget = ByteBudget::new("answers", 64 * MIB);
            let text = local_answer(Some(&store), &budget, &ask.expect("an ask"), Duration::ZERO);
            let text = text.expect("an answer");
            assert!(text.len() as u64 <= bytes, "{} of {bytes}", text.len());
            serde_json::from_slice::<Rows>(&text).expect("rows")
        };
        let of_week = |bytes: u64, host: Option<&str>| ask(end - 7 * DAY, end, bytes, host);
        let no_rows = |r: &Rows| r.system.is_empty() && r.worker.is_empty() && r.queue.is_empty();

        let got = of_week(2 * MIB, Some("n1"));
        assert!(no_rows(&got) && got.too_large.is_none(), "points alone");
        assert_eq!(got.points.len(), 168);
        for (hour, p) in got.points.iter().enumerate() {
            let text: Value = serde_json::from_str(p.json.get()).expect("a point");
            assert_eq!(p.rows, 3);
            assert_eq!(p.bucket_us, end - 7 * DAY + hour as i64 * HOUR);
            let middle = 3.0 * hour as f64 + 1.0;
            assert_eq!(text["metrics"]["cpu"]["user_us"]["avg"], middle, "{text}");
            // It says a little more than what it takes on the way.
            let (len, cost) = (serde_json::to_vec(p).expect("json").len(), p.text_cost());
            let little = len as u64..=len as u64 + 64;
            assert!(little.contains(&cost), "{len} bytes, reckoned {cost}");
        }
        assert!(of_week(2 * MIB, Some("n2")).points.is_empty());

        // More than the asker has room for: how large it is, and nothing else.
        let got = of_week(64 << 10, None);
        assert!(no_rows(&got) && got.points.is_empty());
        assert!(got.too_large > Some(64 << 10), "{:?}", got.too_large);

        // More rows than a node goes through for one ask, in the last hour. The
        // days before it are read as before.
        let many = |i: i64| sample(end - HOUR + i * 1_000, 1.0);
        append(
            &store,
            Flush {
                system: (0..4_097).map(many).collect(),
                ..Default::default()
            },
        );
        let got = ask(end - HOUR, end, 2 * MIB, None);
        assert!(no_rows(&got) && got.points.is_empty());
        assert!(got.too_large > Some(2 * MIB), "{:?}", got.too_large);
        assert_eq!(ask(end - DAY, end - HOUR, 2 * MIB, None).points.len(), 23);
    }

    /// A node with a sample a minute in the day before `end`, and the size of
    /// their text.
    fn a_day_of_samples(dir: &Dir, end: i64) -> (Arc<DashStore>, u64) {
        let store = dir.store("n1");
        let mut rng = Rng::new(19);
        let row = |m: i64| SystemRow {
            metrics_json: full_metrics(&mut rng),
            ..sample(end - m * US_PER_MIN, 1.0)
        };
        let system: Vec<SystemRow> = (1..=24 * 60).rev().map(row).collect();
        let size = system.iter().map(SystemRow::text_cost).sum();
        store.append(Flush {
            system,
            ..Default::default()
        });
        (store, size)
    }

    /// The Cluster page over a week: the other nodes send their points, and no
    /// row.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_rows_of_the_cluster_page_stay_on_their_node() {
        let dir = Dir::new();
        let end = trunc_us(now(), HOUR);
        let (store, size) = a_day_of_samples(&dir, end);
        let nodes = Fake::new(vec![dir.store("reader"), store], None);
        let terms = Terms::slices(FIRST_SLICE_US, 1 << 20);
        let got = read(
            "system-metrics",
            &nodes,
            &window(end - 7 * DAY, end),
            &terms,
        )
        .await;
        let v: Value = serde_json::from_str(&got.expect("a read").text).expect("json");
        assert_eq!(v["pointCount"], 24);
        let sent: u64 = nodes.asks_of(2).iter().map(|(_, len)| len).sum();
        assert!(sent <= size / 40, "{sent} bytes for {size} of rows");
    }

    /// A node goes through its rows a minute at a time: a day of them is many
    /// times as much as its points, and is never in memory as a whole.
    #[test]
    fn a_node_makes_points_without_a_copy_of_all_their_rows() {
        let dir = Dir::new();
        let end = trunc_us(now(), HOUR);
        let (store, size) = a_day_of_samples(&dir, end);
        let ask = Ask {
            points: Some(PointsAsk {
                bucket_minutes: 60,
                hostname: None,
                worker_id: None,
            }),
            max_bytes: Some(1 << 20),
            ..Ask::of(&["system"], end - DAY, end)
        };
        let (got, peak) = crate::test_alloc::peak_during(|| own_rows(Some(&store), None, &ask));
        let NodeAnswer::Own { rows, .. } = got else {
            panic!("a day of points is too large");
        };
        assert_eq!(rows.points.len(), 24);
        if let Some(peak) = peak {
            assert!(peak as u64 <= size / 4, "{peak} bytes for {size} of rows");
        }
    }

    /// A node that got the data directory of another one has samples of the
    /// other's replica. In each bucket the point made of more rows counts,
    /// whoever sends rows and whoever points; of two alike the later node's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn of_two_points_of_a_replica_the_one_of_more_rows_counts() {
        let dir = Dir::new();
        let hour = trunc_us(now(), HOUR);
        let at = |minute: i64, second: i64| hour - HOUR + minute * US_PER_MIN + second * US_PER_SEC;
        let node = |name: &str, samples: &[(i64, i64, f64)]| {
            let store = dir.store(name);
            let row = |(m, s, user): &(i64, i64, f64)| sample(at(*m, *s), *user);
            append(
                &store,
                Flush {
                    system: samples.iter().map(row).collect(),
                    ..Default::default()
                },
            );
            store
        };
        let more = node("more", &[(0, 0, 1.0), (0, 30, 3.0), (1, 0, 5.0)]);
        let fewer = node("fewer", &[(0, 0, 9.0), (1, 0, 7.0)]);
        let last = node("last", &[(1, 0, 8.0)]);
        let window = window(hour - HOUR, hour);
        for (stores, want) in [
            (vec![more.clone(), fewer.clone()], [2.0, 7.0]),
            (vec![fewer.clone(), more.clone()], [2.0, 5.0]),
            // Rows of the second one make a point after the last one's is here.
            (vec![more, fewer, last], [2.0, 8.0]),
        ] {
            for older in [vec![], vec![2]] {
                for terms in [Terms::whole(), Terms::slices(US_PER_MIN, 16 << 10)] {
                    let mut nodes = Fake::new(stores.clone(), None);
                    nodes.older = older.clone();
                    let got = read("system-metrics", &nodes, &window, &terms).await;
                    let got: Value =
                        serde_json::from_str(&got.expect("a read").text).expect("json");
                    let points = got["replicas"][0]["timeSeries"].as_array().expect("points");
                    let user = |p: &Value| p["metrics"]["cpu"]["user_us"]["avg"].as_f64();
                    let users: Vec<Option<f64>> = points.iter().map(user).collect();
                    assert_eq!(users, want.map(Some), "older: {older:?}");
                }
            }
        }
    }

    #[test]
    fn an_older_asker_gets_the_rows_it_always_got() {
        let dir = Dir::new();
        let store = dir.store("n1");
        let mut rng = Rng::new(13);
        append(&store, node_rows(&mut rng, "n1"));
        append(&store, queue_rows(&mut rng, "n1"));
        // What 2.12 sends, word for word.
        let (from, to) = (now() - DAY, now());
        let body = format!(r#"{{"kind":"rows","fromUs":{from},"toUs":{to},"totals":true}}"#);
        let ask: Ask = serde_json::from_str(&body).expect("an ask");
        let all = store.range(0, i64::MAX);
        assert!(all.worker.len() > 200 && all.queue.len() > 1_000);
        let inside = |at: i64| from <= at && at < to;
        // The sums of the older rows come first, in one row.
        let mut worker = vec![WorkerRow {
            at_us: from - 1,
            hostname: "n1".into(),
            ..Default::default()
        }];
        for r in &all.worker {
            if inside(r.at_us) {
                worker.push(r.clone());
            } else if r.at_us < from {
                let t = &mut worker[0];
                t.push_requests += r.push_requests;
                t.push_messages += r.push_messages;
                t.pop_requests += r.pop_requests;
                t.pop_messages += r.pop_messages;
                t.ack_requests += r.ack_requests;
                t.ack_messages += r.ack_messages;
                t.ack_success += r.ack_success;
                t.ack_failed += r.ack_failed;
                t.transactions += r.transactions;
                t.dlq += r.dlq;
                t.db_errors += r.db_errors;
            }
        }
        fn only<T: Clone>(rows: &[T], keep: impl Fn(&T) -> bool) -> Vec<T> {
            rows.iter().filter(|r| keep(r)).cloned().collect()
        }
        let want = serde_json::to_vec(&Flush {
            worker,
            system: only(&all.system, |r| inside(r.at_us)),
            queue: only(&all.queue, |r| inside(r.bucket_us)),
            parked: only(&all.parked, |r| inside(r.bucket_us)),
            backlog: only(&all.backlog, |r| inside(r.bucket_us)),
        })
        .expect("json");
        let budget = ByteBudget::new("answers", 64 << 20);
        let got = local_answer(Some(&store), &budget, &ask, Duration::ZERO).expect("rows");
        assert!(got == want, "the same text, byte for byte");
        // It is paid for until it is sent.
        let held = budget.stats().held_bytes;
        assert!(held >= got.len() as u64, "{held} for {}", got.len());
        drop(got);
        assert_eq!(budget.stats().held_bytes, 0);

        // A node without room for it says so, and sends nothing.
        let small = ByteBudget::new("answers", want.len() as u64);
        let e = local_answer(Some(&store), &small, &ask, Duration::ZERO).expect_err("no room");
        assert!(e.contains("MB on this node"), "{e}");
        // One whose room others hold waits for it, then says so too: half of
        // what it needs is free below the quarter that every read leaves.
        let other = budget.try_acquire((48 << 20) - want.len() / 2);
        let other = other.expect("room");
        let e = local_answer(Some(&store), &budget, &ask, Duration::from_millis(50))
            .expect_err("others hold the room");
        assert!(e.contains("short of memory"), "{e}");
        drop(other);
        // A node with no store has no rows.
        let none = local_answer(None, &small, &ask, Duration::ZERO).expect("no rows");
        assert_eq!(
            none,
            r#"{"worker":[],"system":[],"queue":[],"parked":[],"backlog":[]}"#
        );
    }
}
