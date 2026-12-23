//! What a call has written when a part of it is sent again: by the router after
//! a refusal, by a group for a partition that a step held, or by a node that
//! asks another member because an answer was lost.
//!
//! One request id names one command. A group that has recorded an id answers
//! what it recorded and runs nothing. So a command that carries the id of
//! another one is lost, and the answer looks right: each test here reads back
//! what is stored.

use std::sync::atomic::AtomicBool;
use std::sync::Mutex;

use super::*;
use crate::rsm::effect::{Effect, Pid};
use crate::rsm::facade::real::{
    PUSH_BINARY_FRAMES, PUSH_BINARY_MAGIC, PUSH_BINARY_SHORT, PUSH_BINARY_TXN,
};
use crate::rsm::facade::{KvListReq, RecordFetch};
use crate::rsm::tests::retry::NotNow;

/// A queue of the tenant's home, and one of namespace `billing`.
const HOME: &str = "orders";
const BILLING: &str = "billing.orders";

/// One message of a push. Its payload is `{"m": mark}`.
#[derive(Clone)]
struct Msg {
    queue: &'static str,
    partition: String,
    mark: String,
    /// The transaction id it is sent with, if any.
    txn: Option<String>,
}

impl Msg {
    fn payload(&self) -> String {
        json!({"m": self.mark}).to_string()
    }

    fn txn(&self) -> &str {
        self.txn.as_deref().expect("a transaction id")
    }

    /// The message in a JSON body.
    fn item(&self) -> Value {
        let mut item = json!({"queue": self.queue, "partition": self.partition,
                              "payload": {"m": self.mark}});
        if let Some(txn) = &self.txn {
            item["transactionId"] = json!(txn);
        }
        item
    }

    /// The message as a client that writes its own frames sends it.
    fn frame(&self) -> Vec<u8> {
        let payload = self.payload();
        crate::frames::pack_frames(&[crate::frames::FrameIn {
            message_id: crate::util::uuidv7_bytes(),
            txn: self.txn(),
            trace_id: None,
            producer_sub: None,
            payload: payload.as_bytes(),
            encrypted: false,
            headers: None,
            link: None,
        }])
    }
}

/// The messages of a push to both queues: `home` says how many each partition
/// of `orders` gets, `billing` the same for `billing.orders`. `tag` is in every
/// name, so no two pushes share a partition or a message.
fn messages(tag: &str, home: &[usize], billing: &[usize]) -> Vec<Msg> {
    let mut msgs = Vec::new();
    for (queue, counts) in [(HOME, home), (BILLING, billing)] {
        for (p, n) in counts.iter().enumerate() {
            for i in 0..*n {
                let mark = format!("{queue}-{tag}-{p}-{i}");
                msgs.push(Msg {
                    queue,
                    partition: format!("{tag}-{p}"),
                    txn: Some(mark.clone()),
                    mark,
                });
            }
        }
    }
    msgs
}

/// The messages of each partition: they stand side by side.
fn partitions(msgs: &[Msg]) -> Vec<&[Msg]> {
    let same = |a: &Msg, b: &Msg| a.queue == b.queue && a.partition == b.partition;
    msgs.chunk_by(same).collect()
}

/// How a client writes a push.
#[derive(Clone, Copy, Debug)]
enum Form {
    Json,
    /// The binary body (`QPB1`) with these flags.
    Binary(u8),
}

/// The forms of a push whose messages have transaction ids: JSON, the binary
/// body and the client's own frames. The last two also ask for counts in place
/// of one object a message.
const FORMS: [Form; 5] = [
    Form::Json,
    Form::Binary(PUSH_BINARY_TXN),
    Form::Binary(PUSH_BINARY_TXN | PUSH_BINARY_SHORT),
    Form::Binary(PUSH_BINARY_FRAMES),
    Form::Binary(PUSH_BINARY_FRAMES | PUSH_BINARY_SHORT),
];

impl Form {
    fn has(self, flag: u8) -> bool {
        matches!(self, Form::Binary(flags) if flags & flag != 0)
    }

    fn body(self, msgs: &[Msg]) -> Vec<u8> {
        let Form::Binary(flags) = self else {
            let items: Vec<Value> = msgs.iter().map(Msg::item).collect();
            return json!({ "items": items }).to_string().into_bytes();
        };
        let parts = partitions(msgs);
        let mut body = PUSH_BINARY_MAGIC.to_vec();
        body.push(flags);
        body.extend_from_slice(&(parts.len() as u32).to_le_bytes());
        for part in parts {
            put_name(&mut body, part[0].queue);
            put_name(&mut body, &part[0].partition);
            body.extend_from_slice(&(part.len() as u32).to_le_bytes());
            if self.has(PUSH_BINARY_FRAMES) {
                let frames: Vec<u8> = part.iter().flat_map(Msg::frame).collect();
                let z = zstd::bulk::compress(&frames, 1).expect("zstd");
                put_bytes(&mut body, &z);
                continue;
            }
            for m in part {
                if self.has(PUSH_BINARY_TXN) {
                    put_name(&mut body, m.txn());
                }
                put_bytes(&mut body, m.payload().as_bytes());
            }
        }
        body
    }
}

fn put_name(body: &mut Vec<u8>, name: &str) {
    body.extend_from_slice(&(name.len() as u16).to_le_bytes());
    body.extend_from_slice(name.as_bytes());
}

fn put_bytes(body: &mut Vec<u8>, bytes: &[u8]) {
    body.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    body.extend_from_slice(bytes);
}

/// The catalog as it was when this was made, for routers that know nothing
/// newer: a node's copy of it can be seconds old.
struct Old {
    page: String,
    groups: [Arc<RemoteGroup>; 2],
    /// Whether a refused push is told which group has the namespace. If not, it
    /// is only told which one has the catalog (`WrongGroup::placed`).
    placed: bool,
    /// How many reads of the catalog the last push was answered, after the old
    /// one.
    reads: Arc<AtomicU64>,
}

impl Old {
    async fn now(nodes: &[Node]) -> Old {
        let groups = [0, 1].map(|g| Arc::new(group_through(nodes, g)));
        let read = |cx| groups[0].kv_list(cx, catalog_rows(1000));
        let page = until_answered(ctx(), read).await.expect("the catalog");
        Old {
            page,
            groups,
            placed: true,
            reads: Arc::default(),
        }
    }

    /// Push what `make` makes of a tag, in `form`, through a router with the old
    /// catalog, until it is answered: the messages, and the answer. When no
    /// group can take the push now, the next try is another push, to partitions
    /// of its own, through another such router: each meets the refusal.
    async fn push(
        &self,
        form: Form,
        make: impl Fn(&str) -> Vec<Msg>,
    ) -> (Vec<Msg>, Result<PushOut, RsmError>) {
        static PUSHES: AtomicU64 = AtomicU64::new(0);
        let end = Instant::now() + Duration::from_secs(60);
        loop {
            let msgs = make(&format!("t{}", PUSHES.fetch_add(1, Ordering::Relaxed)));
            let refused = Arc::new(AtomicBool::new(false));
            self.reads.store(0, Ordering::Relaxed);
            let reached = |(g, group): (usize, &Arc<RemoteGroup>)| -> Arc<dyn Rsm> {
                Arc::new(Reached {
                    group: group.clone(),
                    page: Mutex::new((g == 0).then(|| self.page.clone())),
                    refused: refused.clone(),
                    placed: self.placed,
                    reads: self.reads.clone(),
                })
            };
            let groups = self.groups.iter().enumerate().map(reached).collect();
            let r = GroupRouter::with_remote(groups, vec![true, false], 1, HashMap::new());
            let raw = form.body(&msgs);
            let out = r.push(ctx(), PushReq { raw }).await;
            if matches!(&out, Err(e) if e.not_now()) && Instant::now() < end {
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
            assert!(
                refused.load(Ordering::Relaxed),
                "{form:?}: no group refused any of it, so nothing was sent on: {out:?}"
            );
            return (msgs, out);
        }
    }
}

/// A group as a router of [`Old`] reaches it.
struct Reached {
    group: Arc<RemoteGroup>,
    /// What this group answers first when it is asked for the catalog.
    page: Mutex<Option<String>>,
    /// Set once the group refused a message for living elsewhere.
    refused: Arc<AtomicBool>,
    /// [`Old::placed`] and [`Old::reads`].
    placed: bool,
    reads: Arc<AtomicU64>,
}

#[async_trait::async_trait]
impl Rsm for Reached {
    async fn push(&self, ctx: ReqCtx, req: PushReq) -> Result<PushOut, RsmError> {
        let mut out = self.group.push(ctx, req).await;
        if format!("{out:?}").contains("wrong_group") {
            self.refused.store(true, Ordering::Relaxed);
        }
        if let (false, Ok(out)) = (self.placed, &mut out) {
            out.body = out.body.replace(" placed=1", " placed=0");
        }
        out
    }
    async fn kv_list(&self, ctx: ReqCtx, req: KvListReq) -> Result<String, KvFailure> {
        let old = self.page.lock().unwrap().take();
        if let Some(page) = old {
            return Ok(page);
        }
        let out = self.group.kv_list(ctx, req).await;
        if out.is_ok() {
            self.reads.fetch_add(1, Ordering::Relaxed);
        }
        out
    }
    fn health(&self) -> RaftHealth {
        self.group.health()
    }
    async fn pop_wildcard(&self, _: ReqCtx, _: PopReq) -> Result<PopOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn pop_pinned(&self, _: ReqCtx, _: PopPinnedReq) -> Result<PopOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn pop_discover(&self, _: ReqCtx, _: PopDiscoverReq) -> Result<PopOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn ack(&self, _: ReqCtx, _: AckReq) -> Result<AckOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn renew(&self, _: ReqCtx, _: RenewReq) -> Result<RenewOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn transaction(&self, _: ReqCtx, _: TxnReq) -> Result<TxnOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn dlq_head(&self, _: ReqCtx, _: DlqHeadReq) -> Result<DlqHeadOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn has_pending(&self, _: ReqCtx, _: PendingReq) -> Result<bool, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn depth(&self, _: ReqCtx, _: DepthReq) -> Result<DepthOut, RsmError> {
        Err(RsmError::Unsupported)
    }
}

/// A read of the tenant's catalog, of at most `rows` rows.
fn catalog_rows(rows: i64) -> KvListReq {
    KvListReq {
        namespace: crate::namespaces::CATALOG_KV_NS.into(),
        prefix: String::new(),
        after: None,
        limit: Some(rows),
        keys_only: false,
        include_expired: false,
    }
}

/// Node `n` has applied everything its group had committed when this began.
async fn caught_up(n: &Node) {
    let read = |cx| n.data.kv_list(cx, catalog_rows(1));
    until_answered(ctx(), read).await.expect("a read");
}

/// What `partition` of `queue` holds on node `n`, once it has caught up: each
/// message's mark and transaction id, in order.
async fn held(n: &Node, queue: &str, partition: &str) -> Vec<(String, String)> {
    caught_up(n).await;
    let all = vec![RecordFetch {
        queue: queue.into(),
        partition: partition.into(),
        offset: 0,
        max_bytes: 1 << 20,
    }];
    let read = |cx| n.data.fetch_log(cx, all.clone(), 0, 1);
    let log = until_answered(ctx(), read).await.expect("a log");
    log[0]
        .records
        .iter()
        .map(|r| {
            let payload: Value = serde_json::from_slice(&r.payload).expect("json");
            let mark = payload["m"].as_str().expect("a mark").to_string();
            (mark, r.txn.clone().expect("a transaction id"))
        })
        .collect()
}

/// What is wrong after a push of `msgs` that was answered `out`. Nothing, when
/// each message is stored once and the answer says so. `at`: a node of the
/// sub-cluster that serves `orders`, and one that serves `billing.orders`.
async fn faults(
    at: [&Node; 2],
    form: Form,
    msgs: &[Msg],
    out: Result<PushOut, RsmError>,
) -> Vec<String> {
    let answer: Value = match out {
        Ok(out) => serde_json::from_str(&out.body).expect("json"),
        Err(e) => return vec![format!("answered {e:?}")],
    };
    let mut faults = Vec::new();
    let mut want: Vec<Value> = Vec::new();
    for part in partitions(msgs) {
        let (queue, partition) = (part[0].queue, part[0].partition.as_str());
        let stored = held(at[usize::from(queue == BILLING)], queue, partition).await;
        let mut sent: Vec<&Msg> = Vec::new();
        for m in part {
            // A message sent without a transaction id has the one it is stored
            // with, which is its message id.
            let own = stored.iter().find(|(mark, _)| *mark == m.mark);
            let id = m.txn.as_ref().or(own.map(|(_, id)| id));
            // The same transaction id again is not stored.
            let again = m.txn.is_some() && sent.iter().any(|s| s.txn == m.txn);
            let status = if again { "duplicate" } else { "queued" };
            let mut item = json!({"index": want.len(), "queueName": queue, "status": status,
                                  "transaction_id": id});
            if m.txn.is_none() {
                item["message_id"] = json!(id);
            }
            want.push(item);
            if !again {
                sent.push(m);
            }
        }
        let sent: Vec<&str> = sent.iter().map(|m| m.mark.as_str()).collect();
        let stored: Vec<&str> = stored.iter().map(|(mark, _)| mark.as_str()).collect();
        if stored != sent {
            faults.push(format!("{queue}/{partition}: {stored:?}, not {sent:?}"));
        }
    }
    let right = if form.has(PUSH_BINARY_SHORT) {
        let count = |status: &str| want.iter().filter(|w| w["status"] == status).count();
        let (queued, duplicate) = (count("queued"), count("duplicate"));
        let counts = json!({"count": want.len(), "queued": queued, "duplicate": duplicate,
                            "error": 0});
        answer == counts
    } else {
        let names = |(said, want): (&Value, &Value)| {
            let want = want.as_object().expect("an object");
            want.iter().all(|(k, v)| said[k.as_str()] == *v)
        };
        let said = answer.as_array().cloned().unwrap_or_default();
        said.len() == want.len() && said.iter().zip(&want).all(names)
    };
    if !right {
        faults.push(format!("answered {answer}"));
    }
    faults
}

/// Namespace `billing` placed in sub-cluster 1, with its queue.
async fn place_billing(nodes: &[Node]) {
    let r = &*nodes[0].router;
    let path = "/api/v1/namespaces/billing";
    let (s, b) = api(r, "PUT", path, json!({"group": 1})).await;
    assert!(s < 300, "place: {s} {b}");
    let queue = json!({"queue": BILLING, "namespace": "billing"});
    let (s, b) = api(r, "POST", "/api/v1/configure", queue).await;
    assert!(s < 300, "configure: {s} {b}");
}

/// `billing`, placed in sub-cluster 1, has moved from there to the home: the
/// catalog as it was before.
async fn moved_home(nodes: &[Node]) -> Old {
    place_billing(nodes).await;
    let old = Old::now(nodes).await;
    let back = json!({"tenant": TENANT, "namespaces": ["billing"], "to": 0});
    let (s, b) = api(&*nodes[3].router, "POST", "/api/v1/cluster/moves", back).await;
    assert_eq!(s, 201, "{b}");
    let id = b["id"].as_str().expect("an id");
    let row = move_row(nodes, id, cat::MoveRow::ended).await;
    assert_eq!(row.step, "keeping", "{row:?}");
    old
}

/// `billing` has just moved from sub-cluster 1 to the home, and a node whose
/// copy of the catalog is older takes a push to `orders` and `billing.orders`.
/// Its router asks sub-cluster 1 for `billing.orders`, is refused, and sends
/// those messages on to the home. By then the home has written the other part.
///
/// Until 2026-12-23 both parts reached the home under one request id. It took
/// the second for the first one sent again, and answered what it had recorded:
/// `queued`, for messages that were stored nowhere. With another number of
/// messages it was an `error` without a reason, or 500 for the whole push.
///
/// In the last case the client sends one message twice, with one transaction
/// id. The refusal of the second named no reason. In JSON it stayed an `error`
/// though its message was then stored, and in the counts it was there twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_push_to_a_queue_that_has_just_moved_is_stored_once() {
    let (root, nodes) = two_sub_clusters("push-moved").await;
    let old = moved_home(&nodes).await;

    // How many messages each partition of `orders` gets, how many each of
    // `billing.orders`, and whether the last message comes twice.
    let pushes: [(&[usize], &[usize], bool); 5] = [
        (&[1], &[1], false),
        (&[1], &[3], false),
        (&[2, 1], &[1, 2], false),
        (&[1, 1], &[2, 3], false),
        (&[1], &[2], true),
    ];
    let mut wrong: Vec<String> = Vec::new();
    for (home, billing, twice) in pushes {
        let make = |tag: &str| {
            let mut msgs = messages(tag, home, billing);
            let last = msgs.last().cloned().filter(|_| twice);
            msgs.extend(last);
            msgs
        };
        for form in FORMS {
            let (msgs, out) = old.push(form, &make).await;
            let found = faults([&nodes[0]; 2], form, &msgs, out).await;
            let what = format!("{form:?}, {home:?} and {billing:?}, twice: {twice}");
            wrong.extend(found.into_iter().map(|f| format!("{what}: {f}")));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// 2,000 messages to `billing.orders`, which has just moved, through a node
/// whose copy of the catalog is older. Each message is refused on its own, and
/// all the refusals say the same. They name the group that has `billing`: the
/// catalog is not read again. Refusals that only name the group that has the
/// catalog cost one read of it. No group answers a push with such a one today,
/// so the test makes them of the others.
///
/// Until 2026-12-23 the router learned from each of them in turn: 2,000 copies
/// of its catalog, or 2,000 reads of the home's, one after the other, while the
/// push waited.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_large_push_to_a_queue_that_has_just_moved_reads_the_catalog_once() {
    let (root, nodes) = two_sub_clusters("push-large").await;
    let mut old = moved_home(&nodes).await;
    let make = |tag: &str| messages(tag, &[], &[500; 4]);
    let forms = [
        Form::Json,
        Form::Binary(PUSH_BINARY_TXN | PUSH_BINARY_SHORT),
    ];
    let mut wrong: Vec<String> = Vec::new();
    for (placed, want) in [(true, 0), (false, 1)] {
        old.placed = placed;
        for form in forms {
            let (msgs, out) = old.push(form, make).await;
            let reads = old.reads.load(Ordering::Relaxed);
            let what = format!("{form:?}, placed: {placed}");
            if reads != want {
                wrong.push(format!("{what}: {reads} reads of the catalog, not {want}"));
            }
            let found = faults([&nodes[0]; 2], form, &msgs, out).await;
            wrong.extend(found.into_iter().map(|f| format!("{what}: {f}")));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// `billing` was placed in sub-cluster 1 a moment ago, and a node that does not
/// know it yet takes a push to `orders` and `billing.orders`. All of it goes to
/// the home, which writes the messages of `orders` and refuses the others. The
/// messages have no transaction id: nothing but the request id says that they
/// are there, and a part that is sent again under another id is written twice.
///
/// Until 2026-12-23 the home was sent the whole body a second time, under the
/// same id. It answered from its record, so each message was stored once, but
/// the answer named new message ids: no stored message has them.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn what_a_group_wrote_of_a_push_it_refused_in_part_is_not_written_again() {
    let (root, nodes) = two_sub_clusters("push-in-part").await;
    let old = Old::now(&nodes).await;
    place_billing(&nodes).await;
    let pushes: [(&[usize], &[usize]); 3] = [(&[1], &[1]), (&[2, 1], &[1, 2]), (&[1, 1], &[2, 3])];
    let forms = [Form::Json, Form::Binary(0), Form::Binary(PUSH_BINARY_SHORT)];
    let mut wrong: Vec<String> = Vec::new();
    for (home, billing) in pushes {
        let make = |tag: &str| {
            let mut msgs = messages(tag, home, billing);
            msgs.iter_mut().for_each(|m| m.txn = None);
            msgs
        };
        for form in forms {
            let (msgs, out) = old.push(form, &make).await;
            let found = faults([&nodes[0], &nodes[3]], form, &msgs, out).await;
            let what = format!("{form:?}, {home:?} and {billing:?}");
            wrong.extend(found.into_iter().map(|f| format!("{what}: {f}")));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// Sub-cluster 0 alone, with queue `orders`: three nodes of one group.
async fn one_sub_cluster(tag: &str) -> (PathBuf, Vec<Node>) {
    let root = scratch(tag);
    let ports = node_ports();
    let nodes = open_nodes(&root, &ports, SUB0, 0, SUB0).await;
    let all: Vec<&Node> = nodes.iter().collect();
    ready(&all).await;
    report_all(&all).await;
    let queue = json!({"queue": HOME});
    let (s, b) = api(&*nodes[0].router, "POST", "/api/v1/configure", queue).await;
    assert!(s < 300, "configure: {s} {b}");
    (root, nodes)
}

/// The marks of what `partition` of `orders` holds on node `n`, in order.
async fn marks(n: &Node, partition: &str) -> Vec<String> {
    let held = held(n, HOME, partition).await;
    held.into_iter().map(|(mark, _)| mark).collect()
}

/// Wait until `partition` of `orders` holds these messages, and no other.
async fn until_held(n: &Node, partition: &str, want: &[&str]) {
    let end = Instant::now() + Duration::from_secs(40);
    loop {
        let got = marks(n, partition).await;
        if got == want {
            return;
        }
        assert!(
            Instant::now() < end,
            "{partition} holds {got:?}, not {want:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A request that two members run, one after the other: with time for both on
/// a loaded machine.
fn for_two_runs() -> ReqCtx {
    ReqCtx::new(TENANT, Deadline::after(Duration::from_secs(45)))
}

/// Two steps across namespaces, and the partition of `orders` that each holds.
const STEPS: [(&str, &str); 2] = [
    ("one", "0193b1c2-0000-7000-8000-00000000f0b1"),
    ("two", "0193b1c2-0000-7000-8000-00000000f0b2"),
];

/// The part of such a step: it pushes `step-<partition>` to its partition.
fn step_into(partition: &str) -> Value {
    let mark = format!("step-{partition}");
    json!({"operations": [{"type": "push", "items": [
        {"queue": HOME, "partition": partition, "payload": {"m": mark}, "transactionId": mark}]}]})
}

/// A push to three partitions, two of them held by steps. The member that runs
/// it writes the free one, and the others as their steps end. It stops before
/// the last one is written, and its answer is lost: the node that asked it asks
/// another member, with the same request id. That one runs the push from its
/// start, is answered what the first wrote, and writes the rest.
///
/// Until 2026-12-23 a group numbered the times it sent the held partitions
/// again. The second run began to count anew, and its first number had no
/// record: it wrote `one` a second time, as the messages have no transaction
/// id. Where a number did have a record, of other partitions, the push was
/// answered 500.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_push_that_another_member_runs_again_is_written_once() {
    let (root, nodes) = one_sub_cluster("push-again").await;
    let (first, second) = (&nodes[0], &nodes[1]);
    for (partition, step) in STEPS {
        let part = step_into(partition);
        let prepare = |cx| prepare_part(&*first.data, cx, step, &part);
        let vote = until_answered(ctx(), prepare).await.expect("prepare");
        assert_eq!(vote["vote"], "yes", "{partition}: {vote}");
    }
    let msgs = ["free", "one", "two"].map(|partition| Msg {
        queue: HOME,
        partition: partition.into(),
        mark: format!("m-{partition}"),
        txn: None,
    });
    let raw = Form::Json.body(&msgs);
    let cx = for_two_runs();
    let run = tokio::spawn({
        let (g, cx, raw) = (first.data.clone(), cx.clone(), raw.clone());
        async move {
            let send = |cx| g.push(cx, PushReq { raw: raw.clone() });
            until_answered(cx, send).await
        }
    });
    until_held(first, "free", &["m-free"]).await;
    // Meanwhile the group sends the held partitions again and again. Nothing
    // shows that from here: with no time for it the test would prove less.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (partition, step) = STEPS[0];
    finish_part(&*first.data, step, true, &step_into(partition)).await;
    until_held(first, "one", &["step-one", "m-one"]).await;
    run.abort();
    let _ = run.await;

    let (partition, step) = STEPS[1];
    finish_part(&*first.data, step, true, &step_into(partition)).await;
    let again = |cx| second.data.push(cx, PushReq { raw: raw.clone() });
    let out = until_answered(cx, again).await.expect("the push");
    let answer: Value = serde_json::from_str(&out.body).expect("json");
    for i in 0..msgs.len() {
        assert_eq!(answer[i]["status"], "queued", "{answer}");
    }
    assert_eq!(marks(second, "free").await, ["m-free"]);
    assert_eq!(marks(second, "one").await, ["step-one", "m-one"]);
    assert_eq!(marks(second, "two").await, ["step-two", "m-two"]);
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// How many rows one command of a purge deletes at most.
const COMMAND: usize = 4096;

/// File dead letters `ids` of `orders` through `g`.
async fn file_dead(g: &RaftFacade, pid: Pid, ids: std::ops::Range<usize>) {
    let now = crate::util::unix_ms() as i64 * 1000;
    let dead: Vec<Effect> = ids
        .map(|k| Effect::DlqInsert {
            dlq_id: (k as u128).to_be_bytes(),
            tenant: TENANT.into(),
            queue: HOME.into(),
            pid,
            group: "workers".into(),
            offset: k as i64,
            message_id: None,
            txn: format!("dead-{k}"),
            payload: b"{}".to_vec(),
            error: "refused".into(),
            retry_count: 3,
            failed_at_us: now,
            headers: Vec::new(),
        })
        .collect();
    for some in dead.chunks(COMMAND) {
        let file = |cx: ReqCtx| {
            let effects = some.to_vec();
            async move { g.submit_effects_for_test(&cx, effects).await }
        };
        until_answered(ctx(), file).await.expect("filed");
    }
}

/// How many dead letters `orders` has on node `n`.
fn dead_on(n: &Node) -> usize {
    use crate::rsm::store::{keys, Keyspace};
    let prefix = keys::dlq_prefix(TENANT, HOME);
    n.data.with_store_for_test(|r| {
        r.scan_raw(Keyspace::Dlq, &prefix, &prefix, usize::MAX, &mut |_, _| {
            true
        })
    })
}

/// A purge of more dead letters than one command deletes, sent as several. The
/// member that runs it stops in the middle: the node that asked it asks another
/// member, with the same request id, and that one deletes what is left.
///
/// Until 2026-12-23 the first command had the request's id. The first command
/// of the second run was then answered from the record of the first run's: the
/// dead letters that it named stayed, behind a success. The delete and the seek
/// of a group, and the reset of a stream, are sent the same way.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_purge_that_another_member_runs_again_leaves_nothing() {
    let (root, nodes) = one_sub_cluster("purge-again").await;
    let (first, second) = (&nodes[0], &nodes[1]);
    let one = json!([{"queue": HOME, "partition": "p0", "payload": {"m": "m"}}]);
    push(&*first.router, one).await.expect("a push");
    caught_up(first).await;
    let pid = first.data.with_store_for_test(|r| {
        use crate::rsm::store::TypedReads;
        r.pid_of(TENANT, HOME, "p0")
    });
    let pid = pid.expect("a partition");
    let purge = ApiReq {
        method: "DELETE".into(),
        path: "/api/v1/dlq".into(),
        query: Some(format!("queue={HOME}")),
        body: Vec::new(),
    };
    // Cut a purge of four commands after its first or its second one. One that
    // was too fast for this is done again, with other dead letters.
    let end = Instant::now() + Duration::from_secs(60);
    let mut filed = 1;
    let cx = loop {
        assert!(Instant::now() < end, "a purge is cut in the middle");
        let more = (4 * COMMAND).saturating_sub(dead_on(first));
        file_dead(&first.data, pid, filed..filed + more).await;
        filed += more;
        let before = dead_on(first);
        let cx = for_two_runs();
        let run = tokio::spawn({
            let (g, cx, purge) = (first.data.clone(), cx.clone(), purge.clone());
            async move { g.api(cx, purge).await }
        });
        while dead_on(first) == before && !run.is_finished() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        run.abort();
        let _ = run.await;
        // It sends a command once this node has applied the one before, so one
        // at most is still on its way. With more left than that one deletes,
        // the last command was never sent.
        let left = dead_on(first);
        if left < before && left > COMMAND {
            break cx;
        }
    };
    // The command on its way can delete what the second run names first. This
    // dead letter comes before all others, and the first run never saw it.
    file_dead(&first.data, pid, 0..1).await;
    let again = |cx| second.data.api(cx, purge.clone());
    let out = until_answered(cx, again).await.expect("the purge");
    assert_eq!(out.status, 200, "{}", out.body);
    caught_up(second).await;
    assert_eq!(dead_on(second), 0, "left behind this answer: {}", out.body);
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}
