//! What a consumer took is acknowledged wherever its partition is now.
//!
//! An ack says which partition and which lease it is for, by two ids. Each id
//! names the sub-cluster that gave it out, and stays the same when the
//! partition moves. The ids of sub-cluster 0 name nobody: its partition ids are
//! below the range of every other one, and its leases have no tag.
//!
//! Every test sends the same messages in each [`Form`], through a node of each
//! sub-cluster, and reads the position of the consumer group back.

use super::*;

use crate::namespaces::{group_of_lease, group_of_pid, pid_floor, UNKNOWN_PARTITION};
use crate::rsm::facade::{PartitionAt, PopOptions, RecordFetch};
use crate::rsm::moving::OwnerState;
use crate::rsm::tests::retry::{step_until_answered, NotNow};

/// A queue of the tenant's home and one of namespace `billing`, and the queues
/// that the transactions push to.
const HOME: &str = "orders";
const BILLING: &str = "billing.orders";
const HOME_DONE: &str = "done";
const BILLING_DONE: &str = "billing.done";

/// One queue of each: a transaction that pushes to both is a step over the two
/// sub-clusters while they have a namespace each.
const BOTH: &[&str] = &[HOME_DONE, BILLING_DONE];

/// How many messages a partition gets.
const HOLDS: usize = 3;

const POSITIONS: &str = "/api/v1/consumer-groups/positions";

/// A number that nothing of these tests has in its name yet.
fn fresh() -> u64 {
    SEQ.fetch_add(1, Ordering::Relaxed)
}

/// How messages are acknowledged.
#[derive(Clone, Copy, Debug)]
enum Form {
    /// Each in a request of its own, whose body is the ack.
    Alone,
    /// All in one request.
    Batch,
    /// The same, answered by counts.
    Counts,
    /// In a transaction that also pushes a message to each of these queues.
    Transaction(&'static [&'static str]),
    /// The same, with the lease in `requiredLeases` and not in the acks.
    Lent(&'static [&'static str]),
}

/// Every form, for the messages of one partition. `own`: a queue of the same
/// namespace. Only the last form cannot do without a lease.
const fn forms(own: &'static [&'static str]) -> [Form; 6] {
    [
        Form::Alone,
        Form::Batch,
        Form::Counts,
        Form::Transaction(own),
        Form::Transaction(BOTH),
        Form::Lent(own),
    ]
}

const IN_HOME: [Form; 6] = forms(&[HOME_DONE]);
const IN_BILLING: [Form; 6] = forms(&[BILLING_DONE]);

/// What a consumer group took of one partition.
struct Taken {
    queue: &'static str,
    partition: &'static str,
    pid: u64,
    /// Empty for what nobody took ([`nobodys`]).
    lease: String,
    /// The transaction ids of the messages.
    txns: Vec<String>,
}

impl Taken {
    /// The sub-clusters that its ids name: the partition's, and the lease's.
    fn named(&self) -> [Option<usize>; 2] {
        [group_of_pid(self.pid), group_of_lease(&self.lease)]
    }
}

/// A message of partition `pid`, which no sub-cluster ever had.
fn nobodys(pid: u64) -> Taken {
    Taken {
        queue: HOME,
        partition: "nobodys",
        pid,
        lease: String::new(),
        txns: vec!["nobodys-1".into()],
    }
}

/// A consumer group, and what it took and has not acknowledged yet.
struct Consumer {
    group: String,
    took: Vec<Taken>,
}

/// `n` new consumer groups, and two to spare ([`all_take`]).
fn consumers(n: usize) -> Vec<Consumer> {
    let one = |_| Consumer {
        group: format!("g-{}", fresh()),
        took: Vec::new(),
    };
    (0..n + 2).map(one).collect()
}

impl Consumer {
    /// The requests that acknowledge all it took, in `form`: by the partition
    /// ids alone, or by the leases too. What they push is added to `pushes`:
    /// the queue, and the transaction id.
    fn requests(
        &self,
        form: Form,
        leases: bool,
        pushes: &mut Vec<(&'static str, String)>,
    ) -> Vec<Request> {
        let lent = matches!(form, Form::Lent(_));
        let mut items = Vec::new();
        for t in &self.took {
            for txn in &t.txns {
                let pid = t.pid.to_string();
                let mut item =
                    json!({"transactionId": txn, "partitionId": pid, "status": "completed"});
                if leases && !lent && !t.lease.is_empty() {
                    item["leaseId"] = json!(t.lease);
                }
                items.push(item);
            }
        }
        let acks = items.len();
        let group = &self.group;
        let (txn, body) = match form {
            Form::Alone => {
                let alone = |mut body: Value| {
                    body["consumerGroup"] = json!(group);
                    let (txn, acks) = (false, 1);
                    Request { txn, acks, body }
                };
                return items.into_iter().map(alone).collect();
            }
            Form::Batch => {
                let body = json!({"consumerGroup": group, "acknowledgments": items});
                (false, body)
            }
            Form::Counts => {
                let body = json!({"consumerGroup": group, "acknowledgments": items,
                                  "answer": "counts"});
                (false, body)
            }
            Form::Transaction(to) | Form::Lent(to) => {
                let mut operations = items;
                for op in &mut operations {
                    op["type"] = json!("ack");
                    op["consumerGroup"] = json!(group);
                }
                let mut pushed = Vec::new();
                for &queue in to {
                    let id = format!("done-{}", fresh());
                    pushed.push(json!({"queue": queue, "partition": "p", "payload": {},
                                       "transactionId": id}));
                    pushes.push((queue, id));
                }
                operations.push(json!({"type": "push", "items": pushed}));
                let mut body = json!({ "operations": operations });
                if lent {
                    body["requiredLeases"] = json!([self.took[0].lease]);
                }
                (true, body)
            }
        };
        vec![Request { txn, acks, body }]
    }

    /// What is wrong once it was told that all it took is acknowledged: where
    /// it reads on is not after these messages, a lease still holds, or it gets
    /// them again.
    async fn faults(&self, r: &dyn Rsm) -> Vec<String> {
        let took = || self.took.iter().filter(|t| !t.lease.is_empty());
        let entry = |t: &Taken| json!({"queue": t.queue, "partition": t.partition});
        let entries: Vec<Value> = took().map(entry).collect();
        let body = json!({"consumerGroup": self.group, "entries": entries});
        let (s, b) = api(r, "POST", POSITIONS, body).await;
        assert_eq!(s, 200, "{b}");
        let mut faults = Vec::new();
        for (i, t) in took().enumerate() {
            let (queue, partition) = (t.queue, t.partition);
            let next = &b["entries"][i]["offset"];
            if *next != HOLDS {
                faults.push(format!("reads {queue}/{partition} on at {next}"));
            }
            if holds(r, &t.lease).await {
                faults.push(format!("still has a lease on {queue}/{partition}"));
            }
            if take(r, &self.group, queue, partition).await.is_some() {
                faults.push(format!("gets {queue}/{partition} again"));
            }
        }
        faults
    }
}

/// A request that acknowledges `acks` messages.
struct Request {
    /// A transaction, or an ack.
    txn: bool,
    acks: usize,
    body: Value,
}

/// What an answer says of the messages of its request.
#[derive(Debug)]
struct Answer {
    settled: usize,
    refused: usize,
    /// Why the first of them was refused, and the code of that.
    error: String,
    code: String,
}

impl Request {
    fn raw(&self) -> Vec<u8> {
        self.body.to_string().into_bytes()
    }

    /// Sent once.
    async fn once(&self, r: &dyn Rsm, cx: ReqCtx) -> Result<String, RsmError> {
        let raw = self.raw();
        if self.txn {
            return Ok(r.transaction(cx, TxnReq { raw }).await?.body);
        }
        let (queue, group) = (None, String::new());
        Ok(r.ack(cx, AckReq { queue, group, raw }).await?.body)
    }

    /// Sent until it is answered.
    async fn sent(&self, r: &dyn Rsm) -> Answer {
        let out = if self.txn {
            let req = TxnReq { raw: self.raw() };
            step_until_answered(r, ctx(), req).await.map(|o| o.body)
        } else {
            until_answered(ctx(), |cx| self.once(r, cx)).await
        };
        let out = out.unwrap_or_else(|e| panic!("{}: {e:?}", self.body));
        self.read(&serde_json::from_str(&out).expect("json"))
    }

    fn read(&self, out: &Value) -> Answer {
        let refused: Vec<&Value> = match out {
            Value::Array(rows) => {
                let items = self.body["acknowledgments"].as_array();
                let items = items.map_or(std::slice::from_ref(&self.body), Vec::as_slice);
                let its_own = |(i, row): (usize, &Value)| {
                    row["index"] == i && row["transactionId"] == items[i]["transactionId"]
                };
                assert!(
                    rows.len() == items.len() && rows.iter().enumerate().all(its_own),
                    "not a row for each message, in their order: {out}"
                );
                rows.iter().filter(|row| row["success"] != true).collect()
            }
            _ if self.body["answer"] == "counts" => {
                let failed = out["failed"].as_u64().expect("a number") as usize;
                assert!(
                    out["count"] == self.acks && out["success"] == self.acks - failed,
                    "{out}"
                );
                vec![out; failed]
            }
            // A transaction settles all of them or none.
            _ if out["success"] == true => Vec::new(),
            _ => vec![out; self.acks],
        };
        let first = |k: &str| {
            let v = refused.first().and_then(|v| v[k].as_str());
            v.unwrap_or_default().to_string()
        };
        Answer {
            settled: self.acks - refused.len(),
            refused: refused.len(),
            error: first("error"),
            code: first("code"),
        }
    }
}

impl Answer {
    /// Whether it refuses one message or a whole transaction, for partition
    /// `pid`, which no sub-cluster has. An answer by counts has no code.
    fn refuses(&self, pid: u64, form: Form) -> bool {
        let code = match form {
            Form::Counts => "",
            _ => UNKNOWN_PARTITION,
        };
        let why = format!("no partition {pid}");
        self.refused == 1 && self.code == code && self.error.contains(&why)
    }
}

/// Whether lease `lease` holds, as the answer to its renew says.
async fn holds(r: &dyn Rsm, lease: &str) -> bool {
    let req = RenewReq {
        lease_id: lease.into(),
        seconds: 600,
    };
    let out = until_answered(ctx(), |cx| r.renew(cx, req.clone())).await;
    let out = out.unwrap_or_else(|e| panic!("a renew of {lease}: {e:?}"));
    let out: Value = serde_json::from_str(&out.body).expect("json");
    out["renewed"].as_u64().expect("a number") > 0
}

/// Two sub-clusters. The tenant's home and `billing` both live in sub-cluster
/// 0, and none of their queues has a message.
async fn both_at_home(tag: &str) -> (PathBuf, Vec<Node>) {
    let (root, nodes) = two_sub_clusters(tag).await;
    billing_at_home(&nodes).await;
    for queue in [
        json!({"queue": BILLING_DONE, "namespace": "billing"}),
        json!({ "queue": HOME_DONE }),
    ] {
        let (s, b) = api(&*nodes[0].router, "POST", "/api/v1/configure", queue).await;
        assert!(s < 300, "configure: {s} {b}");
    }
    (root, nodes)
}

/// Push [`HOLDS`] messages to `partition` of `queue` through node `n`.
async fn fill(n: &Node, queue: &str, partition: &str) {
    let mut items = Vec::new();
    for _ in 0..HOLDS {
        let id = format!("m-{}", fresh());
        items.push(
            json!({"queue": queue, "partition": partition, "payload": {},
                          "transactionId": id}),
        );
    }
    let out = push(&*n.router, json!(items)).await.expect("a push").body;
    let rows: Vec<Value> = serde_json::from_str(&out).expect("a row for each");
    let there = |row: &Value| matches!(row["status"].as_str(), Some("queued" | "duplicate"));
    assert!(
        rows.len() == HOLDS && rows.iter().all(there),
        "{queue}/{partition}: {out}"
    );
}

/// What `group` takes of `partition` of `queue` through `r`: all of it, for
/// longer than a test runs. `None`: there is nothing for it.
async fn take(
    r: &dyn Rsm,
    group: &str,
    queue: &'static str,
    partition: &'static str,
) -> Option<Taken> {
    let req = PopPinnedReq {
        queue: queue.into(),
        partition: partition.into(),
        group: Some(group.into()),
        batch: 50,
        auto_ack: false,
        wait: false,
        timeout_ms: 1000,
        options: PopOptions {
            subscription_mode: "all".into(),
            lease_seconds: 600,
            ..PopOptions::default()
        },
    };
    let out = until_answered(ctx(), |cx| r.pop_pinned(cx, req.clone())).await;
    let out = out.unwrap_or_else(|e| panic!("{group} pops {queue}/{partition}: {e:?}"));
    if out.empty {
        return None;
    }
    let b: Value = serde_json::from_str(&out.body).expect("json");
    let text = |v: &Value| v.as_str().expect("a text").to_string();
    let messages = b["messages"].as_array().expect("messages");
    let txns: Vec<String> = messages.iter().map(|m| text(&m["transactionId"])).collect();
    assert_eq!(txns.len(), HOLDS, "{b}");
    Some(Taken {
        queue,
        partition,
        pid: text(&b["partitionId"]).parse().expect("a number"),
        lease: text(&b["leaseId"]),
        txns,
    })
}

/// Each of `consumers` takes what `partition` of `queue` holds, through the
/// nodes `via` in turn. One that finds nothing is out: the answer to its first
/// try was lost, and what that took is leased. [`consumers`] makes two to spare.
async fn all_take(
    via: [&Node; 2],
    consumers: &mut Vec<Consumer>,
    queue: &'static str,
    partition: &'static str,
) {
    for (i, mut c) in std::mem::take(consumers).into_iter().enumerate() {
        // Not the node that [`acknowledge`] sends its acks through.
        let r = &*via[(i + 1) % 2].router;
        if let Some(t) = take(r, &c.group, queue, partition).await {
            c.took.push(t);
            consumers.push(c);
        }
    }
}

/// Consumers acknowledge all they took, one of them in each of `forms` through
/// each of `via`: what went wrong. `what` they took is said with it.
async fn acknowledge(
    what: &str,
    via: [&Node; 2],
    forms: &[Form],
    leases: bool,
    consumers: Vec<Consumer>,
    pushes: &mut Vec<(&'static str, String)>,
) -> Vec<String> {
    let mut consumers = consumers.into_iter();
    let mut faults = Vec::new();
    for form in forms {
        for n in via {
            let c = consumers.next().expect("a consumer for each");
            let r = &*n.router;
            let mut wrong = Vec::new();
            for t in &c.took {
                if !holds(r, &t.lease).await {
                    wrong.push(format!("the renew of lease {} finds nothing", t.lease));
                }
            }
            for request in c.requests(*form, leases, pushes) {
                let answer = request.sent(r).await;
                if answer.refused > 0 {
                    wrong.push(format!("{answer:?}"));
                }
            }
            wrong.extend(c.faults(r).await);
            for w in wrong {
                faults.push(format!("{what}, {form:?}, through node {}: {w}", n.id));
            }
        }
    }
    faults
}

/// The transaction ids of what `queue` got from the transactions, sorted: as
/// node `n` has them, which is of the sub-cluster that has the queue.
async fn pushed_to(n: &Node, queue: &str) -> Vec<String> {
    // This read waits until the node has applied all that is committed.
    let read = json!({"consumerGroup": "nobody",
                      "entries": [{"queue": queue, "partition": "p"}]});
    let (s, b) = api(&*n.data, "POST", POSITIONS, read).await;
    assert_eq!(s, 200, "node {}: {b}", n.id);
    let all = vec![RecordFetch {
        queue: queue.into(),
        partition: "p".into(),
        offset: 0,
        max_bytes: 1 << 20,
    }];
    let log = until_answered(ctx(), |cx| n.data.fetch_log(cx, all.clone(), 0, 1)).await;
    let log = log.unwrap_or_else(|e| panic!("node {} reads {queue}: {e:?}", n.id));
    let ids = log[0].records.iter().map(|r| r.txn.clone());
    let mut ids: Vec<String> = ids.map(|id| id.expect("an id")).collect();
    ids.sort();
    ids
}

/// Move `billing`, or the tenant's home (`""`), to sub-cluster `to`, and wait
/// until it is there: the move's id.
async fn moved(nodes: &[Node], ns: &str, to: usize) -> String {
    let (path, mv) = match ns {
        "" => (
            "/api/v1/cluster/homes/move",
            json!({"tenant": TENANT, "to": to}),
        ),
        _ => (
            "/api/v1/cluster/moves",
            json!({"tenant": TENANT, "namespaces": [ns], "to": to}),
        ),
    };
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        let (s, b) = api(&*nodes[4].router, "POST", path, mv.clone()).await;
        assert_eq!(s, 201, "{b}");
        let id = b["id"].as_str().expect("an id").to_string();
        let row = move_row(nodes, &id, cat::MoveRow::ended).await;
        report_all(&nodes.iter().collect::<Vec<_>>()).await;
        if row.step == "keeping" {
            return id;
        }
        // Called off, as when the machine is too slow for its freeze.
        assert!(Instant::now() < end, "{ns:?} to {to}: {row:?}");
    }
}

/// What sub-cluster `g` says of each of `pids`.
async fn said_of(nodes: &[Node], g: usize, pids: &[u64]) -> Vec<PartitionAt> {
    let group = group_through(nodes, g);
    let ask = |cx| group.partitions_at(cx, pids.to_vec());
    until_answered(ctx(), ask).await.expect("an answer")
}

/// The keep time of the copy of `ns` that move `id` left in sub-cluster `from`
/// passes, and the copy is deleted: that sub-cluster knows nothing of `pid`, a
/// partition of it, any more.
async fn copy_goes(nodes: &[Node], id: &str, ns: &str, from: usize, pid: u64) {
    let row = catalog_row(nodes, &cat::move_key(id)).await;
    let (row, version) = row.expect("a row");
    let row = cat::MoveRow {
        keep_until_us: Some(1),
        ..serde_json::from_value(row).expect("a move's row")
    };
    write_move(nodes, &row, version).await;
    let source = leading(&nodes[from * 3..from * 3 + 3]).await;
    set_owner_row(&source.data, ns, |mut v| {
        assert_eq!(v["state"], "moved", "a kept copy: {v}");
        v["keepUntilUs"] = json!(1);
        Some(v)
    })
    .await;
    report_all(&nodes.iter().collect::<Vec<_>>()).await;
    let group = group_through(nodes, from);
    let end = Instant::now() + Duration::from_secs(60);
    while let Some(row) = owner_row(&group, ns).await {
        if row.state != Some(OwnerState::Moved) {
            break;
        }
        assert!(Instant::now() < end, "the copy of {ns:?} stays: {row:?}");
        for n in nodes {
            n.router.watch_moves().await;
        }
    }
    let said = said_of(nodes, from, &[pid]).await;
    assert_eq!(said, [PartitionAt::Unknown], "{ns:?} in {from}");
}

/// Jepsen mv-home-dlq-move of 2026-12-23, in small. The tenant's home is in
/// sub-cluster 1. `billing` is in sub-cluster 0, which it had left and come back
/// to. Neither sub-cluster has a copy of what it gave away. What a consumer took
/// of either, wherever that was then, it can acknowledge once: by the lease, or
/// by the partition id alone.
///
/// Until 2026-12-23 an ack went to the sub-cluster that its ids name, and a
/// lease with no tag was taken for one of the home of today. All that was taken
/// of `billing` was refused for good ("no partition"), in every form. A batch of
/// both namespaces was refused in part. Only what was the home's was
/// acknowledged, as it is now.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn what_was_taken_is_acknowledged_wherever_its_partition_is_now() {
    let (root, nodes) = both_at_home("acks-moved").await;
    let via = [&nodes[1], &nodes[4]];
    let mut pushes = Vec::new();

    // 1. Both live in sub-cluster 0, whose ids name nobody.
    fill(via[0], HOME, "p0").await;
    fill(via[0], BILLING, "old").await;
    let (mut two, mut at_home, mut four) = (consumers(4), consumers(12), consumers(6));
    for group in [&mut two, &mut at_home, &mut four] {
        all_take(via, group, HOME, "p0").await;
    }
    all_take(via, &mut two, BILLING, "old").await;
    let took = &two[0].took;
    assert_eq!([took[0].named(), took[1].named()], [[None; 2]; 2]);
    let (p0, old) = (took[0].pid, took[1].pid);

    // 2. `billing` went to sub-cluster 1, and sub-cluster 0 still has a copy: it
    //    refuses a whole batch for the messages of `billing` in it. Until
    //    2026-12-23 the whole batch then went to sub-cluster 1, which refused
    //    the home's messages.
    let id = moved(&nodes, "billing", 1).await;
    let what = "one batch, half of which moved";
    let batches = [Form::Batch, Form::Counts];
    let mut faults = acknowledge(what, via, &batches, true, two, &mut pushes).await;
    copy_goes(&nodes, &id, "billing", 0, old).await;
    fill(via[0], BILLING, "new").await;
    let mut tagged = consumers(12);
    for group in [&mut tagged, &mut four] {
        all_take(via, group, BILLING, "new").await;
    }
    let new = tagged[0].took[0].pid;

    // 3. It came back, and then the home went to sub-cluster 1.
    let id = moved(&nodes, "billing", 0).await;
    copy_goes(&nodes, &id, "billing", 1, new).await;
    let id = moved(&nodes, "", 1).await;
    copy_goes(&nodes, &id, "", 0, p0).await;
    fill(via[0], HOME, "p1").await;
    let (mut untagged, mut home_id) = (consumers(12), consumers(10));
    let (mut low_id, mut high_id) = (consumers(10), consumers(10));
    for group in [&mut untagged, &mut low_id, &mut four] {
        all_take(via, group, BILLING, "old").await;
    }
    all_take(via, &mut high_id, BILLING, "new").await;
    all_take(via, &mut home_id, HOME, "p0").await;
    all_take(via, &mut four, HOME, "p1").await;

    // Each sub-cluster has a partition that it made and one that the other made.
    let p1 = four[0].took[3].pid;
    let (here, unknown) = (PartitionAt::Here, PartitionAt::Unknown);
    let pids = [old, new, p0, p1];
    let said = said_of(&nodes, 0, &pids).await;
    assert_eq!(said, [here, here, unknown, unknown]);
    let said = said_of(&nodes, 1, &pids).await;
    assert_eq!(said, [unknown, unknown, here, here]);
    // `four` took `p0` in sub-cluster 0, `new` in 1, `old` in 0 and `p1` in 1.
    let named: Vec<_> = four[0].took.iter().map(Taken::named).collect();
    assert_eq!(named, [[None; 2], [Some(1); 2], [None; 2], [Some(1); 2]]);

    // Each sub-cluster first gets the batch's messages of one partition that it
    // has and of one that it does not have, and then those that the other one
    // did not know. They are another request: under the id of the first one it
    // would answer what it answered then.
    let at_once = [Form::Batch, Form::Counts, Form::Transaction(BOTH)];
    for (what, forms, leases, consumers) in [
        // Refused until 2026-12-23.
        ("taken where it stayed", &IN_BILLING[..], true, untagged),
        ("taken while it was away", &IN_BILLING[..], true, tagged),
        ("by a low partition id", &IN_BILLING[..5], false, low_id),
        ("by a high partition id", &IN_BILLING[..5], false, high_id),
        ("one batch of all four", &at_once[..], true, four),
        // Acknowledged before too.
        ("the home's, taken before", &IN_HOME[..], true, at_home),
        ("the home's, by its id", &IN_HOME[..5], false, home_id),
    ] {
        let wrong = acknowledge(what, via, forms, leases, consumers, &mut pushes).await;
        faults.extend(wrong);
    }
    assert!(
        faults.is_empty(),
        "{} faults:\n{}",
        faults.len(),
        faults.join("\n")
    );

    // Each transaction is carried out once, whatever it was sent to before.
    for (queue, n) in [(HOME_DONE, via[1]), (BILLING_DONE, via[0])] {
        let of_queue = pushes.iter().filter(|(q, _)| *q == queue);
        let mut ids: Vec<String> = of_queue.map(|(_, id)| id.clone()).collect();
        ids.sort();
        assert_eq!(pushed_to(n, queue).await, ids, "{queue}");
    }
    let hits: u64 = nodes.iter().map(|n| n.data.backstop_hits()).sum();
    assert_eq!(hits, 0);
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// A partition that no sub-cluster has is refused for good, and the refusal has
/// a code. The other messages of the batch are settled. While a sub-cluster that
/// may have the partition does not answer, nothing is refused: the call is to be
/// sent again. A retired one has nothing, and nobody waits for its answer.
///
/// Until 2026-12-23 the first answer was the last word. `billing` lives in
/// sub-cluster 1, which is down; sub-cluster 0 made its partition and does not
/// have it any more: the acks were refused for good. The rest was as it is now,
/// without the code. It has to stay so when every sub-cluster is asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn only_a_partition_that_no_sub_cluster_has_is_refused() {
    let (root, mut nodes) = both_at_home("acks-unknown").await;
    let via = [&nodes[1], &nodes[4]];
    let mut pushes = Vec::new();
    fill(via[0], HOME, "p0").await;
    fill(via[0], BILLING, "old").await;
    let (mut beside, mut later, mut away) = (consumers(8), consumers(3), consumers(1));
    for group in [&mut beside, &mut later] {
        all_take(via, group, HOME, "p0").await;
    }
    all_take(via, &mut away, BILLING, "old").await;
    let away = away.swap_remove(0);
    let id = moved(&nodes, "billing", 1).await;
    copy_goes(&nodes, &id, "billing", 0, away.took[0].pid).await;

    // 1. Ids that nobody gave out: one below every range, one of sub-cluster 1's.
    let unknown = [999_999, pid_floor(1) + 999_999];
    let nobody = |pid: u64| Consumer {
        group: "nobody".into(),
        took: vec![nobodys(pid)],
    };
    for pid in unknown {
        for form in &IN_HOME[..5] {
            for n in via {
                for request in nobody(pid).requests(*form, false, &mut pushes) {
                    let answer = request.sent(&*n.router).await;
                    let at = format!("{pid}, {form:?}, through node {}", n.id);
                    assert!(answer.refuses(pid, *form), "{at}: {answer:?}");
                }
            }
        }
    }
    let mut beside = beside.into_iter();
    for pid in unknown {
        for form in [Form::Batch, Form::Counts] {
            for n in via {
                let r = &*n.router;
                let mut c = beside.next().expect("a consumer for each");
                c.took.push(nobodys(pid));
                for request in c.requests(form, true, &mut pushes) {
                    let answer = request.sent(r).await;
                    let ok = answer.settled == HOLDS && answer.refuses(pid, form);
                    let at = format!("{pid}, {form:?}, through node {}", n.id);
                    assert!(ok, "beside {at}: {answer:?}");
                }
                assert_eq!(c.faults(r).await, Vec::<String>::new());
            }
        }
    }
    for (queue, n) in [(HOME_DONE, via[0]), (BILLING_DONE, via[1])] {
        let none: Vec<String> = Vec::new();
        assert_eq!(pushed_to(n, queue).await, none, "of what was refused");
    }

    // 2. Sub-cluster 1 is down, and has what `away` took. Nothing of this is
    //    settled, so one consumer can send it in each form.
    close(nodes.split_off(3)).await;
    let r = &*nodes[1].router;
    let quick = || ReqCtx::new(TENANT, Deadline::after(Duration::from_secs(2)));
    let here = &IN_HOME[..4];
    for (c, leases) in [(&away, true), (&away, false), (&nobody(999_999), false)] {
        for form in here {
            let request = c.requests(*form, leases, &mut pushes).swap_remove(0);
            let out = request.once(r, quick()).await;
            let again = matches!(&out, Err(e) if e.not_now());
            assert!(again, "{}, {form:?}, leases: {leases}: {out:?}", c.group);
        }
    }
    // What sub-cluster 0 has is settled all the same.
    for (c, form) in later.iter().zip(&here[1..]) {
        for request in c.requests(*form, true, &mut pushes) {
            let answer = request.sent(r).await;
            assert_eq!(answer.refused, 0, "{form:?}: {answer:?}");
        }
    }

    // 3. It is retired.
    let key = cat::sub_key(1);
    let (mut value, version) = catalog_row(&nodes, &key).await.expect("a row");
    value["state"] = json!("retired");
    let w = CatalogWrite {
        key,
        value,
        if_version: Some(version),
    };
    let catalog = catalog_leader(&nodes).await.catalog.as_ref().expect("led");
    assert!(write_row(&**catalog, w).await);
    report_all(&nodes.iter().collect::<Vec<_>>()).await;
    for pid in unknown {
        for form in here {
            for request in nobody(pid).requests(*form, false, &mut pushes) {
                let answer = request.sent(r).await;
                assert!(answer.refuses(pid, *form), "{pid}, {form:?}: {answer:?}");
            }
        }
    }
    assert!(!holds(r, &away.took[0].lease).await, "nobody has it");
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}
