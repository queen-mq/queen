//! Kafka transactions: buffer on the raft leader, commit as ONE Queen
//! transaction.
//!
//! A transactional producer's records and offsets are held in memory on the
//! raft leader (which is every partition's leader and every coordinator, so
//! Produce, TxnOffsetCommit and EndTxn all reach it) until `EndTxn(commit)`,
//! which writes them through one `POST /api/v1/transaction`: pushes, positions
//! and the fence below, one raft entry, all or nothing. Abort drops them. No
//! uncommitted record ever enters the log, so `read_committed` is free (the
//! last stable offset is the high watermark) and there are no markers.
//!
//! The identity is durable, in one KV row per `transactional.id`:
//!
//! ```text
//!   namespace  queen-kafka
//!   key        qk:txn:<transactional.id>
//!   value      {"pid":<i64>,"epoch":<i16>,"state":"ready"|"open"|"committed"|"aborted","token":<u64>,"timeoutMs":<i32>}
//! ```
//!
//! Every step writes it with `expect` = the version this leader last saw, so a
//! newer producer (InitProducerId bumps the epoch) or another leader fences
//! this one: a commit carries that write as a `required` precondition, and a
//! fenced commit writes nothing at all. `"open"` is written when a
//! transaction starts, so a new leader that meets it knows a transaction's
//! records were held by the old one and are lost: that transaction can only
//! abort (`INVALID_TXN_STATE` to anything else). `token` names the transaction,
//! so a commit whose answer was lost is recognized when the client retries it.
//! A commit the broker refuses with a reason that means "retry" (`reserved`:
//! another transaction or a checkpoint held one of its positions for the
//! broker's whole wait; `unavailable`) wrote nothing: the transaction stays
//! open, and EndTxn answers `CONCURRENT_TRANSACTIONS`, which every client
//! sends again on its own.
//!
//! The row expires a week after its last write, as Kafka forgets an id after
//! `transactional.id.expiration.ms`. In memory each id has its own lock, so a
//! commit waiting on raft holds back only its own producer, and an id no call
//! used for ten minutes is dropped: its row brings it back.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::sync::OwnedMutexGuard;

use crate::core::{CallError, PositionOp, Queen, RawPush};
use crate::errors::*;
use crate::topics::{now_ms, NS};

pub const KEY_PREFIX: &str = "qk:txn:";
/// Record bytes one transaction may hold.
pub const MAX_TXN_BYTES: usize = 8 << 20;
/// Records one transaction may hold.
pub const MAX_TXN_RECORDS: usize = 50_000;
/// Partitions one transaction may span.
pub const MAX_TXN_PARTITIONS: usize = 1_000;
/// Record bytes held across every open transaction of this node.
pub const MAX_HELD_BYTES: usize = 256 << 20;
/// `transaction.max.timeout.ms`: one hour, Flink's default ask.
pub const MAX_TIMEOUT_MS: i32 = 3_600_000;
/// `transactional.id.expiration.ms`, Kafka's default: a row no producer
/// writes for a week expires, as Kafka forgets the id.
pub const ROW_TTL_S: i64 = 7 * 24 * 3600;
/// An id no call used for this long leaves memory; its row brings it back.
const IDLE: Duration = Duration::from_secs(600);
/// The timeout of an id whose row does not carry one (an older broker wrote it).
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);

pub const PRODUCER_FENCED: i16 = 90;
pub const INVALID_PRODUCER_EPOCH: i16 = 47;
pub const INVALID_TXN_STATE: i16 = 48;
pub const INVALID_PRODUCER_ID_MAPPING: i16 = 49;
pub const INVALID_TRANSACTION_TIMEOUT: i16 = 50;
pub const CONCURRENT_TRANSACTIONS: i16 = 51;

pub fn key(tid: &str) -> String {
    format!("{KEY_PREFIX}{tid}")
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Stage {
    /// No transaction open.
    Ready,
    /// A transaction this node holds.
    Open(Open),
    /// The row says a transaction was open, and its records were held by a
    /// leader that is gone: it can only abort.
    Lost,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct Open {
    token: u64,
    started: Option<Instant>,
    partitions: BTreeSet<(String, i32)>,
    groups: BTreeSet<String>,
    records: Vec<RawPush>,
    bytes: usize,
    offsets: BTreeMap<(String, String, i32), PositionOp>,
    /// A commit was sent and its outcome is unknown.
    committing: bool,
}

#[derive(Debug, Clone)]
struct Txn {
    pid: i64,
    epoch: i16,
    /// The KV row's version as this node last wrote or read it.
    version: i64,
    timeout: Duration,
    stage: Stage,
    /// The last transaction ended here: its token and whether it committed,
    /// for an EndTxn retried after its answer was lost.
    last_end: Option<(u64, bool)>,
    /// The producer's token: what the timeout sweep writes the row with.
    bearer: Option<String>,
}

/// One transactional id, behind its own lock: a call on one id never waits
/// for a call on another.
struct Entry {
    tid: String,
    txn: Option<Txn>,
    /// Taken out of the map (cleared or evicted): a call that locks it late
    /// looks the id up again.
    dead: bool,
    /// When a call last used it.
    used: Instant,
}

type Slot = Arc<tokio::sync::Mutex<Entry>>;

/// An id locked for one call. An id that holds nothing when the call ends
/// (no row, or a commit that asked to read the row again) leaves the map.
struct Locked<'a> {
    txns: &'a Txns,
    slot: Slot,
    entry: OwnedMutexGuard<Entry>,
}

impl std::ops::Deref for Locked<'_> {
    type Target = Entry;
    fn deref(&self) -> &Entry {
        &self.entry
    }
}

impl std::ops::DerefMut for Locked<'_> {
    fn deref_mut(&mut self) -> &mut Entry {
        &mut self.entry
    }
}

impl Drop for Locked<'_> {
    fn drop(&mut self) {
        if self.entry.txn.is_none() && !self.entry.dead {
            self.entry.dead = true;
            self.txns.unmap(&self.entry.tid, &self.slot);
        }
    }
}

/// The ids a node held when it stopped leading, for [`Txns::release`].
pub struct Cleared(Vec<Slot>);

/// Clears a flag when dropped.
struct Reset<'a>(&'a AtomicBool);

impl Drop for Reset<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// The transaction coordinator of this node: meaningful only while it leads.
pub struct Txns {
    queen: Queen,
    slots: Mutex<HashMap<String, Slot>>,
    held: AtomicU64,
    tokens: AtomicU64,
    node: Mutex<i64>,
    /// One expiry sweep at a time.
    sweeping: AtomicBool,
}

/// The row as stored.
#[derive(Debug, Clone, PartialEq)]
struct Row {
    pid: i64,
    epoch: i16,
    state: String,
    token: u64,
    version: i64,
    /// The producer's transaction timeout, when the row carries it.
    timeout: Option<Duration>,
}

/// The row's value.
fn row_value(pid: i64, epoch: i16, state: &str, token: u64, timeout: Duration) -> Value {
    json!({
        "pid": pid,
        "epoch": epoch,
        "state": state,
        "token": token,
        "timeoutMs": timeout.as_millis() as u64,
    })
}

impl Txns {
    pub fn new(queen: Queen) -> Txns {
        Txns {
            queen,
            slots: Mutex::new(HashMap::new()),
            held: AtomicU64::new(0),
            tokens: AtomicU64::new(now_ms() as u64),
            node: Mutex::new(0),
            sweeping: AtomicBool::new(false),
        }
    }

    pub fn set_node(&self, node: i32) {
        *self.node.lock().unwrap_or_else(|p| p.into_inner()) = i64::from(node.max(0));
    }

    /// This node stopped leading: what it held is lost, and the rows say so.
    /// The map is empty from here on; [`Txns::release`] drops what each id
    /// held, after a call still running on it returns.
    pub fn clear(&self) -> Cleared {
        let mut slots = self.slots.lock().unwrap_or_else(|p| p.into_inner());
        Cleared(slots.drain().map(|(_, s)| s).collect())
    }

    pub async fn release(&self, cleared: Cleared) {
        for slot in cleared.0 {
            let mut e = slot.lock_owned().await;
            e.dead = true;
            if let Some(Txn {
                stage: Stage::Open(o),
                ..
            }) = e.txn.take()
            {
                self.held.fetch_sub(o.bytes as u64, Ordering::Relaxed);
            }
        }
    }

    /// The id locked for one call, created when absent.
    async fn lock(&self, tid: &str) -> Locked<'_> {
        loop {
            let slot = {
                let mut slots = self.slots.lock().unwrap_or_else(|p| p.into_inner());
                match slots.get(tid) {
                    Some(s) => Arc::clone(s),
                    None => {
                        let s: Slot = Arc::new(tokio::sync::Mutex::new(Entry {
                            tid: tid.to_string(),
                            txn: None,
                            dead: false,
                            used: Instant::now(),
                        }));
                        slots.insert(tid.to_string(), Arc::clone(&s));
                        s
                    }
                }
            };
            let mut entry = Arc::clone(&slot).lock_owned().await;
            if !entry.dead {
                entry.used = Instant::now();
                return Locked {
                    txns: self,
                    slot,
                    entry,
                };
            }
        }
    }

    /// Take `slot` out of the map, unless the id has a newer one there.
    fn unmap(&self, tid: &str, slot: &Slot) {
        let mut slots = self.slots.lock().unwrap_or_else(|p| p.into_inner());
        if slots.get(tid).is_some_and(|s| Arc::ptr_eq(s, slot)) {
            slots.remove(tid);
        }
    }

    fn new_pid(&self) -> i64 {
        let seq = self.tokens.fetch_add(1, Ordering::Relaxed) as i64;
        let node = *self.node.lock().unwrap_or_else(|p| p.into_inner());
        // Bit 62 set: never one of the idempotent ids (clock << 20, below it).
        (1i64 << 62) | ((now_ms() & ((1 << 40) - 1)) << 20) | ((node & 0xf) << 16) | (seq & 0xffff)
    }

    fn new_token(&self) -> u64 {
        self.tokens.fetch_add(1, Ordering::Relaxed)
    }

    async fn read_row(&self, bearer: Option<&str>, tid: &str) -> Result<Option<Row>, CallError> {
        let ops = [crate::core::KvOp::GetMany {
            ns: NS.to_string(),
            keys: vec![key(tid)],
        }];
        let answer = self.queen.kv(bearer, &ops).await?.into_iter().next();
        let Some(row) = answer.and_then(|a| a.rows.into_iter().next()) else {
            return Ok(None);
        };
        let v = &row.value;
        Ok(Some(Row {
            pid: v.get("pid").and_then(Value::as_i64).unwrap_or(-1),
            epoch: v.get("epoch").and_then(Value::as_i64).unwrap_or(-1) as i16,
            state: v
                .get("state")
                .and_then(Value::as_str)
                .unwrap_or("ready")
                .to_string(),
            token: v.get("token").and_then(Value::as_u64).unwrap_or(0),
            version: row.version,
            timeout: v
                .get("timeoutMs")
                .and_then(Value::as_u64)
                .filter(|ms| (1..=MAX_TIMEOUT_MS as u64).contains(ms))
                .map(Duration::from_millis),
        }))
    }

    /// Write the row at `expect`; the new version, or `None` when the version
    /// moved (another producer or leader wrote it).
    async fn write_row(
        &self,
        bearer: Option<&str>,
        tid: &str,
        expect: i64,
        value: Value,
    ) -> Result<Option<i64>, CallError> {
        let ops = [crate::core::KvOp::put_at(NS, &key(tid), value, expect).expiring(ROW_TTL_S)];
        let a = self.queen.kv(bearer, &ops).await?.into_iter().next();
        Ok(a.filter(|a| a.applied != Some(false)).map(|a| a.version))
    }

    /// InitProducerId for a transactional id: the id it keeps across restarts,
    /// at the next epoch, which fences every older producer of it.
    pub async fn init(
        &self,
        bearer: Option<&str>,
        tid: &str,
        timeout_ms: i32,
        asked: (i64, i16),
    ) -> Result<(i64, i16), i16> {
        if !(1..=MAX_TIMEOUT_MS).contains(&timeout_ms) {
            return Err(INVALID_TRANSACTION_TIMEOUT);
        }
        let timeout = Duration::from_millis(timeout_ms as u64);
        let mut e = self.lock(tid).await;
        let row = self
            .read_row(bearer, tid)
            .await
            .map_err(|e| of_call_for_group(&e))?;
        let (pid, epoch, expect) = match &row {
            None => (self.new_pid(), 0i16, 0i64),
            Some(r) => {
                // KIP-360: a producer that names its id and epoch must still
                // hold them.
                if asked.0 >= 0 && (asked.0 != r.pid || asked.1 != r.epoch) {
                    return Err(PRODUCER_FENCED);
                }
                if r.epoch >= i16::MAX - 1 {
                    (self.new_pid(), 0, r.version)
                } else {
                    (r.pid, r.epoch + 1, r.version)
                }
            }
        };
        let value = row_value(pid, epoch, "ready", 0, timeout);
        let version = match self.write_row(bearer, tid, expect, value).await {
            Ok(Some(v)) => v,
            Ok(None) => return Err(CONCURRENT_TRANSACTIONS),
            Err(e) => return Err(of_call_for_group(&e)),
        };
        if let Some(old) = e.txn.replace(Txn {
            pid,
            epoch,
            version,
            timeout,
            stage: Stage::Ready,
            last_end: None,
            bearer: bearer.map(str::to_string),
        }) {
            if let Stage::Open(o) = old.stage {
                self.held.fetch_sub(o.bytes as u64, Ordering::Relaxed);
                tracing::info!(target: "kafka", %tid, "a newer producer fenced an open transaction; its records are dropped");
            }
        }
        Ok((pid, epoch))
    }

    /// The transaction of `tid`, checked against the producer's id and epoch,
    /// read from the row when this node does not hold it.
    async fn held<'a>(
        &self,
        slot: &'a mut Option<Txn>,
        bearer: Option<&str>,
        tid: &str,
        pid: i64,
        epoch: i16,
    ) -> Result<&'a mut Txn, i16> {
        if slot.is_none() {
            let row = self
                .read_row(bearer, tid)
                .await
                .map_err(|e| of_call_for_group(&e))?
                .ok_or(INVALID_PRODUCER_ID_MAPPING)?;
            *slot = Some(Txn {
                pid: row.pid,
                epoch: row.epoch,
                version: row.version,
                timeout: row.timeout.unwrap_or(DEFAULT_TIMEOUT),
                stage: if row.state == "open" {
                    Stage::Lost
                } else {
                    Stage::Ready
                },
                last_end: matches!(row.state.as_str(), "committed" | "aborted")
                    .then_some((row.token, row.state == "committed")),
                bearer: None,
            });
        }
        let t = slot.as_mut().expect("loaded above");
        if t.pid != pid {
            return Err(INVALID_PRODUCER_ID_MAPPING);
        }
        if t.epoch != epoch {
            return Err(INVALID_PRODUCER_EPOCH);
        }
        if bearer.is_some() && t.bearer.as_deref() != bearer {
            t.bearer = bearer.map(str::to_string);
        }
        Ok(t)
    }

    /// Open a transaction on a Ready one: the row says `open` from here on.
    async fn begin(&self, bearer: Option<&str>, tid: &str, t: &mut Txn) -> Result<(), i16> {
        match &t.stage {
            Stage::Open(_) => return Ok(()),
            Stage::Lost => return Err(INVALID_TXN_STATE),
            Stage::Ready => {}
        }
        let token = self.new_token();
        let value = row_value(t.pid, t.epoch, "open", token, t.timeout);
        match self.write_row(bearer, tid, t.version, value).await {
            Ok(Some(v)) => {
                t.version = v;
                t.stage = Stage::Open(Open {
                    token,
                    started: Some(Instant::now()),
                    ..Open::default()
                });
                Ok(())
            }
            Ok(None) => Err(PRODUCER_FENCED),
            Err(e) => Err(of_call_for_group(&e)),
        }
    }

    pub async fn add_partitions(
        &self,
        bearer: Option<&str>,
        tid: &str,
        pid: i64,
        epoch: i16,
        partitions: &[(String, i32)],
    ) -> i16 {
        let mut e = self.lock(tid).await;
        let t = match self.held(&mut e.txn, bearer, tid, pid, epoch).await {
            Ok(t) => t,
            Err(e) => return e,
        };
        if let Err(e) = self.begin(bearer, tid, t).await {
            return e;
        }
        let Stage::Open(o) = &mut t.stage else {
            return INVALID_TXN_STATE;
        };
        if o.committing {
            return CONCURRENT_TRANSACTIONS;
        }
        for p in partitions {
            o.partitions.insert(p.clone());
        }
        if o.partitions.len() > MAX_TXN_PARTITIONS {
            return INVALID_TXN_STATE;
        }
        NONE
    }

    pub async fn add_offsets(
        &self,
        bearer: Option<&str>,
        tid: &str,
        pid: i64,
        epoch: i16,
        group: &str,
    ) -> i16 {
        let mut e = self.lock(tid).await;
        let t = match self.held(&mut e.txn, bearer, tid, pid, epoch).await {
            Ok(t) => t,
            Err(e) => return e,
        };
        if let Err(e) = self.begin(bearer, tid, t).await {
            return e;
        }
        let Stage::Open(o) = &mut t.stage else {
            return INVALID_TXN_STATE;
        };
        o.groups.insert(group.to_string());
        NONE
    }

    /// The records of one transactional produce, held until the commit.
    pub async fn stage_records(
        &self,
        bearer: Option<&str>,
        tid: &str,
        pid: i64,
        epoch: i16,
        partition: (&str, i32),
        records: Vec<RawPush>,
    ) -> i16 {
        let mut e = self.lock(tid).await;
        let t = match self.held(&mut e.txn, bearer, tid, pid, epoch).await {
            Ok(t) => t,
            Err(e) => return e,
        };
        let Stage::Open(o) = &mut t.stage else {
            return INVALID_TXN_STATE;
        };
        if o.committing {
            return CONCURRENT_TRANSACTIONS;
        }
        if !o
            .partitions
            .contains(&(partition.0.to_string(), partition.1))
        {
            return INVALID_TXN_STATE;
        }
        let bytes: usize = records.iter().map(|r| r.payload.len()).sum();
        if o.records.len() + records.len() > MAX_TXN_RECORDS
            || o.bytes + bytes > MAX_TXN_BYTES
            || self.held.load(Ordering::Relaxed) as usize + bytes > MAX_HELD_BYTES
        {
            return MESSAGE_TOO_LARGE;
        }
        self.held.fetch_add(bytes as u64, Ordering::Relaxed);
        o.bytes += bytes;
        o.records.extend(records);
        NONE
    }

    /// The offsets of one TxnOffsetCommit, held until the commit.
    pub async fn stage_offsets(
        &self,
        bearer: Option<&str>,
        tid: &str,
        pid: i64,
        epoch: i16,
        offsets: Vec<PositionOp>,
    ) -> i16 {
        let mut e = self.lock(tid).await;
        let t = match self.held(&mut e.txn, bearer, tid, pid, epoch).await {
            Ok(t) => t,
            Err(e) => return e,
        };
        if let Err(e) = self.begin(bearer, tid, t).await {
            return e;
        }
        let Stage::Open(o) = &mut t.stage else {
            return INVALID_TXN_STATE;
        };
        if o.committing {
            return CONCURRENT_TRANSACTIONS;
        }
        for op in offsets {
            let p: i32 = op.partition.parse().unwrap_or(-1);
            o.groups.insert(op.group.clone());
            o.offsets
                .insert((op.group.clone(), op.queue.clone(), p), op);
        }
        NONE
    }

    /// EndTxn.
    pub async fn end(
        &self,
        bearer: Option<&str>,
        tid: &str,
        pid: i64,
        epoch: i16,
        commit: bool,
    ) -> i16 {
        let mut e = self.lock(tid).await;
        let t = match self.held(&mut e.txn, bearer, tid, pid, epoch).await {
            Ok(t) => t,
            Err(e) => return e,
        };
        let open = match &t.stage {
            Stage::Open(o) => o.clone(),
            Stage::Ready => {
                // A retry of an EndTxn whose answer was lost, or a transaction
                // that never added anything.
                return match t.last_end {
                    Some((_, c)) if c == commit => NONE,
                    _ if !commit => NONE,
                    _ => INVALID_TXN_STATE,
                };
            }
            Stage::Lost if commit => return INVALID_TXN_STATE,
            Stage::Lost => Open::default(),
        };
        if !commit {
            let value = row_value(t.pid, t.epoch, "aborted", open.token, t.timeout);
            return match self.write_row(bearer, tid, t.version, value).await {
                Ok(Some(v)) => {
                    t.version = v;
                    self.held.fetch_sub(open.bytes as u64, Ordering::Relaxed);
                    t.stage = Stage::Ready;
                    t.last_end = Some((open.token, false));
                    NONE
                }
                Ok(None) => PRODUCER_FENCED,
                Err(e) => of_call_for_group(&e),
            };
        }
        // A commit retried after an unknown outcome: did the first one land?
        if open.committing {
            match self.read_row(bearer, tid).await {
                Ok(Some(r)) if r.token == open.token && r.state == "committed" => {
                    t.version = r.version;
                    self.held.fetch_sub(open.bytes as u64, Ordering::Relaxed);
                    t.stage = Stage::Ready;
                    t.last_end = Some((open.token, true));
                    return NONE;
                }
                Ok(_) => {}
                Err(e) => return of_call_for_group(&e),
            }
        }
        if let Stage::Open(o) = &mut t.stage {
            o.committing = true;
        }
        let fence = crate::core::KvOp::fence(
            NS,
            &key(tid),
            row_value(t.pid, t.epoch, "committed", open.token, t.timeout),
            t.version,
        )
        .expiring(ROW_TTL_S);
        let positions: Vec<PositionOp> = open.offsets.values().cloned().collect();
        let outcome = self
            .queen
            .transaction(bearer, &open.records, &[fence], &positions)
            .await;
        let mut forget = false;
        let code = match outcome {
            Ok(Committed::Done { fence_version }) => {
                self.held.fetch_sub(open.bytes as u64, Ordering::Relaxed);
                match fence_version {
                    Some(v) => {
                        t.version = v;
                        t.stage = Stage::Ready;
                        t.last_end = Some((open.token, true));
                    }
                    // The answer did not carry the row's new version: the next
                    // call reads the row again.
                    None => forget = true,
                }
                NONE
            }
            Ok(Committed::Fenced) => {
                // Nothing was written: a newer producer or leader holds the id.
                self.held.fetch_sub(open.bytes as u64, Ordering::Relaxed);
                t.stage = Stage::Ready;
                PRODUCER_FENCED
            }
            Ok(Committed::Busy(why)) => {
                // Nothing was written, and the same commit can land: the
                // transaction stays open with its records, and the client
                // sends its EndTxn again on CONCURRENT_TRANSACTIONS, as every
                // Kafka client does. Answered INVALID_TXN_STATE, a refusal the
                // broker asks to retry killed the producer (fatal in the Java
                // client): ten producers committing one group's offsets on the
                // same partitions met it in Jepsen.
                tracing::debug!(target: "kafka", %tid, %why, "a transaction commit was refused for now; held for the retry");
                if let Stage::Open(o) = &mut t.stage {
                    o.committing = false;
                }
                CONCURRENT_TRANSACTIONS
            }
            Ok(Committed::Refused(why)) => {
                tracing::warn!(target: "kafka", %tid, %why, "a transaction commit was refused; it is aborted");
                self.held.fetch_sub(open.bytes as u64, Ordering::Relaxed);
                t.stage = Stage::Ready;
                INVALID_TXN_STATE
            }
            Err(e) => {
                // Unknown outcome: held, and the retry finds out.
                tracing::warn!(target: "kafka", %tid, error = %e, "a transaction commit has no answer; held for the retry");
                CONCURRENT_TRANSACTIONS
            }
        };
        if forget {
            e.txn = None;
        }
        code
    }

    /// Abort what has outlived its timeout; the producer is fenced, as Kafka's
    /// coordinator fences it, by the epoch its next InitProducerId bumps. An
    /// id in a call waits for the next sweep; an idle one leaves memory.
    pub async fn expire(&self) {
        if self.sweeping.swap(true, Ordering::AcqRel) {
            return;
        }
        let _done = Reset(&self.sweeping);
        let slots: Vec<Slot> = {
            let slots = self.slots.lock().unwrap_or_else(|p| p.into_inner());
            slots.values().cloned().collect()
        };
        for slot in slots {
            let Ok(mut guard) = Arc::clone(&slot).try_lock_owned() else {
                continue;
            };
            let e = &mut *guard;
            if e.dead {
                continue;
            }
            if let Some(t) = e.txn.as_mut() {
                self.abort_timed_out(&e.tid, t).await;
            }
            let holds = matches!(
                &e.txn,
                Some(Txn {
                    stage: Stage::Open(_),
                    ..
                })
            );
            if !holds && e.used.elapsed() > IDLE {
                e.dead = true;
                self.unmap(&e.tid, &slot);
            }
        }
    }

    async fn abort_timed_out(&self, tid: &str, t: &mut Txn) {
        let (token, bytes) = match &t.stage {
            Stage::Open(o)
                if !o.committing && o.started.is_some_and(|s| s.elapsed() > t.timeout) =>
            {
                (o.token, o.bytes)
            }
            _ => return,
        };
        // The epoch moves on: the timed-out producer is fenced.
        let value = row_value(
            t.pid,
            t.epoch.saturating_add(1),
            "aborted",
            token,
            t.timeout,
        );
        let bearer = t.bearer.clone();
        if let Ok(Some(v)) = self
            .write_row(bearer.as_deref(), tid, t.version, value)
            .await
        {
            t.version = v;
            t.epoch = t.epoch.saturating_add(1);
        }
        self.held.fetch_sub(bytes as u64, Ordering::Relaxed);
        t.stage = Stage::Ready;
        t.last_end = Some((token, false));
        tracing::info!(target: "kafka", %tid, "a transaction passed its timeout and was aborted");
    }
}

/// What a transaction commit did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Committed {
    Done {
        fence_version: Option<i64>,
    },
    /// The fence's precondition was lost: nothing was written.
    Fenced,
    /// Refused, nothing written, and the same commit can land a moment later:
    /// another transaction or a checkpoint held a cursor it positions for the
    /// broker's whole wait (`reserved`), or the leader could not read the
    /// state it needs (`unavailable`); or, for a commit over several
    /// sub-clusters (a step across namespaces), the step was aborted because
    /// another step held what it needs or a part could not be prepared now.
    Busy(String),
    /// Refused for another reason (a body too large, a bad record).
    Refused(String),
}

#[cfg(test)]
mod tests {
    //! The coordinator against a broker that answers from a script: its KV
    //! rows held in memory, its transactions answered in order.

    use super::*;
    use crate::core::{
        BoxFuture, Broker, ClusterView, FetchEntry, LocalAnswer, LocalRequest, LocalResponse,
        OrderedLocal, Permit,
    };

    /// What the broker answers a transaction.
    enum Answer {
        /// Refused with this reason, nothing written.
        Refuse(&'static str),
        /// Refused with this reason and the broker's own words for it.
        RefuseWith(&'static str, &'static str),
        /// Committed: the fence lands as a KV write would.
        Commit,
    }

    #[derive(Default)]
    struct State {
        rows: HashMap<String, (Value, i64)>,
        version: i64,
        script: std::collections::VecDeque<Answer>,
        /// Every transaction body sent, in order.
        sent: Vec<Value>,
    }

    struct Scripted(Mutex<State>);

    impl Scripted {
        fn new(script: Vec<Answer>) -> Arc<Scripted> {
            Arc::new(Scripted(Mutex::new(State {
                script: script.into(),
                ..State::default()
            })))
        }

        fn sent(&self) -> Vec<Value> {
            self.0.lock().unwrap().sent.clone()
        }

        /// A put at `expect` (0: absent): the new version, or `None` when
        /// the row is at another one.
        fn put(st: &mut State, key: &str, value: &Value, expect: i64) -> Option<i64> {
            let at = st.rows.get(key).map_or(0, |(_, v)| *v);
            if at != expect {
                return None;
            }
            st.version += 1;
            st.rows.insert(key.to_string(), (value.clone(), st.version));
            Some(st.version)
        }

        fn kv(st: &mut State, body: &Value) -> Value {
            let mut results = Vec::new();
            for (index, op) in body["operations"]
                .as_array()
                .expect("ops")
                .iter()
                .enumerate()
            {
                match op["op"].as_str() {
                    Some("getMany") => {
                        let rows: Vec<Value> = op["keys"]
                            .as_array()
                            .expect("keys")
                            .iter()
                            .filter_map(|k| {
                                let k = k.as_str().expect("key");
                                st.rows
                                    .get(k)
                                    .map(|(v, ver)| json!({"key": k, "value": v, "version": ver}))
                            })
                            .collect();
                        results.push(json!({"index": index, "rows": rows}));
                    }
                    Some("put") => {
                        let key = op["key"].as_str().expect("key");
                        let expect = op["expect"].as_i64().expect("a conditional put");
                        match Self::put(st, key, &op["value"], expect) {
                            Some(v) => {
                                results.push(json!({"index": index, "applied": true, "version": v}))
                            }
                            None => results.push(json!({"index": index, "applied": false})),
                        }
                    }
                    other => panic!("an op this script does not answer: {other:?}"),
                }
            }
            json!({"ok": true, "results": results})
        }

        fn transaction(st: &mut State, body: &Value) -> Value {
            st.sent.push(body.clone());
            match st
                .script
                .pop_front()
                .expect("a transaction the script did not plan")
            {
                Answer::Refuse(reason) => json!({
                    "transactionId": "t",
                    "success": false,
                    "reason": reason,
                    "error": "scripted refusal",
                    "results": [],
                }),
                Answer::RefuseWith(reason, error) => json!({
                    "transactionId": "t",
                    "success": false,
                    "reason": reason,
                    "error": error,
                    "results": [],
                }),
                Answer::Commit => {
                    let fence = &body["kv"][0];
                    let v = Self::put(
                        st,
                        fence["key"].as_str().expect("fence key"),
                        &fence["value"],
                        fence["expect"].as_i64().expect("fence expect"),
                    )
                    .expect("the fence holds");
                    json!({
                        "transactionId": "t",
                        "success": true,
                        "results": [{"type": "kv", "version": v}],
                    })
                }
            }
        }
    }

    impl Broker for Scripted {
        fn call(&self, req: LocalRequest) -> BoxFuture<'static, Result<LocalResponse, String>> {
            let body: Value =
                serde_json::from_str(req.body.as_deref().unwrap_or("{}")).expect("JSON");
            let mut st = self.0.lock().unwrap();
            let answer = match req.path.as_str() {
                "/api/v1/kv" => Self::kv(&mut st, &body),
                "/api/v1/transaction" => Self::transaction(&mut st, &body),
                other => panic!("a route this script does not answer: {other}"),
            };
            Box::pin(async move {
                Ok(LocalResponse {
                    status: 200,
                    retry_after: None,
                    body: answer.to_string(),
                })
            })
        }

        fn push(&self, _: Option<String>, _: Vec<RawPush>, _: Option<Permit>) -> OrderedLocal {
            unreachable!("a transaction pushes through its commit")
        }

        fn fetch(
            &self,
            _: Option<String>,
            _: Vec<FetchEntry>,
            _: i64,
            _: i64,
            _: Option<i64>,
        ) -> BoxFuture<'static, Result<LocalAnswer<crate::core::FetchRead>, String>> {
            unreachable!("the coordinator does not fetch")
        }

        fn cluster(&self) -> ClusterView {
            ClusterView::single(1, Some(1), Vec::new())
        }
    }

    const TID: &str = "jepsen-txn-5";

    /// A producer whose transaction holds one record and one offset of its
    /// consumer group, as a consume-transform-produce step does, up to its
    /// EndTxn.
    async fn open_one(txns: &Txns) -> (i64, i16) {
        let (pid, epoch) = txns.init(None, TID, 15_000, (-1, -1)).await.expect("init");
        let parts = [("out".to_string(), 0)];
        assert_eq!(
            txns.add_partitions(None, TID, pid, epoch, &parts).await,
            NONE
        );
        let record = RawPush {
            queue: "out".into(),
            partition: "0".into(),
            payload: br#"{"n":1}"#.to_vec(),
            txn: None,
        };
        let staged = txns
            .stage_records(None, TID, pid, epoch, ("out", 0), vec![record])
            .await;
        assert_eq!(staged, NONE);
        assert_eq!(txns.add_offsets(None, TID, pid, epoch, "g").await, NONE);
        let offset = PositionOp {
            queue: "in".into(),
            partition: "0".into(),
            group: "g".into(),
            offset: Some(7),
            metadata: String::new(),
        };
        assert_eq!(
            txns.stage_offsets(None, TID, pid, epoch, vec![offset])
                .await,
            NONE
        );
        (pid, epoch)
    }

    /// A commit the broker asks to retry (another transaction or a checkpoint
    /// held a cursor it positions for the broker's whole wait, or the leader
    /// could not read its state) stays open, its records and offsets held,
    /// and lands when the client sends its EndTxn again. Answered
    /// INVALID_TXN_STATE before, the Java producer it reached was dead.
    #[tokio::test]
    async fn a_commit_the_broker_asks_to_retry_lands_on_the_retry() {
        for reason in ["reserved", "unavailable"] {
            let broker = Scripted::new(vec![Answer::Refuse(reason), Answer::Commit]);
            let txns = Txns::new(Queen::new(broker.clone()));
            let (pid, epoch) = open_one(&txns).await;

            assert_eq!(
                txns.end(None, TID, pid, epoch, true).await,
                CONCURRENT_TRANSACTIONS,
                "{reason}: answered as a retry the client makes on its own"
            );
            assert_eq!(
                txns.end(None, TID, pid, epoch, true).await,
                NONE,
                "{reason}"
            );
            let sent = broker.sent();
            assert_eq!(sent.len(), 2, "{reason}");
            assert_eq!(
                sent[0], sent[1],
                "{reason}: the retry carries the same commit"
            );
            assert_eq!(
                sent[1]["operations"][0]["items"][0]["payload"],
                json!({"n": 1})
            );
            assert_eq!(sent[1]["positions"][0]["offset"], 7);

            // Done: an EndTxn sent again (its answer lost) is answered from
            // what landed, and nothing is sent.
            assert_eq!(
                txns.end(None, TID, pid, epoch, true).await,
                NONE,
                "{reason}"
            );
            assert_eq!(broker.sent().len(), 2, "{reason}");
            assert_eq!(
                txns.held.load(Ordering::Relaxed),
                0,
                "{reason}: nothing held"
            );
        }
    }

    /// A commit whose records or offsets live in several sub-clusters is a
    /// step across namespaces. Aborted because another step held what it
    /// needs (a partition it pushes to, a cursor it sets), because its
    /// deadline passed, or because a part could not be prepared now, it wrote
    /// nothing in any of them, and the same commit can land a moment later:
    /// it stays open and lands on the client's retry. Answered
    /// INVALID_TXN_STATE before, the Java producer it reached was dead
    /// (Jepsen mv-k-sub-txn-move, 2026-12-21: 31 producers). A NO a retry
    /// meets again is still final.
    #[tokio::test]
    async fn a_step_across_namespaces_that_aborted_lands_on_the_retry() {
        // The broker's own words (`rsm/planner/cross.rs`, `RsmError`).
        let passes = [
            (
                "cross_vote_no",
                "partition 2 of queue jepsen-t23 is held by step \
                 01a29910-7179-7001-8ace-ba75a693a475 across namespaces",
            ),
            (
                "cross_vote_no",
                "the cursor of g on partition 4194307 is held by step \
                 01a29910-7179-7001-8ace-ba75a693a475",
            ),
            (
                "cross_vote_no",
                "key queen-kafka-txn/jepsen-txn-5 is held by step \
                 01a29910-7179-7001-8ace-ba75a693a475 across namespaces",
            ),
            (
                "cross_vote_no",
                "the step's deadline passed before this part was prepared",
            ),
            ("retry", "no quorum-ack lease; retry"),
            ("no_leader", "no leader is known; retry after"),
            ("timeout", "the request deadline elapsed"),
            ("cross_aborted", "the step was aborted"),
        ];
        for (reason, error) in passes {
            let broker = Scripted::new(vec![Answer::RefuseWith(reason, error), Answer::Commit]);
            let txns = Txns::new(Queen::new(broker.clone()));
            let (pid, epoch) = open_one(&txns).await;
            assert_eq!(
                txns.end(None, TID, pid, epoch, true).await,
                CONCURRENT_TRANSACTIONS,
                "{reason}: {error}"
            );
            assert_eq!(
                txns.end(None, TID, pid, epoch, true).await,
                NONE,
                "{reason}: {error}"
            );
            let sent = broker.sent();
            assert_eq!(sent.len(), 2, "{error}");
            assert_eq!(
                sent[0], sent[1],
                "{error}: the retry carries the same commit"
            );
            assert_eq!(txns.held.load(Ordering::Relaxed), 0, "{error}");
        }
        let stays = [
            "cross_step_too_large: this part carries 9000000 bytes, more than 8388608 \
             (QUEEN_CROSS_STEP_PART_MAX_BYTES): a prepared part is kept whole in RAM until \
             its finish; split the transaction, or keep it in one namespace",
            "kv_precondition: a required KV precondition does not hold",
        ];
        for error in stays {
            let broker = Scripted::new(vec![Answer::RefuseWith("cross_vote_no", error)]);
            let txns = Txns::new(Queen::new(broker.clone()));
            let (pid, epoch) = open_one(&txns).await;
            let code = txns.end(None, TID, pid, epoch, true).await;
            assert!(
                code != NONE && code != CONCURRENT_TRANSACTIONS,
                "{error}: answered {code}, a retry would meet it again"
            );
            assert_eq!(
                txns.held.load(Ordering::Relaxed),
                0,
                "{error}: its records are dropped"
            );
        }
    }

    /// A commit the broker refuses for good is aborted, its records dropped:
    /// the client is told its transaction is gone.
    #[tokio::test]
    async fn a_commit_refused_for_good_is_aborted() {
        let broker = Scripted::new(vec![Answer::Refuse("too_large")]);
        let txns = Txns::new(Queen::new(broker.clone()));
        let (pid, epoch) = open_one(&txns).await;

        assert_eq!(
            txns.end(None, TID, pid, epoch, true).await,
            INVALID_TXN_STATE
        );
        assert_eq!(broker.sent().len(), 1);
        assert_eq!(
            txns.held.load(Ordering::Relaxed),
            0,
            "its records are dropped"
        );
    }
}
