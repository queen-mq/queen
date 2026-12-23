//! When each block of partitions can next have retention work (2026-12-23).
//!
//! The background scanner ([`crate::rsm::retention_scan`]) used to read every
//! partition row of the node in every round. At 59 million partitions a round
//! took 61 s; at 100 million the rows no longer fitted the store's cache, a
//! round read them from disk and took 18 minutes, and the `txns` rows it was
//! there to expire stayed in RAM meanwhile. Almost none of those partitions
//! had anything to do.
//!
//! Here partitions are grouped by pid in blocks of [`BLOCK`], and a block
//! that was looked at says when it must be looked at again:
//!
//! - what it HOLDS cannot expire before its own stamp plus its queue's limit;
//! - what ARRIVES later is stamped later than the look, so it cannot expire
//!   before the look plus the shortest limit of the block's queues. This is
//!   why no write path tells the scanner anything.
//!
//! Three things break the second rule, and each makes its blocks due at once:
//! a queue whose settings changed ([`Dues::refresh_queues`]), a partition a
//! move brings in with its old messages ([`Dues::arrived`]), and a new
//! leadership ([`Dues::default`]: nothing is known).
//!
//! Two times per block, because the two kinds of work read different things:
//!
//! - the `txns` rows, all in RAM: the first row of a partition says when its
//!   rows can expire, and only the partitions that are due have their
//!   partition row read;
//! - the partition rows, on disk past the cache: the log's limits and the
//!   cleanup of idle partitions.
//!
//! # Work that is held, and work without end
//!
//! A partition can be past its limit with nothing to do yet (its messages are
//! not consumed, an S3 sink has not stored them, a dead letter keeps it), and
//! a block of busy partitions always has something due. Looking at such a
//! block in every round is the full walk again, so it is looked at again after
//! [`Pace::again`]: at most a sixteenth of the limit later, and only as much
//! later as a full walk of this store costs. A small store waits one interval,
//! as before.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

use crate::rsm::dedup::TxnsRow;
use crate::rsm::effect::Pid;
use crate::rsm::maintenance::{self, QueueLimits, Verdict};
use crate::rsm::retention_scan::Proposal;
use crate::rsm::store::rows;
use crate::rsm::store::{keys, Keyspace, Reads, Result, StoreError, TypedReads};

/// Partitions per block, by pid.
pub(crate) const BLOCK: u64 = 2_048;

/// The part of a limit that held or endless work may be late by, and the part
/// of its time the scanner may spend on it ([`Pace::again`]).
const SHARE: i64 = 16;

/// How far behind this node's clock an entry planned before a look may still
/// be stamped when it applies after it: the pipeline's delay, with room.
const IN_FLIGHT_US: i64 = 10 * 1_000_000;

/// Rows of one partition stepped over before the walk seeks the next one.
const SAME_PID_ROWS: usize = 32;

/// The blocks up to the frontier that may still take a partition: rows of one
/// entry are applied by several threads, so a partition can appear just below
/// the last one seen, and of any queue.
const OPEN_BLOCKS: u64 = 8;

/// What stepping over a block that is not due counts for, in partitions: a
/// step holds one store read, so a long run of such blocks must end it too.
const SKIP_COST: usize = 8;

fn block_of(pid: Pid) -> u64 {
    pid / BLOCK
}

/// How often work is looked at again.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Pace {
    /// The maintenance interval, µs.
    pub every_us: i64,
    /// Partition rows read per second (`QUEEN_RAFT_RETENTION_SCAN_PER_S`).
    pub per_s: u64,
}

impl Pace {
    pub(crate) fn new(every: Duration, per_s: u64) -> Pace {
        Pace {
            every_us: i64::try_from(every.as_micros()).unwrap_or(i64::MAX).max(1),
            per_s: per_s.max(1),
        }
    }

    /// How long after a look a block whose work is held, or never ends, is
    /// looked at again, for work under a limit of `limit_us` in a store of
    /// `partitions`: the interval while the store can be walked within it, and
    /// past that never more than `limit / SHARE`.
    fn again(&self, limit_us: i64, partitions: u64) -> i64 {
        let walk_us = (partitions as f64 / self.per_s as f64 * 1e6) as i64;
        if walk_us <= self.every_us {
            return self.every_us;
        }
        (limit_us / SHARE)
            .min(walk_us.saturating_mul(SHARE))
            .max(self.every_us)
    }
}

/// A queue as the scanner knows it.
#[derive(Debug)]
struct Queue {
    /// Its row's bytes, hashed; `None`: it has no row.
    hash: Option<u64>,
    limits: Option<QueueLimits>,
    /// The blocks that hold a partition of it.
    blocks: BTreeSet<u64>,
}

/// What the last look at a block's partition rows found.
#[derive(Debug)]
struct Block {
    /// When its partition rows must be read again, µs.
    next: i64,
    /// Its partitions.
    partitions: u32,
    /// The queues of its partitions (slots of [`Dues::queues`]), sorted.
    queues: Vec<u32>,
}

/// A block being looked at: a step may end inside one.
#[derive(Debug, Default)]
struct Look {
    block: Option<u64>,
    /// The earliest stamp anything arriving after the look can carry.
    as_of: i64,
    /// The earliest time something it holds is due.
    due: Option<i64>,
    partitions: u32,
    queues: BTreeSet<u32>,
}

impl Look {
    fn at(&mut self, due: i64) {
        self.due = Some(self.due.map_or(due, |d| d.min(due)));
    }
}

/// What one step found.
#[derive(Debug, Default)]
pub(crate) struct Step {
    pub proposals: Vec<Proposal>,
    /// Partitions whose step stopped at its row limit: due again at once.
    pub more: Vec<Pid>,
    /// Partitions looked at.
    pub visited: usize,
    /// The walk reached its end.
    pub done: bool,
}

/// When each block is due. One scanner owns it; nothing is shared.
#[derive(Debug, Default)]
pub(crate) struct Dues {
    blocks: BTreeMap<u64, Block>,
    /// Per block with `txns` rows: when they must be looked at again.
    txns: BTreeMap<u64, i64>,
    names: HashMap<(String, String), u32>,
    queues: Vec<Queue>,
    /// The cluster version the cutoffs were judged under.
    version: Option<u32>,
    /// Every partition up to here was looked at once.
    frontier: Pid,
    /// Partitions of the blocks looked at.
    partitions: u64,
    /// The shortest limits of any queue of the node.
    shortest: Option<QueueLimits>,
    rows_at: Pid,
    rows_look: Look,
    txns_at: Pid,
    txns_look: Look,
}

impl Dues {
    /// Partitions of the blocks looked at so far.
    pub(crate) fn partitions(&self) -> u64 {
        self.partitions
    }

    /// Partitions a move brought in, or wrote imported messages to: what is
    /// known of their blocks no longer holds.
    pub(crate) fn arrived(&mut self, pids: impl IntoIterator<Item = Pid>) {
        for pid in pids {
            let b = block_of(pid);
            self.txns.remove(&b);
            match self.blocks.get_mut(&b) {
                Some(block) => block.next = i64::MIN,
                // Below the frontier and never seen: the walk past the
                // frontier would not meet it.
                None if pid <= self.frontier => {
                    self.blocks.insert(
                        b,
                        Block {
                            next: i64::MIN,
                            partitions: 0,
                            queues: Vec::new(),
                        },
                    );
                }
                None => {}
            }
        }
    }

    /// Read the queue rows: a queue whose settings changed makes its blocks
    /// due. Called at the start of a round.
    pub(crate) fn refresh_queues<R: Reads + ?Sized>(
        &mut self,
        r: &R,
        cfg: &maintenance::Config,
    ) -> Result<()> {
        let version = r.cluster_version()?;
        if self.version.is_some_and(|v| v != version) {
            // The cutoffs follow the version (rows past the log).
            let kept = std::mem::take(&mut self.partitions);
            *self = Dues::default();
            self.partitions = kept;
        }
        self.version = Some(version);
        let mut seen: BTreeSet<u32> = BTreeSet::new();
        let mut changed: Vec<u32> = Vec::new();
        let mut bad = false;
        r.scan_raw(Keyspace::Queues, &[], &[], usize::MAX, &mut |key, value| {
            let names = keys::read_name(key, 0)
                .and_then(|(t, at)| keys::read_name(key, at).map(|(q, _)| (t, q)));
            let Some((tenant, queue)) = names else {
                bad = true;
                return false;
            };
            let slot = self.slot(tenant, queue);
            seen.insert(slot);
            let hash = xxhash_rust::xxh3::xxh3_64(value);
            let q = &mut self.queues[slot as usize];
            if q.hash != Some(hash) {
                match rows::queue_decode(value) {
                    Ok(row) => q.limits = Some(maintenance::queue_limits(cfg, &row)),
                    Err(_) => {
                        bad = true;
                        return false;
                    }
                }
                q.hash = Some(hash);
                changed.push(slot);
            }
            true
        })?;
        if bad {
            return Err(StoreError::corrupt(Keyspace::Queues, "queue row"));
        }
        for (slot, q) in self.queues.iter_mut().enumerate() {
            if q.hash.is_some() && !seen.contains(&(slot as u32)) {
                q.hash = None;
                q.limits = None;
                changed.push(slot as u32);
            }
        }
        for slot in changed {
            for b in &self.queues[slot as usize].blocks {
                self.txns.remove(b);
                if let Some(block) = self.blocks.get_mut(b) {
                    block.next = i64::MIN;
                }
            }
        }
        self.shortest = self
            .queues
            .iter()
            .filter_map(|q| q.limits)
            .reduce(QueueLimits::shortest);
        Ok(())
    }

    fn slot(&mut self, tenant: String, queue: String) -> u32 {
        let next = self.queues.len() as u32;
        let slot = *self.names.entry((tenant, queue)).or_insert(next);
        if slot == next {
            self.queues.push(Queue {
                hash: None,
                limits: None,
                blocks: BTreeSet::new(),
            });
        }
        slot
    }

    /// The shortest limits of block `b`'s queues; of the node's queues while
    /// the block is not wholly known.
    fn limits_of(&self, b: u64) -> Option<QueueLimits> {
        match self.blocks.get(&b) {
            Some(block) if block.next > i64::MIN && !self.open(b) => block
                .queues
                .iter()
                .filter_map(|q| self.queues[*q as usize].limits)
                .reduce(QueueLimits::shortest),
            _ => self.shortest,
        }
    }

    /// Whether block `b` may still take partitions ([`OPEN_BLOCKS`]).
    fn open(&self, b: u64) -> bool {
        b + OPEN_BLOCKS > block_of(self.frontier)
    }

    fn as_of<R: Reads + ?Sized>(r: &R, now_us: i64) -> Result<i64> {
        Ok(r.last_now_us()?.max(now_us.saturating_sub(IN_FLIGHT_US)))
    }

    /// The next step over the `txns` rows: up to `limit` partitions of the
    /// blocks that are due, in pid order. Only RAM is read, but for the
    /// partitions whose rows are past the limit.
    pub(crate) fn step_txns<R: Reads + ?Sized>(
        &mut self,
        r: &R,
        now_us: i64,
        cfg: &maintenance::Config,
        pace: Pace,
        limit: usize,
    ) -> Result<Step> {
        let mut out = Step::default();
        let mut late: Vec<(Pid, i64)> = Vec::new();
        let mut skipped = 0usize;
        while out.visited + skipped < limit.max(1) {
            // The first row of the next partition that has one.
            let mut found: Option<(Pid, Option<i64>)> = None;
            let mut rows = 0usize;
            let from = self.txns_at;
            let current = self.txns_look.block;
            let mut batch: Vec<(Pid, Option<i64>)> = Vec::new();
            let room = limit.max(1) - out.visited - skipped;
            r.scan_raw(
                Keyspace::Txns,
                &keys::txns_prefix(from),
                &[],
                usize::MAX,
                &mut |key, value| {
                    let Some(pid) = key.get(..8).and_then(|k| k.try_into().ok()) else {
                        return false;
                    };
                    let pid = Pid::from_be_bytes(pid);
                    if batch.last().is_some_and(|(last, _)| *last == pid) {
                        rows += 1;
                        return rows < SAME_PID_ROWS;
                    }
                    rows = 0;
                    let b = block_of(pid);
                    // Another block than the one being looked at: decided
                    // outside, where the times are.
                    if batch
                        .last()
                        .map_or(current.is_some_and(|c| c != b), |(p, _)| block_of(*p) != b)
                    {
                        found = Some((pid, None));
                        return false;
                    }
                    if current.is_none() && batch.is_empty() {
                        found = Some((pid, None));
                        return false;
                    }
                    let at = TxnsRow::decode(value).ok().map(|row| row.created_at_us);
                    batch.push((pid, at));
                    batch.len() < room
                },
            )?;
            let ended = found.is_none() && batch.is_empty();
            if let Some(b) = current {
                let window = self.limits_of(b).map(|l| l.window_us);
                for (pid, at) in &batch {
                    out.visited += 1;
                    self.txns_at = pid.saturating_add(1);
                    // A partition of a queue without a row is the garbage
                    // path's; a row that does not decode is the judgment's to
                    // report.
                    let Some(window) = window else { continue };
                    let due = at.map_or(i64::MIN, |at| at.saturating_add(window));
                    if due <= now_us {
                        late.push((*pid, at.unwrap_or(i64::MIN)));
                    } else {
                        self.txns_look.at(due);
                    }
                }
            }
            if ended || found.is_some() {
                self.judge_late(r, now_us, cfg, pace, &mut late, &mut out)?;
                self.close_txns();
            }
            if let Some((pid, _)) = found {
                let b = block_of(pid);
                if self.txns.get(&b).is_some_and(|next| *next > now_us) {
                    self.txns_at = (b + 1).saturating_mul(BLOCK);
                    skipped += SKIP_COST;
                } else {
                    self.txns_at = pid;
                    self.txns_look = Look {
                        block: Some(b),
                        as_of: Self::as_of(r, now_us)?,
                        ..Look::default()
                    };
                }
            }
            if ended {
                self.txns_at = 0;
                out.done = true;
                break;
            }
        }
        self.judge_late(r, now_us, cfg, pace, &mut late, &mut out)?;
        Ok(out)
    }

    /// Judge the partitions whose oldest `txns` row is past the block's
    /// window.
    fn judge_late<R: Reads + ?Sized>(
        &mut self,
        r: &R,
        now_us: i64,
        cfg: &maintenance::Config,
        pace: Pace,
        late: &mut Vec<(Pid, i64)>,
        out: &mut Step,
    ) -> Result<()> {
        if late.is_empty() {
            return Ok(());
        }
        let mut cuts = maintenance::QueueCuts::default();
        for (pid, at) in late.drain(..) {
            if r.garbage(pid)?.is_some() {
                continue;
            }
            let Some(part) = r.partition(pid)? else {
                continue;
            };
            let Some((cut, limits)) = cuts.of(r, now_us, cfg, &part.tenant, &part.queue)? else {
                continue;
            };
            let due = at.saturating_add(limits.window_us);
            if due > now_us {
                // Its own queue keeps rows longer than the block's shortest.
                self.txns_look.at(due);
                continue;
            }
            match maintenance::judge_partition(r, now_us, cfg, pid, &part, &cut)? {
                Some(verdict) => {
                    propose(pid, verdict, &mut out.proposals, &mut out.more);
                    self.txns_look.at(now_us.saturating_add(pace.every_us));
                }
                // Past the window, but held at the log.
                None => {
                    let again = pace.again(limits.window_us, self.partitions);
                    self.txns_look.at(now_us.saturating_add(again));
                }
            }
        }
        Ok(())
    }

    /// The block being looked at is done: when it is due again.
    fn close_txns(&mut self) {
        let look = std::mem::take(&mut self.txns_look);
        let Some(b) = look.block else { return };
        let arrives = self
            .limits_of(b)
            .map_or(i64::MAX, |l| look.as_of.saturating_add(l.window_us));
        let next = look.due.map_or(arrives, |d| d.min(arrives));
        self.txns.insert(b, next);
    }

    /// The next step over the partition rows: up to `limit` rows of the blocks
    /// that are due, in pid order, then of the partitions never looked at.
    pub(crate) fn step_rows<R: Reads + ?Sized>(
        &mut self,
        r: &R,
        now_us: i64,
        cfg: &maintenance::Config,
        pace: Pace,
        limit: usize,
    ) -> Result<Step> {
        let limit = limit.max(1);
        let mut out = Step::default();
        let mut cuts = maintenance::QueueCuts::default();
        while out.visited < limit {
            // Where to read, and up to where: the rest of the block being
            // looked at, the next block that is due, or past the frontier.
            let (from, to) = match self.rows_look.block {
                Some(b) => (self.rows_at, (b + 1).saturating_mul(BLOCK)),
                None => {
                    let due = self
                        .blocks
                        .range(block_of(self.rows_at)..)
                        .find(|(_, block)| block.next <= now_us)
                        .map(|(b, _)| *b)
                        .filter(|b| *b <= block_of(self.frontier));
                    match due {
                        Some(b) => {
                            self.open_rows(r, now_us, b)?;
                            (b * BLOCK, (b + 1).saturating_mul(BLOCK))
                        }
                        None => {
                            self.rows_at = self.rows_at.max(self.frontier.saturating_add(1));
                            (self.rows_at, Pid::MAX)
                        }
                    }
                }
            };
            let mut parts = Vec::new();
            let mut corrupt = false;
            let mut past = false;
            r.scan_raw(
                Keyspace::Partitions,
                &keys::pid(from),
                &[],
                limit - out.visited,
                &mut |key, value| match (keys::pid_of(key), rows::partition_decode(value)) {
                    (Some(pid), _) if pid >= to => {
                        past = true;
                        false
                    }
                    (Some(pid), Ok(row)) => {
                        parts.push((pid, row));
                        true
                    }
                    _ => {
                        corrupt = true;
                        false
                    }
                },
            )?;
            if corrupt {
                return Err(StoreError::corrupt(Keyspace::Partitions, "partition row"));
            }
            let ended = past || parts.len() < limit - out.visited;
            for (pid, part) in parts {
                let b = block_of(pid);
                self.frontier = self.frontier.max(pid);
                if self.rows_look.block != Some(b) {
                    // Past the frontier the blocks follow each other.
                    self.close_rows();
                    self.open_rows(r, now_us, b)?;
                }
                out.visited += 1;
                self.rows_at = pid.saturating_add(1);
                self.rows_look.partitions += 1;
                let slot = self.slot(part.tenant.clone(), part.queue.clone());
                self.rows_look.queues.insert(slot);
                if r.garbage(pid)?.is_some() {
                    continue;
                }
                let Some((cut, limits)) = cuts.of(r, now_us, cfg, &part.tenant, &part.queue)?
                else {
                    continue;
                };
                let (due, limit_us) = maintenance::partition_due(&part, &limits);
                let verdict = maintenance::judge_partition(r, now_us, cfg, pid, &part, &cut)?;
                let found = verdict.is_some();
                if let Some(verdict) = verdict {
                    propose(pid, verdict, &mut out.proposals, &mut out.more);
                }
                if found || due <= now_us {
                    let again = pace.again(limit_us, self.partitions);
                    self.rows_look.at(now_us.saturating_add(again));
                } else {
                    self.rows_look.at(due);
                }
            }
            if ended {
                self.close_rows();
                if to == Pid::MAX {
                    self.rows_at = 0;
                    out.done = true;
                    break;
                }
                self.rows_at = to;
            }
        }
        Ok(out)
    }

    fn open_rows<R: Reads + ?Sized>(&mut self, r: &R, now_us: i64, b: u64) -> Result<()> {
        self.rows_look = Look {
            block: Some(b),
            as_of: Self::as_of(r, now_us)?,
            ..Look::default()
        };
        // The frontier's block goes on where the last look at it ended: what
        // it said of the partitions before still holds.
        if self.rows_at > b * BLOCK {
            if let Some(block) = self.blocks.get(&b) {
                self.rows_look.due = Some(block.next);
                self.rows_look.partitions = block.partitions;
                self.rows_look.queues = block.queues.iter().copied().collect();
            }
        }
        Ok(())
    }

    /// The block being looked at is done: when it is due again.
    fn close_rows(&mut self) {
        let look = std::mem::take(&mut self.rows_look);
        let Some(b) = look.block else { return };
        let limits = if self.open(b) {
            self.shortest
        } else {
            look.queues
                .iter()
                .filter_map(|q| self.queues[*q as usize].limits)
                .reduce(QueueLimits::shortest)
        };
        let arrives = limits.map_or(i64::MAX, |l| look.as_of.saturating_add(l.rows_us()));
        let next = look.due.map_or(arrives, |d| d.min(arrives));
        let queues: Vec<u32> = look.queues.into_iter().collect();
        for q in &queues {
            self.queues[*q as usize].blocks.insert(b);
        }
        let old = self.blocks.insert(
            b,
            Block {
                next,
                partitions: look.partitions,
                queues,
            },
        );
        self.partitions += u64::from(look.partitions);
        if let Some(old) = old {
            self.partitions = self.partitions.saturating_sub(u64::from(old.partitions));
            let now = &self.blocks[&b].queues;
            for q in old.queues {
                if now.binary_search(&q).is_err() {
                    self.queues[q as usize].blocks.remove(&b);
                }
            }
        }
    }
}

fn propose(pid: Pid, verdict: Verdict, proposals: &mut Vec<Proposal>, more: &mut Vec<Pid>) {
    match verdict {
        Verdict::Watermark {
            log_start,
            txns_start,
            rows,
            more: again,
        } => {
            proposals.push(Proposal::Watermark {
                pid,
                log_start,
                txns_start,
                rows,
            });
            if again {
                more.push(pid);
            }
        }
        Verdict::Delete => proposals.push(Proposal::Delete { pid }),
    }
}
