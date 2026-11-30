// The colour policy, pinned.
//
// Every rule in src/composables/useSeverity.js exists to answer one question —
// "is this number a problem?" — and the two cases that started the rewrite are
// the first two assertions below: 90 failed acks in an hour on a cell doing
// ~14 msg/s is 0.18% of the work and must be plain ink, while the same 90
// against 900 acks is 9% and must be visible. Anything that moves a threshold
// has to move a line here too, which is the point: the numbers are a product
// decision, not an implementation detail.

import { test } from 'node:test'
import assert from 'node:assert/strict'

import {
  THRESHOLDS, ackFailureSeverity, backlogSeverity, consumerGroupSeverity, cpuShareSeverity,
  diskSeverity, groupActivity, lossSeverity, memoryShareSeverity, quorumSeverity, raftHeartbeatSeverity,
  raftLagSeverity, setLinesReader, storeMapSeverity,
} from '../src/composables/useSeverity.js'

// ---------------------------------------------------------------------------
// Ack failures — the case the policy was written for
// ---------------------------------------------------------------------------

test('a healthy hour with a handful of ack failures is not amber', () => {
  // The production screenshot: 90 failed acks in an hour, ~14 msg/s of real
  // work behind them. The old rule was `ackFailed > 0 → warn`.
  assert.equal(ackFailureSeverity({ failed: 90, succeeded: 50_000 }), '')
  assert.equal(ackFailureSeverity({ failed: 0, succeeded: 50_000 }), '')
  assert.equal(ackFailureSeverity({ failed: 1, succeeded: 50_000 }), '')
})

test('the same 90 failures against 900 acks is attention', () => {
  // 9% of the work failing is a real signal — and it is 90 messages, so it is
  // attention, not an incident: red needs both a bad rate and real volume.
  assert.equal(ackFailureSeverity({ failed: 90, succeeded: 900 }), 'warn')
})

test('ack failures escalate to red on rate AND volume', () => {
  // 10% of 50 000 acks failing: bad rate, and 5 000 messages behind it.
  assert.equal(ackFailureSeverity({ failed: 5_000, succeeded: 45_000 }), 'bad')
  // Same 10%, but only 60 messages: attention.
  assert.equal(ackFailureSeverity({ failed: 60, succeeded: 540 }), 'warn')
  // Exactly at the two lines.
  assert.equal(ackFailureSeverity({ failed: 500, succeeded: 9_500 }), 'bad')
  assert.equal(ackFailureSeverity({ failed: 100, succeeded: 9_900 }), 'warn')
  assert.equal(ackFailureSeverity({ failed: 99, succeeded: 9_901 }), '')
})

test('ack failures fall back to absolutes only without a denominator', () => {
  // The window reported failures but no ack total at all.
  assert.equal(ackFailureSeverity({ failed: 90 }), '')
  assert.equal(ackFailureSeverity({ failed: 100 }), 'warn')
  assert.equal(ackFailureSeverity({ failed: 1_000 }), 'bad')
  // Too few failures to read a rate off: 3 out of 40 acks is three failures,
  // not a 7.5% failure rate.
  assert.equal(ackFailureSeverity({ failed: 3, succeeded: 37 }), '')
  // But a thin window with a solid rate IS called: 40% of the acks in the
  // window failed, and refusing to say so would be the opposite mistake.
  assert.equal(ackFailureSeverity({ failed: 64, succeeded: 96 }), 'warn')
  // `attempts` may be passed directly when the caller already has the total.
  assert.equal(ackFailureSeverity({ failed: 90, attempts: 50_090 }), '')
})

test('ack severity is total for missing and malformed inputs', () => {
  assert.equal(ackFailureSeverity(), '')
  assert.equal(ackFailureSeverity({}), '')
  assert.equal(ackFailureSeverity({ failed: null, succeeded: null }), '')
  assert.equal(ackFailureSeverity({ failed: undefined }), '')
  assert.equal(ackFailureSeverity({ failed: 'x', succeeded: 'y' }), '')
})

// ---------------------------------------------------------------------------
// Dead letters
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Backlog and drift — counts turned into verdicts by a rate
// ---------------------------------------------------------------------------

test('a pending count is judged in seconds of work, not in messages', () => {
  // 50 000 pending at 12k/s drains in four seconds.
  assert.equal(backlogSeverity({ pending: 50_000, drainPerSec: 12_000 }), '')
  // The same 50 000 at 20/s is 40 minutes of work.
  assert.equal(backlogSeverity({ pending: 50_000, drainPerSec: 20 }), 'bad')
  assert.equal(backlogSeverity({ pending: 12_000, drainPerSec: 20 }), 'warn')  // 10 min
  assert.equal(backlogSeverity({ pending: 2_000, drainPerSec: 20 }), '')       // 100 s
})

test('a backlog with no measured drain has no verdict here', () => {
  // Nothing is draining — that is the Time lag row's story (an age), not a
  // count's, and painting both would double-report one fact.
  assert.equal(backlogSeverity({ pending: 1e6, drainPerSec: 0 }), '')
  assert.equal(backlogSeverity({ pending: 1e6, drainPerSec: null }), '')
  assert.equal(backlogSeverity({ pending: 50, drainPerSec: 0.01 }), '')  // under the floor
  assert.equal(backlogSeverity(), '')
})

// ---------------------------------------------------------------------------
// Measures that are already proportional — kept, because they describe real
// degradation at any scale
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Keeping up, loss, consumer groups
// ---------------------------------------------------------------------------

test('eviction is attention only once it is a real share of what was read', () => {
  assert.equal(lossSeverity({ dropped: 0, delivered: 1_000 }), '')
  assert.equal(lossSeverity({ dropped: 2, delivered: 100_000 }), '')
  assert.equal(lossSeverity({ dropped: 400, delivered: 1_000 }), 'warn')
  assert.equal(lossSeverity({ dropped: 5 }), 'warn')   // no denominator: loss is loss
  assert.equal(lossSeverity({}), '')
})

test('a consumer group that is behind is a real state and keeps its colour', () => {
  assert.equal(consumerGroupSeverity({ state: 'Stable', maxTimeLag: 0 }), 'ok')
  assert.equal(consumerGroupSeverity({ state: 'Dead', maxTimeLag: 9_000 }), 'mute')
  assert.equal(consumerGroupSeverity({ state: 'Lagging', maxTimeLag: 400 }), 'bad')
  assert.equal(consumerGroupSeverity({ state: 'Stable', maxTimeLag: 120 }), 'warn')
})

test("a group is judged by its queue's lines, not by the broker's fixed 300 s", () => {
  const slow = { ...THRESHOLDS, lagWarnSeconds: 600, lagBadSeconds: 1800 }
  // The broker says Lagging past 300 s whatever the queue is for.
  assert.equal(consumerGroupSeverity({ state: 'Lagging', maxTimeLag: 400 }, slow), 'ok')
  assert.equal(consumerGroupSeverity({ state: 'Lagging', maxTimeLag: 600 }, slow), 'warn')
  assert.equal(consumerGroupSeverity({ state: 'Lagging', maxTimeLag: 1800 }, slow), 'bad')
  assert.equal(consumerGroupSeverity({ state: 'Dead', maxTimeLag: 9_000 }, slow), 'mute')
})

test("a queue's own backlog and ack lines are the ones its numbers are judged by", () => {
  const own = { ...THRESHOLDS, backlogWarnSeconds: 3600, backlogBadSeconds: 7200, ackWarnRate: 0.2, ackBadRate: 0.5 }
  // 10 minutes of work waiting: attention by the built-in line, nothing by this queue's.
  assert.equal(backlogSeverity({ pending: 6000, drainPerSec: 10 }), 'warn')
  assert.equal(backlogSeverity({ pending: 6000, drainPerSec: 10 }, own), '')
  assert.equal(backlogSeverity({ pending: 80_000, drainPerSec: 10 }, own), 'bad')
  // 10% of acks failing.
  assert.equal(ackFailureSeverity({ failed: 1000, succeeded: 9000 }), 'bad')
  assert.equal(ackFailureSeverity({ failed: 1000, succeeded: 9000 }, own), '')
  assert.equal(ackFailureSeverity({ failed: 3000, succeeded: 7000 }, own), 'warn')
})

test('the lines in force are the built-in ones until a reader is installed', () => {
  assert.equal(memoryShareSeverity(0.85), 'warn')
  setLinesReader(() => ({ ...THRESHOLDS, memWarnShare: 0.9, memBadShare: 0.95, lagWarnSeconds: 600 }))
  const behind = { state: 'Lagging', maxTimeLag: 120 }
  try {
    assert.equal(memoryShareSeverity(0.85), '')
    assert.equal(consumerGroupSeverity(behind), 'ok')
    // A queue's own lines still win over the ones in force.
    assert.equal(consumerGroupSeverity(behind, THRESHOLDS), 'warn')
  } finally {
    setLinesReader()
  }
  assert.equal(memoryShareSeverity(0.85), 'warn')
  assert.equal(consumerGroupSeverity(behind), 'warn')
})

test('a Kafka group is judged by its presence before its lag, and a native one is not', () => {
  const k = (inactiveSeconds) => ({ kind: 'kafka', inactiveSeconds })
  assert.equal(THRESHOLDS.inactiveAfterSeconds, 900)
  assert.equal(groupActivity(k(0)), 'live')
  assert.equal(groupActivity(k(1)), 'idle')
  assert.equal(groupActivity(k(899)), 'idle')
  assert.equal(groupActivity(k(900)), 'inactive')     // the grace line itself is past it
  assert.equal(groupActivity(k(86_400)), 'inactive')
  // Nothing to date it by — no presence reported, or no member subscribed here.
  assert.equal(groupActivity(k(null)), 'inactive')
  assert.equal(groupActivity(k(undefined)), 'inactive')
  assert.equal(groupActivity(k('x')), 'inactive')
  // Native groups keep their cursors' story: not judged here, whatever they carry.
  assert.equal(groupActivity({ kind: 'queen', inactiveSeconds: null }), null)
  assert.equal(groupActivity({ state: 'Dead' }), null)
  assert.equal(groupActivity(undefined), null)
})

test("a Kafka group's grace is its queue's, then the tenant's", () => {
  const k = { kind: 'kafka', inactiveSeconds: 1200 }
  assert.equal(groupActivity(k, { ...THRESHOLDS, inactiveAfterSeconds: 3600 }), 'idle')
  assert.equal(groupActivity(k, THRESHOLDS), 'inactive')
  setLinesReader(() => ({ ...THRESHOLDS, inactiveAfterSeconds: 1800 }))
  try {
    assert.equal(groupActivity(k), 'idle')
    // A table with only the lag lines in it does not make every group inactive.
    assert.equal(groupActivity(k, { lagWarnSeconds: 600, lagBadSeconds: 1800 }), 'idle')
  } finally {
    setLinesReader()
  }
  assert.equal(groupActivity(k), 'inactive')
})

// ---------------------------------------------------------------------------
// Raft mode — every line is the broker's own, not one invented here
// ---------------------------------------------------------------------------

test("a follower's lag is judged on openraft's own lagging line, and never red", () => {
  assert.equal(THRESHOLDS.raftLagWarnEntries, 5_000)   // openraft replication_lag_threshold
  assert.equal(raftLagSeverity(0), '')
  assert.equal(raftLagSeverity(64), '')                // one AppendEntries payload in flight
  assert.equal(raftLagSeverity(4_999), '')
  assert.equal(raftLagSeverity(5_000), 'warn')
  // Redundancy reduced, not an outage: that is the quorum's call to make.
  assert.equal(raftLagSeverity(50_000_000), 'warn')
  assert.equal(raftLagSeverity(null), '')
  assert.equal(raftLagSeverity(undefined), '')
})

test('heartbeat age is a duration against the cluster timers', () => {
  // 100 ms heartbeats, a 1-2 s election timeout (replicator/raft raft_config).
  assert.equal(raftHeartbeatSeverity(12), '')
  assert.equal(raftHeartbeatSeverity(499), '')
  assert.equal(raftHeartbeatSeverity(500), 'warn')
  assert.equal(raftHeartbeatSeverity(1_999), 'warn')
  assert.equal(raftHeartbeatSeverity(2_000), 'bad')
  assert.equal(raftHeartbeatSeverity(null), '')
})

test("the store map follows the broker's refusal gate", () => {
  // MAP_LOW_PCT / MAP_HIGH_PCT in server/src/rsm/store/mod.rs.
  assert.equal(THRESHOLDS.storeMapWarnPct, 80)
  assert.equal(THRESHOLDS.storeMapBadPct, 85)
  assert.equal(storeMapSeverity(0.038), '')            // a 64 GiB map, 25 MB used
  assert.equal(storeMapSeverity(79.9), '')
  assert.equal(storeMapSeverity(80), 'warn')
  assert.equal(storeMapSeverity(85), 'bad')            // pushes answer 507 storage_full
  assert.equal(storeMapSeverity(null), '')
})

test("a node's disk follows the node's own write gate", () => {
  // Defaults QUEEN_RAFT_DISK_HIGH_PCT 85 / QUEEN_RAFT_DISK_LOW_PCT 80.
  const gate = { highPct: 85, lowPct: 80 }
  assert.equal(diskSeverity({ usedPct: 41, ...gate }), '')
  assert.equal(diskSeverity({ usedPct: 79.9, ...gate }), '')
  assert.equal(diskSeverity({ usedPct: 80, ...gate }), 'warn')
  assert.equal(diskSeverity({ usedPct: 85, ...gate }), 'bad')     // writes answer 507
  assert.equal(diskSeverity({ usedPct: 82, ...gate, refused: true }), 'bad') // closed, not yet below 80
  assert.equal(diskSeverity({ usedPct: 99, ...gate, gate: false }), '')      // no gate, no lines
  assert.equal(diskSeverity({ usedPct: null, ...gate }), '')
})

test('CPU and memory are shares of what the node may use', () => {
  assert.equal(THRESHOLDS.cpuWarnShare, 0.9)
  assert.equal(cpuShareSeverity(0.89), '')
  assert.equal(cpuShareSeverity(0.9), 'warn')
  assert.equal(cpuShareSeverity(1.4), 'warn')    // saturation is never red
  assert.equal(cpuShareSeverity(null), '')
  assert.equal(memoryShareSeverity(0.79), '')
  assert.equal(memoryShareSeverity(0.8), 'warn')
  assert.equal(memoryShareSeverity(0.9), 'bad')  // the kernel kills at the limit
  assert.equal(memoryShareSeverity(null), '')
})

test('a quorum is broken only below a majority of voters', () => {
  assert.equal(quorumSeverity({ up: 3, voters: 3 }), '')
  assert.equal(quorumSeverity({ up: 2, voters: 3 }), 'warn')
  assert.equal(quorumSeverity({ up: 1, voters: 3 }), 'bad')
  assert.equal(quorumSeverity({ up: 3, voters: 5 }), 'warn')
  assert.equal(quorumSeverity({ up: 2, voters: 5 }), 'bad')
  assert.equal(quorumSeverity({ up: 1, voters: 1 }), '')
  assert.equal(quorumSeverity({ up: 0, voters: 1 }), 'bad')
  // Two voters have no failure to spare by construction: one down is broken.
  assert.equal(quorumSeverity({ up: 1, voters: 2 }), 'bad')
  assert.equal(quorumSeverity({ up: 0, voters: 0 }), '')
  assert.equal(quorumSeverity({}), '')
})

// ---------------------------------------------------------------------------
// Tone plumbing
// ---------------------------------------------------------------------------

test('thresholds are frozen so a call site cannot edit the policy', () => {
  assert.equal(Object.isFrozen(THRESHOLDS), true)
  assert.equal(THRESHOLDS.ackWarnRate, 0.01)
  assert.equal(THRESHOLDS.ackBadRate, 0.05)
})
