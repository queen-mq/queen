// What a node moves, as System renders it: bytes per second over the network,
// to and from the disk, and over the Raft RPC port. Read from two broker
// routes:
//
//   GET /api/v1/analytics/system-metrics  per point, `network`, `disk` and
//       `raft_traffic` (its total and each channel), every leaf
//       {avg, min, max, last} in bytes per second
//   GET /api/v1/raft/members              per member, `traffic`: the metrics
//       collector's last interval, {windowSeconds, raft, network, disk}
//
// A broker before these fields, and a platform that does not report one
// (the network on macOS), leaves them out: unknown, never zero.
//
// Pure — no Vue, no store, no HTTP — so test/traffic.test.js holds it against
// the contract's own payloads.

/** Finite number or null: a missing field must never format as 0. */
const num = (v) => {
  if (v === null || v === undefined || v === '') return null
  const x = Number(v)
  return Number.isFinite(x) ? x : null
}

/**
 * The Raft RPC port's channels, in the broker's order
 * (server/src/rsm/replicator/raft/traffic.rs).
 */
export const RAFT_CHANNELS = [
  { key: 'replication', label: 'Replication', note: 'the leader’s appends to its followers' },
  { key: 'forward', label: 'Forwarding', note: 'client commands a follower hands to the leader' },
  { key: 'snapshot', label: 'Snapshots', note: 'a whole store sent to a member too far behind' },
  { key: 'link', label: 'Standby link', note: 'a standby cluster reading this one' },
  { key: 'control', label: 'Control', note: 'votes, membership, the members view' },
]

// 1024-based, like formatBytes.
const UNITS = [
  { label: 'B/s', div: 1 },
  { label: 'KB/s', div: 1024 },
  { label: 'MB/s', div: 1024 ** 2 },
  { label: 'GB/s', div: 1024 ** 3 },
]

/** The unit a chart whose largest value is `max` bytes per second reads best in. */
export function rateUnit(max) {
  const v = num(max) ?? 0
  let unit = UNITS[0]
  for (const u of UNITS) if (v >= u.div) unit = u
  return unit
}

// A network's rates in bits a second, 1000-based, as a link's speed is said
// (12-07, her ask: "Mb/Gb per second, not MB/GB"). The values stay bytes a
// second, as the broker gives them: each unit's `div` is in bytes.
export const BIT_UNITS = [
  { label: 'b/s', div: 1 / 8 },
  { label: 'kb/s', div: 1e3 / 8 },
  { label: 'Mb/s', div: 1e6 / 8 },
  { label: 'Gb/s', div: 1e9 / 8 },
  { label: 'Tb/s', div: 1e12 / 8 },
]

/** The bits unit a value of `max` bytes a second reads best in. */
export function bitUnit(max) {
  const v = num(max) ?? 0
  let unit = BIT_UNITS[0]
  for (const u of BIT_UNITS) if (v >= u.div) unit = u
  return unit
}

/** Bytes a second, said in bits a second: "0 b/s", "6.5 kb/s", "17.2 Mb/s", "1.9 Gb/s"; "–" when not known. */
export function formatBits(v) {
  const n = num(v)
  if (n === null) return '–'
  const unit = bitUnit(n)
  const x = n / unit.div
  const digits = unit.div < 1 || x >= 100 ? 0 : x >= 10 ? 1 : 2
  return `${parseFloat(x.toFixed(digits))} ${unit.label}`
}

/** "0 B/s", "812 B/s", "12.4 KB/s", "3.21 MB/s"; "–" when not known. */
export function formatRate(v) {
  const n = num(v)
  if (n === null) return '–'
  const unit = rateUnit(n)
  const x = n / unit.div
  const digits = unit.div === 1 || x >= 100 ? 0 : x >= 10 ? 1 : 2
  return `${parseFloat(x.toFixed(digits))} ${unit.label}`
}

/**
 * A member's `traffic` block → its Raft table cell: what the node sent and
 * received over the Raft port, per second over the collector's last
 * interval, and each channel. null when the member says nothing (a broker
 * before this field, an unreachable member, or before its first interval).
 */
export function memberTraffic(member) {
  const t = member?.traffic
  const raft = t?.raft
  if (!raft || typeof raft !== 'object') return null
  const channels = RAFT_CHANNELS.map((c) => ({
    key: c.key,
    label: c.label,
    sent: num(raft[c.key]?.sentBytesPerSec),
    received: num(raft[c.key]?.receivedBytesPerSec),
  }))
  return {
    sent: num(raft.sentBytesPerSec),
    received: num(raft.receivedBytesPerSec),
    windowSeconds: num(t.windowSeconds),
    channels,
    snapshot: channels.find((c) => c.key === 'snapshot'),
    // Where the platform says (the network: Linux only); else null.
    network: t.network ? { received: num(t.network.receivedBytesPerSec), sent: num(t.network.sentBytesPerSec) } : null,
    disk: t.disk ? { read: num(t.disk.readBytesPerSec), written: num(t.disk.writtenBytesPerSec) } : null,
  }
}
