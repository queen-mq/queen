// The console's settings: one JSON document in the tenant's KV that moves the
// lines this console judges by.
//
//   KV  queen.console / settings
//   { "defaults": { "lagWarnSeconds": 120 },
//     "queues":   { "reports.nightly": { "lagWarnSeconds": 900, "lagBadSeconds": 3600 },
//                   "audit.archive":   { "noReaderOk": true } } }
//
// A line is looked up on the queue first, then in `defaults`, then in the
// built-in table (useSeverity.js THRESHOLDS), so a document that says nothing
// changes nothing. LINES is the list of what may be moved. Everything else in
// THRESHOLDS is a floor, a fallback or a limit of the broker itself, and stays
// where it is. A queue may also carry a flag (QUEUE_FLAGS): a yes or no about
// that one queue, with no tenant-wide form.
//
// The document is shared: the Telegram alerter reads the same key and carries
// this same file. So there are no imports and nothing of Vue here — the
// built-in table comes in as an argument — and test/settings-doc.test.js runs
// the file as it is.

export const SETTINGS_NS = 'queen.console'
export const SETTINGS_KEY = 'settings'

/**
 * The lines a tenant may move, in the order the Settings page lists them.
 *
 *   unit     's' a whole number of seconds; '%' a share, stored as 0–1
 *   perQueue the line may also be set for one queue
 *   below    the line this one has to stay under (attention before failing)
 */
export const LINES = Object.freeze([
  {
    key: 'lagWarnSeconds', group: 'Consumer lag', label: 'Behind after', unit: 's', perQueue: true, below: 'lagBadSeconds',
    help: 'A consumer group whose oldest unconsumed message is older than this needs attention.',
  },
  {
    key: 'lagBadSeconds', group: 'Consumer lag', label: 'Falling behind after', unit: 's', perQueue: true,
    help: 'Older than this, the group is failing to keep up.',
  },
  {
    key: 'inactiveAfterSeconds', group: 'Consumer lag', label: 'Inactive after', unit: 's', perQueue: true,
    help: 'A Kafka consumer group with no live member is still judged by its lag for this long, then shown as inactive instead of behind.',
  },
  {
    key: 'backlogWarnSeconds', group: 'Backlog', label: 'Attention at', unit: 's', perQueue: true, below: 'backlogBadSeconds',
    help: 'Pending messages, counted as seconds of work at the rate they are being acked.',
  },
  {
    key: 'backlogBadSeconds', group: 'Backlog', label: 'Failing at', unit: 's', perQueue: true,
    help: 'The same measure, where it turns red.',
  },
  {
    key: 'ackWarnRate', group: 'Ack failures', label: 'Attention at', unit: '%', perQueue: true, below: 'ackBadRate',
    help: 'Failed acks as a share of the acks attempted in the window.',
  },
  {
    key: 'ackBadRate', group: 'Ack failures', label: 'Failing at', unit: '%', perQueue: true,
    help: 'Red also needs a real number of failures, so a quiet queue cannot trip it.',
  },
  {
    key: 'memWarnShare', group: 'Broker', label: 'Memory, attention at', unit: '%', below: 'memBadShare',
    help: 'A node’s resident memory as a share of the limit it runs under.',
  },
  {
    key: 'memBadShare', group: 'Broker', label: 'Memory, failing at', unit: '%',
    help: 'At the limit the process is killed, so red has to come before it.',
  },
  {
    key: 'cpuWarnShare', group: 'Broker', label: 'CPU, attention at', unit: '%',
    help: 'A node’s CPU as a share of the CPUs it may use. Saturation, so never red.',
  },
])

export const LINE_META = Object.freeze(Object.fromEntries(LINES.map((m) => [m.key, m])))

/** The lines that may be set for one queue. */
export const QUEUE_LINES = LINES.filter((m) => m.perQueue)

/** What may be said of one queue with a yes: stored as `true`, or not stored. */
export const QUEUE_FLAGS = Object.freeze([
  {
    key: 'noReaderOk', label: 'No reader is expected', said: 'no reader expected',
    help: 'A queue that holds messages while no consumer group reads it needs attention. ' +
      'Turn this on for a queue that is read later, or by something that is not a consumer group.',
  },
])

const SECONDS_MAX = 31_536_000 // a year

const plain = (v) => (v && typeof v === 'object' && !Array.isArray(v) ? v : {})

/** A stored value as a number this file will use, or null. A line is never guessed at. */
function lineValue(meta, v) {
  if (typeof v !== 'number' || !Number.isFinite(v)) return null
  if (meta.unit === 's') return Number.isInteger(v) && v >= 1 && v <= SECONDS_MAX ? v : null
  return v > 0 && v <= 1 ? v : null
}

function cleanLines(raw, perQueue) {
  const src = plain(raw)
  const out = {}
  for (const meta of perQueue ? QUEUE_LINES : LINES) {
    if (!Object.hasOwn(src, meta.key)) continue
    const v = lineValue(meta, src[meta.key])
    if (v !== null) out[meta.key] = v
  }
  if (perQueue) {
    for (const flag of QUEUE_FLAGS) {
      if (Object.hasOwn(src, flag.key) && src[flag.key] === true) out[flag.key] = true
    }
  }
  return out
}

/**
 * The stored value as `{ defaults, queues }`, `queues` a Map of name → that
 * queue's own lines and flags. Only what this file knows and can use is kept:
 * an unknown key, a string where a number belongs or a queue left with
 * nothing usable is skipped, so a hand-edited document can make a line fall
 * back to the built-in one and nothing worse.
 */
export function readSettings(raw) {
  const doc = plain(raw)
  const queues = new Map()
  for (const [name, entry] of Object.entries(plain(doc.queues))) {
    const lines = cleanLines(entry, true)
    if (Object.keys(lines).length) queues.set(name, lines)
  }
  return { defaults: cleanLines(doc.defaults, false), queues }
}

/** The lines in force for one queue, with its flags; with no queue, the tenant's. */
export function resolveLines(base, settings, queue) {
  const own = queue === undefined || queue === null ? null : settings?.queues?.get(queue)
  return { ...base, ...(settings?.defaults || {}), ...(own || {}) }
}

// Writing. Both take the value AS STORED and give back the value to store, and
// both replace only the lines this file knows: a field another writer added (a
// newer console, the alerter) is still there after a save from this one.

function setLines(entry, lines, perQueue) {
  const known = new Set((perQueue ? [...QUEUE_LINES, ...QUEUE_FLAGS] : LINES).map((m) => m.key))
  const kept = Object.entries(plain(entry)).filter(([key]) => !known.has(key))
  return Object.fromEntries([...kept, ...Object.entries(cleanLines(lines, perQueue))])
}

/** The stored value with the tenant's lines replaced by `lines`. */
export function withDefaults(raw, lines) {
  const doc = plain(raw)
  return { ...doc, defaults: setLines(doc.defaults, lines, false) }
}

/** The stored value with one queue's lines and flags replaced by `lines`; none left removes the queue. */
export function withQueue(raw, queue, lines) {
  const doc = plain(raw)
  const queues = plain(doc.queues)
  const entry = setLines(Object.hasOwn(queues, queue) ? queues[queue] : null, lines, true)
  const rest = Object.entries(queues).filter(([name]) => name !== queue)
  if (Object.keys(entry).length) rest.push([queue, entry])
  return { ...doc, queues: Object.fromEntries(rest) }
}
