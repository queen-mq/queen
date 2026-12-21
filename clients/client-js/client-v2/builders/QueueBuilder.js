/**
 * Queue builder for fluent API
 */

import { v7 as uuidv7 } from 'uuid';

export const generateUUID = () => {
  return uuidv7();
};

//import { generateUUID } from '../../utils/uuid.js'
import { isValidUUID, checkHeaders } from '../utils/validation.js'
import { durableAddress } from '../buffer/sinks.js'
import { QUEUE_DEFAULTS, CONSUME_DEFAULTS, POP_DEFAULTS } from '../utils/defaults.js'
import { checkConflationResponse, CONFLATION_UNSUPPORTED } from '../utils/conflation.js'
import { checkFilteredResponse, checkRouteAnswer, FILTERED_GROUPS_UNSUPPORTED } from '../utils/routing.js'
import { popSizing, parseAutopilotDecision } from '../utils/autopilot.js'
import { fetchPartitions, partitionsChangedSince } from '../reads/offsetReads.js'
import { whereCondition, normalizeWhere, whereValue } from '../feed/Feed.js'
import { popRoute, pushRoute } from '../http/NamespaceRouter.js'
import * as logger from '../utils/logger.js'

// Per-item push statuses that mean the broker took the message: `queued`
// (stored), and `buffered` (a 1.x broker wrote it to its failover file and
// replays it into storage itself). Every other status is a rejection: `error`
// from a 2.x broker, which carries no per-item message, and `failed` from a
// 1.x broker, which does. Unknown statuses count as rejections too: a status
// this client cannot read is not a message it can report as stored.
const ACCEPTED_PUSH_STATUSES = new Set(['queued', 'buffered'])

/**
 * The partition one pushed item goes to: its own `partition` when the item is
 * an envelope (`{ partition, data }` or `{ partition, payload }`), else the
 * builder's (`.partition(p)`, `Default` when none). One push may so carry
 * messages for many partitions; the broker groups them per partition.
 *
 * Only an ENVELOPE's partition routes: a bare object is its own payload, and a
 * payload that happens to have a `partition` field must not start moving
 * between partitions because this client learned to read one.
 */
export function itemPartition(item, envelope, fallback) {
  if (!envelope || item.partition === undefined || item.partition === null) return fallback
  if (typeof item.partition === 'number' && Number.isFinite(item.partition)) return String(item.partition)
  if (typeof item.partition !== 'string' || item.partition.length === 0) {
    throw new Error(`push: an item's partition must be a non-empty string, got ${JSON.stringify(item.partition)}`)
  }
  return item.partition
}

// What consume() throws when the builder carries commitOnDelivery(): the loop
// always pops leased and acks after the handler, so it cannot honour a commit
// at delivery, and silently leasing would not be what the caller asked for.
const COMMIT_ON_DELIVERY_NOT_FOR_CONSUME =
  'commitOnDelivery() is a pop() option; consume() always leases its messages'

// What .where() throws when one builder gets both forms: the conditions travel
// as a JSON list and a string as itself, and one pop carries one of the two.
const WHERE_FORMS_MIXED =
  'where: use .where(field, op, value) calls or one string, not both on one group'

// The options a reading queue takes from its sources (PLAN_ROUTING.md §5.2).
// The broker refuses them on one (400 reading_queue), so config() leaves them
// out of the defaults it fills in for a reading queue; set by the caller they
// are sent, and refused, as they should be.
const READER_KEEPS = [
  'retentionEnabled', 'retentionSeconds', 'completedRetentionSeconds', 'maxWaitTimeSeconds',
  'dedupWindowSeconds', 'encryptionEnabled', 'maxSize', 'retentionSinkHold', 'retentionSinkHoldMaxSeconds'
]

/**
 * Whether queue options make (or change) a reading queue: `from` names its
 * sources, and `where`, `partitionBy` and `start` belong to one. `from: null`
 * makes it an ordinary queue again, with the ordinary defaults.
 */
function readsQueues(options) {
  if (!options || typeof options !== 'object' || options.from === null) return false
  return options.from !== undefined || options.where !== undefined ||
    options.partitionBy !== undefined || options.start !== undefined
}

/** The defaults config() fills in for these options: a reading queue gets none of READER_KEEPS. */
function queueDefaultsFor(options) {
  if (!readsQueues(options)) return QUEUE_DEFAULTS
  const defaults = { ...QUEUE_DEFAULTS }
  for (const key of READER_KEEPS) delete defaults[key]
  return defaults
}

/**
 * The options with each `where` as .where() takes it and the broker reads it
 * (feed/Feed.js whereValue): one string, or a condition, `[field, op, value]`,
 * or a list of either. One source given as `{ queue, where }` becomes the list
 * the broker reads `from` as.
 */
function routeOptions(options) {
  if (!readsQueues(options)) return options
  const out = { ...options }
  if (out.where !== undefined && out.where !== null) out.where = whereValue(out.where)
  if (out.from !== null && typeof out.from === 'object' && !Array.isArray(out.from)) out.from = [out.from]
  if (Array.isArray(out.from)) {
    out.from = out.from.map(source => source !== null && typeof source === 'object' && source.where !== undefined && source.where !== null
      ? { ...source, where: whereValue(source.where) }
      : source)
  }
  return out
}

export class QueueBuilder {
  #queen
  #httpClient
  #bufferManager
  #queueName = null
  #partition = 'Default'
  #namespace = null
  #task = null
  #group = null
  #config = {}

  // Consume options
  #supervision = false
  #concurrency = CONSUME_DEFAULTS.concurrency
  // batch / maxPartitions hold the USER's value, and null means the setter was
  // never called -- which is the dimension pop autopilot gets to choose. The
  // client-side defaults are applied at emission time (utils/autopilot.js), not
  // here, because filling them in here would erase the difference between
  // "never called batch()" and "called batch(1)".
  #batch = null
  #limit = CONSUME_DEFAULTS.limit
  #idleMillis = CONSUME_DEFAULTS.idleMillis
  // autoAck and wait hold the USER's value, and null means the setter was never
  // called: consume() applies CONSUME_DEFAULTS and pop() POP_DEFAULTS at
  // emission time. autoAck is consume()'s alone; pop() never sends it.
  #autoAck = null
  #wait = null
  // The pop's own option for the broker's commit at delivery: pop() and
  // popResult() send it as autoAck=true, and consume() refuses it.
  #commitOnDelivery = POP_DEFAULTS.commitOnDelivery
  #timeoutMillis = CONSUME_DEFAULTS.timeoutMillis
  #renewLease = CONSUME_DEFAULTS.renewLease
  #renewLeaseIntervalMillis = CONSUME_DEFAULTS.renewLeaseIntervalMillis
  #subscriptionMode = CONSUME_DEFAULTS.subscriptionMode
  #subscriptionFrom = CONSUME_DEFAULTS.subscriptionFrom
  #conflation = CONSUME_DEFAULTS.conflation
  // A filtered group's where (.where()): its conditions, or one string.
  #whereConds = []
  #whereText = null
  #each = false
  #maxPartitions = null
  // Per-call override for pop autopilot: null = the client default (on unless
  // QUEEN_SDK_POP_AUTOPILOT turned it off).
  #autopilot = null

  // Buffer options
  #bufferOptions = null

  constructor(queen, httpClient, bufferManager, queueName = null) {
    this.#queen = queen
    this.#httpClient = httpClient
    this.#bufferManager = bufferManager
    this.#queueName = queueName
  }

  /**
   * Public read-only accessor for the queue name. Useful for tooling that
   * holds a QueueBuilder reference and needs to know the underlying name —
   * e.g. @queenmq/streams resolves sink-queue names from the QueueBuilder
   * passed to .to(...).
   */
  get name() {
    return this.#queueName
  }

  // ===========================
  // Affinity Key Generation
  // ===========================

  /**
   * Generate affinity key for consistent routing
   * Matches server's PollIntention::grouping_key() format
   * Format: queue:partition:consumerGroup or namespace:task:consumerGroup
   */
  #getAffinityKey() {
    if (this.#queueName) {
      // Queue-based routing: queue:partition:consumerGroup
      return `${this.#queueName}:${this.#partition || '*'}:${this.#group || '__QUEUE_MODE__'}`
    } else if (this.#namespace || this.#task) {
      // Namespace/task-based routing: namespace:task:consumerGroup
      return `${this.#namespace || '*'}:${this.#task || '*'}:${this.#group || '__QUEUE_MODE__'}`
    }
    return null
  }

  // ===========================
  // Queue Configuration Methods
  // ===========================

  namespace(name) {
    this.#namespace = name
    return this
  }

  task(name) {
    this.#task = name
    return this
  }

  /**
   * The queue's options, sent by create() with QUEUE_DEFAULTS for the ones
   * not given.
   *
   * A reading queue (PLAN_ROUTING.md §5) takes the messages of other queues
   * that match a `where`, by reference, with their ids:
   *
   *   await queen.queue('orders-it').config({
   *     from: 'orders',                  // a name, a list, or [{ queue, where }]; null stops reading
   *     where: "data.country = 'IT'",    // a string or conditions, as .where() takes them
   *     partitionBy: 'same',             // or 'data.<path>', 'headers.<name>'
   *     start: 'now',                    // or 'all': every match the sources still keep
   *     leaseTime: 30, retryLimit: 5
   *   }).create()
   *
   * Its sources decide what it keeps, so with `from` (or `where`,
   * `partitionBy`, `start`) the defaults leave out retention, encryption,
   * maxSize and the other settings the broker refuses on a reading queue.
   * Name `from` (or `where`) again when you configure it later: without them
   * the full defaults go out, and a reading queue refuses them. A broker that
   * answers a configure with `from` without its `route` does not read other
   * queues: create() throws `.code === READING_QUEUES_UNSUPPORTED`.
   */
  config(options) {
    this.#config = { ...queueDefaultsFor(options), ...routeOptions(options) }
    return this
  }

  create() {
    // Always merge with QUEUE_DEFAULTS to ensure all options are sent
    const fullConfig = Object.keys(this.#config).length > 0 
      ? this.#config 
      : QUEUE_DEFAULTS
    
    const payload = {
      queue: this.#queueName,
      namespace: this.#namespace,
      task: this.#task,
      options: fullConfig
    }

    // A reading queue's configure is answered with its route; an older broker
    // ignores `from` and makes an ordinary queue nothing fills (utils/routing.js).
    const reads = fullConfig.from !== undefined && fullConfig.from !== null
    logger.log('QueueBuilder.create', { queue: this.#queueName, namespace: this.#namespace, task: this.#task })
    return new OperationBuilder(this.#httpClient, 'POST', '/api/v1/configure', payload, reads ? checkRouteAnswer : null)
  }

  /**
   * Delete the queue. A queue that reading queues read is refused (409
   * `has_readers`, the error names them) unless `{ force: true }`: their
   * links then read as gone.
   */
  delete({ force = false } = {}) {
    if (!this.#queueName) {
      throw new Error('Queue name is required for delete operation')
    }

    logger.log('QueueBuilder.delete', { queue: this.#queueName, force })
    return new OperationBuilder(
      this.#httpClient,
      'DELETE',
      `/api/v1/resources/queues/${encodeURIComponent(this.#queueName)}${force ? '?force=true' : ''}`,
      null
    )
  }

  // ===========================
  // Push Methods
  // ===========================

  partition(name) {
    this.#partition = name
    return this
  }

  /**
   * Batch pushes client-side instead of sending each one.
   *
   * @param {object} options
   * @param {number} [options.messageCount=100] - flush once this many messages are waiting
   * @param {number} [options.timeMillis=1000] - flush this long after the first message arrives
   * @param {number} [options.maxSize] - backpressure bound: past this many buffered
   *   messages `push()` WAITS for the flusher instead of growing the heap.
   *   Defaults to 4 x messageCount, floored at messageCount. There is no
   *   unbounded setting: unbounded is what lost 20.9M messages in the
   *   2026-08-20 measurement.
   * @param {number} [options.retryDelayMillis=250] - delay before retrying a batch
   *   whose POST failed. Failed batches are re-queued at the front of the
   *   buffer and retried, never dropped.
   */
  buffer(options) {
    this.#bufferOptions = options
    return this
  }

  push(payload) {
    if (!this.#queueName) {
      throw new Error('Queue name is required for push operation')
    }

    logger.log('QueueBuilder.push', { queue: this.#queueName, partition: this.#partition, count: Array.isArray(payload) ? payload.length : 1, buffered: !!this.#bufferOptions })

    // Format items
    const items = Array.isArray(payload) ? payload : [payload]
    const formattedItems = items.map(item => {
      // Determine the payload - check if property exists, not just truthy
      let payloadValue
      const envelope = 'data' in item || 'payload' in item
      if ('data' in item) {
        payloadValue = item.data
      } else if ('payload' in item) {
        payloadValue = item.payload
      } else {
        payloadValue = item
      }

      const result = {
        queue: this.#queueName,
        partition: itemPartition(item, envelope, this.#partition),
        payload: payloadValue,
        transactionId: item.transactionId || generateUUID()
      }

      // Include traceId if provided and valid UUID
      if (item.traceId && isValidUUID(item.traceId)) {
        result.traceId = item.traceId
      }

      // An envelope's headers (`{ data, headers }`), as its partition: a bare
      // object is its own payload, and a payload with a `headers` field (an
      // HTTP request log) must stay one.
      const headers = envelope ? checkHeaders(item.headers) : null
      if (headers) {
        result.headers = headers
      }

      return result
    })

    // Return a PushBuilder for chaining callbacks
    return new PushBuilder(this.#httpClient, this.#bufferManager, this.#queueName, this.#partition, formattedItems, this.#bufferOptions)
  }

  // ===========================
  // Consume Configuration Methods
  // ===========================

  group(name) {
    this.#group = name
    return this
  }

  /** Opt-in consumer observations in the broker dashboard; false by default. */
  supervision(config = false) {
    this.#supervision = config
    return this
  }

  concurrency(count) {
    this.#concurrency = Math.max(1, count)
    return this
  }

  /**
   * Pin the message budget for one pop. Leave it unset and the broker sizes it
   * (see `autopilot`), where it used to mean the client-side default of 1.
   *
   * `batch(0)` is not "a batch of zero" and never was: it is the absence of an
   * opinion, so it reads as unset.
   */
  batch(size) {
    this.#batch = size > 0 ? size : null
    return this
  }

  /**
   * Pop messages from up to N partitions in a single call (v4 multi-partition pop).
   *
   * Use this to drain many sparsely-loaded partitions efficiently. With
   * `partitions(N)`, the global `batch(B)` budget is shared across all
   * claimed partitions: at most B total messages, drawn from up to N
   * partitions, in a single network round-trip. All N share one leaseId
   * (renewing once extends them all).
   *
   * Leave it unset and the broker chooses the sweep width (see `autopilot`);
   * `partitions(1)` pins the legacy single-partition behaviour, which is a
   * decision the broker is told about and never overrides.
   */
  partitions(n) {
    this.#maxPartitions = n > 0 ? n : null
    return this
  }

  /**
   * Turn broker-side pop sizing on or off for this builder.
   *
   * On (the default) the broker chooses `batch` and `partitions` for the pops
   * of this builder. Even then, a `batch` or `partitions` set explicitly
   * travels on the wire as it always did and is never second-guessed: autopilot
   * only ever fills the knobs left unset.
   *
   * `autopilot(false)` restores this SDK's pre-1.2 behaviour byte for byte: the
   * client-side defaults come back (batch 1, partitions 1) and no autopilot
   * parameter is sent. QUEEN_SDK_POP_AUTOPILOT=off does the same for a whole
   * process; an explicit call here outranks the environment in both directions.
   *
   * Setting BOTH batch and partitions leaves autopilot nothing to decide, so no
   * autopilot parameter is sent in that case either, whatever this flag says.
   */
  autopilot(enabled = true) {
    this.#autopilot = !!enabled
    return this
  }

  /**
   * This builder's resolved autopilot decision: its own flag when set,
   * otherwise the client-wide default settled in the Queen constructor.
   */
  #autopilotEnabled() {
    if (this.#autopilot !== null) return this.#autopilot
    return !this.#queen || !this.#queen.autopilotOff
  }

  limit(count) {
    this.#limit = count
    return this
  }

  idleMillis(millis) {
    this.#idleMillis = millis
    return this
  }

  /**
   * consume(): ack each message after the handler returns (default true; the
   * client acks, nothing is sent with the pop). No effect on pop(): it never
   * reaches the wire. For the broker's at-most-once commit at delivery on a
   * pop, use commitOnDelivery().
   */
  autoAck(enabled) {
    this.#autoAck = enabled
    return this
  }

  renewLease(enabled, intervalMillis) {
    this.#renewLease = enabled
    if (intervalMillis) {
      this.#renewLeaseIntervalMillis = intervalMillis
    }
    return this
  }

  subscriptionMode(mode) {
    this.#subscriptionMode = mode
    return this
  }

  subscriptionFrom(from) {
    this.#subscriptionFrom = from
    return this
  }

  /**
   * Last-value delivery for this consumer group (PLAN_CONFLATION §1.1).
   *
   * A pop of a partition delivers exactly ONE message — the newest visible one
   * — and commits past everything it skipped. For command-style queues where
   * one partition is one logical task key ("recompute entity X"), a consumer
   * behind a backlog then does the work once with the latest input instead of
   * replaying every stale intermediate.
   *
   * It is a property of the GROUP, not of the call: it is persisted when the
   * group first registers on the queue, and from then on the stored value wins
   * for every consumer of that group. Declaring the opposite later does not
   * flip it — the SDK warns once and keeps working. Default off; a group
   * created without it behaves exactly as before.
   *
   * Requires broker >= 1.1.0. An older broker ignores the parameter and would
   * quietly deliver the whole backlog, so the SDK raises on the first response
   * that does not echo the flag rather than draining it silently.
   *
   * Refused by the broker (400) when combined with queue mode (no consumer
   * group) or with commitOnDelivery(), which commits at delivery and would
   * turn the "the newest state is definitely processed" guarantee into
   * at-most-once. pop() raises that 400 instead of returning [].
   */
  conflation(enabled = true) {
    this.#conflation = !!enabled
    return this
  }

  /**
   * A filtered group (PLAN_ROUTING.md §4): this group gets only the messages
   * its `where` takes, and acks only those. Several calls are ANDed; one
   * string says the same in the broker's words.
   *
   *   queen.queue('orders').group('billing')
   *     .where('data.kind', 'in', ['order.paid', 'order.refunded'])
   *     .where('headers.region', '=', 'eu')
   *     .consume(handler)
   *
   *   queen.queue('orders').group('billing').where("data.kind = 'order.paid' and data.total > 100")
   *
   * Fields: queue, partition, transactionId, data, data.<path>, headers.<name>.
   * Ops: = != < <= > >= in exists prefix !prefix. A field the message lacks
   * holds for no op, `!=` included. The conditions are checked as Streams'
   * `.where()` checks them; the string is the broker's to read.
   *
   * Like conflation, a property of the GROUP: it is sent on every pop, the
   * broker fixes it at the group's first one, and a different `where` for the
   * group later is refused (400 `where_mismatch`), as is a `where` on a group
   * that already reads the queue unfiltered. pop() raises those refusals and
   * consume() stops on them. Change it on purpose with
   * `queen.admin.updateConsumerGroupWhere()`. With subscriptionMode('all') or
   * subscriptionFrom() the group starts with the matches the queue still
   * keeps (the first pops may take a few seconds).
   *
   * Needs a consumer group and a queue name (no namespace/task pop), and a
   * cluster whose every node reads catalogue version 8 (`cluster_version`
   * otherwise). A broker older than filtered groups ignores the parameter;
   * its first answer lacks the `"filtered": true` echo, and the pop raises
   * `.code === FILTERED_GROUPS_UNSUPPORTED` before handing out a message
   * (utils/routing.js).
   *
   * @param {string|object|Array} field - a field, one string, or conditions ([field, op, value] or { field, op, value }, one or a list)
   * @param {string} [op]
   * @param {*} [value]
   */
  where(field, op, value) {
    if (op === undefined && value === undefined && typeof field === 'string') {
      if (this.#whereConds.length > 0) throw new Error(WHERE_FORMS_MIXED)
      const text = field.trim()
      if (text.length === 0) throw new Error('where: an empty string; leave .where() out for a group that takes everything')
      this.#whereText = this.#whereText === null ? text : `${this.#whereText} and ${text}`
      return this
    }
    if (this.#whereText !== null) throw new Error(WHERE_FORMS_MIXED)
    const conds = op === undefined && value === undefined && field !== null && typeof field === 'object'
      ? normalizeWhere(field)
      : [whereCondition(field, op, value)]
    this.#whereConds.push(...conds)
    return this
  }

  /** The `where` pop parameter: the string, or the conditions as their JSON list; null for none. */
  #whereParam() {
    if (this.#whereText !== null) return this.#whereText
    return this.#whereConds.length > 0 ? JSON.stringify(this.#whereConds) : null
  }

  /**
   * Refuse, before any pop, a where the broker cannot apply: a filtered group
   * reads a named queue, with a group. A pop() would otherwise swallow the
   * broker's 400 into an empty answer, every time.
   */
  #checkWhere() {
    if (this.#whereParam() === null) return
    if (!this.#queueName) {
      throw new Error('where: a filtered group reads a named queue: queen.queue(name).group(g).where(...)')
    }
    if (!this.#group) {
      throw new Error('where filters a consumer group: name one with .group(name)')
    }
  }

  each() {
    this.#each = true
    return this
  }

  // ===========================
  // Consume Method
  // ===========================

  consume(handler, options = {}) {
    if (this.#commitOnDelivery) {
      throw new Error(COMMIT_ON_DELIVERY_NOT_FOR_CONSUME)
    }
    this.#checkWhere()

    const consumeOptions = {
      queue: this.#queueName,
      partition: this.#partition !== 'Default' ? this.#partition : null,
      namespace: this.#namespace,
      task: this.#task,
      group: this.#group,
      concurrency: this.#concurrency,
      batch: this.#batch,
      limit: this.#limit,
      idleMillis: this.#idleMillis,
      autoAck: this.#autoAck ?? CONSUME_DEFAULTS.autoAck,
      wait: this.#wait ?? CONSUME_DEFAULTS.wait,
      timeoutMillis: this.#timeoutMillis,
      renewLease: this.#renewLease,
      renewLeaseIntervalMillis: this.#renewLeaseIntervalMillis,
      subscriptionMode: this.#subscriptionMode,
      subscriptionFrom: this.#subscriptionFrom,
      conflation: this.#conflation,
      where: this.#whereParam(),
      each: this.#each,
      maxPartitions: this.#maxPartitions,
      // Resolved here so ConsumerManager sees a decision and not a null. batch
      // and maxPartitions keep their null when autopilot is on, and that null
      // has to survive all the way to #buildParams: it is the ONLY record that
      // the user said nothing about that dimension.
      autopilot: this.#autopilotEnabled(),
      supervision: options.supervision ?? this.#supervision,
      signal: options.signal
    }

    return new ConsumeBuilder(this.#httpClient, this.#queen, handler, consumeOptions)
  }

  // ===========================
  // Pop Methods
  // ===========================

  /**
   * Long-poll: wait up to timeoutMillis for a message instead of returning
   * empty at once. Default true for both pop() and consume().
   */
  wait(enabled) {
    this.#wait = enabled
    return this
  }

  /**
   * Set the long-poll timeout in milliseconds. Only meaningful when wait(true)
   * is also set. Default is CONSUME_DEFAULTS.timeoutMillis (30000ms).
   *
   * Use a short timeout in tight consumer loops where you want the long-poll
   * to release the request frequently (e.g. so a shutdown flag is observed
   * promptly). The HTTP layer adds 5s of slack so the server-side timeout
   * always fires first.
   */
  timeoutMillis(millis) {
    this.#timeoutMillis = Math.max(1, millis)
    return this
  }

  /**
   * Commit the messages of pop() and popResult() at delivery.
   *
   * The broker moves the consumer group's cursor past the messages as it hands
   * them out: no lease, nothing to ack (the messages come back with an empty
   * leaseId). That is at-most-once: a crash after the pop loses them. The
   * request carries autoAck=true, the parameter every 2.x broker reads.
   *
   * A pop option only: consume() always leases its messages, so it throws
   * when this is set. The broker refuses it together with conflation() (400).
   *
   * @param {boolean} [enabled=true]
   */
  commitOnDelivery(enabled = true) {
    this.#commitOnDelivery = !!enabled
    return this
  }

  /**
   * Claim messages and report what the broker chose for this pop.
   *
   * Same call as `pop()` — this is the shape that also carries the additive
   * `autopilot` echo, which is null when this pop did not engage autopilot or
   * the broker is older than 1.2.
   *
   *   const { messages, autopilot } = await client.queue('events').group('w').popResult()
   *   if (autopilot) console.log(autopilot.partitions, autopilot.batch, autopilot.waitMillis)
   *
   * @returns {Promise<{messages: object[], autopilot: {partitions: number, batch: number, waitMillis: number}|null}>}
   */
  async popResult() {
    return this.#popWithDecision()
  }

  async pop() {
    return (await this.#popWithDecision()).messages
  }

  async #popWithDecision() {
    // For pop(), use POP defaults (not CONSUME defaults) for what the caller
    // did not set. autoAck() is consume()'s ack after the handler and never
    // reaches the wire; the broker's at-most-once autoAck travels only from
    // commitOnDelivery(). Without it a pop comes back leased.
    const effectiveWait = this.#wait ?? POP_DEFAULTS.wait
    // Before the try: a where this pop cannot carry is the caller's fault,
    // not an empty queue.
    this.#checkWhere()
    const where = this.#whereParam()

    logger.log('QueueBuilder.pop', { queue: this.#queueName, partition: this.#partition, namespace: this.#namespace, task: this.#task, batch: this.#batch, wait: effectiveWait, group: this.#group })
    
    try {
      const path = this.#buildPopPath()
      
      // Batch, partitions and with them the autopilot flag. The RULE for which
      // of the three travel lives in one place (utils/autopilot.js) because
      // consume() builds its query string separately; only the PLACEMENT is
      // here, and it is the pre-autopilot placement so an autopilot-off request
      // is byte-identical to the one this SDK used to send.
      const sizing = popSizing({
        batch: this.#batch,
        maxPartitions: this.#maxPartitions,
        fallbackBatch: POP_DEFAULTS.batch,
        autopilot: this.#autopilotEnabled()
      })

      const params = new URLSearchParams()
      if (sizing.autopilot) params.append('autopilot', 'true')
      if (sizing.batch !== null) params.append('batch', sizing.batch)
      params.append('wait', effectiveWait.toString())
      params.append('timeout', this.#timeoutMillis.toString())

      if (this.#group) params.append('consumerGroup', this.#group)
      if (this.#namespace) params.append('namespace', this.#namespace)
      if (this.#task) params.append('task', this.#task)
      // Sent only when true, where earlier SDKs placed it: an absent autoAck
      // is the broker's leased default.
      if (this.#commitOnDelivery) params.append('autoAck', 'true')
      if (this.#subscriptionMode) params.append('subscriptionMode', this.#subscriptionMode)
      if (this.#subscriptionFrom) params.append('subscriptionFrom', this.#subscriptionFrom)
      if (sizing.partitions !== null) params.append('partitions', sizing.partitions)
      // Conflation (PLAN_CONFLATION §3.1): sent ONLY when true, so an
      // undeclared pop is byte-identical to today. NOTE: this is the pop
      // builder; consume() builds its params in ConsumerManager#buildParams —
      // see the comment below #buildPopPath about exactly this hazard.
      if (this.#conflation) params.append('conflation', 'true')
      // A filtered group's where (PLAN_ROUTING.md §4), the same on every pop
      // of the group; sent only when set. ConsumerManager#buildParams too.
      if (where !== null) params.append('where', where)

      // Generate affinity key for consistent routing to same backend
      const affinityKey = this.#getAffinityKey()

      // wait=true is a long-poll: on 429 it should back off and keep waiting
      // rather than give up after a handful of tries (retryKind: 'pop').
      const route = popRoute(this.#queueName, this.#namespace)
      const result = await this.#httpClient.get(`${path}?${params}`, this.#timeoutMillis + 5000, affinityKey, effectiveWait ? 'pop' : null, null, { route })

      // Degrade-loudly (PLAN_CONFLATION §4), BEFORE the empty-response return:
      // an old broker's empty pop is a bodiless 204 (result === null), and that
      // is precisely the first thing a consumer on an idle queue sees. Also
      // where a declaration conflict is warned about, exactly once.
      if (this.#conflation) {
        checkConflationResponse(result, {
          queue: this.#queueName,
          namespace: this.#namespace,
          task: this.#task,
          group: this.#group
        })
      }
      // The same for a where: every answer of a filtered pop says
      // `"filtered": true`, a 204 included (utils/routing.js).
      if (where !== null) checkFilteredResponse(result)

      // The broker's own account of how it sized this pop, when the request
      // engaged autopilot and the answer had a body to carry it (a bodiless 204
      // cannot, so an empty short pop reports null).
      const autopilot = parseAutopilotDecision(result)

      if (!result || !result.messages) {
        logger.log('QueueBuilder.pop', { status: 'no-messages' })
        return { messages: [], autopilot }
      }

      const messages = result.messages.filter(msg => msg != null)
      logger.log('QueueBuilder.pop', { status: 'success', count: messages.length })
      return { messages, autopilot }
    } catch (error) {
      // Conflation is the one thing this method does NOT swallow. The
      // swallow-to-[] contract exists for transport faults, where [] means "no
      // messages right now"; for a declared conflation it would mean "your
      // last-value policy is not in force and you will never be told", which is
      // the silent failure the feature is not allowed to have (§4). Both the
      // missing-echo error and the broker's 400 refusals (queue mode /
      // commitOnDelivery) are permanent config faults, so they raise.
      if (error.code === CONFLATION_UNSUPPORTED || (this.#conflation && error.status === 400)) {
        logger.error('QueueBuilder.pop', { error: error.message, status: error.status, code: error.code, conflation: true })
        throw error
      }
      // A where not applied (no echo) or refused (400 where_mismatch or a
      // bad where, 400/409 cluster_version) goes the same way next time:
      // swallowed, the group would read [] forever and never say why.
      if (where !== null && (error.code === FILTERED_GROUPS_UNSUPPORTED || error.status === 400 || error.status === 409)) {
        logger.error('QueueBuilder.pop', { error: error.message, status: error.status, code: error.code, where: true })
        throw error
      }
      // Return empty array on error instead of throwing. This also covers a
      // 429 whose retry429 policy was exhausted (bounded pop, or an explicit
      // maxAttempts override) and a terminal 403 (e.g. cluster_suspended) --
      // both are logged with their `.code` rather than raising, matching this
      // method's existing swallow-to-[] contract.
      logger.error('QueueBuilder.pop', { error: error.message, status: error.status, code: error.code })
      return { messages: [], autopilot: null }
    }
  }

  #buildPopPath() {
    if (this.#queueName) {
      if (this.#partition && this.#partition !== 'Default') {
        return `/api/v1/pop/queue/${this.#queueName}/partition/${this.#partition}`
      }
      return `/api/v1/pop/queue/${this.#queueName}`
    }

    if (this.#namespace || this.#task) {
      return '/api/v1/pop'
    }

    throw new Error('Must specify queue, namespace, or task for pop operation')
  }

  // NOTE: a second, DEAD copy of the pop parameter builder lived here and was
  // deleted with the kv/timers work (PLAN_KV_TIMERS.md §10.4). pop() builds its
  // own params inline, above, because it uses the POP defaults and carries
  // commitOnDelivery, which consume() refuses. Anyone adding a parameter by
  // looking for the method whose name says "build pop params" would have added
  // it to the copy nobody calls: the pop would keep working and the parameter
  // would simply never arrive, which reads as a server-side mystery and not as
  // a client bug.
  //
  // The pair that is still live and MUST be kept in sync is pop()'s inline
  // params above and ConsumerManager#buildParams: every pop query parameter
  // (subscriptionMode, subscriptionFrom, partitions, conflation, where, ...) has to be
  // appended in BOTH, because pop() and consume() share no builder. The one
  // exception is commitOnDelivery's autoAck=true: consume() throws instead.

  // ===========================
  // Buffer Management Methods
  // ===========================

  async flushBuffer() {
    if (!this.#queueName) {
      throw new Error('Queue name is required for buffer flush')
    }
    // One buffer per queue: flushing it sends every partition's messages.
    const queueAddress = durableAddress(this.#queueName)
    logger.log('QueueBuilder.flushBuffer', { queueAddress })
    await this.#bufferManager.flushBuffer(queueAddress)
  }

  // ===========================
  // Reads by offset
  // ===========================

  /**
   * Every record of these partitions, read by offset: no lease, no cursor,
   * nothing to ack. Answers a Map of partition name to
   * `{ partition, records, highWatermark, logStartOffset, nextOffset }`.
   *
   *   const read = await queen.queue('orders').fetch(['customer-42', 'customer-7'])
   *   read.get('customer-42').records.map(r => r.payload)
   *
   * `options.offsets` ({ name: offset } or a Map) starts a partition later than
   * its oldest kept record, e.g. at the `nextOffset` of an earlier read.
   * `options.maxBytes` caps the payload bytes of one call (default 8 MiB).
   * See reads/offsetReads.js.
   */
  async fetch(partitions, options = {}) {
    return fetchPartitions(this.#httpClient, this.#queueName, partitions, options)
  }

  /**
   * The partitions written at or after `since` (a Date, epoch milliseconds or
   * an ISO-8601 string; null lists them all): `{ partitions, safeTime }`.
   * Pass `safeTime` as the next `since`.
   *
   *   const { partitions } = await queen.queue('orders').changedSince(new Date(Date.now() - 600_000))
   *   partitions.map(p => p.name)
   */
  async changedSince(since = null) {
    return partitionsChangedSince(this.#httpClient, this.#queueName, since)
  }

  // ===========================
  // Dead Letter Queue Methods
  // ===========================

  dlq(consumerGroup = null) {
    if (!this.#queueName) {
      throw new Error('Queue name is required for DLQ operations')
    }
    logger.log('QueueBuilder.dlq', { queue: this.#queueName, consumerGroup, partition: this.#partition })
    return new DLQBuilder(this.#httpClient, this.#queueName, consumerGroup, this.#partition)
  }
}

/**
 * Operation builder for create/delete operations with callbacks
 */
class OperationBuilder {
  #httpClient
  #method
  #path
  #body
  // Throws when a successful answer is not the one asked for (a broker that
  // ignored an option), so it fails like an error answer.
  #verify
  #onSuccessCallback = null
  #onErrorCallback = null
  #executed = false

  constructor(httpClient, method, path, body, verify = null) {
    this.#httpClient = httpClient
    this.#method = method
    this.#path = path
    this.#body = body
    this.#verify = verify
  }

  onSuccess(callback) {
    this.#onSuccessCallback = callback
    return this
  }

  onError(callback) {
    this.#onErrorCallback = callback
    return this
  }

  // Auto-execute when awaited
  then(resolve, reject) {
    if (this.#executed) {
      return Promise.resolve().then(resolve, reject)
    }
    this.#executed = true
    return this.#execute().then(resolve, reject)
  }

  async #execute() {
    logger.log('OperationBuilder.execute', { method: this.#method, path: this.#path })
    
    try {
      let result

      if (this.#method === 'GET') {
        result = await this.#httpClient.get(this.#path)
      } else if (this.#method === 'POST') {
        result = await this.#httpClient.post(this.#path, this.#body)
      } else if (this.#method === 'PUT') {
        result = await this.#httpClient.put(this.#path, this.#body)
      } else if (this.#method === 'DELETE') {
        result = await this.#httpClient.delete(this.#path)
      }

      if (result && result.error) {
        const error = new Error(result.error)
        logger.error('OperationBuilder.execute', { method: this.#method, path: this.#path, error: result.error })
        if (this.#onErrorCallback) {
          await this.#onErrorCallback(error)
          return { success: false, error: result.error }
        }
        throw error
      }
      if (this.#verify) this.#verify(result)

      logger.log('OperationBuilder.execute', { method: this.#method, path: this.#path, status: 'success' })
      if (this.#onSuccessCallback) {
        await this.#onSuccessCallback(result)
      }

      return result

    } catch (error) {
      logger.error('OperationBuilder.execute', { method: this.#method, path: this.#path, error: error.message })
      if (this.#onErrorCallback) {
        await this.#onErrorCallback(error)
        return { success: false, error: error.message }
      }
      throw error
    }
  }
}

/**
 * Consume builder for chaining callbacks
 */
class ConsumeBuilder {
  #httpClient
  #queen
  #handler
  #options
  #onSuccessCallback = null
  #onErrorCallback = null
  #executed = false

  constructor(httpClient, queen, handler, options) {
    this.#httpClient = httpClient
    this.#queen = queen
    this.#handler = handler
    this.#options = options
  }

  onSuccess(callback) {
    this.#onSuccessCallback = callback
    return this
  }

  onError(callback) {
    this.#onErrorCallback = callback
    return this
  }

  // Auto-execute when awaited
  then(resolve, reject) {
    if (this.#executed) {
      return Promise.resolve().then(resolve, reject)
    }
    this.#executed = true
    return this.#execute().then(resolve, reject)
  }

  async #execute() {
    // Import ConsumerManager lazily to avoid circular dependency
    const { ConsumerManager } = await import('../consumer/ConsumerManager.js')
    const consumerManager = new ConsumerManager(this.#httpClient, this.#queen)

    // Wrap the handler to include callback logic
    const wrappedHandler = async (msgOrMsgs) => {
      try {
        const result = await this.#handler(msgOrMsgs)
        
        // Call onSuccess if defined
        if (this.#onSuccessCallback) {
          await this.#onSuccessCallback(msgOrMsgs, result)
        }
        
        return result
      } catch (error) {
        // Call onError if defined
        if (this.#onErrorCallback) {
          await this.#onErrorCallback(msgOrMsgs, error)
          // Don't re-throw if callback is defined
          return
        }
        // Re-throw if no error callback
        throw error
      }
    }

    // IMPORTANT: If callbacks are defined, auto-ack must be disabled
    // to prevent double-acking (auto-ack + manual ack in callback)
    const hasCallbacks = this.#onSuccessCallback || this.#onErrorCallback
    const effectiveAutoAck = hasCallbacks ? false : this.#options.autoAck

    const updatedOptions = {
      ...this.#options,
      autoAck: effectiveAutoAck
    }

    return consumerManager.start(wrappedHandler, updatedOptions)
  }
}

/**
 * Push builder for chaining callbacks
 */
class PushBuilder {
  #httpClient
  #bufferManager
  #queueName
  #partition
  #formattedItems
  #bufferOptions
  #onSuccessCallback = null
  #onErrorCallback = null
  #onDuplicateCallback = null
  #executed = false

  constructor(httpClient, bufferManager, queueName, partition, formattedItems, bufferOptions) {
    this.#httpClient = httpClient
    this.#bufferManager = bufferManager
    this.#queueName = queueName
    this.#partition = partition
    this.#formattedItems = formattedItems
    this.#bufferOptions = bufferOptions
  }

  onSuccess(callback) {
    this.#onSuccessCallback = callback
    return this
  }

  onError(callback) {
    this.#onErrorCallback = callback
    return this
  }

  onDuplicate(callback) {
    this.#onDuplicateCallback = callback
    return this
  }

  // Auto-execute when awaited
  then(resolve, reject) {
    if (this.#executed) {
      return Promise.resolve().then(resolve, reject)
    }
    this.#executed = true
    return this.#execute().then(resolve, reject)
  }

  async #execute() {
    logger.log('PushBuilder.execute', { queue: this.#queueName, partition: this.#partition, count: this.#formattedItems.length, buffered: !!this.#bufferOptions })
    
    // Client-side buffering. Awaited, one message at a time: addMessage is
    // where the maxSize backpressure bound is applied, so a buffered push
    // resolves only once every item is actually IN the buffer. Firing these
    // off without awaiting would report success for messages the buffer never
    // accepted -- the exact failure this bound exists to remove.
    if (this.#bufferOptions) {
      // No destination: the durable push is the default sink, so this address's
      // buffer drains to POST /api/v1/push with a `{items}` body exactly as it
      // did before sinks existed (buffer/sinks.js). The address is the queue:
      // each item carries its own partition, so one buffer serves them all.
      const queueAddress = durableAddress(this.#queueName)
      const accepted = []

      try {
        for (const item of this.#formattedItems) {
          await this.#bufferManager.addMessage(queueAddress, item, this.#bufferOptions)
          accepted.push(item)
        }
      } catch (error) {
        // The buffer refused this message (the client is closing, or the wait
        // for capacity was aborted). Report the items that did NOT make it, the
        // same way the immediate push below reports rejected items -- counting
        // them as buffered would be the false success this bound removes.
        const unbuffered = this.#formattedItems.slice(accepted.length)
        logger.error('PushBuilder.execute', { status: 'not-buffered', count: unbuffered.length, error: error.message })
        if (this.#onErrorCallback) {
          await this.#onErrorCallback(unbuffered, error)
          return null
        }
        throw error
      }

      const result = { buffered: true, count: accepted.length }

      logger.log('PushBuilder.execute', { status: 'buffered', count: accepted.length })

      if (this.#onSuccessCallback) {
        await this.#onSuccessCallback(accepted)
      }

      return result
    }

    // Immediate push
    try {
      const route = pushRoute(this.#formattedItems)
      const results = await this.#httpClient.post('/api/v1/push', { items: this.#formattedItems }, null, null, null, null, route ? { route } : null)

      // Server returns an array of results with status for each item
      if (Array.isArray(results)) {
        // Separate results by status
        const successful = []
        const duplicates = []
        const failed = []

        for (let i = 0; i < results.length; i++) {
          const result = results[i]
          const originalItem = this.#formattedItems[i]
          const status = result && typeof result === 'object' ? result.status : undefined

          if (status === 'duplicate') {
            duplicates.push({ ...originalItem, result })
          } else if (ACCEPTED_PUSH_STATUSES.has(status)) {
            successful.push({ ...originalItem, result })
          } else {
            const error = result && typeof result.error === 'string' && result.error.length > 0
              ? result.error
              : `push rejected by the broker (item status: ${status === undefined ? 'missing' : JSON.stringify(status)})`
            failed.push({ ...originalItem, result, error })
          }
        }

        // One error for the whole call, built once so the callback and the
        // throw describe the failure the same way. `results` is the broker's
        // per-item answer in input order: the items that did go through are
        // in it too, which is what a caller needs to retry only the rest.
        let failure = null
        if (failed.length > 0) {
          failure = new Error(failed.length === 1
            ? failed[0].error
            : `${failed.length} of ${results.length} pushed items rejected: ${failed[0].error}`)
          failure.results = results
          logger.error('PushBuilder.execute', { status: 'failed', count: failed.length, total: results.length, error: failed[0].error })
        }

        // Call appropriate callbacks
        if (duplicates.length > 0 && this.#onDuplicateCallback) {
          await this.#onDuplicateCallback(duplicates, new Error('Duplicate transaction IDs detected'))
        }

        if (failure && this.#onErrorCallback) {
          await this.#onErrorCallback(failed, failure)
        }

        if (successful.length > 0 && this.#onSuccessCallback) {
          await this.#onSuccessCallback(successful)
        }

        // Only throw if no error callback is defined
        if (failure && !this.#onErrorCallback) {
          throw failure
        }

        logger.log('PushBuilder.execute', { status: 'success', successful: successful.length, duplicates: duplicates.length, failed: failed.length })
        return results
      }

      // Fallback for non-array responses
      if (results && results.error) {
        const error = new Error(results.error)
        if (this.#onErrorCallback) {
          await this.#onErrorCallback(this.#formattedItems, error)
          return results // Don't throw if callback is defined
        }
        throw error
      }

      if (this.#onSuccessCallback) {
        await this.#onSuccessCallback(this.#formattedItems)
      }

      return results

    } catch (error) {
      // Network or HTTP errors
      if (this.#onErrorCallback) {
        await this.#onErrorCallback(this.#formattedItems, error)
        return null // Don't throw if callback is defined
      }
      throw error
    }
  }
}

/**
 * DLQ (Dead Letter Queue) builder for querying failed messages
 */
class DLQBuilder {
  #httpClient
  #queueName
  #consumerGroup
  #partition
  #limit = 100
  #offset = 0
  #from = null
  #to = null

  constructor(httpClient, queueName, consumerGroup, partition) {
    this.#httpClient = httpClient
    this.#queueName = queueName
    this.#consumerGroup = consumerGroup
    this.#partition = partition !== 'Default' ? partition : null
  }

  limit(count) {
    this.#limit = Math.max(1, count)
    return this
  }

  offset(count) {
    this.#offset = Math.max(0, count)
    return this
  }

  from(timestamp) {
    this.#from = timestamp
    return this
  }

  to(timestamp) {
    this.#to = timestamp
    return this
  }

  async get() {
    const params = new URLSearchParams()
    
    params.append('queue', this.#queueName)
    params.append('limit', this.#limit.toString())
    params.append('offset', this.#offset.toString())
    
    if (this.#consumerGroup) {
      params.append('consumerGroup', this.#consumerGroup)
    }
    
    if (this.#partition) {
      params.append('partition', this.#partition)
    }
    
    if (this.#from) {
      params.append('from', this.#from)
    }
    
    if (this.#to) {
      params.append('to', this.#to)
    }

    logger.log('DLQBuilder.get', { queue: this.#queueName, consumerGroup: this.#consumerGroup, partition: this.#partition, limit: this.#limit, offset: this.#offset })

    try {
      const result = await this.#httpClient.get(`/api/v1/dlq?${params}`, null, null, null, null, { route: { queue: this.#queueName } })
      logger.log('DLQBuilder.get', { status: 'success', total: result?.total || 0, messages: result?.messages?.length || 0 })
      return result || { messages: [], total: 0 }
    } catch (error) {
      logger.error('DLQBuilder.get', { error: error.message })
      return { messages: [], total: 0 }
    }
  }
}

