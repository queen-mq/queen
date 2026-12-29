/**
 * QueenMQ Client - Version 2
 * Clean, fluent API with smart defaults
 */

import { HttpClient } from './http/HttpClient.js'
import { LoadBalancer } from './http/LoadBalancer.js'
import { NamespaceRouter, ROUTES_PATH } from './http/NamespaceRouter.js'
import { BufferManager } from './buffer/BufferManager.js'
import { QueueBuilder } from './builders/QueueBuilder.js'
import { TransactionBuilder } from './builders/TransactionBuilder.js'
import { TimerBuilder } from './builders/TimerBuilder.js'
import { getProgress, reportProgress } from './jobProgress.js'
import { Kv } from './kv/Kv.js'
import { Locks, Lock } from './locks/Locks.js'
import { Ephemeral } from './ephemeral/Ephemeral.js'
import { FeedReader } from './feed/Feed.js'
import { StreamBuilder } from './stream/StreamBuilder.js'
import { StreamConsumer } from './stream/StreamConsumer.js'
import { Admin } from './admin/Admin.js'
import { Tokens } from './tokens/Tokens.js'
import { TokenSource } from './utils/tokenSource.js'
import { popAutopilotDisabledByEnv } from './utils/autopilot.js'
import { consumerGroupOf, sharedConsumerGroupOf } from './utils/consumerGroup.js'
import { CLIENT_DEFAULTS } from './utils/defaults.js'
import { validateUrl, validateUrls } from './utils/validation.js'
import * as logger from './utils/logger.js'

// How long close() keeps retrying a push batch the broker will not take before
// it gives up, logs how many messages were never sent, and lets the process
// exit. Matches CLIENT_DEFAULTS.timeoutMillis and the usual 30s SIGTERM grace:
// long enough to ride out a broker restart, short enough that shutdown ends.
const CLOSE_FLUSH_DEADLINE_MILLIS = 30000

// Both /api/v1/ack and /api/v1/ack/batch respond with a top-level JSON array,
// one item per acknowledgment in request order:
//   [{index, transactionId, success, error, queueName, partitionName, leaseReleased, dlq}]
// A rejected ack/nack (e.g. "Invalid or expired lease") still arrives as HTTP
// 200 with success=false on the item, so the per-item flag is the only signal
// that the broker accepted it.

function normalizeAckItem(item, index) {
  if (item === null || typeof item !== 'object') {
    throw new Error(`Unexpected ack result item at index ${index}`)
  }
  let success = typeof item.success === 'boolean' ? item.success : true
  let error = typeof item.error === 'string' && item.error.length > 0 ? item.error : null
  if (error) success = false
  if (!success && !error) error = 'Acknowledgment rejected by server'
  return { ...item, success, error }
}

// expected is the number of acknowledgments sent, so a truncated or misaligned
// response fails loudly instead of being misattributed to the wrong message.
function parseAckResults(result, expected) {
  if (Array.isArray(result)) {
    if (result.length !== expected) {
      throw new Error(`Ack response has ${result.length} results, expected ${expected}`)
    }
    return result.map(normalizeAckItem)
  }

  // Top-level error envelope: the whole request was rejected.
  if (result && typeof result === 'object' && typeof result.error === 'string' && result.error.length > 0) {
    return Array.from({ length: expected }, () => ({ success: false, error: result.error }))
  }

  throw new Error('Unexpected ack response format: missing per-item result array')
}

// POST /api/v1/lease/:leaseId/extend answers HTTP 200 whether or not anything
// was renewed, so `success` in the body is the only signal:
//   1.x and 2.x brokers: {leaseId, success, renewed, newExpiresAt, expiresAt, lease_expires_at}
//   the C++ broker:      [{index, leaseId, success, error, expiresAt}]
// success:false means the lease is gone (expired, released by an ack or nack,
// or never existed): nothing was extended, and the messages it covered can
// already be on their way to another consumer.
function parseRenewResult(result, leaseId) {
  const item = Array.isArray(result) ? result[0] : result
  if (item === null || typeof item !== 'object') {
    return { leaseId, success: false, newExpiresAt: null, error: 'Unexpected lease renewal response' }
  }
  const newExpiresAt = item.newExpiresAt ?? item.expiresAt ?? item.lease_expires_at ?? null
  const success = typeof item.success === 'boolean' ? item.success : newExpiresAt !== null
  const outcome = { leaseId, success, newExpiresAt }
  if (typeof item.renewed === 'number') outcome.renewed = item.renewed
  if (!success) {
    outcome.error = typeof item.error === 'string' && item.error.length > 0
      ? item.error
      : 'Lease not renewed: it expired, was released by an ack or nack, or does not exist'
  }
  return outcome
}

export class Queen {
  #httpClient
  #bufferManager
  #config
  #shutdownHandlers = []
  #admin = null
  #tokensApi = null
  // The credential, shared by every HTTP client this instance makes (the
  // main one and the per-node ones): a token function is called once per
  // refresh, not once per node.
  #tokens = null
  #kv = null
  #locks = null
  #ephemeral = null
  // Process-wide kill switch for pop autopilot, read from
  // QUEEN_SDK_POP_AUTOPILOT once here rather than on every pop: it is a
  // deployment-level rollback, and re-reading it per request would let a
  // running process change wire shape halfway through.
  #autopilotOff = false

  constructor(config = {}) {
    // Configure custom logger before anything else.
    // Opt into structured field logging with `structuredLogs: true` (the logger
    // must accept a leading merge object, e.g. pino/bunyan); defaults to the
    // backward-compatible single-string format.
    if (config && typeof config === 'object' && !Array.isArray(config) && config.logger) {
      logger.configure(config.logger, { structured: config.structuredLogs === true })
    }

    logger.log('Queen.constructor', { config: typeof config === 'object' && !Array.isArray(config) ? { ...config, urls: config.urls?.length || 0 } : { type: typeof config } })
    
    // Normalize config
    this.#config = this.#normalizeConfig(config)

    // Pop autopilot: on unless the environment rolls it back (utils/autopilot.js).
    this.#autopilotOff = popAutopilotDisabledByEnv()

    // Create HTTP client
    this.#tokens = new TokenSource(this.#config.bearerToken)
    this.#httpClient = this.#createHttpClient()

    // Create buffer manager: one bound for the whole client's buffered pushes,
    // and where messages the broker kept refusing are reported.
    this.#bufferManager = new BufferManager(this.#httpClient, {
      maxMessages: this.#config.bufferMaxMessages,
      onError: this.#config.onBufferError
    })

    // Setup graceful shutdown (opt-out via handleSignals: false)
    if (this.#config.handleSignals) {
      this.#setupGracefulShutdown()
    }
    
    logger.log('Queen.constructor', { status: 'initialized', urls: this.#config.urls.length, handleSignals: this.#config.handleSignals })
  }

  /**
   * Whether pop autopilot is off for this client because the environment asked
   * (QUEEN_SDK_POP_AUTOPILOT). Read by the builders; a per-call
   * `.autopilot(...)` still outranks it.
   */
  get autopilotOff() {
    return this.#autopilotOff
  }

  /**
   * The active NamespaceRouter when `loadBalancingStrategy: 'namespace'`,
   * or `null` under other strategies.
   */
  get namespaceRouter() {
    return this.#httpClient.getLoadBalancer()?.getNamespaceRouter() ?? null
  }

  #normalizeConfig(config) {
    // Handle different input formats
    if (typeof config === 'string') {
      // Single URL string
      return {
        ...CLIENT_DEFAULTS,
        urls: [validateUrl(config)]
      }
    }

    if (Array.isArray(config)) {
      // Array of URLs
      return {
        ...CLIENT_DEFAULTS,
        urls: validateUrls(config)
      }
    }

    // Object config
    const normalized = {
      ...CLIENT_DEFAULTS,
      ...config
    }

    // Ensure URLs are validated
    if (normalized.urls) {
      normalized.urls = validateUrls(normalized.urls)
    } else if (normalized.url) {
      normalized.urls = [validateUrl(normalized.url)]
    } else {
      throw new Error('Must provide urls or url in configuration')
    }

    return normalized
  }

  #createHttpClient() {
    const { urls, timeoutMillis, retryAttempts, retryDelayMillis, loadBalancingStrategy, namespaceRouting, affinityHashRing, healthRetryAfterMillis, enableFailover, headers, hostHeader, retry429, binaryPush, pushCompression, framedPop } = this.#config
    const bearerToken = this.#tokens

    if (urls.length === 1 && loadBalancingStrategy !== 'namespace') {
      // Single server
      return new HttpClient({
        baseUrl: urls[0],
        timeoutMillis,
        retryAttempts,
        retryDelayMillis,
        bearerToken,
        headers,
        hostHeader,
        retry429,
        binaryPush,
        pushCompression,
        framedPop
      })
    }

    // Multiple servers (or namespace routing, which discovers peer nodes from
    // even a single seed URL via GET /api/v1/namespaces).
    const loadBalancer = new LoadBalancer(urls, loadBalancingStrategy, {
      affinityHashRing,
      healthRetryAfterMillis
    })
    const httpClient = new HttpClient({
      loadBalancer,
      timeoutMillis,
      retryAttempts,
      retryDelayMillis,
      enableFailover,
      bearerToken,
      headers,
      hostHeader,
      retry429,
      binaryPush,
      pushCompression,
      framedPop
    })
    if (loadBalancingStrategy === 'namespace') {
      const nr = namespaceRouting || {}
      const suspectMillis = nr.suspectMillis > 0 ? nr.suspectMillis : healthRetryAfterMillis
      const router = new NamespaceRouter({
        urls,
        fetch: (signal) => httpClient.get(ROUTES_PATH, 10000, null, null, signal),
        probe: (url, signal) => httpClient.readRoutesFrom(url, signal),
        refreshMillis: nr.refreshMillis,
        minRefreshGapMillis: nr.minRefreshGapMillis,
        suspectMillis,
        members: nr.members,
        followers: nr.followers,
        sticky: nr.sticky,
        seed: nr.seed,
        knownUrlsOnly: nr.knownUrlsOnly,
        leaderOnly: nr.leaderOnly
      })
      // It starts by itself, at the first answer that names a sub-cluster.
      loadBalancer.setNamespaceRouter(router)
    }
    return httpClient
  }

  #setupGracefulShutdown() {
    // Skip signal handlers in browser environment
    if (typeof process === 'undefined' || typeof process.on !== 'function') {
      return
    }

    let signalReceivedCount = 0;
    const shutdown = async (signal) => {
      logger.log('Queen.shutdown', { signal })
      try {
        signalReceivedCount++;
        if (signalReceivedCount > 1) {
          logger.warn('Queen.shutdown', 'Received multiple shutdown signals, exiting immediately')
          process.exit(1)
        }
        await this.close()
        process.exit(0)
      } catch (error) {
        logger.error('Queen.shutdown', { error: error.message })
        process.exit(1)
      }
    }

    const sigintHandler = () => shutdown('SIGINT')
    const sigtermHandler = () => shutdown('SIGTERM')

    process.on('SIGINT', sigintHandler)
    process.on('SIGTERM', sigtermHandler)

    // Store handlers for cleanup
    this.#shutdownHandlers.push(
      () => process.off('SIGINT', sigintHandler),
      () => process.off('SIGTERM', sigtermHandler)
    )
  }

  // ===========================
  // Queue Builder Entry Point
  // ===========================

  queue(name = null) {
    return new QueueBuilder(this, this.#httpClient, this.#bufferManager, name)
  }

  // ===========================
  // Admin API Entry Point
  // ===========================

  /**
   * Get the Admin API for administrative and observability operations
   * @returns {Admin} Admin API instance (lazily initialized, singleton)
   */
  get admin() {
    if (!this.#admin) {
      this.#admin = new Admin(this.#httpClient)
    }
    return this.#admin
  }

  // ===========================
  // Client tokens
  // ===========================

  /**
   * Client tokens: a credential for one entity (a device, a browser user),
   * minted from a scoped key (tokens/Tokens.js).
   *
   *     const { token } = await queen.tokens.mint({ sub: 'dev-8f3a', ttlSeconds: 3600 })
   *
   * Lazily initialized, singleton, like `admin`.
   * @returns {Tokens}
   */
  get tokens() {
    if (!this.#tokensApi) {
      this.#tokensApi = new Tokens(this.#httpClient)
    }
    return this.#tokensApi
  }

  // ===========================
  // KV API Entry Point
  // ===========================

  /**
   * Transactional key/value state, alongside the log
   * (PLAN_KV_TIMERS.md §5).
   *
   *     const { won } = await queen.kv.once('idem', orderId, { ttl: '24h' })
   *     const row = await queen.kv.get('saga', sagaId)   // {found, value, version, ...}
   *
   * Two things to carry into every use of it:
   *   * every write returns an OBJECT, and objects are always truthy --
   *     `if (await queen.kv.delete(ns, key))` is always true. Read `.applied`.
   *   * an expiry is MANDATORY on every write: exactly one of `ttlSeconds`
   *     (or the sugar `ttl` / `until`) and `forever: true`. There is no
   *     default, because a default is how a marker becomes immortal.
   *
   * Lazily initialized, singleton, like `admin`.
   * @returns {Kv}
   */
  get kv() {
    if (!this.#kv) {
      this.#kv = new Kv(this.#httpClient)
    }
    return this.#kv
  }

  // ===========================
  // Locks API Entry Point
  // ===========================

  getProgress(id, namespace = 'queen-metrics') {
    return getProgress(this.#httpClient, id, namespace)
  }

  reportProgress(id, update, namespace = 'queen-metrics') {
    return reportProgress(this.kv, id, update, namespace)
  }

  /**
   * A lock: one holder at a time, held as a lease, with a fencing token.
   *
   *     const lock = queen.lock('daily-report', { ttl: '30s' })
   *     if (!(await lock.acquire())) return            // somebody else has it
   *     try {
   *       await queen.transaction().guard(lock)
   *         .queue('reports').push([{ data: report }]).commit()
   *     } finally {
   *       await lock.release()
   *     }
   *
   * Creating the handle sends nothing. `acquire()` resolves a boolean,
   * `acquire({ wait: '10s' })` keeps trying, and while it is held the handle
   * renews it in the background and aborts `lock.signal` if it is lost.
   *
   * It is a lease, not a mutex: it expires, and a holder that outlived it
   * keeps running. `.guard(lock)` on a transaction is what makes the WORK
   * exclusive; see `locks/Locks.js` for the whole argument.
   *
   * @param {string} name - no '#', no control characters, at most 256 bytes
   * @param {{ttl?: string, ttlSeconds?: number, owner?: string, autoRenew?: boolean, renewEvery?: string}} opts
   *   a lifetime is mandatory: `ttl: '30s'` or `ttlSeconds: 30`
   * @returns {Lock}
   */
  lock(name, opts = {}) {
    if (opts.limit !== undefined && opts.limit !== 1) {
      throw new Error('lock: a lock has one permit — queen.semaphore(name, limit, opts) is the one with more')
    }
    return new Lock(this.locks, name, opts)
  }

  /**
   * A semaphore: at most `limit` holders at a time. One handle is ONE permit;
   * make a handle per holder.
   *
   *     const gpu = queen.semaphore('gpu', 4, { ttl: '2m' })
   *     const { acquired } = await gpu.run(() => train(job), { wait: '30s' })
   *
   * Everything a lock's handle does, this one does (it is the same class: a
   * lock is the semaphore of one). Every holder of one name passes the same
   * limit — it is the caller's and is stored nowhere, so while a limit is
   * being changed the larger one rules.
   *
   * @returns {Lock}
   */
  semaphore(name, limit, opts = {}) {
    return new Lock(this.locks, name, { ...opts, limit })
  }

  /**
   * The four lock operations as the broker speaks them — `acquire`, `renew`,
   * `release`, `get`, and `batch` for several locks in one call — with no
   * state kept: you carry the token. `queen.lock()` is what most code wants;
   * this is for `get` (who holds it?) and for a caller with its own loop.
   *
   * Lazily initialized, singleton, like `kv`.
   * @returns {Locks}
   */
  get locks() {
    if (!this.#locks) {
      this.#locks = new Locks(this.#httpClient)
    }
    return this.#locks
  }

  // ===========================
  // Ephemeral API Entry Point
  // ===========================

  /**
   * RAM-class queues: `/api/v1/ephemeral/*` (EPHEMERAL_QUEUES.md §1, §4).
   *
   *     await queen.ephemeral.push('inbox:7', [{ hello: 'world' }])
   *     const { messages } = await queen.ephemeral.pop('inbox:7', { wait: true })
   *     await queen.ephemeral.ack('inbox:7', messages, { group: 'workers' })
   *
   * A different STORAGE CLASS, not a different API style. What changes:
   *
   *   * CONTENTS SURVIVE NOTHING (§1.2) -- restart, crash, deploy, or the
   *     ownership move a membership change causes. Treat a failover like a
   *     Redis restart. A declared queue's OPTIONS are durable; it comes back
   *     configured and EMPTY.
   *   * a queue does not have to exist: the first push or pop that names one
   *     creates it, which is what makes thousands of short-lived req/reply
   *     inboxes cheap (§1.1).
   *   * delivery is at-least-once while the owning broker lives, at-most-once
   *     with `commitOnDelivery` (§1.3) -- NOT "at most once" as a class.
   *     Consumers still need idempotency.
   *   * consumption semantics are the pop's `group`, exactly as on durable
   *     queues (§1.5): same group competes, own group fans out, no group is
   *     queue mode. There is no queue-level mode to set.
   *   * there is no replay, no subscriptionMode, no DLQ, no transactions -- the
   *     verbs are absent because the concepts have no referent (§9).
   *
   * `push(..., {buffered})` shares the durable buffer machinery, so
   * `queen.close()` drains it on the same deadline (§4.1).
   *
   * Requires broker/proxy >= 1.1; an older one 404s the whole family and every
   * verb here maps that to `.code === EPHEMERAL_UNSUPPORTED`. Not to be
   * confused with the OTHER 404: `depth` on a queue that does not exist raises
   * `.code === EPHEMERAL_QUEUE_NOT_FOUND`, which is a missing queue and not a
   * missing feature.
   *
   * Lazily initialized, singleton, like `admin` and `kv`.
   * @returns {Ephemeral}
   */
  get ephemeral() {
    if (!this.#ephemeral) {
      this.#ephemeral = new Ephemeral(this.#httpClient, this.#bufferManager)
    }
    return this.#ephemeral
  }

  // ===========================
  // Timers API Entry Point
  // ===========================

  /**
   * Scheduled messages for one queue (PLAN_KV_TIMERS.md §4).
   *
   *     await queen.timer('orders').key(orderId).delay('30m')
   *                .payload({ orderId }).schedule()
   *     await queen.timer('orders').key(orderId).cancel()
   *
   * `deliverAt` is "not before", never "exactly at". A cancel that answers
   * `absent` means "no longer pending" and MAY MEAN ALREADY DELIVERED -- there
   * is no tombstone, and the authority is the log.
   *
   * @param {string} queueName - destination queue (mandatory)
   * @returns {TimerBuilder}
   */
  timer(queueName) {
    logger.log('Queen.timer', { queue: queueName })
    return new TimerBuilder(this.#httpClient, queueName)
  }

  // ===========================
  // Transaction API
  // ===========================

  transaction() {
    return new TransactionBuilder(this.#httpClient)
  }

  // ===========================
  // Tenant feed
  // ===========================

  /**
   * Every push to the tenant's queues, in log order (`POST /api/v1/feed`):
   *
   *   for await (const e of queen.feed({ queues: ['orders*'], from: 'earliest', follow: false })) { ... }
   *
   * See feed/Feed.js for the options. Followers serve it; a leader's 421 sends
   * the reader to the followers it names.
   */
  feed(options = {}) {
    const scheme = (this.#config.urls[0] || '').startsWith('https://') ? 'https' : 'http'
    return new FeedReader(this.#httpClient, (baseUrl) => this.#nodeClient(baseUrl), scheme, options)
  }

  /** A client to one node, with this client's credentials and timeouts. */
  #nodeClient(baseUrl) {
    const { timeoutMillis, retryAttempts, retryDelayMillis, headers, retry429 } = this.#config
    return new HttpClient({
      baseUrl: validateUrl(baseUrl),
      timeoutMillis,
      retryAttempts,
      retryDelayMillis,
      bearerToken: this.#tokens,
      headers,
      retry429
    })
  }

  // ===========================
  // Direct ACK API
  // ===========================

  async ack(message, status = true, context = {}) {
    const isBatch = Array.isArray(message)
    logger.log('Queen.ack', { isBatch, count: isBatch ? message.length : 1, status, context })
    
    // Handle batch acknowledgment
    if (Array.isArray(message)) {
      if (message.length === 0) {
        return { success: true, processed: 0, results: [] }
      }

      // Check if messages have individual status
      const hasIndividualStatus = message.some(msg =>
        typeof msg === 'object' && msg !== null && ('_status' in msg || '_error' in msg)
      )

      let acknowledgments

      if (hasIndividualStatus) {
        // Each message has its own status
        acknowledgments = message.map(msg => {
          const transactionId = typeof msg === 'string' ? msg : (msg.transactionId || msg.id)
          const partitionId = typeof msg === 'object' ? msg.partitionId : null
          const leaseId = typeof msg === 'object' ? msg.leaseId : null

          if (!transactionId) {
            throw new Error('Message must have transactionId or id property')
          }

          // CRITICAL: partitionId is now MANDATORY to prevent acking wrong message
          if (!partitionId) {
            throw new Error('Message must have partitionId property to ensure message uniqueness')
          }

          const msgStatus = msg._status !== undefined ? msg._status : status
          const statusStr = typeof msgStatus === 'boolean'
            ? (msgStatus ? 'completed' : 'failed')
            : msgStatus

          const ack = {
            transactionId,
            partitionId,
            status: statusStr,
            error: msg._error || context.error || null
          }

          if (leaseId) ack.leaseId = leaseId

          return ack
        })
      } else {
        // Same status for all messages
        const statusStr = typeof status === 'boolean'
          ? (status ? 'completed' : 'failed')
          : status

        acknowledgments = message.map(msg => {
          const transactionId = typeof msg === 'string' ? msg : (msg.transactionId || msg.id)
          const partitionId = typeof msg === 'object' ? msg.partitionId : null
          const leaseId = typeof msg === 'object' ? msg.leaseId : null

          if (!transactionId) {
            throw new Error('Message must have transactionId or id property')
          }

          // CRITICAL: partitionId is now MANDATORY to prevent acking wrong message
          if (!partitionId) {
            throw new Error('Message must have partitionId property to ensure message uniqueness')
          }

          const ack = {
            transactionId,
            partitionId,
            status: statusStr,
            error: context.error || null
          }

          if (leaseId) ack.leaseId = leaseId

          return ack
        })
      }

      // The group the messages were popped under unless the caller names one:
      // the lease every ack has to match belongs to it (utils/consumerGroup.js).
      const consumerGroup = context.group || sharedConsumerGroupOf(message)

      // Call batch ack endpoint
      try {
        const firstAck = acknowledgments[0]
        const route = { leaseId: firstAck.leaseId || '', partitionId: String(firstAck.partitionId) }
        const result = await this.#httpClient.post('/api/v1/ack/batch', {
          acknowledgments,
          consumerGroup
        }, null, null, null, null, { route })

        const results = parseAckResults(result, acknowledgments.length)
        const failed = results.filter(r => !r.success)

        if (failed.length > 0) {
          const error = failed.length === 1
            ? failed[0].error
            : `${failed.length} of ${results.length} acknowledgments rejected: ${failed[0].error}`
          logger.error('Queen.ack', { type: 'batch', error, failed: failed.length, count: results.length })
          return { success: false, error, results }
        }

        logger.log('Queen.ack', { type: 'batch', success: true, count: results.length })
        return { success: true, processed: results.length, results }
      } catch (error) {
        logger.error('Queen.ack', { type: 'batch', error: error.message })
        return { success: false, error: error.message }
      }
    }

    // Handle single message acknowledgment
    const transactionId = typeof message === 'string' ? message : (message.transactionId || message.id)
    const partitionId = typeof message === 'object' ? message.partitionId : null
    const leaseId = typeof message === 'object' ? message.leaseId : null

    if (!transactionId) {
      return { success: false, error: 'Message must have transactionId or id property' }
    }

    // CRITICAL: partitionId is now MANDATORY to prevent acking wrong message
    if (!partitionId) {
      return { success: false, error: 'Message must have partitionId property to ensure message uniqueness' }
    }

    const statusStr = typeof status === 'boolean'
      ? (status ? 'completed' : 'failed')
      : status

    const body = {
      transactionId,
      partitionId,
      status: statusStr,
      error: context.error || null,
      // The group the message was popped under unless the caller names one
      // (utils/consumerGroup.js).
      consumerGroup: context.group || consumerGroupOf(message)
    }

    if (leaseId) body.leaseId = leaseId

    try {
      const route = { leaseId: leaseId || '', partitionId: String(partitionId) }
      const result = await this.#httpClient.post('/api/v1/ack', body, null, null, null, null, { route })

      const [ackResult] = parseAckResults(result, 1)

      if (!ackResult.success) {
        logger.error('Queen.ack', { type: 'single', transactionId, error: ackResult.error })
      } else {
        logger.log('Queen.ack', { type: 'single', transactionId, success: true })
      }
      return ackResult
    } catch (error) {
      logger.error('Queen.ack', { type: 'single', transactionId, error: error.message })
      return { success: false, error: error.message }
    }
  }

  // ===========================
  // Lease Renewal API
  // ===========================

  async renew(messageOrLeaseId) {
    let leaseIds = []

    if (typeof messageOrLeaseId === 'string') {
      leaseIds = [messageOrLeaseId]
    } else if (Array.isArray(messageOrLeaseId)) {
      leaseIds = messageOrLeaseId.map(item =>
        typeof item === 'string' ? item : item.leaseId
      ).filter(Boolean)
    } else if (messageOrLeaseId && typeof messageOrLeaseId === 'object') {
      if (messageOrLeaseId.leaseId) {
        leaseIds = [messageOrLeaseId.leaseId]
      }
    }

    // Dedupe: with v4 multi-partition pop, all messages in one batch share
    // the same leaseId (one renew call extends the lease of every claimed
    // partition). Without this, callers passing the full
    // messages array would issue N redundant identical HTTP calls.
    leaseIds = [...new Set(leaseIds)]

    if (leaseIds.length === 0) {
      logger.warn('Queen.renew', 'No valid lease IDs found for renewal')
      return { success: false, error: 'No valid lease IDs found for renewal' }
    }
    
    logger.log('Queen.renew', { count: leaseIds.length })

    const results = []
    for (const leaseId of leaseIds) {
      try {
        const result = await this.#httpClient.post(`/api/v1/lease/${leaseId}/extend`, {}, null, null, null, null, { route: { leaseId } })
        const outcome = parseRenewResult(result, leaseId)
        results.push(outcome)
        if (outcome.success) {
          logger.log('Queen.renew', { leaseId, success: true, renewed: outcome.renewed })
        } else {
          logger.error('Queen.renew', { leaseId, error: outcome.error })
        }
      } catch (error) {
        results.push({ leaseId, success: false, error: error.message })
        logger.error('Queen.renew', { leaseId, error: error.message })
      }
    }

    logger.log('Queen.renew', { total: results.length, successful: results.filter(r => r.success).length })
    return Array.isArray(messageOrLeaseId) ? results : results[0]
  }

  // ===========================
  // Buffer Management API
  // ===========================

  async flushAllBuffers() {
    logger.log('Queen.flushAllBuffers', 'Starting flush of all buffers')
    await this.#bufferManager.flushAllBuffers()
    logger.log('Queen.flushAllBuffers', 'Completed')
  }

  getBufferStats() {
    const stats = this.#bufferManager.getStats()
    logger.log('Queen.getBufferStats', stats)
    return stats
  }

  // ===========================
  // Consumer Group Management
  // ===========================

  /**
   * Delete a consumer group and optionally its subscription metadata
   * @param {string} consumerGroup - Consumer group name
   * @param {boolean} deleteMetadata - Whether to delete subscription metadata (default: true)
   * @returns {Promise<object>}
   */
  async deleteConsumerGroup(consumerGroup, deleteMetadata = true) {
    logger.log('Queen.deleteConsumerGroup', { consumerGroup, deleteMetadata })
    
    const url = `/api/v1/consumer-groups/${encodeURIComponent(consumerGroup)}?deleteMetadata=${deleteMetadata}`
    const response = await this.#httpClient.delete(url)
    
    logger.log('Queen.deleteConsumerGroup', { success: true, consumerGroup })
    return response
  }

  /**
   * Update subscription timestamp for a consumer group
   * @param {string} consumerGroup - Consumer group name
   * @param {string} timestamp - New subscription timestamp (ISO 8601)
   * @returns {Promise<object>}
   */
  async updateConsumerGroupTimestamp(consumerGroup, timestamp) {
    logger.log('Queen.updateConsumerGroupTimestamp', { consumerGroup, timestamp })
    
    const url = `/api/v1/consumer-groups/${encodeURIComponent(consumerGroup)}/subscription`
    const response = await this.#httpClient.post(url, {
      subscriptionTimestamp: timestamp
    })
    
    logger.log('Queen.updateConsumerGroupTimestamp', { success: true, consumerGroup })
    return response
  }

  // ===========================
  // Streaming API
  // ===========================

  /**
   * Define a stream for windowed processing
   * @param {string} name - Stream name
   * @param {string} namespace - Stream namespace
   * @returns {StreamBuilder}
   */
  stream(name, namespace) {
    logger.log('Queen.stream', { name, namespace })
    return new StreamBuilder(this.#httpClient, this, name, namespace)
  }

  /**
   * Create a consumer for a stream
   * @param {string} streamName - Stream name
   * @param {string} consumerGroup - Consumer group
   * @returns {StreamConsumer}
   */
  consumer(streamName, consumerGroup) {
    logger.log('Queen.consumer', { streamName, consumerGroup })
    return new StreamConsumer(this.#httpClient, this, streamName, consumerGroup)
  }

  // ===========================
  // Graceful Shutdown
  // ===========================

  /**
   * Register SIGINT/SIGTERM handlers so the client flushes buffers before exit.
   * Called automatically unless handleSignals is set to false.
   */
  enableGracefulShutdown() {
    if (this.#shutdownHandlers.length > 0) return this
    this.#setupGracefulShutdown()
    return this
  }

  /**
   * Remove previously registered SIGINT/SIGTERM handlers.
   * Use this when Queen is embedded in a larger application that manages its own lifecycle.
   */
  disableGracefulShutdown() {
    for (const cleanup of this.#shutdownHandlers) {
      cleanup()
    }
    this.#shutdownHandlers = []
    return this
  }

  async close() {
    logger.log('Queen.close', 'Starting shutdown')

    // Flush all buffers, with a deadline. The flusher retries a failed batch
    // forever rather than dropping it, which is right while the process is
    // running and wrong on the way out: a SIGTERM grace period is finite, so
    // shutdown stops retrying after CLOSE_FLUSH_DEADLINE_MILLIS and reports
    // what is left instead of hanging until the runtime is killed.
    try {
      await this.#bufferManager.flushAllBuffers({ deadlineMillis: CLOSE_FLUSH_DEADLINE_MILLIS })
      logger.log('Queen.close', 'All buffers flushed')
    } catch (error) {
      logger.error('Queen.close', { error: error.message, phase: 'buffer-flush' })
    }

    // Cleanup buffer manager
    this.#bufferManager.cleanup()

    // Give back the locks this client's handles still hold, so the next
    // holder does not wait out their lifetime. Best effort: one that cannot
    // be released expires by itself.
    if (this.#locks) {
      try {
        const released = await this.#locks.releaseAll()
        if (released > 0) logger.log('Queen.close', { locksReleased: released })
      } catch (error) {
        logger.warn('Queen.close', { error: error.message, phase: 'lock-release' })
      }
    }

    // Remove shutdown handlers
    for (const cleanup of this.#shutdownHandlers) {
      cleanup()
    }
    this.#shutdownHandlers = []

    // Release the HTTP agent's keep-alive sockets — without this the Node
    // event loop stays pinned by open sockets and the process never exits
    // naturally after close().
    try {
      await this.#httpClient.destroy()
    } catch (error) {
      logger.warn('Queen.close', { error: error.message, phase: 'http-destroy' })
    }

    logger.log('Queen.close', 'Client closed successfully')
  }
}

