/**
 * Admin API for Queen - Administrative and observability endpoints
 * These APIs are typically used by dashboards and admin tools, not regular applications
 */

import * as logger from '../utils/logger.js'
import { whereValue } from '../feed/Feed.js'
import { ROUTES_PATH, parseRouteMap } from '../http/NamespaceRouter.js'

export class Admin {
  #httpClient

  constructor(httpClient) {
    this.#httpClient = httpClient
  }

  // ===========================
  // Resources API
  // ===========================

  /**
   * Get system overview with queue counts, message stats, etc.
   * @returns {Promise<object>}
   */
  async getOverview() {
    logger.log('Admin.getOverview', {})
    return this.#httpClient.get('/api/v1/resources/overview')
  }

  /**
   * Get all namespaces
   * @returns {Promise<object>}
   */
  async getNamespaces() {
    logger.log('Admin.getNamespaces', {})
    return this.#httpClient.get('/api/v1/resources/namespaces')
  }

  /**
   * Place a namespace in a raft group or sub-cluster (`PUT /api/v1/namespaces/<ns>`).
   *
   * Pass a group number (`1`), `'auto'` (sub-cluster with the most room), or an
   * options object (`{ group: 1 }` or `{ subCluster: 1 | 'auto', skipConsumed?: boolean }`).
   * @param {string} ns - Namespace name
   * @param {number|'auto'|{group?: number, subCluster?: number|'auto', skipConsumed?: boolean}} groupOrOpts
   * @returns {Promise<object>}
   */
  async placeNamespace(ns, groupOrOpts) {
    if (typeof ns !== 'string' || ns.length === 0) {
      throw new Error('placeNamespace: namespace must be a non-empty string')
    }
    let body
    if (typeof groupOrOpts === 'number') {
      body = { group: groupOrOpts }
    } else if (groupOrOpts === 'auto') {
      body = { subCluster: 'auto' }
    } else if (groupOrOpts && typeof groupOrOpts === 'object') {
      body = { ...groupOrOpts }
    } else {
      throw new Error("placeNamespace: pass a group number, 'auto', or { group } / { subCluster, skipConsumed? }")
    }
    logger.log('Admin.placeNamespace', { namespace: ns, ...body })
    return this.#httpClient.put(`/api/v1/namespaces/${encodeURIComponent(ns)}`, body)
  }

  /**
   * Read one namespace's placement (`GET /api/v1/namespaces/<ns>`).
   * @param {string} ns - Namespace name
   * @returns {Promise<object>}
   */
  async getNamespace(ns) {
    if (typeof ns !== 'string' || ns.length === 0) {
      throw new Error('getNamespace: namespace must be a non-empty string')
    }
    logger.log('Admin.getNamespace', { namespace: ns })
    return this.#httpClient.get(`/api/v1/namespaces/${encodeURIComponent(ns)}`)
  }

  /**
   * Read the broker's namespace routing map (`GET /api/v1/namespaces`).
   * @returns {Promise<import('../http/NamespaceRouter.js').RouteMap>}
   */
  async routes() {
    logger.log('Admin.routes', {})
    const body = await this.#httpClient.get(ROUTES_PATH)
    return parseRouteMap(body)
  }

  /**
   * Declare KV namespace and lock aliases that belong to namespace `ns`
   * (`PUT /api/v1/namespaces/<ns>/aliases`).
   * @param {string} ns - Namespace name
   * @param {{ kv?: string[], locks?: string[] }} aliases
   * @returns {Promise<object>}
   */
  async setNamespaceAliases(ns, aliases = {}) {
    if (typeof ns !== 'string' || ns.length === 0) {
      throw new Error('setNamespaceAliases: namespace must be a non-empty string')
    }
    const body = {}
    if (Array.isArray(aliases?.kv)) body.kv = aliases.kv
    if (Array.isArray(aliases?.locks)) body.locks = aliases.locks
    logger.log('Admin.setNamespaceAliases', { namespace: ns, kv: body.kv?.length || 0, locks: body.locks?.length || 0 })
    return this.#httpClient.put(`/api/v1/namespaces/${encodeURIComponent(ns)}/aliases`, body)
  }

  /**
   * Get all tasks
   * @returns {Promise<object>}
   */
  async getTasks() {
    logger.log('Admin.getTasks', {})
    return this.#httpClient.get('/api/v1/resources/tasks')
  }

  // ===========================
  // Queues API
  // ===========================

  /**
   * List all queues
   * @param {object} params - Query parameters (limit, offset, search, etc.)
   * @returns {Promise<object>}
   */
  async listQueues(params = {}) {
    logger.log('Admin.listQueues', { params })
    const queryString = this.#buildQueryString(params)
    return this.#httpClient.get(`/api/v1/resources/queues${queryString}`)
  }

  /**
   * Get queue details
   * @param {string} name - Queue name
   * @returns {Promise<object>}
   */
  async getQueue(name) {
    logger.log('Admin.getQueue', { name })
    return this.#httpClient.get(`/api/v1/resources/queues/${encodeURIComponent(name)}`)
  }

  /**
   * Per-partition backlog for a queue — the cheap sibling of getQueue:
   * watermark arithmetic only, no segments, no timestamps. Shape:
   * {queue, group, pending, partitionsPending, conflation, effectivePending,
   *  partitions: [{partition, pending}]}.
   * Omitting group gives queue-level pending under the same worst-cursor
   * precedence the dashboard publishes; a named group is that group's own
   * backlog per partition. Requires broker >= 1.0.4 — an older broker
   * answers 404 no_such_route, so fall back to getQueue there.
   *
   * The three fields added in 1.1.0 (PLAN_CONFLATION §2.5/§5.3):
   *   - `partitionsPending`: how many partitions owe work (pending > 0). Useful
   *     for every group; it is what queenctl used to compute client-side.
   *   - `conflation`: the group's stored last-value delivery policy.
   *   - `effectivePending`: WORK depth — handler invocations still owed. For a
   *     conflating group that is `partitionsPending` (one call per partition,
   *     newest message only); otherwise it equals `pending`.
   *
   * Read them together: for a conflating group `pending` is LOG depth (log
   * positions still to retire), so `pending: 4000000, effectivePending: 12` is
   * healthy — the same two numbers on a non-conflating group are an incident.
   * Absent on brokers older than 1.1.0.
   * @param {string} name - Queue name
   * @param {string|null} [group] - Consumer group (optional)
   * @returns {Promise<object>}
   */
  async getQueueDepth(name, group = null) {
    logger.log('Admin.getQueueDepth', { name, group })
    const queryString = group ? `?group=${encodeURIComponent(group)}` : ''
    return this.#httpClient.get(`/api/v1/resources/queues/${encodeURIComponent(name)}/depth${queryString}`)
  }

  /**
   * @deprecated The 2.x broker has no route that clears a queue, so this
   *             always rejects, before any request. Seek each consumer group
   *             to the end instead.
   *
   * The old DELETE /api/v1/queues/:name/clear answers 404 no_such_route on
   * 2.x. A seek to the end moves one group's cursor past every queued message
   * (and releases its live leases); the group of a pop without one is
   * '__QUEUE_MODE__'. Deleting the queue is not a clear: it removes the queue
   * itself, with its configuration.
   * @param {string} name - Queue name
   * @param {string} [partition] - Ignored
   * @returns {Promise<never>}
   */
  async clearQueue(name, partition = null) {
    logger.log('Admin.clearQueue', { name, partition })
    throw new Error(
      'Queen 2.x has no route that clears a queue. Move each consumer group past what is queued ' +
      `with queen.admin.seekConsumerGroup(group, '${name}', { toEnd: true }); ` +
      "a pop without a group reads as the group '__QUEUE_MODE__'."
    )
  }

  /**
   * Get all partitions
   * @param {object} params - Query parameters (queue, limit, etc.)
   * @returns {Promise<object>}
   */
  async getPartitions(params = {}) {
    logger.log('Admin.getPartitions', { params })
    const queryString = this.#buildQueryString(params)
    return this.#httpClient.get(`/api/v1/resources/partitions${queryString}`)
  }

  // ===========================
  // Messages API
  // ===========================

  /**
   * List messages with filters
   * @param {object} params - Query parameters (queue, partition, status, limit, offset, etc.)
   * @returns {Promise<object>}
   */
  async listMessages(params = {}) {
    logger.log('Admin.listMessages', { params })
    const queryString = this.#buildQueryString(params)
    return this.#httpClient.get(`/api/v1/messages${queryString}`)
  }

  /**
   * Get a specific message
   * @param {string} partitionId - Partition ID
   * @param {string} transactionId - Transaction ID
   * @returns {Promise<object>}
   */
  async getMessage(partitionId, transactionId) {
    logger.log('Admin.getMessage', { partitionId, transactionId })
    return this.#httpClient.get(`/api/v1/messages/${partitionId}/${transactionId}`)
  }

  /**
   * Delete a specific message
   * @param {string} partitionId - Partition ID
   * @param {string} transactionId - Transaction ID
   * @returns {Promise<object>}
   */
  async deleteMessage(partitionId, transactionId) {
    logger.log('Admin.deleteMessage', { partitionId, transactionId })
    return this.#httpClient.delete(`/api/v1/messages/${partitionId}/${transactionId}`)
  }

  /**
   * Retry a failed message
   * @param {string} partitionId - Partition ID
   * @param {string} transactionId - Transaction ID
   * @returns {Promise<object>}
   */
  async retryMessage(partitionId, transactionId) {
    logger.log('Admin.retryMessage', { partitionId, transactionId })
    return this.#httpClient.post(`/api/v1/messages/${partitionId}/${transactionId}/retry`, {})
  }

  /**
   * @deprecated The 2.x broker has no route that moves a message to the DLQ
   *             by its address, so this always rejects, before any request.
   *             Ack the leased message with the `dlq` status instead.
   *
   * The old POST /api/v1/messages/:partitionId/:transactionId/dlq answers 404
   * no_such_route on 2.x. The broker files a dead letter when the consumer
   * group acks the message with the `dlq` status while it holds the lease (an
   * address alone cannot name the lease), or when a `failed` ack spends the
   * queue's last retry.
   * @param {string} partitionId - Partition ID
   * @param {string} transactionId - Transaction ID
   * @returns {Promise<never>}
   */
  async moveMessageToDLQ(partitionId, transactionId) {
    logger.log('Admin.moveMessageToDLQ', { partitionId, transactionId })
    throw new Error(
      'Queen 2.x has no route that moves a message to the DLQ by its address. Pop the message for ' +
      "its consumer group and call queen.ack(message, 'dlq', { group }) while you hold its lease."
    )
  }

  // ===========================
  // Traces API
  // ===========================

  /**
   * Get traces by name
   * @param {string} traceName - Trace name to search for
   * @param {object} params - Query parameters (limit, offset, from, to, etc.)
   * @returns {Promise<object>}
   */
  async getTracesByName(traceName, params = {}) {
    logger.log('Admin.getTracesByName', { traceName, params })
    const queryString = this.#buildQueryString(params)
    return this.#httpClient.get(`/api/v1/traces/by-name/${encodeURIComponent(traceName)}${queryString}`)
  }

  /**
   * Get available trace names
   * @param {object} params - Query parameters (limit, search, etc.)
   * @returns {Promise<object>}
   */
  async getTraceNames(params = {}) {
    logger.log('Admin.getTraceNames', { params })
    const queryString = this.#buildQueryString(params)
    return this.#httpClient.get(`/api/v1/traces/names${queryString}`)
  }

  /**
   * Get traces for a specific message
   * @param {string} partitionId - Partition ID
   * @param {string} transactionId - Transaction ID
   * @returns {Promise<object>}
   */
  async getTracesForMessage(partitionId, transactionId) {
    logger.log('Admin.getTracesForMessage', { partitionId, transactionId })
    return this.#httpClient.get(`/api/v1/traces/${partitionId}/${transactionId}`)
  }

  // ===========================
  // Analytics/Status API
  // ===========================

  /**
   * Get system status
   * @param {object} params - Query parameters
   * @returns {Promise<object>}
   */
  async getStatus(params = {}) {
    logger.log('Admin.getStatus', { params })
    const queryString = this.#buildQueryString(params)
    return this.#httpClient.get(`/api/v1/status${queryString}`)
  }

  /**
   * Get queue statistics
   * @param {object} params - Query parameters (limit, offset, etc.)
   * @returns {Promise<object>}
   */
  async getQueueStats(params = {}) {
    logger.log('Admin.getQueueStats', { params })
    const queryString = this.#buildQueryString(params)
    return this.#httpClient.get(`/api/v1/status/queues${queryString}`)
  }

  /**
   * Get detailed statistics for a specific queue
   * @param {string} name - Queue name
   * @param {object} params - Query parameters
   * @returns {Promise<object>}
   */
  async getQueueDetail(name, params = {}) {
    logger.log('Admin.getQueueDetail', { name, params })
    const queryString = this.#buildQueryString(params)
    return this.#httpClient.get(`/api/v1/status/queues/${encodeURIComponent(name)}${queryString}`)
  }

  /**
   * Get analytics data
   * @param {object} params - Query parameters (from, to, interval, etc.)
   * @returns {Promise<object>}
   */
  async getAnalytics(params = {}) {
    logger.log('Admin.getAnalytics', { params })
    const queryString = this.#buildQueryString(params)
    return this.#httpClient.get(`/api/v1/status/analytics${queryString}`)
  }

  // ===========================
  // Consumer Groups API
  // ===========================

  /**
   * List all consumer groups
   * @returns {Promise<object>}
   */
  async listConsumerGroups() {
    logger.log('Admin.listConsumerGroups', {})
    return this.#httpClient.get('/api/v1/consumer-groups')
  }

  /**
   * Refresh consumer group statistics
   * @returns {Promise<object>}
   */
  async refreshConsumerStats() {
    logger.log('Admin.refreshConsumerStats', {})
    return this.#httpClient.post('/api/v1/stats/refresh', {})
  }

  /**
   * Get consumer group details
   * @param {string} name - Consumer group name
   * @returns {Promise<object>}
   */
  async getConsumerGroup(name) {
    logger.log('Admin.getConsumerGroup', { name })
    return this.#httpClient.get(`/api/v1/consumer-groups/${encodeURIComponent(name)}`)
  }

  /**
   * Get lagging consumer groups
   * @param {number} [minLagSeconds=60] - Minimum lag in seconds to be considered lagging
   * @returns {Promise<object>}
   */
  async getLaggingConsumers(minLagSeconds = 60) {
    logger.log('Admin.getLaggingConsumers', { minLagSeconds })
    return this.#httpClient.get(`/api/v1/consumer-groups/lagging?minLagSeconds=${minLagSeconds}`)
  }

  /**
   * Delete a consumer group for a specific queue
   * @param {string} consumerGroup - Consumer group name
   * @param {string} queueName - Queue name
   * @param {boolean} [deleteMetadata=true] - Whether to delete subscription metadata
   * @returns {Promise<object>}
   */
  async deleteConsumerGroupForQueue(consumerGroup, queueName, deleteMetadata = true) {
    logger.log('Admin.deleteConsumerGroupForQueue', { consumerGroup, queueName, deleteMetadata })
    const url = `/api/v1/consumer-groups/${encodeURIComponent(consumerGroup)}/queues/${encodeURIComponent(queueName)}?deleteMetadata=${deleteMetadata}`
    return this.#httpClient.delete(url)
  }

  /**
   * Seek consumer group offset for a queue
   * @param {string} consumerGroup - Consumer group name
   * @param {string} queueName - Queue name
   * @param {object} options - Seek options (timestamp, position, etc.)
   * @returns {Promise<object>}
   */
  async seekConsumerGroup(consumerGroup, queueName, options = {}) {
    logger.log('Admin.seekConsumerGroup', { consumerGroup, queueName, options })
    const url = `/api/v1/consumer-groups/${encodeURIComponent(consumerGroup)}/queues/${encodeURIComponent(queueName)}/seek`
    return this.#httpClient.post(url, options)
  }

  /**
   * Change the `where` of a filtered consumer group (PLAN_ROUTING.md §4), the
   * one its pops send (`.group(g).where(...)`); it applies from the next push.
   * Update the consumers' `.where()` to match, or their pops are refused with
   * `where_mismatch`. The broker answers 404 when the group does not filter
   * the queue: a group filters from its first pop with a where.
   *
   *   await queen.admin.updateConsumerGroupWhere('billing', 'orders', "data.kind = 'order.paid'")
   *   await queen.admin.updateConsumerGroupWhere('billing', 'orders', [['data.kind', 'in', ['order.paid', 'order.refunded']]])
   *
   * @param {string} consumerGroup - Consumer group name
   * @param {string} queueName - The queue it filters
   * @param {string|Array|object} where - one string, or conditions as `.where()` takes them
   * @returns {Promise<object>} `{ success, consumerGroup, queueName, where }`
   */
  async updateConsumerGroupWhere(consumerGroup, queueName, where) {
    const value = whereValue(where)
    if (value === null) {
      throw new Error('updateConsumerGroupWhere: give the new where (one string, or conditions)')
    }
    logger.log('Admin.updateConsumerGroupWhere', { consumerGroup, queueName })
    const url = `/api/v1/consumer-groups/${encodeURIComponent(consumerGroup)}/subscription`
    return this.#httpClient.post(url, { queue: queueName, where: value })
  }

  // ===========================
  // System API
  // ===========================

  /**
   * Health check
   * @returns {Promise<object>}
   */
  async health() {
    logger.log('Admin.health', {})
    return this.#httpClient.get('/health')
  }

  /**
   * Get Prometheus metrics
   * @returns {Promise<string>} Raw metrics text
   */
  async metrics() {
    logger.log('Admin.metrics', {})
    return this.#httpClient.get('/metrics')
  }

  /**
   * Get system metrics (CPU, memory, connections, etc.)
   * @param {object} params - Query parameters (from, to, etc.)
   * @returns {Promise<object>}
   */
  async getSystemMetrics(params = {}) {
    logger.log('Admin.getSystemMetrics', { params })
    const queryString = this.#buildQueryString(params)
    return this.#httpClient.get(`/api/v1/analytics/system-metrics${queryString}`)
  }

  /**
   * Get worker metrics
   * @param {object} params - Query parameters
   * @returns {Promise<object>}
   */
  async getWorkerMetrics(params = {}) {
    logger.log('Admin.getWorkerMetrics', { params })
    const queryString = this.#buildQueryString(params)
    return this.#httpClient.get(`/api/v1/analytics/worker-metrics${queryString}`)
  }

  // ===========================
  // Helper Methods
  // ===========================

  #buildQueryString(params) {
    const searchParams = new URLSearchParams()
    for (const [key, value] of Object.entries(params)) {
      if (value !== undefined && value !== null) {
        searchParams.append(key, String(value))
      }
    }
    const queryString = searchParams.toString()
    return queryString ? `?${queryString}` : ''
  }
}

