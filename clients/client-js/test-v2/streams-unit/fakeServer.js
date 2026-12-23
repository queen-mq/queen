/**
 * Minimal fake of the /streams/v1/* endpoints, plus a fake QueueBuilder
 * that mimics queen-mq's pop() semantics. Used by the cycle/runner tests.
 */

import { createServer } from 'node:http'
import { randomUUID } from 'node:crypto'

const CLAIM_ROUTES = ['/streams/v1/state/partitions', '/streams/v1/claim']

// `refuseLinks`: a cycle with a push item that links answers 400
// cluster_version, as a cluster not on catalogue version 8 does.
// `refuseLinksOnce`: a reason (`source_gone`): the FIRST cycle that links is
// refused with it, 200 `{success:false, reason}`, as the broker fails a cycle.
export function createFakeStreamsServer({ stateSeeds, claims, refuseLinks = false, refuseLinksOnce = null } = {}) {
  let linkRefusals = refuseLinksOnce ? 1 : 0
  const recorded = {
    registers: [],
    cycles: [],
    stateGets: [],
    statePartitions: [],
    claims: [],
    notFound: []
  }
  const queries = new Map()        // name -> { id, config_hash }
  // state: `${queryId}|${partitionId}|${key}` -> value
  const state = stateSeeds instanceof Map
    ? new Map(stateSeeds)
    : (stateSeeds && typeof stateSeeds === 'object'
        ? new Map(Object.entries(stateSeeds))
        : new Map())

  const server = createServer((req, res) => {
    let body = ''
    req.on('data', chunk => { body += chunk })
    req.on('end', () => {
      let parsed = {}
      try { parsed = body ? JSON.parse(body) : {} } catch { parsed = {} }

      const send = (status, payload) => {
        res.writeHead(status, { 'Content-Type': 'application/json' })
        res.end(JSON.stringify(payload))
      }

      if (req.method === 'POST' && req.url === '/streams/v1/queries') {
        recorded.registers.push(parsed)
        const existing = queries.get(parsed.name)
        if (existing) {
          if (existing.config_hash !== parsed.config_hash && !parsed.reset) {
            return send(409, { success: false, error: 'config_hash mismatch' })
          }
          if (parsed.reset) {
            for (const k of state.keys()) {
              if (k.startsWith(existing.id + '|')) state.delete(k)
            }
            existing.config_hash = parsed.config_hash
          }
          return send(200, {
            success: true,
            query_id: existing.id,
            name: parsed.name,
            config_hash: parsed.config_hash,
            fresh: false,
            reset: !!parsed.reset
          })
        }
        const id = randomUUID()
        queries.set(parsed.name, { id, config_hash: parsed.config_hash })
        return send(200, {
          success: true,
          query_id: id,
          name: parsed.name,
          config_hash: parsed.config_hash,
          fresh: true,
          reset: false
        })
      }

      if (req.method === 'POST' && req.url === '/streams/v1/state/get') {
        recorded.stateGets.push(parsed)
        const rows = []
        const prefix = `${parsed.query_id}|${parsed.partition_id}|`
        const keys = Array.isArray(parsed.keys) && parsed.keys.length > 0
          ? new Set(parsed.keys)
          : null
        for (const [k, v] of state.entries()) {
          if (!k.startsWith(prefix)) continue
          const stateKey = k.slice(prefix.length)
          if (keys && !keys.has(stateKey)) continue
          rows.push({ key: stateKey, value: v, updated_at: new Date().toISOString() })
        }
        return send(200, { success: true, rows })
      }

      // `claims.notFound(route)`: true answers this call as a broker that has
      // the route and does not find the query now. No code in that 404.
      if (claims && claims.notFound && CLAIM_ROUTES.includes(req.url) && claims.notFound(req.url)) {
        recorded.notFound.push(req.url)
        return send(404, { error: 'not found' })
      }

      // The claim routes of broker 2.7, only when the test asks for them
      // (`claims: { names?, status?, nowMs?, notFound? }`); without, they
      // answer 404 like an older broker. One page, no untouched_for_ms filter.
      if (claims && req.method === 'POST' && req.url === '/streams/v1/state/partitions') {
        recorded.statePartitions.push(parsed)
        const pids = new Set()
        for (const k of state.keys()) {
          const [qid, pid] = k.split('|')
          if (qid === parsed.query_id) pids.add(pid)
        }
        const partitions = [...pids].sort().map(pid => ({
          partition_id: pid,
          partition: (claims.names && claims.names[pid]) || '',
          queue: 'src',
          updated_at: new Date().toISOString()
        }))
        return send(200, { success: true, partitions, next: null })
      }

      if (claims && req.method === 'POST' && req.url === '/streams/v1/claim') {
        const leaseId = randomUUID()
        recorded.claims.push({ request: parsed, leaseId, at: Date.now() })
        const partitions = (parsed.partition_ids || []).map(pid => {
          const status = claims.status ? claims.status(pid) : 'claimed'
          const p = { partition_id: pid, partition: (claims.names && claims.names[pid]) || '', status }
          if (status === 'claimed') p.lease_expires_at = new Date(Date.now() + 30_000).toISOString()
          return p
        })
        return send(200, {
          success: true,
          lease_id: leaseId,
          lease_seconds: parsed.lease_seconds || 30,
          now_ms: claims.nowMs ? claims.nowMs() : Date.now(),
          partitions
        })
      }

      if (req.method === 'POST' && req.url === '/streams/v1/cycle') {
        recorded.cycles.push(parsed)
        if (refuseLinks && (parsed.push_items || []).some(p => p.link)) {
          return send(400, { error: 'headers, reading queues, filtered groups and link need every node on a broker that reads catalogue version 8; upgrade the cluster first', code: 'cluster_version' })
        }
        if (linkRefusals > 0 && (parsed.push_items || []).some(p => p.link)) {
          linkRefusals--
          return send(200, { success: false, reason: refuseLinksOnce, error: `push item at index 0: ${refuseLinksOnce}: offset is not retained` })
        }
        const queryId = parsed.query_id
        const partitionId = parsed.partition_id
        // Apply state ops
        for (const op of parsed.state_ops || []) {
          const k = `${queryId}|${partitionId}|${op.key}`
          if (op.type === 'upsert') state.set(k, op.value)
          else if (op.type === 'delete') state.delete(k)
        }
        return send(200, {
          success: true,
          query_id: queryId,
          partition_id: partitionId,
          state_ops_applied: (parsed.state_ops || []).length,
          push_results: (parsed.push_items || []).map(p => ({
            queueName: p.queue,
            messageId: randomUUID(),
            // A link writes the message it names, under its transactionId.
            transactionId: p.link ? p.link.transactionId : (p.transactionId || randomUUID()),
            status: 'created'
          })),
          ack_result: parsed.ack ? { success: true, lease_released: true, dlq: false } : null
        })
      }

      // A route this broker does not have: every broker since 1.0 says so in
      // the code.
      send(404, { error: 'not found', code: 'no_such_route', path: req.url })
    })
  })

  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      const addr = server.address()
      resolve({
        url: `http://127.0.0.1:${addr.port}`,
        recorded,
        state,
        async close() {
          await new Promise(r => server.close(r))
        }
      })
    })
  })
}

/**
 * A fake QueueBuilder that mimics the methods Runner.js uses on the source:
 *   .batch(n).wait(b).timeoutMillis(ms).group(g).partitions(n).subscriptionMode(s).subscriptionFrom(t).pop()
 *
 * Construct with a list of "rounds" — each round is the array of messages
 * that the next pop() call returns. Once all rounds are exhausted, pop()
 * returns [] forever (idle).
 */
export function createFakeSource(name, rounds) {
  const queue = [...rounds]
  const builder = {
    _queueName: name,
    queueName: name
  }
  for (const m of ['batch', 'wait', 'timeoutMillis', 'group', 'partitions', 'subscriptionMode', 'subscriptionFrom']) {
    builder[m] = () => builder
  }
  builder.pop = async () => {
    if (queue.length === 0) return []
    return queue.shift()
  }
  return builder
}

let __nextMsgIdx = 0
export function fakeMessage({ partitionId, partitionName = 'Default', data, createdAt, transactionId }) {
  __nextMsgIdx++
  return {
    id: `msg-${__nextMsgIdx}`,
    transactionId: transactionId || `tx-${__nextMsgIdx}`,
    partitionId,
    partition: partitionName,
    leaseId: 'fake-lease',
    consumerGroup: 'streams.test',
    data,
    createdAt: createdAt || new Date().toISOString()
  }
}
