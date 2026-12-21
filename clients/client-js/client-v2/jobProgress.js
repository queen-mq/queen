const statuses = new Set(['queued', 'running', 'retrying', 'completed', 'failed'])
const count = n => Number.isSafeInteger(n) && n >= 0

function key(id) {
  if (typeof id !== 'string' || id.length !== 36 || !/^[\da-f]{8}(-[\da-f]{4}){3}-[\da-f]{12}$/i.test(id)) {
    throw new TypeError('Job progress requires a UUID')
  }
  return 'progress/v1/' + id.toLowerCase()
}

export async function getProgress(http, id, namespace) {
  const prefix = key(id)
  const { rows } = await http.post('/api/v1/resources/kv/list', { namespace, prefix, limit: 1 }, null, null, null, null, { route: { kvNamespace: namespace } })
  if (!Array.isArray(rows)) throw new Error('Invalid KV list response')
  return rows[0]?.key === prefix ? rows[0].value : null
}

export async function reportProgress(kv, id, update, namespace) {
  const k = key(id)
  const { status, attempt, generation = 0, queue, processed, total, phase } = update
  const name = update.class ?? queue
  if (!statuses.has(status) || !count(attempt) || (status === 'queued') !== (attempt === 0) ||
      !count(generation) || typeof queue !== 'string' || !queue || typeof name !== 'string' ||
      (processed != null && !count(processed)) || (total != null && (!count(total) || total < (processed ?? 0))) ||
      (phase != null && typeof phase !== 'string')) {
    throw new TypeError('Invalid job progress')
  }
  const snapshot = { generation, attempt, status, queue, class: name, processed, total, phase, updated_at: new Date().toISOString() }
  let expect = 0
  const closing = status !== 'running' && status !== 'queued'
  for (let i = 0; i < (closing ? 16 : 4); i++) {
    const row = await kv.put(namespace, k, snapshot, { expect, ttlSeconds: 86400 })
    if (row.applied === true) return true
    const old = row.value
    if (!count(old?.generation) || !count(old.attempt) || !Number.isSafeInteger(row.version) || row.version <= 0) {
      throw new Error('Cannot update job progress: ' + (row.reason ?? 'invalid KV response'))
    }
    if (generation < old.generation || (generation === old.generation && attempt < old.attempt)) return false
    if (generation === old.generation && attempt === old.attempt) {
      if (old.status !== 'running') return false
      snapshot.processed = processed ?? old.processed
      snapshot.total = total ?? old.total
      snapshot.phase = phase || old.phase
      if ((processed != null && old.processed != null && processed < old.processed) ||
          (snapshot.processed != null && snapshot.total != null && snapshot.processed > snapshot.total)) {
        if (!closing) return false
        Object.assign(snapshot, { processed: old.processed, total: old.total, phase: old.phase })
      }
    }
    expect = row.version
  }
  throw new Error('Concurrent job progress updates')
}
