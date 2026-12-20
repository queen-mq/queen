// Shared feed streams store — module-level singleton, like queuesStore.
//
// What every feed stream (Stream.fromFeed) keeps in KV, read once for the
// whole console. The Streams page lists the streams; every page with a queue
// list asks which feed streams read a queue (queuesStore joins this in as
// `feedReaders`), because a feed stream reads without a consumer group, and
// without it a queue it reads looks like one nobody reads.
//
// Reads (console/streams/feedStreams.js says what each key holds):
//   POST /api/v1/resources/kv/list {queen-feed, keysOnly}   the keys, a page of
//        1,000 at a time, a snapshot's chunks skipped in one jump
//   GET  /api/v1/kv/queen-feed/<key>   each record, description and layout,
//        again only when its version moved
//   POST /api/v1/resources/kv/list {queen-locks, prefix queen-feed/}   who runs them
// A broker without the KV listing, or a tenant whose plan has no KV, answers
// 404/403: no feed stream can run there, and the list is empty.
//
// TTL-cached and de-duplicated like queuesStore; reset on a cluster switch
// (the same cross-tenant reason queuesStore states).
//
// API:
//   const { rows, exact, error, lastFetched, settled, fetchFeed } = useFeedStore()
//   await fetchFeed()                 // the cache when fresh
//   await fetchFeed({ force: true })  // always read
import { ref, shallowRef } from 'vue'

import { kv as kvApi } from '@/api'
import { describeApiError } from '@/api/errors'
import { LOCKS_NAMESPACE, locksListBody, permitsOf } from '@/composables/useLocks'
import { namespaceOptions } from '@/composables/useKvView'
import { readSinceRefresh } from '@/composables/useRefresh'
import { isMissingRoute } from '@/stores/routeSupport'
import { currentEpoch, onClusterChange } from '@/stores/identity'
import {
  FEED_LOCK_PREFIX, FEED_NAMESPACE, discoverFeedScopes, feedKeysToRead, feedStreamRows, scanFeedKeys,
} from '@/console/streams/feedStreams'

const DEFAULT_TTL_MS = 30_000
// Values read at once: a stream in many shards is one GET per shard.
const READS_AT_ONCE = 6
// Its reads come one after the other, so nothing waits for them longer.
const WAIT_MS = 8_000

const rows = shallowRef([])
const exact = ref(true)
const error = ref(null)
const lastFetched = ref(0)
// Its first read is over: it answered, failed, or took too long to wait for
// (stores/judged.js).
const settled = ref(false)
// Each key's value by the version it was read at.
const values = new Map()
let inflight = null
let inflightEpoch = -1

async function inBatches(items, n, fn) {
  for (let i = 0; i < items.length; i += n) await Promise.all(items.slice(i, i + n).map(fn))
}

async function load(epoch) {
  const quiet = { quiet: true, probe: true }
  try {
    // Discover both default (`queen-feed` / `queen-locks`) and namespaced
    // (`queen-feed.<ns>` / `queen-locks.<ns>`) feed scopes in one call.
    let scopes
    try {
      const nsResp = await kvApi.namespaces(quiet)
      if (epoch !== currentEpoch()) return
      scopes = discoverFeedScopes(namespaceOptions(nsResp.data))
    } catch (e) {
      const status = e?.status ?? e?.response?.status
      if (isMissingRoute(e) || status === 404 || status === 405) {
        // An older broker without /resources/kv/namespaces: read the bare default namespaces.
        scopes = [{ appNs: '', feedNs: FEED_NAMESPACE, lockNs: LOCKS_NAMESPACE, hasFeed: true, hasLocks: true }]
      } else {
        throw e
      }
    }

    const liveCacheKeys = new Set()
    const allRows = []
    let allExact = true
    const now = Date.now()

    for (const scope of scopes) {
      let keys = new Map()
      if (scope.hasFeed) {
        const scanned = await scanFeedKeys(
          async (body) => (await kvApi.list(body, quiet)).data,
          { namespace: scope.feedNs },
        )
        if (epoch !== currentEpoch()) return
        keys = scanned.keys
        if (!scanned.exact) allExact = false
      }
      // The descriptions and layouts move rarely, the records at every commit.
      const stale = feedKeysToRead(keys).filter((k) => {
        const ck = `${scope.feedNs}\u0000${k}`
        liveCacheKeys.add(ck)
        const v = keys.get(k)?.version
        return v == null || values.get(ck)?.version !== v
      })
      for (const k of keys.keys()) liveCacheKeys.add(`${scope.feedNs}\u0000${k}`)
      await inBatches(stale, READS_AT_ONCE, async (k) => {
        const ck = `${scope.feedNs}\u0000${k}`
        const row = (await kvApi.get(scope.feedNs, k, quiet)).data
        if (row && row.found) values.set(ck, { version: row.version ?? keys.get(k)?.version ?? null, value: row.value })
        else values.delete(ck)
      })
      // Always asked when locks exist: a runner that has not committed yet has its lock and no key.
      const permits = scope.hasLocks
        ? permitsOf((await kvApi.list(locksListBody({ namespace: scope.lockNs, prefix: FEED_LOCK_PREFIX, limit: 1000 }), quiet)).data?.rows, scope.lockNs)
        : []
      if (epoch !== currentEpoch()) return
      const scopeVals = new Map()
      for (const k of keys.keys()) {
        const entry = values.get(`${scope.feedNs}\u0000${k}`)
        if (entry) scopeVals.set(k, entry.value)
      }
      allRows.push(...feedStreamRows({ keys, values: scopeVals, permits, now, kvNamespace: scope.feedNs }))
    }

    for (const ck of [...values.keys()]) if (!liveCacheKeys.has(ck)) values.delete(ck)
    allRows.sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : a.namespace < b.namespace ? -1 : a.namespace > b.namespace ? 1 : 0))
    rows.value = allRows
    exact.value = allExact
    error.value = null
    lastFetched.value = Date.now()
  } catch (e) {
    if (epoch !== currentEpoch()) return
    const status = e?.status ?? e?.response?.status
    if (isMissingRoute(e) || status === 404 || status === 405 || status === 403) {
      rows.value = []
      exact.value = true
      error.value = null
      lastFetched.value = Date.now()
    } else {
      error.value = describeApiError(e)
    }
  }
}

function fetchFeed({ force = false, ttlMs = DEFAULT_TTL_MS } = {}) {
  const fresh = lastFetched.value > 0 && Date.now() - lastFetched.value < ttlMs && readSinceRefresh(lastFetched.value)
  if (!force && fresh) return Promise.resolve(rows.value)
  if (inflight && inflightEpoch === currentEpoch()) return inflight
  const epoch = currentEpoch()
  inflightEpoch = epoch
  const over = () => { if (epoch === currentEpoch()) settled.value = true }
  if (!settled.value) setTimeout(over, WAIT_MS)
  inflight = load(epoch)
    .then(() => rows.value)
    .finally(() => { inflight = null; over() })
  return inflight
}

/** Full wipe on a cluster switch: another cluster's streams under this one's name would be a lie. */
function reset() {
  inflight = null
  inflightEpoch = -1
  rows.value = []
  exact.value = true
  error.value = null
  lastFetched.value = 0
  settled.value = false
  values.clear()
}

onClusterChange(reset)

export function useFeedStore() {
  return { rows, exact, error, lastFetched, settled, fetchFeed, reset }
}
