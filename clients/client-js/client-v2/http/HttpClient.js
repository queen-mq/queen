/**
 * HTTP client with retry, load balancing, and failover support
 */

import * as logger from '../utils/logger.js'
import { binaryPushBody, transactionFrames, restoreResultOrder, PUSH_BINARY_CONTENT_TYPE } from './pushBinary.js'
import { decodePopFrames, isPopFrames } from './popFrames.js'
import { ROUTES_PATH, WRONG_GROUP_CODE } from './NamespaceRouter.js'
import { TokenSource } from '../utils/tokenSource.js'

/** How long a node has to answer the router's question whether it is reachable. */
const PROBE_TIMEOUT_MILLIS = 5000

/**
 * The error a request ends with when its caller aborted it (a consumer being
 * stopped). It says nothing about the backend: it is never retried, never
 * fails over to another node, and never marks a node unhealthy.
 */
function callerAborted(method, url) {
  const error = new Error(`${method} ${url} aborted by the caller`)
  error.name = 'AbortError'
  error.aborted = true
  return error
}

/**
 * Wait `delay` ms before another attempt, unless the caller aborts first: then
 * reject at once with the caller-aborted error instead of sitting out the wait.
 */
function waitBeforeRetry(delay, signal, method, url) {
  if (signal?.aborted) return Promise.reject(callerAborted(method, url))
  return new Promise((resolve, reject) => {
    const onAbort = () => {
      clearTimeout(timer)
      reject(callerAborted(method, url))
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort)
      resolve()
    }, delay)
    signal?.addEventListener('abort', onAbort, { once: true })
  })
}

/** A pop answer carries leases: once it is arriving, it is read to the end. */
function isPop(method, url) {
  if (method !== 'GET') return false
  try {
    return new URL(url).pathname.startsWith('/api/v1/pop')
  } catch {
    return false
  }
}

/**
 * The undici this client sends with, imported once; null where it cannot be
 * imported (a browser bundle), and there the global fetch is used as before.
 *
 * The Agent of a request checks the handler that its fetch builds, and undici
 * changed that handler between majors: an undici 6 Agent takes only the old
 * one, an undici 8 Agent only the new one. Node's global fetch is the undici
 * Node bundles (7 in Node 24, 8 in Node 26), not this one, so an Agent from
 * here handed to the global fetch failed every request with
 * `UND_ERR_INVALID_ARG` on some pairs of Node and undici (an undici 6 Agent on
 * Node 26). fetch, Agent and Response all come from this one import, so both
 * sides of a request are always the same undici, whatever Node bundles.
 */
let undiciModule
function loadUndici() {
  if (undiciModule === undefined) undiciModule = import('undici').catch(() => null)
  return undiciModule
}

// --------------------------------------------------------------------------
// Host-routed proxy support (queen_proxy selects the tenant cluster from the
// first DNS label of the Host header -- proxy/src/cache.rs
// slug_from_host).
//
// `fetch()` refuses to send a caller-supplied Host header: `host` is on the
// WHATWG forbidden-header list, so undici drops it *silently*. Sending the
// wrong Host is not a cosmetic problem at a proxy -- it either 421s
// (cluster_unknown) or, on a cell with a default cluster, lands the traffic on
// somebody else's cluster. So the Host is never taken from `headers`; it is a
// first-class option (`hostHeader`) that rewrites the request URL's authority
// while the connection stays pinned to the configured address (the same thing
// `curl --resolve` does), and a Host found in `headers` is mapped onto it with
// a loud warning rather than being ignored.
// --------------------------------------------------------------------------

// Warn once per distinct offending value: a second cluster misconfigured the
// same way must not be masked by the first. Bounded so a pathological caller
// can't grow it without limit (past the cap every occurrence warns, which is
// the safe direction).
const WARNED_HOST_TRAPS = new Set()
const WARNED_HOST_TRAPS_CAP = 64

function warnHostTrap(key, message) {
  logger.warn('HttpClient.hostHeader', message)
  if (WARNED_HOST_TRAPS.has(key)) return
  if (WARNED_HOST_TRAPS.size < WARNED_HOST_TRAPS_CAP) WARNED_HOST_TRAPS.add(key)
  // Deliberately not gated behind QUEEN_CLIENT_LOG: a request that reaches the
  // wrong tenant must never be quiet.
  if (typeof console !== 'undefined' && typeof console.warn === 'function') {
    console.warn(`[queen-mq] ${message}`)
  }
}

/**
 * Validate/parse a `hostHeader` value into the pieces we need.
 * Accepts a bare authority: 'acme', 'acme.eu1.queenmq.cloud', 'acme.local:6711',
 * '[::1]:6711'. Rejects anything URL-shaped so a mistake fails at construction
 * instead of routing somewhere unexpected at runtime.
 */
function parseHostOverride(value) {
  if (typeof value !== 'string' || value.trim() === '') {
    throw new Error("hostHeader must be a non-empty string, e.g. hostHeader: 'acme.eu1.queenmq.cloud'")
  }
  const authority = value.trim()
  if (authority.includes('://') || /[\s/\\?#@]/.test(authority)) {
    throw new Error(`hostHeader must be a bare authority ('acme.eu1.queenmq.cloud' or 'acme.local:6711'), not a URL — got '${authority}'`)
  }
  let parsed
  try {
    parsed = new URL(`http://${authority}`)
  } catch {
    throw new Error(`hostHeader is not a valid host[:port] — got '${authority}'`)
  }
  if (!parsed.hostname || parsed.pathname !== '/' || parsed.search || parsed.hash) {
    throw new Error(`hostHeader is not a valid host[:port] — got '${authority}'`)
  }
  return { authority, hostname: parsed.hostname, port: parsed.port }
}

/** Split a user headers object into { hostValue, headers-without-Host }. */
function splitHostHeader(headers) {
  const rest = {}
  let hostValue = null
  for (const [key, value] of Object.entries(headers || {})) {
    if (key.toLowerCase() === 'host') {
      hostValue = typeof value === 'string' ? value.trim() : String(value)
      continue
    }
    rest[key] = value
  }
  return { hostValue: hostValue || null, headers: rest }
}

export class HttpClient {
  #baseUrl
  #loadBalancer
  #timeoutMillis
  #retryAttempts
  #retryDelayMillis
  #enableFailover
  // The credential: a fixed string, or a function that fetches a token and is
  // called again before it expires and after a 401 (utils/tokenSource.js).
  #tokens
  #headers
  #retry429
  // Per-client undici Agent (Node only). Owning our own dispatcher is what
  // makes Queen.close() deterministic: global-fetch keep-alive sockets belong
  // to the process-wide dispatcher and can't be released per client, which
  // left the event loop pinned after close(). `undefined` = not yet resolved,
  // `null` = unavailable (browser / import failed) -> fall back to global fetch.
  #dispatcher = undefined
  #destroyed = false
  // Host-routed proxy support: parsed `hostHeader` ({authority, hostname, port})
  // or null, plus one connection-pinned Agent per real backend (`host:port` ->
  // Agent) so load balancing still reaches each backend while every request
  // carries the same virtual Host.
  #hostOverride = null
  #pinnedDispatchers = new Map()
  // The binary push body and the framed pop answer (pushBinary.js,
  // popFrames.js). All three off by default: the client then sends and reads
  // the JSON every broker knows.
  #binaryPush
  #pushCompression
  #framedPop

  constructor(options = {}) {
    const {
      baseUrl = null,
      loadBalancer = null,
      timeoutMillis = 30000,
      retryAttempts = 3,
      retryDelayMillis = 1000,
      enableFailover = true,
      bearerToken = null,
      headers = {},
      // Host to advertise, independent of the address we connect to. A
      // queen_proxy deployment resolves the tenant cluster from the Host
      // header's first DNS label, so this is what selects a cluster when the
      // base URL points at a shared address (an IP, a cell endpoint, a test
      // rig). The connection still goes to baseUrl/loadBalancer; only the
      // request's authority (and TLS SNI) is rewritten. Normally unnecessary
      // in production, where each cluster has its own subdomain and the base
      // URL already carries the right Host.
      hostHeader = null,
      // 429 (rate-limited) backoff policy, separate from the 5xx/network
      // retryAttempts above. { maxAttempts, baseMs, capMs }, all optional.
      // maxAttempts defaults to 10 for ordinary requests; long-poll pop
      // calls (marked via the `retryKind: 'pop'` request option) default to
      // unbounded (retry forever, paced by backoff) unless maxAttempts is
      // explicitly set here, in which case it applies to both.
      // See PLAN_QUEEN_PROXY_CLOUD.md §4/§9 (client 429 backoff, blocker B4).
      retry429 = {},
      // A push to /api/v1/push goes out as the binary push body instead of
      // JSON. It needs a broker that accepts that body. Items with a trace id
      // stay JSON, and so do items with headers unless pushCompression frames
      // them.
      binaryPush = false,
      // With binaryPush: the messages are framed as the broker stores them and
      // each partition's batch is zstd-compressed once, here; the broker keeps
      // those bytes as they are. The client then mints the message ids. A
      // transaction that pushes sends its pushes the same way (the binary
      // transaction body), and the rest of the bundle as JSON in front of them.
      pushCompression = false,
      // Pops ask the broker for the messages as the stored records
      // (frames=true) and unpack them here. A broker that does not know the
      // parameter answers JSON, which is read as always.
      framedPop = false
    } = options

    this.#baseUrl = baseUrl
    this.#loadBalancer = loadBalancer
    this.#timeoutMillis = timeoutMillis
    this.#retryAttempts = retryAttempts
    this.#retryDelayMillis = retryDelayMillis
    this.#enableFailover = enableFailover
    // One source per client: a TokenSource given here is shared (the Queen
    // instance hands the same one to every node client it makes).
    this.#tokens = bearerToken instanceof TokenSource ? bearerToken : new TokenSource(bearerToken)
    this.#retry429 = retry429 || {}
    this.#binaryPush = binaryPush === true
    this.#pushCompression = pushCompression === true
    this.#framedPop = framedPop === true

    // A Host in `headers` can never go out over fetch(); rather than let it be
    // dropped, map it onto the supported mechanism and say so out loud.
    const { hostValue, headers: plainHeaders } = splitHostHeader(headers)
    this.#headers = plainHeaders
    let effectiveHost = hostHeader
    if (hostValue) {
      if (!effectiveHost) {
        effectiveHost = hostValue
        warnHostTrap(`map:${hostValue}`, `headers: { Host: '${hostValue}' } cannot be sent by fetch() (Host is a forbidden header name); it has been mapped onto hostHeader: '${hostValue}'. Set hostHeader directly to silence this warning.`)
      } else if (String(effectiveHost).trim().toLowerCase() !== hostValue.toLowerCase()) {
        warnHostTrap(`conflict:${hostValue}=>${effectiveHost}`, `headers: { Host: '${hostValue}' } is ignored because hostHeader: '${effectiveHost}' is also configured — requests will carry Host: '${effectiveHost}'.`)
      }
    }
    this.#hostOverride = effectiveHost ? parseHostOverride(effectiveHost) : null

    logger.log('HttpClient.constructor', {
      hasLoadBalancer: !!loadBalancer,
      baseUrl: baseUrl || 'load-balanced',
      timeoutMillis,
      retryAttempts,
      enableFailover,
      hasAuth: this.#tokens.configured,
      customHeaders: Object.keys(this.#headers).length,
      hostHeader: this.#hostOverride ? this.#hostOverride.authority : null,
      retry429: this.#retry429
    })
  }

  /**
   * Resolve the effective 429 retry policy for a request kind.
   * - 'pop': long-poll pop (wait=true). Unbounded attempts by default (the
   *   long-poll loop is meant to keep waiting through transient rate
   *   limiting), unless retry429.maxAttempts was explicitly configured.
   * - anything else (push, admin calls, non-waiting pop, ...): bounded,
   *   defaults to 10 attempts.
   * baseMs/capMs always default to 500/30000 and apply to both kinds.
   */
  #retry429PolicyFor(retryKind) {
    const cfg = this.#retry429 || {}
    const baseMs = cfg.baseMs ?? 500
    const capMs = cfg.capMs ?? 30000
    const maxAttempts = cfg.maxAttempts != null
      ? cfg.maxAttempts
      : (retryKind === 'pop' ? Infinity : 10)
    return { maxAttempts, baseMs, capMs }
  }

  /**
   * Delay before the next 429 retry attempt (milliseconds).
   * Honors Retry-After (seconds) when the server sent one, with ±20%
   * jitter to avoid a synchronized thundering herd; otherwise falls back to
   * exponential backoff (baseMs * 2^attempt, capped at capMs), also
   * jittered ±20% for the same reason.
   */
  #computeRetry429DelayMs(attemptIndex, retryAfterSeconds, baseMs, capMs) {
    const hasRetryAfter = typeof retryAfterSeconds === 'number' && Number.isFinite(retryAfterSeconds) && retryAfterSeconds >= 0
    const baseDelay = hasRetryAfter
      ? retryAfterSeconds * 1000
      : Math.min(capMs, baseMs * Math.pow(2, attemptIndex))
    const jitterMultiplier = 1 + (Math.random() * 0.4 - 0.2) // ±20%
    return Math.max(0, Math.round(baseDelay * jitterMultiplier))
  }

  /**
   * Run a single logical request against one URL, transparently retrying
   * HTTP 429 responses with backoff until the policy for `retryKind` is
   * exhausted (or never, for unbounded pop policies). Any other error
   * (2xx-and-parse success aside) is thrown straight through — 429 is the
   * only status this layer treats as retryable; 5xx/network retry and
   * cross-backend failover are handled by the caller.
   */
  async #executeWithRetry429(url, method, body, requestTimeoutMillis, retryKind, signal = null, observe = null) {
    const { maxAttempts, baseMs, capMs } = this.#retry429PolicyFor(retryKind)
    let tries = 0
    let refreshed = false
    // eslint-disable-next-line no-constant-condition
    while (true) {
      if (signal?.aborted) throw callerAborted(method, url)
      tries++
      const token = await this.#tokens.get()
      try {
        return await this.#executeRequest(url, method, body, requestTimeoutMillis, signal, token, observe)
      } catch (error) {
        // A token the broker no longer takes (expired, or its key changed):
        // with a token function, one new token and the request once more. It
        // counts as no attempt; a second 401 is the caller's.
        if (error.status === 401 && this.#tokens.refreshable && !refreshed) {
          refreshed = true
          tries--
          logger.warn('HttpClient.refreshToken', { method, url, code: error.code ?? null })
          await this.#tokens.get({ failed: token })
          continue
        }
        if (error.status !== 429) throw error

        if (tries >= maxAttempts) {
          logger.error('HttpClient.retry429', { method, url, error: 'max 429 attempts exhausted', attempts: tries, code: error.code })
          throw error
        }

        const delay = this.#computeRetry429DelayMs(tries - 1, error.retryAfterSeconds, baseMs, capMs)
        logger.warn('HttpClient.retry429', { method, url, attempt: tries, retryKind: retryKind || 'default', nextDelayMs: delay, retryAfterSeconds: error.retryAfterSeconds ?? null, code: error.code ?? null })
        await waitBeforeRetry(delay, signal, method, url)
      }
    }
  }

  // Resolve the per-client dispatcher once: undici Agent on Node, null in
  // browsers (global fetch used as before). undici is a regular dependency,
  // but the guarded dynamic import (loadUndici) keeps browser bundles working.
  async #getDispatcher() {
    if (this.#dispatcher !== undefined) return this.#dispatcher
    try {
      const undici = await loadUndici()
      this.#dispatcher = undici ? new undici.Agent({ keepAliveTimeout: 4000, keepAliveMaxTimeout: 30000 }) : null
    } catch {
      this.#dispatcher = null
    }
    return this.#dispatcher
  }

  /**
   * Agent whose connector always dials `realHostname:realPort`, whatever
   * authority the request URL carries — so the URL (and therefore the Host
   * header, and TLS SNI) can name the tenant cluster while the socket still
   * goes to the configured address. One Agent per real backend keeps load
   * balancing and failover intact. Returns null when undici is unavailable
   * (browser) or the client was destroyed; the caller must then refuse to
   * send rather than fall back to a wrong Host.
   */
  #getPinnedDispatcher(realHostname, realPort) {
    const key = `${realHostname}:${realPort}`
    const existing = this.#pinnedDispatchers.get(key)
    if (existing) return existing
    if (this.#destroyed) return Promise.resolve(null)
    // Cache the in-flight promise, not the resolved Agent: concurrent first
    // requests to the same backend must share one Agent, or the extra ones
    // would hold keep-alive sockets that destroy() never sees.
    const pending = this.#createPinnedDispatcher(realHostname, realPort)
    this.#pinnedDispatchers.set(key, pending)
    return pending
  }

  async #createPinnedDispatcher(realHostname, realPort) {
    const undici = await loadUndici()
    if (!undici) return null

    const { Agent, buildConnector } = undici
    if (typeof buildConnector !== 'function' || typeof Agent !== 'function') return null

    const connector = buildConnector({})
    const servername = this.#hostOverride.hostname
    const connect = (opts, callback) => connector({
      ...opts,
      hostname: realHostname,
      host: realHostname,
      port: realPort,
      // SNI/cert validation follow the advertised host, not the dialed
      // address — same contract as `curl --resolve`.
      servername: opts.servername || servername
    }, callback)

    const agent = new Agent({ keepAliveTimeout: 4000, keepAliveMaxTimeout: 30000, connect })
    // destroy() may have run while the import was in flight; don't leave an
    // Agent behind that nobody will close.
    if (this.#destroyed) {
      try { await agent.destroy() } catch { /* nothing to release */ }
      return null
    }
    return agent
  }

  /**
   * Split a real backend URL into the URL we put on the wire (authority
   * replaced by the configured hostHeader, so fetch emits it as Host) and the
   * address the socket must actually dial.
   */
  #applyHostOverride(url) {
    const real = new URL(url)
    const virtual = new URL(url)
    virtual.hostname = this.#hostOverride.hostname
    virtual.port = this.#hostOverride.port
    return {
      requestUrl: virtual.toString(),
      // undici's own connector receives an already-unbracketed IPv6 literal;
      // we bypass that step, so strip the brackets here.
      realHostname: real.hostname.replace(/^\[(.*)\]$/, '$1'),
      realPort: real.port || (real.protocol === 'https:' ? '443' : '80'),
      realAuthority: real.host
    }
  }

  async #executeRequest(url, method, body = null, requestTimeoutMillis = null, signal = null, token = null, observe = null, quiet = false) {
    if (signal?.aborted) throw callerAborted(method, url)
    const effectiveTimeout = requestTimeoutMillis || this.#timeoutMillis
    const logFailure = quiet ? logger.log : logger.error
    logger.log('HttpClient.request', { method, url, hasBody: !!body, timeout: effectiveTimeout, host: this.#hostOverride ? this.#hostOverride.authority : undefined })

    const controller = new AbortController()
    const timeoutId = setTimeout(() => controller.abort(), effectiveTimeout)
    // The caller's signal closes the request too: a long poll its consumer no
    // longer wants must not stay open for the broker to hand it a message.
    const abortFromCaller = () => controller.abort()
    signal?.addEventListener('abort', abortFromCaller, { once: true })

    try {
      const headers = { 'Content-Type': 'application/json' }
      if (token) {
        headers['Authorization'] = `Bearer ${token}`
      }
      Object.assign(headers, this.#headers)

      const options = {
        method,
        signal: controller.signal,
        headers
      }

      let requestUrl = url
      if (this.#hostOverride) {
        const target = this.#applyHostOverride(url)
        const dispatcher = await this.#getPinnedDispatcher(target.realHostname, target.realPort)
        if (!dispatcher) {
          // Sending anyway would advertise Host: <address> and, at a proxy
          // with a default cluster, silently write to the wrong tenant.
          throw new Error(`hostHeader '${this.#hostOverride.authority}' cannot be honored here: no undici dispatcher available (browser environment, or this client was destroyed). Refusing to send with Host: ${target.realAuthority}, which would reach the wrong cluster.`)
        }
        options.dispatcher = dispatcher
        requestUrl = target.requestUrl
      } else {
        const dispatcher = await this.#getDispatcher()
        if (dispatcher) {
          options.dispatcher = dispatcher
        }
      }

      if (body instanceof Uint8Array) {
        // Already encoded (the binary push body): sent as it is.
        headers['Content-Type'] = PUSH_BINARY_CONTENT_TYPE
        options.body = body
      } else if (body) {
        options.body = JSON.stringify(body)
      }

      // A request with an undici Agent goes through the fetch of that same
      // undici (see loadUndici); without one (a browser), the global fetch.
      const undici = options.dispatcher ? await loadUndici() : null
      let response = await (undici ? undici.fetch : fetch)(requestUrl, options)

      if (observe) {
        observe(response.headers)
      } else {
        this.#loadBalancer?.wakeRouter(response.headers)
      }

      // The broker granted the leases of a pop when it sent these headers. From
      // here the caller's abort no longer cuts the read: the body says which
      // messages this consumer holds, and it needs them to give them back. The
      // timeout still bounds the read.
      if (response.ok && isPop(method, url)) {
        signal?.removeEventListener('abort', abortFromCaller)
      }

      logger.log('HttpClient.response', { method, url, status: response.status })

      // Handle 204 No Content
      if (response.status === 204) {
        return null
      }

      // Handle errors
      if (!response.ok) {
        const error = new Error(`HTTP ${response.status}: ${response.statusText}`)
        error.status = response.status

        // Proxy error contract: 429 { error, code: 'rate_limited' | 'quota_exceeded' }
        // with Retry-After (seconds); 403 { error, code: 'cluster_suspended' |
        // 'storage_quota_exceeded' | 'feature_gated' | 'forbidden' }. `.code`
        // is attached whenever the body has one so callers can branch without
        // string-matching `.message`.
        //
        // Retry-After is read on every error, not only a 429: the broker also
        // sends it (1 s) with each 503 it means to be retried (no leader, a
        // leader change, an elapsed deadline), and consume() waits that long
        // before its next pop. null when absent or not a number of seconds.
        const retryAfterHeader = response.headers.get('retry-after')
        const retryAfterSeconds = retryAfterHeader != null ? Number(retryAfterHeader) : NaN
        error.retryAfterSeconds = Number.isFinite(retryAfterSeconds) ? retryAfterSeconds : null

        try {
          const text = await response.text()
          if (text) {
            const body = JSON.parse(text)
            error.message = body.error || error.message
            if (body.code) error.code = body.code
            // The whole answer, for a caller that reads more than the code: a
            // feed read refused by a leader names the followers to ask.
            error.body = body
          }
        } catch (e) {
          // Ignore JSON parse errors
        }

        logFailure('HttpClient.request', { method, url, status: error.status, error: error.message, code: error.code })
        throw error
      }

      // A pop that asked for frames: its first bytes say which answer came
      // back, whatever a proxy made of the Content-Type on the way. The framed
      // one is unpacked into the object the JSON answer parses to, so its
      // readers do not tell the two apart; a JSON one (a broker that does not
      // know the parameter) goes on to be read as always.
      if (this.#framedPop && isPop(method, url)) {
        const bytes = new Uint8Array(await response.arrayBuffer())
        if (isPopFrames(bytes)) {
          return await decodePopFrames(bytes)
        }
        response = new (undici ? undici.Response : Response)(bytes, { status: response.status, headers: response.headers })
      }

      // Parse successful response
      const contentType = response.headers.get('content-type')
      const contentLength = response.headers.get('content-length')

      if (!contentType || !contentType.includes('application/json') || contentLength === '0') {
        const text = await response.text()
        if (!text || text.length === 0) {
          return null
        }
        try {
          return JSON.parse(text)
        } catch (e) {
          return null
        }
      }

      // Awaited here, not returned: the body is still being read, and both the
      // timeout (cleared in `finally`) and the abort classification below must
      // cover that read too.
      return await response.json()

    } catch (error) {
      if (signal?.aborted) {
        logger.log('HttpClient.request', { method, url, status: 'aborted-by-caller' })
        throw callerAborted(method, url)
      }
      if (error.name === 'AbortError') {
        const timeoutError = new Error(`Request timeout after ${effectiveTimeout}ms`)
        timeoutError.name = 'AbortError'
        timeoutError.timeout = effectiveTimeout
        logFailure('HttpClient.request', { method, url, error: 'timeout', timeout: effectiveTimeout })
        throw timeoutError
      }
      // undici reports every network-level failure as a bare TypeError "fetch
      // failed" with the real reason (ECONNREFUSED, ECONNRESET, socket hang up,
      // ...) hidden in error.cause — surface it so failures are diagnosable.
      if (error.cause && error.message === 'fetch failed') {
        const cause = error.cause.code || error.cause.message || String(error.cause)
        error.message = `fetch failed (${cause})`
      }
      logFailure('HttpClient.request', { method, url, error: error.message })
      throw error
    } finally {
      signal?.removeEventListener('abort', abortFromCaller)
      clearTimeout(timeoutId)
    }
  }

  async #requestWithRetry(method, path, body = null, requestTimeoutMillis = null, affinityKey = null, retryKind = null, signal = null, reqOpts = null) {
    // `firstError`: the first attempt was made already, and failed with it.
    let lastError = reqOpts?.firstError ?? null
    const maxAttempts = reqOpts?.noFailoverRetry ? 1 : Math.max(1, this.#retryAttempts)

    for (let attempt = lastError ? 1 : 0; attempt < maxAttempts; attempt++) {
      if (attempt > 0) {
        const delay = this.#retryDelayMillis * Math.pow(2, attempt - 1)
        logger.warn('HttpClient.retry', { method, path, attempt, delay, error: lastError.message })
        await waitBeforeRetry(delay, signal, method, path)
      }
      let baseUrl = null
      let group = 0
      let isRouted = false
      if (attempt === 0 && reqOpts?.route && this.#loadBalancer) {
        const routed = this.#loadBalancer.routeUrl(reqOpts.route)
        if (routed) {
          baseUrl = routed.url
          group = routed.group
          isRouted = true
        }
      }
      if (!baseUrl) {
        baseUrl = this.#getUrl(affinityKey)
      }
      const observe = isRouted ? (headers) => this.#loadBalancer.observeRoute(baseUrl, group, headers) : null

      try {
        return await this.#executeWithRetry429(baseUrl + path, method, body, requestTimeoutMillis, retryKind, signal, observe)
      } catch (error) {
        // Stopped by its caller, or never sent because the token function
        // failed: another attempt would not do better.
        if (error.aborted || error.tokenSource) throw error
        lastError = error

        // Don't retry on client errors (4xx)
        if (error.status && error.status >= 400 && error.status < 500) {
          if (isRouted && error.code === WRONG_GROUP_CODE) {
            this.#loadBalancer.routeFailed(baseUrl, true)
          }
          throw error
        }

        if (isRouted) {
          this.#loadBalancer.routeFailed(baseUrl, false)
        }
      }
    }

    logger.error('HttpClient.retry', { method, path, error: 'Max retries exceeded', attempts: maxAttempts })
    throw lastError
  }

  async #requestWithFailover(method, path, body = null, requestTimeoutMillis = null, affinityKey = null, retryKind = null, signal = null, reqOpts = null) {
    if (!this.#loadBalancer || !this.#enableFailover) {
      return this.#requestWithRetry(method, path, body, requestTimeoutMillis, affinityKey, retryKind, signal, reqOpts)
    }

    // Non-idempotent requests (e.g. KV incr/CAS/delete, lock renew/release):
    // exactly one attempt against one backend, no failover retry.
    if (reqOpts?.noFailoverRetry) {
      let baseUrl = null
      let group = 0
      let isRouted = false
      if (reqOpts?.route) {
        const routed = this.#loadBalancer.routeUrl(reqOpts.route)
        if (routed) {
          baseUrl = routed.url
          group = routed.group
          isRouted = true
        }
      }
      if (!baseUrl) {
        baseUrl = this.#loadBalancer.getNextUrl(affinityKey)
      }
      const observe = isRouted ? (headers) => this.#loadBalancer.observeRoute(baseUrl, group, headers) : null
      try {
        const result = await this.#executeWithRetry429(baseUrl + path, method, body, requestTimeoutMillis, retryKind, signal, observe)
        this.#loadBalancer.markHealthy(baseUrl)
        return result
      } catch (error) {
        if (error.aborted || error.tokenSource) throw error
        if (error.status && error.status >= 400 && error.status < 500) {
          if (isRouted && error.code === WRONG_GROUP_CODE) {
            this.#loadBalancer.routeFailed(baseUrl, true)
          }
          throw error
        }
        if (isRouted) {
          this.#loadBalancer.routeFailed(baseUrl, false)
        }
        this.#loadBalancer.markUnhealthy(baseUrl)
        throw error
      }
    }

    const urls = this.#loadBalancer.getAllUrls()
    const attemptedUrls = new Set()
    let lastError = null

    logger.log('HttpClient.failover', { method, path, totalServers: urls.length, affinityKey })

    // Attempt 0: namespace-routed target when available. Retries fall back to
    // configured URLs via getNextUrl below.
    if (reqOpts?.route) {
      const routed = this.#loadBalancer.routeUrl(reqOpts.route)
      if (routed) {
        attemptedUrls.add(routed.url)
        const observe = (headers) => this.#loadBalancer.observeRoute(routed.url, routed.group, headers)
        try {
          const result = await this.#executeWithRetry429(routed.url + path, method, body, requestTimeoutMillis, retryKind, signal, observe)
          this.#loadBalancer.markHealthy(routed.url)
          return result
        } catch (error) {
          if (error.aborted || error.tokenSource) throw error
          lastError = error
          if (error.status && error.status >= 400 && error.status < 500) {
            if (error.code === WRONG_GROUP_CODE) {
              this.#loadBalancer.routeFailed(routed.url, true)
            }
            throw error
          }
          this.#loadBalancer.routeFailed(routed.url, false)
          this.#loadBalancer.markUnhealthy(routed.url)
          logger.warn('HttpClient.failover', { url: routed.url, method, path, error: error.message, code: error.code })
        }
      }
    }

    if (urls.length === 1) {
      // One configured node, so no other to go to: it gets the attempts and
      // the waits a client of one node has always made.
      const firstError = attemptedUrls.has(urls[0]) ? lastError : null
      return this.#requestWithRetry(method, path, body, requestTimeoutMillis, affinityKey, retryKind, signal, { firstError })
    }

    for (let i = 0; i < urls.length; i++) {
      // Pass affinity key to load balancer for consistent routing
      const url = this.#loadBalancer.getNextUrl(affinityKey)

      if (attemptedUrls.has(url)) {
        continue
      }

      attemptedUrls.add(url)

      try {
        // 429s are retried in place (same backend, backoff-paced) inside
        // #executeWithRetry429 -- they are not a backend-health signal, so
        // they must not trigger failover to a different server.
        const result = await this.#executeWithRetry429(url + path, method, body, requestTimeoutMillis, retryKind, signal)

        // Mark backend as healthy on success
        this.#loadBalancer.markHealthy(url)

        return result
      } catch (error) {
        // Stopped by its caller, or never sent because the token function
        // failed: this node did nothing wrong, and another node must not get
        // the request instead.
        if (error.aborted || error.tokenSource) throw error
        lastError = error

        // Mark backend as unhealthy on failure (5xx or network errors)
        if (!error.status || error.status >= 500) {
          this.#loadBalancer.markUnhealthy(url)
        }

        logger.warn('HttpClient.failover', { url, method, path, error: error.message, code: error.code })

        // Don't retry on client errors (4xx) -- includes a 429 whose retry429
        // policy has already been exhausted by #executeWithRetry429 above.
        if (error.status && error.status >= 400 && error.status < 500) {
          throw error
        }

        // Continue to next server for server errors or network issues
      }
    }

    logger.error('HttpClient.failover', { method, path, error: 'All servers failed', attempted: attemptedUrls.size })
    throw lastError || new Error('All servers failed')
  }

  /**
   * Read the routing map from the node at `baseUrl`, once: the router's
   * question whether this client reaches it.
   */
  async readRoutesFrom(baseUrl, signal = null) {
    const token = await this.#tokens.get()
    return this.#executeRequest(baseUrl + ROUTES_PATH, 'GET', null, PROBE_TIMEOUT_MILLIS, signal, token, null, true)
  }

  #getUrl(affinityKey = null) {
    if (this.#loadBalancer) {
      return this.#loadBalancer.getNextUrl(affinityKey)
    }
    return this.#baseUrl
  }

  // `retryKind`: pass 'pop' for long-poll (wait=true) pop requests to get the
  // unbounded-with-backoff 429 policy; omit for everything else (push, admin
  // calls, non-waiting pop), which get the bounded default (10 attempts).
  // `signal`: aborting it closes the request, which then rejects with an
  // error carrying `aborted: true` -- never retried and never failed over.
  // `reqOpts`: optional `{ route, noFailoverRetry }`.
  async get(path, requestTimeoutMillis = null, affinityKey = null, retryKind = null, signal = null, reqOpts = null) {
    if (this.#framedPop && path.startsWith('/api/v1/pop')) {
      path += `${path.includes('?') ? '&' : '?'}frames=true`
    }
    return this.#requestWithFailover('GET', path, null, requestTimeoutMillis, affinityKey, retryKind, signal, reqOpts)
  }

  async post(path, body = null, requestTimeoutMillis = null, affinityKey = null, retryKind = null, signal = null, reqOpts = null) {
    if (this.#binaryPush && path === '/api/v1/push' && body && Array.isArray(body.items)) {
      // Encoded once, before any retry: every attempt sends the same bytes
      // (with pushCompression, the same message ids). null = an item the
      // binary body does not carry, and the push stays JSON.
      body = (await binaryPushBody(body.items, this.#pushCompression)) ?? body
    }
    if (this.#binaryPush && this.#pushCompression && path === '/api/v1/transaction') {
      // The pushes of a bundle as frames built and compressed here, the rest
      // of it as the JSON head in front of them. null = no push, or one the
      // binary body does not carry: the bundle stays JSON.
      const framed = await transactionFrames(body)
      if (framed) {
        const answer = await this.#requestWithFailover('POST', path, framed.body, requestTimeoutMillis, affinityKey, retryKind, signal, reqOpts)
        // The broker answers the head's operations before the pushes: the
        // caller gets the results in the order of its own operations.
        restoreResultOrder(answer, framed.order)
        return answer
      }
    }
    return this.#requestWithFailover('POST', path, body, requestTimeoutMillis, affinityKey, retryKind, signal, reqOpts)
  }

  async put(path, body = null, requestTimeoutMillis = null, affinityKey = null, retryKind = null, reqOpts = null) {
    return this.#requestWithFailover('PUT', path, body, requestTimeoutMillis, affinityKey, retryKind, null, reqOpts)
  }

  async delete(path, requestTimeoutMillis = null, affinityKey = null, retryKind = null, reqOpts = null) {
    return this.#requestWithFailover('DELETE', path, null, requestTimeoutMillis, affinityKey, retryKind, null, reqOpts)
  }

  getLoadBalancer() {
    return this.#loadBalancer
  }

  /**
   * Release the client's HTTP resources: force-close the per-client agent's
   * keep-alive sockets so the Node event loop can drain. Idempotent; requests
   * issued after destroy() fall back to the global fetch dispatcher.
   */
  async destroy() {
    if (this.#destroyed) return
    this.#destroyed = true
    this.#loadBalancer?.getNamespaceRouter()?.close()
    const dispatcher = this.#dispatcher
    // Subsequent (stray) requests use global fetch instead of a dead agent.
    // With a hostHeader configured there is no such fallback (global fetch
    // could not carry the Host) — those requests fail loudly instead.
    this.#dispatcher = null
    const pending = [...this.#pinnedDispatchers.values()]
    this.#pinnedDispatchers.clear()
    // Entries are promises (see #getPinnedDispatcher); settle them so an Agent
    // created concurrently with close() is released too.
    const pinned = await Promise.all(pending.map(p => Promise.resolve(p).catch(() => null)))
    for (const agent of [dispatcher, ...pinned]) {
      if (!agent) continue
      try {
        await agent.destroy()
        logger.log('HttpClient.destroy', 'Agent destroyed')
      } catch (error) {
        logger.warn('HttpClient.destroy', { error: error.message })
      }
    }
  }
}

