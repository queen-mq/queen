/**
 * Default configuration values for Queen Client
 * Following the convention:
 * - Properties with "Millis" suffix → milliseconds
 * - Properties with "Seconds" suffix → seconds  
 * - Properties without suffix (time-related) → seconds
 */

export const CLIENT_DEFAULTS = {
  timeoutMillis: 30000,                // 30 seconds
  retryAttempts: 3,                    // 3 retry attempts
  retryDelayMillis: 1000,              // 1 second initial delay (exponential backoff)
  loadBalancingStrategy: 'namespace',  // 'round-robin', 'session', 'affinity', or 'namespace' ('affinity' until an answer names a sub-cluster)
  namespaceRouting: undefined,         // Options for loadBalancingStrategy: 'namespace' (default: sticky followers)
  affinityHashRing: 128,               // Number of virtual nodes per server for affinity strategy
  enableFailover: true,                // Auto-failover to other servers
  healthRetryAfterMillis: 5000,        // Retry unhealthy backends after 5 seconds
  bearerToken: null,                   // Bearer token for proxy authentication: a string, or a function that fetches one (refreshed before it expires and after a 401)
  headers: {},                         // Custom headers to include in every request
  // Host to advertise on every request, independent of the address dialed.
  // A queen_proxy deployment picks the tenant cluster from the Host header's
  // first DNS label, so this selects a cluster when `url` points at a shared
  // address (an IP, a cell endpoint, a local rig) instead of the cluster's own
  // subdomain. Bare authority only: 'acme.eu1.queenmq.cloud' or 'acme:6711'.
  // The connection still goes to `url`; only the request authority (and TLS
  // SNI) is rewritten. In production each cluster has its own hostname, so the
  // base URL usually carries the right Host and this stays null.
  // NOTE: `headers: { Host }` cannot work (fetch forbids it) — it is mapped
  // onto this option with a warning.
  hostHeader: null,
  handleSignals: true,                 // Register SIGINT/SIGTERM handlers (disable when used as a library)
  logger: null,                        // Custom logger instance (must implement info/warn/error)
  // Backoff policy for HTTP 429 (rate limited) responses from a queen_proxy
  // deployment. Optional -- omit for the defaults below. Shape:
  //   { maxAttempts?: number, baseMs?: number, capMs?: number }
  // maxAttempts defaults to 10 for push/admin calls; long-poll pop (wait=true)
  // retries unboundedly (paced by backoff) unless maxAttempts is set here, in
  // which case it applies to both. baseMs (500) / capMs (30000) size the
  // exponential backoff used when the server doesn't send Retry-After.
  retry429: undefined,
  // The three below need a broker that has the binary push body and the framed
  // pop answer. Off, the client sends and reads the JSON every broker knows.
  //
  // binaryPush: a push goes out as the binary push body (http/pushBinary.js)
  // instead of JSON. Items with a trace id stay JSON, and so do items with
  // headers unless pushCompression frames them.
  binaryPush: false,
  // pushCompression (with binaryPush): the client frames the messages as the
  // broker stores them, mints their ids and zstd-compresses each partition's
  // batch once; the broker keeps those bytes as they are. A transaction that
  // pushes sends its pushes the same way, and the rest of the bundle as JSON
  // in front of them.
  pushCompression: false,
  // framedPop: pops ask for the messages as the stored records (frames=true)
  // and unpack them here (http/popFrames.js). A broker that does not know the
  // parameter answers JSON, which is read as always.
  framedPop: false,
  // bufferMaxMessages: buffered pushes the WHOLE client may hold (every queue,
  // in flight included) before a buffered push waits. Each buffer also has its
  // own bound (BUFFER_DEFAULTS.maxSize); this one bounds the client however
  // many queues it buffers for.
  bufferMaxMessages: 100000,
  // onBufferError(items, error): buffered messages the broker refused 5 times,
  // given up on. Absent, they are reported on the console.
  onBufferError: null
}

export const QUEUE_DEFAULTS = {
  leaseTime: 300,                      // 5 minutes (seconds)
  retryLimit: 3,                       // Max 3 retries before DLQ
  priority: 0,                         // Default priority
  delayedProcessing: 0,                // No delay (seconds)
  windowBuffer: 0,                     // No window buffering (seconds)
  maxSize: 0,                         // No limit on messages per queue
  retentionSeconds: 0,                 // No retention (keep forever)
  completedRetentionSeconds: 0,        // No retention for completed messages
  encryptionEnabled: false             // No encryption by default
}

// batch and maxPartitions here are the AUTOPILOT-OFF defaults. With autopilot on
// (the default) a knob the caller never set is not defaulted at all -- it is
// omitted from the pop so the broker sizes it (see utils/autopilot.js). These
// values are what comes back with QueueBuilder.autopilot(false), or with
// QUEEN_SDK_POP_AUTOPILOT=off for a whole process.
export const CONSUME_DEFAULTS = {
  concurrency: 1,                      // Single worker
  batch: 1,                            // One message at a time (autopilot off only)
  autoAck: true,                       // Client-side auto-ack (NOT sent to server)
  wait: true,                          // Long polling enabled
  timeoutMillis: 30000,                // 30 seconds long poll timeout
  limit: null,                         // No limit (run forever)
  idleMillis: null,                    // No idle timeout
  renewLease: false,                   // No auto-renewal
  renewLeaseIntervalMillis: null,      // Auto-renewal interval when enabled
  subscriptionMode: null,              // No subscription mode (standard queue mode)
  subscriptionFrom: null,              // No subscription start point
  maxPartitions: 1,                    // v4 multi-partition pop cap (autopilot off only)
  // Last-value delivery for this consumer group (PLAN_CONFLATION §1.1): a pop
  // of a partition delivers only the NEWEST visible message and commits past
  // the ones it skipped. Off by default, and only ever SENT when true, so a
  // client that never touches it is byte-identical on the wire. Requires
  // broker >= 1.1.0 — an older one ignores the parameter, which the SDK
  // detects from the missing response echo and raises on (§4).
  conflation: false
}

// As in CONSUME_DEFAULTS, batch is the autopilot-OFF default.
export const POP_DEFAULTS = {
  batch: 1,                            // One message (autopilot off only)
  wait: true,                          // Long polling, as every pop has done; .wait(false) returns at once
  timeoutMillis: 30000,                // 30 seconds if wait=true
  autoAck: false,                      // Never sent: autoAck() is consume()'s ack after the handler
  commitOnDelivery: false              // Leased; true sends autoAck=true, the broker's at-most-once commit at delivery
}

export const BUFFER_DEFAULTS = {
  messageCount: 100,                   // Flush after 100 messages
  timeMillis: 1000,                    // Or flush after 1 second
  // Backpressure bound: once this many messages are waiting, a buffered push
  // WAITS for the flusher to drain below it instead of growing the heap. 0 (or
  // absent) means 4 x messageCount -- "unbounded" is deliberately not
  // expressible, because unbounded was the defect. Measured motivation
  // (2026-08-20): without a bound, a producer filling at 1.46M msg/s against a
  // 1.0M msg/s flush pipeline accumulated 20.9M messages (11.7 GB) in 45
  // seconds and lost every one of them at process exit, with zero client-side
  // errors. The bound is approximate: a batch that fails to send is put back,
  // so occupancy can briefly overshoot by up to one messageCount.
  maxSize: 400,
  // How long the flusher waits before retrying a batch whose POST failed. The
  // batch is re-queued at the front of the buffer and retried until it lands
  // (or the buffer is stopped) -- never dropped. 0 means 250.
  retryDelayMillis: 250
}

