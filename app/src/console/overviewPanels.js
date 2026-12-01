// What runs inside the broker (streams and connectors), for the Overview's
// numbers: counts over the Streams page's rows and the Connectors page's
// rows, so the three never disagree. Pure: test/overview-panels.test.js.

const LIVE = new Set(['running', 'starting', 'partial'])

/**
 * What runs inside the broker: the streams (feed streams from their KV rows,
 * queue streams from the registry, as the Streams page judges them) and the
 * connectors (the Connectors page's rows). Each part is null when it could
 * not be read (a broker without the route, a role that may not):
 *   { streams: { total, feed, queue, running, stopped, needs: [names] } | null,
 *     connectors: { total, off, needs: [names] } | null }
 */
export function insideBroker({ feedRows = null, queueStreams = null, connectorRows = null } = {}) {
  let streams = null
  if (feedRows != null || queueStreams != null) {
    const feed = feedRows || []
    const queue = queueStreams || []
    const needs = [
      ...feed.filter((r) => r.needs).map((r) => r.name),
      ...queue.filter((r) => r.needs).map((r) => r.name),
    ]
    streams = {
      total: feed.length + queue.length,
      feed: feed.length,
      queue: queue.length,
      running: feed.filter((r) => LIVE.has(r.status)).length,
      stopped: feed.filter((r) => r.status === 'stopped').length,
      needs,
    }
  }
  let connectors = null
  if (connectorRows != null) {
    connectors = {
      total: connectorRows.length,
      off: connectorRows.filter((r) => r.word === 'Off').length,
      needs: connectorRows.filter((r) => r.tone).map((r) => r.name),
    }
  }
  return { streams, connectors }
}
