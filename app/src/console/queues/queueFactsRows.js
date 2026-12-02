// "In this queue"'s rows that the queue page's header said until the
// one-column frame (which shows no header facts): its task, whether Kafka
// clients made it as a topic, and the feed streams that read it.
// Pure: test/queue-facts-rows.test.js.

/**
 * The row beside "Namespace": the task the queue is grouped under, or "none".
 * `r`: the queue's row (null while it is read); `to`: its Settings tab.
 */
export const taskRow = (r, to) => ({ label: 'Task', value: r ? r.task || 'none' : null, mono: !!r?.task, to })

/**
 * Rows said only when they apply: "Kafka topic" (made by a Kafka client,
 * `kafkaTopic`), and "Feed streams" with how many read it, opening the one
 * stream or the Streams page. `r` null: nothing yet.
 */
export function readerRows(r) {
  if (!r) return []
  const out = []
  if (r.kafkaTopic) out.push({ label: 'Kafka topic', value: 'yes', title: 'Made by a Kafka client: Kafka clients see it as a topic' })
  const feeds = Array.isArray(r.feedReaders) ? r.feedReaders : []
  if (feeds.length) {
    out.push({
      label: 'Feed streams',
      value: feeds.length.toLocaleString('en-US'),
      to: feeds.length === 1 ? { path: '/streams', query: { name: `feed:${feeds[0].name}` } } : '/streams',
      title: feeds.length === 1 ? `Read by ${feeds[0].name}` : `Read by ${feeds.map((f) => f.name).join(', ')}`,
    })
  }
  return out
}
