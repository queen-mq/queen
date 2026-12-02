// Rows of the Overview's "In this cluster" card that say a count the page
// header said until the one-column frame (which shows no header facts).
// Pure: test/overview-rows.test.js.

import { short, whole } from '../ui/numbers.js'

/**
 * The partitions: how many the queues have now (GET /api/v1/resources/overview,
 * `partitions`), and beside it how many were made and removed in the window
 * (the queue ops rows). `total` null: not read yet, or `–` once the reads are
 * `settled`. `made` / `gone` null or 0: nothing to say beside it.
 */
export function partitionsRow({ total = null, made = null, gone = null, settled = false, windowLong = '' } = {}) {
  const churn = [made ? `${short(made)} new` : '', gone ? `${short(gone)} removed` : ''].filter(Boolean).join(', ')
  return {
    label: 'Partitions',
    value: total != null ? whole(total) : settled ? '–' : null,
    note: churn,
    title: `Now, in every queue. Beside it: made and removed, ${windowLong}`,
    to: '/queues',
  }
}
