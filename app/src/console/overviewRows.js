// Rows of the Overview's "In this cluster" card that say a count the page
// header said until the one-column frame (which shows no header facts).
// Pure: test/overview-rows.test.js.

import { whole } from '../ui/numbers.js'
import { compact } from './workload/workloadViews.js'

/**
 * The partitions: how many the queues have now (GET /api/v1/resources/overview,
 * `partitions`), and beside it how many were made and removed in the window
 * (the queue ops rows). `total` null: not read yet, or `–` once the reads are
 * `settled`. `made` / `gone` null or 0: nothing to say beside it.
 */
export function partitionsRow({ total = null, made = null, gone = null, settled = false, windowLong = '' } = {}) {
  // The note column holds both, short: "+343/−481", "+1.2k/−12k" ("343 new,
  // 481 removed" did not fit, 12-02); the tooltip says them in words.
  const note = made || gone ? `+${compact(made || 0)}/−${compact(gone || 0)}` : ''
  const churn = made || gone ? ` ${whole(made || 0)} new and ${whole(gone || 0)} removed, ${windowLong}.` : ''
  return {
    label: 'Partitions',
    value: total != null ? whole(total) : settled ? '–' : null,
    note,
    title: `Now, in every queue.${churn}`,
    to: '/queues',
  }
}
