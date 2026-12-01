// The options of a queue's Settings tab, by what they are about. One the
// broker adds later shows under the last section, so none is ever left out.
import { EDITABLE_OPTIONS, IDENTITY_OPTIONS, OPTION_META } from '../../composables/useQueueConfig.js'

const ABOUT = [
  { title: 'How it is read', keys: ['leaseTime', 'retryLimit', 'retryDelay', 'deadLetterQueue', 'dlqAfterMaxRetries', 'delayedProcessing', 'windowBuffer', 'minPopWaitTime'] },
  { title: 'What it deletes, and when', keys: ['retentionEnabled', 'retentionSeconds', 'completedRetentionSeconds', 'maxWaitTimeSeconds', 'retentionSinkHold', 'retentionSinkHoldMaxSeconds'] },
  { title: 'How it is written', keys: ['dedupWindowSeconds', 'encryptionEnabled'] },
  { title: 'Its labels', keys: ['namespace', 'task', 'priority'] },
]
const placed = new Set(ABOUT.flatMap((s) => s.keys))
const rest = [...IDENTITY_OPTIONS, ...EDITABLE_OPTIONS].filter((o) => !placed.has(o.key))

/** [{ title, options }]: what can be changed, each option once. */
export const OPTION_SECTIONS = ABOUT.map((s, i) => ({
  title: s.title,
  options: [...s.keys.map((k) => OPTION_META[k]), ...(i === ABOUT.length - 1 ? rest : [])].filter((o) => o && !o.inert),
}))
