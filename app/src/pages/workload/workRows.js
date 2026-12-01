// The three tables of Workload: their columns, what each cell says, and what
// a column sorts by. Pure: test/work-rows.test.js.
import { MEASURES, rowName } from '../../console/workload/workloadViews.js'
import { rateOver } from '../../console/workload/workloadTrend.js'
import { rate } from '../../console/words.js'
import { col as column, nameCol } from '../../ui/grid.js'
import { plural, short, whole } from '../../ui/numbers.js'

const MEASURE_HEAD = { push: 'Pushed /s', pop: 'Delivered /s', fetch: 'By Kafka /s', popEmpty: 'Empty polls /s', ackFailed: 'Failed acks /s', parked: 'Parked polls' }
const NAME_HEAD = { namespace: 'Namespace', task: 'Task', queue: 'Queue' }
const isMeasure = (key) => MEASURES.some((m) => m.id === key)

/**
 * The columns, as ui/grid.js takes them; `says` is what each sorts by, in words.
 *
 * @param {object} o
 * @param {'work'|'backlog'|'footprint'} o.tab
 * @param {'namespace'|'task'|'queue'} o.level  what a row is
 * @param {string} o.measure   the measure picked: its column comes first
 * @param {boolean} o.compared there is a window to compare with
 * @param {boolean} o.kafka    Kafka clients fetched something
 */
export function columnsOf({ tab = 'work', level = 'namespace', measure = 'push', compared = true, kafka = false } = {}) {
  const col = (key, label, w, n, title = '', more = {}) => column(key, label, w, n, { title, says: label.replace(/ \/s$/, '').toLowerCase(), ...more })
  const name = nameCol(NAME_HEAD[level], { says: 'name' })
  if (tab === 'backlog') {
    return [
      name,
      col('pending', 'Waiting', 72, 62),
      col('oldest', 'Oldest', 84, 80, 'How old the oldest message is that the slowest group still has to read'),
      col('dlq', 'Dead letters', 80, 78),
      col('fill', 'Fill', 52, 46, 'Of the polls, how many brought a message'),
      col('ack', 'Acks ok', 64, 60, 'Of the acks, how many succeeded'),
      col('lag', 'Waited for a pop', 132, null, 'How long a message waited to be popped: on average, then at most', { says: 'wait for a pop' }),
    ]
  }
  if (tab === 'footprint') {
    return [
      name,
      ...(level === 'queue' ? [] : [col('queues', 'Queues', 52, 50)]),
      col('groups', 'Groups', 52, 50, 'Consumer groups', { says: 'consumer groups' }),
      col('partitions', 'Partitions', 162, 138, '', { level: true }),
      col('retained', 'On disk', 162, 138, 'What its messages take on disk, compressed', { level: true, says: 'what it takes on disk' }),
      col('churn', 'Created, deleted', 118, null, 'Partitions created and deleted in this time', { says: 'partitions created and deleted' }),
    ]
  }
  const others = ['push', 'pop', 'fetch'].filter((id) => id !== measure && (id !== 'fetch' || kafka))
  return [
    name,
    col('share', 'Share of the reads', 180, 150, 'Of everything delivered, and fetched by Kafka clients', { level: true }),
    col(measure, MEASURE_HEAD[measure], 84, 78),
    ...(compared ? [col('change', 'Change', 60, 58, '', { says: 'change' })] : []),
    ...others.map((id, i) => col(id, MEASURE_HEAD[id], 76, i ? null : 74)),
  ]
}

const joined = (...parts) => parts.filter(Boolean).join('; ')
const part = (v, most) => (most > 0 ? Math.max(0, Math.min(1, (Number(v) || 0) / most)) : 0)

/** The most any row has, for the levels: a full one is the row with the most. */
export function mostOf(rows) {
  const top = (of) => Math.max(0, ...(rows || []).map((r) => Number(of(r)) || 0))
  return { share: top((r) => r.reads), partitions: top((r) => r.now?.partitions), retained: top((r) => r.now?.retainedBytes) }
}

/**
 * One cell: { text, dim, strong, mark, level, title }. `mark` is a red ring:
 * the number needs you; `strong` is only worth a look. `level` is 0..1.
 *
 * @param {string} key the column's
 * @param {object} t   the row of workloadViews tableRows
 * @param {object} r   the row of useWorkload enrichRows
 * @param {object} o   { seconds, trend: useWorkloadPage trendOf's answer, most }
 */
export function cellOf(key, t, r, { seconds = 3600, trend = null, most = mostOf([r]) } = {}) {
  if (isMeasure(key)) {
    const v = rateOver(r, key, seconds)
    const m = MEASURES.find((x) => x.id === key)
    return { text: rate(v), dim: !v, title: m.rate && v ? `${whole(r.window?.[m.total])} in all` : '' }
  }
  switch (key) {
    case 'share': return { text: t.share.text, dim: !r.reads, level: part(r.reads, most.share) }
    case 'change': return { text: trend?.change?.text ?? '–', dim: !trend?.change || trend.change.text === '–', title: trend?.change ? `${rate(trend.now)} now, ${rate(trend.then)} then` : '' }
    case 'pending': return { text: short(r.now?.pending), dim: !r.now?.pending, mark: !!(t.pending.tone || t.pending.subTone), title: joined(t.pending.title, t.pending.sub) }
    case 'oldest': return { text: t.oldest.text === '0 s' ? '–' : t.oldest.text, dim: !!t.oldest.dim, mark: !!t.oldest.tone, title: t.oldest.title || '' }
    case 'dlq': return { text: short(r.now?.deadLetter), dim: !r.now?.deadLetter, title: '' }
    case 'fill': return { text: t.fill.text, dim: !!t.fill.dim, title: joined(t.fill.title, t.fill.dim ? t.fill.sub : '') }
    case 'ack': return { text: t.ack.text, dim: !!t.ack.dim, mark: !!t.ack.tone, title: joined(t.ack.title, t.ack.sub) }
    case 'lag': return { text: t.lag.text, dim: !!t.lag.dim, strong: !!t.lag.tone, title: t.lag.dim ? t.lag.title : '' }
    case 'queues': return { text: t.queues ?? '–', title: '' }
    case 'groups': return { text: t.groups.text, dim: !!t.groups.dim, title: t.groups.sub || '' }
    case 'partitions': return { text: short(r.now?.partitions), dim: !r.now?.partitions, level: part(r.now?.partitions, most.partitions), title: t.partitions.sub || '' }
    case 'retained': return { text: t.retained.text, dim: !r.now?.retainedBytes, level: part(r.now?.retainedBytes, most.retained), title: '' }
    case 'churn': return { text: t.churn.text, dim: !!t.churn.dim, title: '' }
    default: return { text: '–', dim: true, title: '' }
  }
}

/**
 * A row on a phone, in two lines: { main, sub, side, mark }: its main number,
 * what stands under its name, and the number under the first.
 */
export function smallOf(tab, t, r, { measure = 'push', seconds = 3600, trend = null } = {}) {
  if (tab === 'backlog') {
    const old = cellOf('oldest', t, r)
    const ack = cellOf('ack', t, r)
    const mark = [cellOf('pending', t, r), old, ack].some((c) => c.mark)
    return {
      main: r.now?.pending ? `${short(r.now.pending)} waiting` : 'nothing waits', dim: !r.now?.pending, mark,
      sub: r.now?.deadLetter ? plural(r.now.deadLetter, 'dead letter') : ack.dim ? '' : `${ack.text} of acks ok`,
      side: old.text === '–' || old.dim ? '' : old.text,
    }
  }
  if (tab === 'footprint') {
    return {
      main: t.retained.text, dim: !r.now?.retainedBytes, mark: false,
      sub: plural(r.now?.partitions || 0, 'partition'),
      side: t.queues ? plural(r.queues || 0, 'queue') : plural(r.now?.groups || 0, 'group'),
    }
  }
  const v = rateOver(r, measure, seconds)
  return {
    main: MEASURES.find((m) => m.id === measure)?.rate === false ? rate(v) : `${rate(v)} /s`, dim: !v, mark: false,
    sub: `${t.share.text} of the reads`,
    side: trend?.change && trend.change.text !== '–' ? trend.change.text : '',
  }
}

/** What a column sorts by; null is always last. */
export function sortValue(key, r, { listBy = 'namespace', trend = null } = {}) {
  if (isMeasure(key)) return rateOver(r, key, 1)
  switch (key) {
    case 'name': return rowName(r, listBy).text
    case 'share': return r.reads
    case 'change': return trend?.change ? trend.change.by : null
    case 'pending': return r.now?.pending ?? null
    case 'oldest': return r.oldest ?? null
    case 'dlq': return r.now?.deadLetter ?? null
    case 'fill': return r.fill
    case 'ack': return r.ackOk
    case 'lag': return r.window?.maxLagMs ?? null
    case 'queues': return r.queues ?? null
    case 'groups': return r.now?.groups ?? null
    case 'partitions': return r.now?.partitions ?? null
    case 'retained': return r.now?.retainedBytes ?? null
    case 'churn': return (r.window?.partitionsCreated || 0) + (r.window?.partitionsDeleted || 0)
    default: return null
  }
}

/** The rows' keys by one column: { key, dir }. The order they are in breaks a tie. */
export function sortedKeys(rows, { key, dir }, valueOf) {
  const sign = dir === 'asc' ? 1 : -1
  return rows
    .map((r, i) => ({ k: r.key, i, v: valueOf(key, r) }))
    .sort((a, b) => {
      if (a.v === null || b.v === null) return (a.v === null) - (b.v === null) || a.i - b.i
      const d = typeof a.v === 'string' ? a.v.localeCompare(b.v) : a.v === b.v ? 0 : a.v - b.v
      return (Number.isNaN(d) ? 0 : d * sign) || a.i - b.i
    })
    .map((x) => x.k)
}
