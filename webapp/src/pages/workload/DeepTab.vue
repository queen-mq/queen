<script setup>
// In depth: when the week is busy, whether this hour is normal, what one push
// costs, what retention removes, which partitions are alive and where the
// bytes are. These are the heaviest reads of the page (a week of it), so they
// run when this tab opens and when asked again, never by themselves. What
// they add up to is in the card beside it. Hours are UTC, as the buckets are.
import { computed, ref } from 'vue'
import { useRouteState } from '@/composables/useRouteState'
import { clock } from '@/console/useWindow'
import { isPhone } from '@/frame/useLayout'
import QApi from '@/ui/QApi.vue'
import QCell from '@/ui/QCell.vue'
import QHeat from '@/ui/QHeat.vue'
import QMid from '@/ui/QMid.vue'
import QSeg from '@/ui/QSeg.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QState from '@/ui/QState.vue'
import { col as column, colClass, gridOf, nameCol, skelOf } from '@/ui/grid'
import { whole } from '@/ui/numbers'

const props = defineProps({
  w: { type: Object, required: true },
  scope: { type: Object, required: true },
  narrow: { type: Function, required: true },  // (key) → the address of that namespace's queues
})
const d = computed(() => props.w.deeper.value)
const VIEWS = [
  { value: 'week', label: 'The week' }, { value: 'hour', label: 'This hour' }, { value: 'cost', label: 'One push' },
  { value: 'gone', label: 'Removed' }, { value: 'parts', label: 'Partitions' }, { value: 'disk', label: 'On disk' },
]
const view = ref('week')
useRouteState({ wview: view })
const shown = computed(() => (VIEWS.some((v) => v.value === view.value) ? view.value : 'week'))

const queue = (name) => `/queues/${encodeURIComponent(name)}`
const col = (key, label, w, n = w, title = '', more = {}) => column(key, label, w, n, { title, ...more })
const NAME = nameCol('Queue')
const KEPT = 'A broker keeps 24 hours of queue history unless QUEEN_DASH_QUEUE_RETENTION_H says more.'

const table = computed(() => {
  const x = d.value
  switch (shown.value) {
    case 'hour': {
      const some = x.baseline.rows.some((r) => r.bar !== null)
      return {
        state: x.weekState, call: 'GET /api/v1/analytics/workload', over: 'the last 7 days',
        note: some ? `${x.baseline.label}: what was delivered, against the same hour on the days before.` : '',
        empty: x.baseline.rows.length ? `No earlier day has this hour. ${KEPT}` : 'There is no whole hour to compare yet.',
        columns: [{ ...NAME, label: props.scope.listBy === 'task' ? 'Task' : 'Namespace' }, col('now', 'That hour', 76), col('usual', 'Usually', 76), col('ratio', 'Against usual', 170, 130, '', { level: true })],
        rows: some ? x.baseline.rows.map((r) => ({
          key: r.key, name: r.name, words: !r.mono, to: r.tenant ? null : props.narrow(r.key),
          cells: {
            now: { text: r.current }, usual: { text: r.usual, title: r.min !== '–' ? `Between ${r.min} and ${r.max} on ${r.days} days` : '' },
            ratio: { text: r.ratio.text, level: r.bar, dim: r.ratio.dim, strong: !!r.ratio.tone },
          },
        })) : [],
      }
    }
    case 'cost': return {
      state: x.costState, call: 'GET /api/v1/analytics/workload?groupBy=queue', over: 'the last 24 hours',
      note: 'The queues read the most in the last 24 hours. Acks made inside a transaction are not counted for a queue.',
      empty: 'Nothing was read in the last 24 hours.',
      columns: [
        NAME, col('fanout', 'Reads a push', 92, 88, 'Deliveries and Kafka fetches for each message pushed. More than its groups need means redeliveries.'),
        col('acks', 'Acks', 60, 56, 'Of what was delivered, how much was acked'), col('push', 'In a push', 64, null, 'Messages in a push request'),
        col('ack', 'In an ack', 64, null, 'Messages in an ack request'), col('wait', 'Waited for a pop', 136, 136, 'Of the times it was busy, how often a message waited that long to be popped'),
      ],
      rows: x.cost.rows.map((r) => ({
        key: r.key, name: r.key, to: queue(r.key),
        cells: {
          fanout: { text: r.fanout.dim ? '–' : r.fanout.text, dim: r.fanout.dim, strong: !!r.fanout.tone, title: [r.fanout.dim ? r.fanout.text : '', r.fanout.title, r.fanout.sub].filter((t) => t && t !== '–').join('; ') },
          acks: { text: r.acks.dim ? '–' : r.acks.text, dim: r.acks.dim, title: [r.acks.dim ? r.acks.text : '', r.acks.title, r.acks.sub].filter((t) => t && t !== '–').join('; ') },
          push: { text: r.batch.push, title: r.batch.title }, ack: { text: r.batch.ack, title: r.batch.title },
          wait: r.budget ? { text: r.budget.text, dim: !(r.budget.mid || r.budget.over), strong: !!r.budget.tone, title: r.budget.title } : { text: '–', dim: true },
        },
      })),
    }
    case 'gone': return {
      state: x.retentionState, call: 'GET /api/v1/analytics/retention?groupBy=queue', over: props.w.words.value.inThe.replace(/^in /, ''),
      note: `What was removed ${props.w.words.value.inThe}. What is evicted was never delivered.`,
      empty: x.retention.ungrouped ? 'This broker says what was removed in all, not for each queue.' : `Nothing was removed ${props.w.words.value.inThe}.`,
      columns: [NAME, col('age', 'Too old', 84, 72, 'Older than the queue keeps messages'), col('done', 'Completed', 84, 72, 'Completed, and older than the queue keeps those'), col('evicted', 'Evicted', 84, 66, 'Older than the queue lets a message wait, and never delivered')],
      rows: x.retention.rows.map((r) => ({
        key: r.key, name: r.key, to: queue(r.key),
        cells: { age: { text: r.ageText, dim: !r.age }, done: { text: r.doneText, dim: !r.done }, evicted: { text: r.evictedText, dim: !r.evicted, strong: !!r.evicted } },
      })),
    }
    case 'parts': return {
      state: x.livenessState, call: 'GET /api/v1/analytics/partition-liveness', over: 'the last 24 hours',
      note: 'The queues with the most partitions, and how many were written to in the last 24 hours.',
      empty: 'No partition was reported.',
      columns: [NAME, col('all', 'Partitions', 84, 76), col('live', 'Written to', 170, 124, '', { level: true }), col('made', 'Created', 66, 60), col('cut', 'Deleted', 66, null)],
      rows: x.liveness.map((r) => ({
        key: r.key, name: r.key, to: queue(r.key),
        cells: { all: { text: r.partitions }, live: { text: r.liveText, level: r.live, title: `${r.written} written to` }, made: { text: r.created, dim: r.created === '0' }, cut: { text: r.deleted, dim: r.deleted === '0' || r.deleted === '–' } },
      })),
    }
    case 'disk': return {
      state: x.costState, call: 'GET /api/v1/analytics/workload?groupBy=queue', over: 'the last 24 hours',
      note: 'The queues that take the most on disk, and what one message takes.',
      empty: 'No queue says both how many messages it has and what they take.',
      columns: [NAME, col('kept', 'On disk', 180, 140, '', { level: true }), col('messages', 'Messages', 92, 84), col('each', 'A message', 76, 72)],
      rows: x.bytes.map((r) => ({ key: r.key, name: r.key, to: queue(r.key), cells: { kept: { text: r.retained, level: r.bar }, messages: { text: r.messages }, each: { text: r.each } } })),
    }
    default: return { state: x.weekState, call: 'GET /api/v1/analytics/workload', over: 'the last 7 days', note: '', columns: [], rows: [] }
  }
})

// ---- the week: an hour a cell ----
const HOURS = [0, 6, 12, 18]
const week = computed(() => d.value.week.rows.map((r) => ({ day: r.day, values: r.cells.map((c) => (c.na ? null : c.v)) })))
const most = computed(() => Math.max(0, ...week.value.flatMap((r) => r.values.map((v) => v || 0))))
const at = ref(null)
function point(row, i) { at.value = i === null ? null : { time: `${row.day} ${String(i).padStart(2, '0')}:00`, v: row.values[i] } }
const partial = computed(() => {
  const ids = d.value.partial
  return !ids.length ? '' : ids.length === 1 ? `Node ${ids[0]} did not answer: its traffic is missing.` : `Nodes ${ids.join(', ')} did not answer: their traffic is missing.`
})
</script>

<template>
  <div class="fbar wi-bar"><QSeg v-model="view" :options="VIEWS" label="What to look at" /></div>

  <QState v-if="table.state?.failed" title="This could not be read" failed :retry="w.readDeeper" :busy="d.loading">{{ table.state.failed }}</QState>

  <template v-else-if="shown === 'week'">
    <div v-if="table.state" class="list-s" aria-busy="true"><QSkelRows :rows="7" line="wk" bare :cols="[{ w: 24 }, '100%']" :call="`${table.call}, over ${table.over}`" /></div>
    <p v-else-if="!d.week.has" class="none">Nothing was recorded here in the last 7 days.</p>
    <div v-else class="list-s scroll" tabindex="-1">
      <p class="wm-say">
        <template v-if="at"><span class="ink">{{ at.time }} UTC</span><span class="ink">{{ at.v === null ? 'not recorded' : `${whole(at.v)} delivered` }}</span></template>
        <template v-else><span>Delivered an hour</span><span class="nowrap">none<span class="heat-key" aria-hidden="true"><i /><i class="h1" /><i class="h2" /><i class="h3" /><i class="h4" /><i class="h5" /></span>{{ whole(most) }}</span></template>
      </p>
      <p class="lab wk" aria-hidden="true"><span>UTC</span><span class="wk-ax"><span v-for="h in HOURS" :key="h">{{ String(h).padStart(2, '0') }}:00</span></span></p>
      <div v-for="r in week" :key="r.day" class="line bare wk"><span class="ink3">{{ r.day }}</span><QHeat :values="r.values" :most="most" @at="(i) => point(r, i)" /></div>
      <p class="note wk-say">{{ d.week.stats }}<template v-if="d.recorded && d.recorded < 168">{{ ` ${whole(d.recorded)} of the 168 hours were recorded. ${KEPT}` }}</template></p>
    </div>
  </template>

  <div v-else-if="table.state" class="list-s" aria-busy="true" :style="gridOf(table.columns, 52)">
    <p class="lab cols"><span v-for="(c, i) in table.columns" :key="c.key" :class="colClass(c, i)">{{ c.label }}</span></p>
    <QSkelRows :rows="8" line="cols" :cols="skelOf(table.columns)" :call="`${table.call}, over ${table.over}`" />
  </div>
  <p v-else-if="!table.rows.length" class="none">{{ table.empty }}</p>
  <div v-else class="list-s scroll" :style="gridOf(table.columns, 52)" tabindex="-1">
    <p class="note wi-note">{{ table.note }}</p>
    <div role="table" :aria-label="table.note" class="wi-t">
      <div class="lab cols" role="row"><span v-for="(c, i) in table.columns" :key="c.key" role="columnheader" :class="colClass(c, i)" :title="c.title || undefined">{{ c.label }}</span></div>
      <component :is="r.to ? 'RouterLink' : 'div'" v-for="r in table.rows" :key="r.key" class="line cols" :to="r.to || undefined" role="row">
        <span role="rowheader"><span v-if="r.words" class="name words">{{ r.name }}</span><QMid v-else class="name" :text="r.name" /></span>
        <QCell v-for="c in table.columns.slice(1)" :key="c.key" :col="c" :cell="r.cells[c.key]" />
      </component>
    </div>
  </div>

  <div class="card-f">
    <span v-if="partial" class="ink2 ell">{{ partial }}</span>
    <span v-else>{{ d.loading ? 'Reading…' : `Read at ${clock(d.at)}` }}</span>
    <button class="link" type="button" :disabled="d.loading" @click="w.readDeeper()">Read again</button>
    <span class="grow" />
    <QApi v-if="!isPhone" :call="table.call" />
  </div>
</template>

<style>
.wi-bar > .seg { overflow: auto hidden; scrollbar-width: none; }
.wi-note { padding-top: 0; }
.wk { grid-template-columns: 34px minmax(0, 1fr); }
.line.wk { min-height: 24px; }
.wk-ax { display: grid; grid-template-columns: repeat(4, 1fr); font-variant-numeric: tabular-nums; }
.lab.wk > * { overflow: visible; }
.wk-say { padding-top: 12px; }
</style>
