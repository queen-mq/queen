<script setup>
// An application, a pool or an instance of the Workers tab (workersView
// appDetail, poolDetail, instanceDetail). A row in here opens the related one
// in its place. Nothing to change from here: a supervisor is paused,
// continued or stopped on its own host.
import { computed } from 'vue'
import QDetail from '@/ui/QDetail.vue'
import QMid from '@/ui/QMid.vue'
import QRing from '@/ui/QRing.vue'
import { plural, whole } from '@/ui/numbers'

const props = defineProps({
  d: { type: Object, default: null },       // null: not in the last read
  queue: { type: Object, default: null },   // a pool's queue: { line, waiting, dead }
})
const emit = defineEmits(['go', 'close'])
const page = (name) => `/queues/${encodeURIComponent(name)}`
const title = computed(() => props.d?.name || props.d?.title || 'Not in the last read')
const icon = computed(() => ({ app: 'entities', pool: 'group' })[props.d?.kind] || 'cluster')
const people = computed(() => {
  const d = props.d
  if (d?.kind === 'app') return { label: 'Instance', rows: d.instances }
  if (d?.kind === 'pool') return { label: 'Instance that runs it', rows: d.hosts }
  if (d?.kind === 'host' && d.pools.length && !d.onePool) return { label: d.consumer ? 'What it consumes' : 'Pool', rows: d.pools.map((p) => ({ ...p, host: p.name })) }
  return null
})
const failing = computed(() => {
  const d = props.d
  const list = d?.kind === 'pool' ? d.failures : d?.kind === 'host' ? d.pools.filter((p) => p.failures).map((p) => ({ host: p.name, failures: p.failures, retryIn: p.retryIn })) : []
  return list.map((f) => `${f.host}: ${plural(f.failures, 'failed restart')} in a row${f.retryIn != null ? `; it was to try again ${f.retryIn} s after its report` : ''}.`)
})
const blocks = computed(() => {
  const d = props.d
  if (d?.kind === 'pool') return d.settings.length ? [{ title: 'Its settings', rows: d.settings }] : []
  if (d?.kind === 'host') return [...(d.handler.length ? [{ title: 'Its handler', rows: d.handler }] : []), { title: 'Its report', rows: d.publication }]
  return []
})
</script>

<template>
  <QDetail :icon="icon" :title="title" :words="!d" @close="emit('close')">
    <div class="d-scroll">
      <div v-if="!d" class="d-b"><p class="d-say"><span>Its report has expired, or was removed. One that reports again comes back.</span></p></div>
      <template v-else>
        <div class="d-b">
          <p class="d-on">
            <template v-if="d.kind === 'app'">Application: {{ d.kindText }}</template>
            <template v-else>{{ d.kind === 'pool' ? (d.consumer ? 'Consumer group' : 'Pool') : d.kicker }} of <button class="in mono" type="button" @click="emit('go', d.appId)">{{ d.app }}</button><template v-if="d.kind === 'pool'">, reads <RouterLink v-if="d.queueName" class="in mono" :to="page(d.queueName)">{{ d.queueName }}</RouterLink><span v-else class="mono">{{ d.queue }}</span></template><template v-if="d.short">, <span class="mono">{{ d.short }}</span></template></template>
          </p>
          <p v-if="d.kind === 'app'" class="d-say"><QRing :grey="!d.tone" /><span>{{ d.issues.length ? `${d.issues.join(', ')}.` : d.ongoing ? 'Every instance of it reports.' : 'Every instance of it has stopped.' }}</span></p>
          <p v-else class="d-say"><QRing :grey="!d.tone" /><span>{{ d.word }}<template v-if="d.note">, {{ d.note }}</template>.</span></p>
          <p v-if="d.next" class="d-why">{{ d.next }}</p>
          <p v-if="d.last" class="d-why">{{ d.last }}</p>
          <p v-for="n in d.notes || []" :key="n" class="d-why">{{ n }}</p>
          <p v-for="f in failing" :key="f" class="d-why">{{ f }}</p>
          <dl v-if="d.facts?.length" class="dl">
            <template v-for="f in d.facts" :key="f.k"><dt>{{ f.k }}</dt><dd :class="{ mono: f.mono }"><RouterLink v-if="f.to" class="in" :to="page(f.to)">{{ f.v }}</RouterLink><template v-else>{{ f.v }}</template></dd></template>
          </dl>
          <dl v-if="queue" class="dl">
            <dt>Waiting</dt><dd>{{ queue.waiting == null ? '–' : plural(queue.waiting, 'message') }}</dd>
            <dt>Its queue</dt><dd>{{ queue.line }}</dd>
            <template v-if="queue.dead"><dt>Dead letters</dt><dd><RouterLink class="in" :to="{ path: '/queues', query: { view: 'dlq', queue: d.queueName } }">{{ whole(queue.dead) }}</RouterLink></dd></template>
          </dl>
        </div>

        <div v-if="people" class="d-blk">
          <p class="lab wd"><span>{{ people.label }}<span class="n">{{ whole(people.rows.length) }}</span></span><span class="r">Workers</span></p>
          <button v-for="p in people.rows" :key="p.id" class="line wd" type="button" @click="emit('go', p.id)">
            <span class="two-l">
              <QMid class="name" :class="{ soft: p.terminal }" :text="p.host" />
              <span class="sub wd-sub"><span class="state" :class="{ calm: !p.tone }"><QRing v-if="p.tone" />{{ p.word }}</span><QMid v-if="p.subId" class="mono code-in" :text="p.subId" :end="14" /><span v-if="p.sub" class="ell">{{ p.sub }}</span></span>
            </span>
            <span class="r ink2">{{ p.workers.replace(' / ', ' of ') }}</span>
          </button>
        </div>
        <div v-for="b in blocks" :key="b.title" class="d-blk">
          <p class="lab"><span>{{ b.title }}</span></p>
          <dl class="dl wd-dl"><template v-for="f in b.rows" :key="f.k"><dt>{{ f.k }}</dt><dd :class="{ mono: f.mono }">{{ f.v }}</dd></template></dl>
        </div>
      </template>
    </div>
  </QDetail>
</template>

<style>
.wd { grid-template-columns: minmax(0, 1fr) 70px; column-gap: 12px; }
.detail .line.wd { min-height: 50px; padding: 7px 0; }
.two-l .wd-sub { flex-wrap: wrap; gap: 0 10px; }
.wd-sub > .mid { flex: none; max-width: 100%; }
.wd-sub > .ell { white-space: normal; }
.wd-sub .state { flex: none; gap: 6px; font-size: inherit; color: inherit; }
.wd-dl { padding: 2px var(--pad) 14px; }
</style>
