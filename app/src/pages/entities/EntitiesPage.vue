<script setup>
// Entities: what happened to one of them. With none picked, the ones the apps
// trace. With one (?name=), its timeline across its queues, the newest first,
// as rings on a pipe (?q= keeps one queue's), where it is now, and a way to
// another. An event opens beside the timeline (?event=).
import { computed, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import PageHead from '@/frame/PageHead.vue'
import { isPhone } from '@/frame/useLayout'
import { clock } from '@/console/useWindow'
import { dayTime, fullTime, isToday } from '@/console/when'
import { factsText, span } from '@/console/words'
import QApi from '@/ui/QApi.vue'
import QBoard from '@/ui/QBoard.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QPick from '@/ui/QPick.vue'
import QRing from '@/ui/QRing.vue'
import QSkel from '@/ui/QSkel.vue'
import QState from '@/ui/QState.vue'
import { useHold } from '@/ui/hold'
import { plural, short, whole } from '@/ui/numbers'
import { useOpen } from '@/ui/useOpen'
import EntityFind from './EntityFind.vue'
import EventDetail from './EventDetail.vue'
import { othersOf, queuesOf } from './events'
import { useEntities } from './useEntities'

const route = useRoute()
const router = useRouter()
const text = (v) => (typeof v === 'string' ? v : '')
// On the way to another page the address is already that page's.
const query = ref(route.query)
watch(() => route.query, (q) => { if (route.path === '/entities') query.value = q })
const name = computed(() => text(query.value.name))
const e = useEntities(name)
const to = (n) => ({ path: '/entities', query: n ? { name: n } : {} })

// ---- its timeline ----
const events = computed(() => e.timeline.value?.events || [])
const queues = computed(() => queuesOf(events.value))
const queue = computed({
  get: () => text(query.value.q),
  set: (q) => { const next = { ...route.query, q: q || undefined }; delete next.event; router.replace({ query: next }) },
})
const queueOptions = computed(() => [
  { value: '', label: 'All its queues', note: whole(events.value.length) },
  ...queues.value.map(([value, n]) => ({ value, label: value, note: whole(n) })),
  ...(queue.value && !queues.value.some(([q]) => q === queue.value) ? [{ value: queue.value, label: queue.value, note: '0' }] : []),
])
const mine = computed(() => (queue.value ? events.value.filter((x) => x.queue === queue.value) : events.value))
const { shown, on: hold } = useHold(mine)
// A day at a time, so each line says only its time.
const days = computed(() => {
  const out = []
  for (const x of shown.value) {
    const day = x.at ? new Date(x.at).toDateString() : ''
    let last = out[out.length - 1]
    if (!last || last.day !== day) out.push(last = { day, label: !x.at ? 'No time' : isToday(x.at) ? 'Today' : dayTime(x.at).replace(/(?:^| )at [\d:]+$/, '').replace(/^./, (c) => c.toUpperCase()), rows: [] })
    last.rows.push(x)
  }
  return out
})
const type = (x) => x.type.charAt(0).toUpperCase() + x.type.slice(1)
const others = computed(() => othersOf(events.value))

// ---- the header ----
const waits = computed(() => e.now.value.filter((p) => p.waiting > 0))
const answer = computed(() => {
  if (!name.value) return false
  if (e.error.value && !e.timeline.value) return false
  if (!e.timeline.value) return null
  if (!events.value.length) return { text: 'Nothing traced' }
  if (e.now.value.some((p) => p.reading)) return null
  const worst = [...waits.value].sort((a, b) => b.lag - a.lag)[0]
  if (worst) return { text: worst.lag >= 1 ? `Waiting ${span(worst.lag)}` : `${plural(worst.waiting, 'message')} waiting`, needs: worst.late, title: `In ${worst.queue}` }
  return e.now.value.length && e.now.value.every((p) => p.known) ? { text: 'Nothing waits' } : false
})
const facts = computed(() => {
  if (name.value ? e.error.value && !e.timeline.value : e.namesError.value && !e.names.value) return []
  if (!name.value) return [{ value: e.names.value ? whole(e.names.value.total) : null, label: 'traced' }]
  const t = e.timeline.value
  return [
    { value: t ? whole(t.total) : null, label: t?.total === 1 ? 'event' : 'events' },
    { value: t ? whole(queues.value.length) : null, label: queues.value.length === 1 ? 'queue' : 'queues' },
  ]
})

// ---- the open event ----
const open = useOpen('event', () => shown.value.map((x) => x.key))
const picked = computed(() => events.value.find((x) => x.key === open.key.value) || null)
// An entity that is in several partitions of a queue says which one each is.
const several = (p) => e.now.value.some((x) => x.key !== p.key && x.queue === p.queue)
const doing = (p) => {
  if (p.gone) return 'the queue is not there any more'
  if (p.waiting > 0) return p.state ? p.state.word.toLowerCase() : 'on its way'
  if (p.leased > 0) return 'held by a worker now'
  return p.known ? 'nothing waits' : p.reading ? '' : p.failed ? 'could not be read' : 'not among its fullest partitions'
}
</script>

<template>
  <PageHead
    icon="entities" :title="name || 'Entities'" :name="!!name" :up="name ? { label: 'Entities', to: to('') } : null" :answer="answer" :facts="facts"
  />

  <QBoard v-if="!name" shape="list">
    <section class="card b-main" aria-label="Entities"><EntityFind :e="e" :to="to" :rows="16" /></section>
    <div class="b-side">
      <section class="card" aria-labelledby="en-what">
        <div class="card-h"><QIcon name="entities" /><h2 id="en-what" class="t-title">What happened to one of them?</h2></div>
        <ul class="rules">
          <li>An entity is anything your workers trace by name: an order, an account, a chat.</li>
          <li>Its timeline crosses every queue that worked on it, the newest first.</li>
          <li>A worker writes an event with the trace call. What it did not trace is not here: the broker keeps no history of each delivery.</li>
        </ul>
        <div v-if="!isPhone" class="card-f"><span class="grow" /><QApi call="GET /api/v1/traces/names" /></div>
      </section>
    </div>
  </QBoard>

  <QBoard v-else :key="name" shape="list">
    <section class="card b-main et-card" aria-labelledby="et-title">
      <div class="card-h">
        <QIcon name="clock" /><h2 id="et-title" class="t-title">What happened to it</h2><span class="grow" />
        <span v-if="factsText(facts)" class="meta et-facts">{{ factsText(facts) }}</span>
        <QPick v-if="queues.length > 1 || queue" v-model="queue" class="et-pick" :options="queueOptions" label="Its queues" :width="340" :mono="!!queue" />
      </div>

      <QState v-if="e.error.value && !e.timeline.value" title="Its timeline could not be read" failed :retry="e.loadEvents">{{ e.error.value }}</QState>
      <div v-else-if="!e.timeline.value" class="list-s et" aria-busy="true">
        <p class="lab"><QSkel :w="44" :h="8" /></p>
        <div v-for="i in isPhone ? 8 : 14" :key="i" class="line et-r" :class="{ top: i === 1, end: i === (isPhone ? 8 : 14) }" aria-hidden="true">
          <span><QSkel :w="56" /></span><span class="et-m"><QRing grey class="et-o" /></span><span><QSkel :w="['62%', '48%', '70%', '54%'][i % 4]" /></span><span class="c-q"><QSkel w="66%" /></span><span class="c-t"><QSkel w="80%" /></span>
        </div>
        <p class="sk-slow" role="status"><span class="vh">Loading.</span><span class="late">Still reading <span class="mono">GET /api/v1/traces/by-name</span></span></p>
      </div>
      <QState v-else-if="!events.length" title="Nothing is traced under this name">
        An app that traces it would show here. Names are exact, so check its capitals and its spaces.
        <template #act><RouterLink class="btn second" :to="to('')">See what is traced</RouterLink></template>
      </QState>

      <div v-else class="list-s scroll et" tabindex="-1" v-bind="hold">
        <template v-for="d in days" :key="d.day">
          <p class="lab">{{ d.label }}</p>
          <button
            v-for="(x, i) in d.rows" :key="x.key" class="line et-r" :class="{ top: !i, end: i === d.rows.length - 1 }" type="button" :data-key="x.key" :aria-current="open.is(x.key)"
            :title="fullTime(x.at)" @click="open.toggle(x.key)"
          >
            <span class="ink3 num">{{ x.at ? clock(x.at, true) : '–' }}</span>
            <span class="et-m" aria-hidden="true"><QRing :grey="!x.needs" class="et-o" /></span>
            <span class="et-w"><span class="ell"><span class="strong">{{ type(x) }}</span> <span class="ink2">{{ x.says }}</span></span><QMid v-if="isPhone" class="mono et-s" :text="x.queue" /></span>
            <span class="c-q"><QMid class="name soft" :text="x.queue" /></span>
            <span class="c-t"><QMid class="name soft" :text="x.txn" /></span>
          </button>
        </template>
        <p v-if="!mine.length" class="none">None of its events is in this queue.</p>
      </div>
      <div v-if="events.length" class="card-f">
        <span v-if="e.error.value" class="ink2">The last read failed. This is what it was before.</span>
        <span v-else-if="e.timeline.value.total > events.length">The newest {{ whole(events.length) }} of {{ whole(e.timeline.value.total) }}</span>
        <span v-else>The newest first, as its workers traced it</span>
        <span class="grow" /><QApi class="et-api" call="GET /api/v1/traces/by-name" :full="`GET /api/v1/traces/by-name/${encodeURIComponent(name)}?limit=${e.EVENTS}`" />
      </div>
    </section>

    <div class="b-side top">
      <section class="card under" aria-labelledby="et-now">
        <div class="card-h"><QIcon name="queues" /><h2 id="et-now" class="t-title">Where it is now</h2></div>
        <p class="lab et-p"><span>Queue, and what it does</span><span class="r">Waiting</span><span class="r">Oldest</span></p>
        <template v-if="!e.timeline.value && !e.error.value"><div v-for="i in 3" :key="i" class="line bare two-rows et-p" aria-hidden="true"><span><QSkel w="70%" /></span><span class="r"><QSkel :w="20" /></span><span class="r"><QSkel :w="40" /></span></div></template>
        <p v-else-if="!e.now.value.length" class="none">No event says a partition.</p>
        <RouterLink v-for="p in e.now.value" :key="p.key" class="line bare two-rows et-p" :to="{ path: `/queues/${encodeURIComponent(p.queue)}`, query: { tab: 'messages', mpart: p.partition } }" :title="`Its messages in partition ${p.partition}`">
          <span class="two-l"><QMid class="name" :text="p.queue" /><span class="sub"><QRing v-if="p.late" /><QMid v-if="several(p)" class="mono et-at" :text="p.partition" :end="6" />{{ doing(p) }}</span></span>
          <span class="r" :class="p.waiting ? (p.late ? 'ink' : 'ink2') : 'ink3'">{{ p.known ? short(p.waiting) : '–' }}</span><span class="r" :class="p.lag ? 'ink2' : 'ink3'">{{ p.lag ? span(p.lag) : '–' }}</span>
        </RouterLink>
        <p v-if="e.more.value" class="none">and {{ plural(e.more.value, 'more partition') }} its events were in</p>
        <div v-if="others.length" class="card-f"><span class="ell">Also traced as <RouterLink class="in mono" :to="to(others[0])">{{ others[0] }}</RouterLink><template v-if="others.length > 1"> and {{ whole(others.length - 1) }} more</template></span></div>
        <div v-else class="et-gap" />
      </section>
      <section class="card under" aria-labelledby="et-find">
        <div class="card-h"><QIcon name="search" /><h2 id="et-find" class="t-title">Find another</h2></div>
        <EntityFind :e="e" :name="name" :to="to" :rows="6" />
      </section>
    </div>

    <EventDetail v-if="open.key.value && e.timeline.value" :event="picked" :to="to" @close="open.close()" />
  </QBoard>
</template>

<style>
.et-card { container: timeline / inline-size; }
.et-pick { max-width: 46%; }
.card-h > .et-pick, .card-h .menu-root > .et-pick { height: 34px; }
.card-h > .et-facts { margin-right: 14px; }
/* rings on a pipe, a day at a time, from the newest down */
.et > .lab { height: 32px; background: none; position: static; }
.line.et-r { grid-template-columns: 66px 22px minmax(0, 1.15fr) minmax(0, 1fr) 170px; min-height: 40px; border-top: 0; }
.et-m { position: relative; align-self: stretch; display: grid; place-items: center; }
.et-m::before { content: ''; position: absolute; top: 0; bottom: 0; left: calc(50% - 1px); width: 2px; background: var(--track); }
.et-r.top > .et-m::before { top: 50%; }
.et-r.end > .et-m::before { bottom: 50%; }
.et-r.top.end > .et-m::before { display: none; }
.ring.et-o { position: relative; box-sizing: content-box; padding: 3px; border-radius: 50%; background: var(--card); }
.et-r:is(:hover, [aria-current='true']) .ring.et-o { background: none; }
.et-w { display: grid; min-width: 0; }
.et-p { grid-template-columns: minmax(0, 1fr) 56px 76px; column-gap: 8px; }
.line.et-p { min-height: 50px; }
.et-at { font-size: inherit; color: var(--ink2); }
.et-gap { height: 12px; }
@container timeline (max-width: 760px) { .line.et-r { grid-template-columns: 66px 22px minmax(0, 1fr) minmax(0, 1fr); } .et-r > .c-t, .et-api { display: none; } }
@media (max-width: 719.98px) {
  .line.et-r { grid-template-columns: 60px 18px minmax(0, 1fr); min-height: 52px; column-gap: 10px; line-height: 20px; }
  .et-r > .c-q { display: none; }
  .et-s { font-size: var(--t-label); color: var(--ink3); }
}
</style>
