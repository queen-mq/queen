<script setup>
// The streams that run: of a queue, and of the feed of every queue. Each with
// what it reads, its state when there is one to say, how far behind it is,
// its rates and what it holds open. Under them: their last hour together,
// what each holds open, and the windows past their end that never closed. A
// stream opens beside the list (?name=, its key).
import { computed, ref, watch } from 'vue'
import { useRouteState } from '@/composables/useRouteState'
import { useNamespaceScope } from '@/composables/useNamespaceScope'
import { nsByQueue, touchesNs } from '@/console/namespaces'
import { readsQueue } from '@/console/streams/feedStreams'
import { useQueuesStore } from '@/stores/queuesStore'
import QNsPick from '@/ui/QNsPick.vue'
import { useStreamsPage } from '@/console/useStreamsPage'
import { nowMs } from '@/console/useWindow'
import { ago } from '@/console/when'
import { rate, span } from '@/console/words'
import PageHead from '@/frame/PageHead.vue'
import { isPhone, isStacked } from '@/frame/useLayout'
import { useQueueOpsStore } from '@/stores/queueOpsStore'
import { useJudged } from '@/stores/judged'
import QBoard from '@/ui/QBoard.vue'
import QChart from '@/ui/QChart.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QNumbers from '@/ui/QNumbers.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'
import QSkel from '@/ui/QSkel.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QState from '@/ui/QState.vue'
import { plainValue } from '@/ui/chartMath'
import { vFit } from '@/ui/fit'
import { bytes, plural, short, whole } from '@/ui/numbers'
import { makeSteady } from '@/ui/steady'
import { useOpen } from '@/ui/useOpen'
import FeedDetail from './FeedDetail.vue'
import StreamDetail from './StreamDetail.vue'
import { behindOf, streamState, streamsAnswer, streamsHour } from './streamWords'

const s = useStreamsPage()
const os = useQueueOpsStore()

// The order is taken once all of it was read: what needs you, then the busiest.
const ready = ref(false)
const { settled } = useJudged()
watch([s.loading, settled], ([loading, known]) => { if (!loading && known) ready.value = true }, { immediate: true })
const steady = makeSteady()
// The namespace: the console's (useNamespaceScope). A stream is in it when a
// queue it reads or writes is; one that reads every queue (or does not say
// which) is in every namespace.
const scope = useNamespaceScope()
const nsQs = useQueuesStore()
nsQs.fetchQueues({ ttlMs: 60_000 }).catch(() => {})
const byQueue = computed(() => nsByQueue(nsQs.queues.value))
const nsNames = computed(() => (scope.ns.value === null ? [] : [...byQueue.value].filter(([, n]) => n === scope.ns.value).map(([q]) => q)))
function inScope(r) {
  const ns = scope.ns.value
  if (ns === null) return true
  if (r.kind === 'feed') {
    if (!r.reads || !Array.isArray(r.reads.queues) || !r.reads.queues.length) return true
    const sinks = r.sink?.kind === 'queues' ? r.sink.queues || [] : []
    return nsNames.value.some((q) => readsQueue(r.reads, q)) || touchesNs(sinks, byQueue.value, ns)
  }
  return touchesNs([r.source, r.sink].filter(Boolean), byQueue.value, ns)
}
const all = computed(() => {
  const list = [...s.rows.value].filter(inScope).sort((a, b) => !!b.needs - !!a.needs || (b.inS || 0) - (a.inS || 0) || (a.name < b.name ? -1 : 1))
  return ready.value ? steady(list, (r) => r.key) : list
})
const show = ref('all')
useRouteState({ sshow: show })
watch(show, (v) => { if (!['all', 'feed', 'queue'].includes(v)) show.value = 'all' }, { immediate: true })
// Those of the feed have their own read. When it fails, how many they are is not known.
const noFeeds = computed(() => ready.value && !s.feedRead.value)
const feeds = computed(() => all.value.filter((r) => r.kind === 'feed'))
const ofQueue = computed(() => all.value.filter((r) => r.kind !== 'feed'))
// Nor is what the windows of a queue's streams do, when those can't be listed:
// they are found by their groups. The footer and the detail say why.
const noList = computed(() => ready.value && !s.listed.value && ofQueue.value.length > 0)
const unlisted = computed(() => (s.refused.value ? 'Your role can’t list the streams of a queue' : s.absent.value ? 'This broker does not list its streams' : 'The streams of the queues could not be listed'))
const shows = computed(() => [
  { value: 'all', label: 'All' },
  { value: 'feed', label: isPhone.value ? 'Feed' : 'Read the feed', n: ready.value && !noFeeds.value ? whole(feeds.value.length) : null },
  { value: 'queue', label: isPhone.value ? 'Queue' : 'Read a queue', n: ready.value ? whole(ofQueue.value.length) : null },
])
const list = computed(() => (show.value === 'feed' ? feeds.value : show.value === 'queue' ? ofQueue.value : all.value))
const cells = computed(() => list.value.map((r) => {
  const behind = behindOf(r)
  return {
    key: r.key, name: r.name, r, state: streamState(r), behind,
    reads: r.kind === 'feed' ? (!r.reads ? 'not described' : r.reads.queues?.length ? r.source : 'the feed') : r.source,
    named: r.kind === 'feed' ? !!r.reads?.queues?.length : true,
    writes: r.kind === 'feed' ? r.sinkText : r.sink,
    out: r.kind === 'feed' ? r.sink?.kind === 'queues' : !!r.sink,
  }
}))

// With no stream there is one card, which says why.
// no stream at all, whatever the namespace; `hidden`: some, none of them in it
const bare = computed(() => ready.value && !s.rows.value.length)
const hidden = computed(() => ready.value && s.rows.value.length > 0 && !all.value.length)

// ---- the header ----
const failed = computed(() => s.error.value && !all.value.length)
const answer = computed(() => {
  if (failed.value || (bare.value && s.off.value)) return false
  return ready.value ? streamsAnswer(all.value, noFeeds.value) || { text: s.refused.value ? 'None found' : 'None yet' } : null
})
const openNow = computed(() => all.value.reduce((n, r) => n + (r.windows || 0), 0))
const facts = computed(() => (bare.value ? [] : [
  { value: ready.value ? whole(all.value.length) : null, label: all.value.length === 1 ? 'stream' : 'streams' },
  ...(noList.value ? [] : [{ value: ready.value ? `${whole(openNow.value)}${all.value.some((r) => !r.exact) ? '+' : ''}` : null, label: 'open' }]),
]))

// ---- in every stream ----
const numbers = computed(() => {
  const ok = ready.value
  const v = (n) => (ok ? whole(n) : null)
  const f = (n) => (noFeeds.value ? '–' : v(n))
  const l = (n) => (noList.value ? '–' : v(n))
  const rows = all.value
  const bad = rows.filter((r) => r.needs).length
  const far = Math.max(0, ...rows.map((r) => behindOf(r) || 0))
  const kept = rows.reduce((n, r) => n + (r.snapshot?.bytes || 0), 0)
  return [
    [
      { label: 'Read the feed', value: f(feeds.value.length) },
      { label: 'Read a queue', value: v(ofQueue.value.length) },
      { label: 'Write to a queue', value: l(rows.filter((r) => (r.kind === 'feed' ? r.sink?.kind === 'queues' : r.sink)).length) },
    ],
    [
      { label: 'Need you', value: v(bad), needs: bad > 0 },
      { label: 'The furthest behind', value: ok ? (far >= 1 ? span(far) : 'none') : null },
      { label: 'In shards', value: f(feeds.value.filter((r) => r.shardCount > 1).length) },
    ],
    [
      { label: 'Past their end', value: l(rows.reduce((n, r) => n + (r.overdue || 0), 0)), note: noList.value ? '' : 'never closed' },
      { label: 'Partitions with state', value: l(ofQueue.value.reduce((n, r) => n + (r.state?.partitions || 0), 0)) },
      { label: 'State kept by feeds', value: noFeeds.value ? '–' : ok ? (kept ? bytes(kept) : 'none') : null },
    ],
  ]
})

// ---- the three cards under it ----
const hour = computed(() => streamsHour(all.value, os.series.value, os.buckets.value))
const series = computed(() => [{ id: 'in', label: 'a second in', points: hour.value.in }, { id: 'out', label: 'out', points: hour.value.out }])
const to = computed(() => Math.floor(nowMs.value / 30_000) * 30_000)
const mean = (pts) => { const last = pts.slice(-5).filter((p) => p[1] != null); return last.length ? last.reduce((n, p) => n + p[1], 0) / last.length : null }
const opened = computed(() => all.value.filter((r) => r.windows > 0).sort((a, b) => b.windows - a.windows))
const steadyOpen = makeSteady()
const bars = computed(() => (ready.value ? steadyOpen(opened.value, (r) => r.key) : opened.value))
const most = computed(() => Math.max(1, ...opened.value.map((r) => r.windows)))
const late = computed(() => all.value.filter((r) => r.overdue > 0))

// ---- the open one ----
const open = useOpen('name', () => cells.value.map((c) => c.key))
const picked = computed(() => all.value.find((r) => r.key === open.key.value) || null)
</script>

<template>
  <PageHead icon="streams" title="Streams" :answer="answer" :facts="facts" />

  <QBoard :shape="bare ? 'list' : 'charts'">
    <section class="card b-main sr-card" aria-labelledby="sr-title">
      <div class="card-h sr-h">
        <QIcon name="streams" /><h2 id="sr-title" class="t-title">Every stream</h2><span class="grow" />
        <QNsPick :scope="scope" />
        <QSeg v-if="!s.off.value && (!ready || all.length)" v-model="show" :options="shows" label="Show" />
      </div>
      <QState v-if="failed" title="The streams could not be read" failed :retry="s.refresh" :busy="s.loading.value">{{ s.error.value }}</QState>
      <QState v-else-if="bare && s.off.value" title="Streams are not on for this cluster">An operator turns them on in its quotas.</QState>
      <div v-else-if="!ready" class="list-s" aria-busy="true">
        <p v-if="!isPhone" class="lab sr"><span>Stream</span><span class="c-reads">Reads</span><span>State</span><span class="r">Behind</span><span class="r c-rate">In /s</span><span class="r c-rate">Out /s</span><span class="r">Open</span></p>
        <QSkelRows v-if="isPhone" :rows="9" line="small-row" :cols="['66%', { r: 40 }, '50%', { r: 40 }]" call="GET /streams/v1/queries" />
        <QSkelRows v-else :rows="isStacked ? 13 : 8" line="sr" :cols="['66%', { w: '56%', cls: 'c-reads' }, null, { r: 40 }, { r: 26, cls: 'c-rate' }, { r: 26, cls: 'c-rate' }, { r: 24 }]" call="GET /streams/v1/queries" />
      </div>
      <QState v-else-if="bare && s.refused.value" title="No stream was found">Your role can’t list the streams of a queue: that takes producer, consumer or admin. No consumer group here belongs to one, and nothing here reads the feed.</QState>
      <QState v-else-if="bare" title="There are no streams yet">A stream is a query that a runner keeps going over a queue, or over the feed of every queue: windows, sums, patterns and joins, written to other queues. It shows here once its runner registers it or first commits.</QState>
      <QState v-else-if="hidden" title="No stream in this namespace">
        None of the {{ whole(s.rows.value.length) }} streams reads or writes a queue of <span v-if="scope.ns.value" class="mono">{{ scope.ns.value }}</span><template v-else>the queues with no namespace</template>.
        <template #act><button class="btn second" type="button" @click="scope.pick('')">Show every namespace</button></template>
      </QState>
      <div v-else class="list-s scroll" :role="isPhone ? undefined : 'table'" aria-label="Streams" tabindex="-1">
        <template v-if="isPhone">
          <button v-for="c in cells" :key="c.key" class="line small-row" type="button" :data-key="c.key" :aria-current="open.is(c.key)" aria-haspopup="dialog" @click="open.toggle(c.key)">
            <QMid class="name" :text="c.name" /><span class="r ink2">{{ c.r.windows == null ? '' : `${short(c.r.windows)} open` }}</span>
            <span class="small-sub"><span v-if="c.state" class="state" :class="{ calm: !c.state.needs }"><QRing :grey="!c.state.needs" />{{ c.state.word }}</span><span class="ell ink3" :class="{ mono: c.named }">{{ c.reads }}</span></span><span class="r ink2">{{ c.behind >= 1 ? span(c.behind) : '' }}</span>
          </button>
        </template>
        <template v-else>
          <div class="lab sr" role="row">
            <span role="columnheader">Stream</span><span role="columnheader" class="c-reads">Reads</span><span role="columnheader">State</span><span role="columnheader" class="r">Behind</span>
            <span role="columnheader" class="r c-rate" title="What arrives in the queues it reads">In /s</span><span role="columnheader" class="r c-rate" title="What arrives in the queues it writes to">Out /s</span>
            <span role="columnheader" class="r" title="Windows, and what patterns, joins and gathers wait for">Open</span>
          </div>
          <div v-for="c in cells" :key="c.key" class="line click sr" role="row" :data-key="c.key" :aria-current="open.is(c.key)" @click="open.toggle(c.key)">
            <span role="rowheader"><button class="open" type="button" :aria-expanded="open.is(c.key)"><QMid :text="c.name" /></button></span>
            <span class="c-reads" role="cell" :title="c.writes ? `Writes to ${c.writes}` : undefined"><QMid v-if="c.named" class="name soft" :text="c.reads" /><span v-else class="ink3">{{ c.reads }}</span></span>
            <span role="cell"><span v-if="c.state" class="state" :class="{ calm: !c.state.needs }"><QRing :grey="!c.state.needs" />{{ c.state.word }}</span></span>
            <span class="r" role="cell" :class="c.behind >= 1 ? (c.state?.needs ? 'ink' : 'ink2') : 'ink3'">{{ c.behind >= 1 ? span(c.behind) : '–' }}</span>
            <span class="r c-rate" role="cell" :class="c.r.inS ? 'ink2' : 'ink3'">{{ rate(c.r.inS) }}</span>
            <span class="r c-rate" role="cell" :class="c.r.outS ? 'ink2' : 'ink3'">{{ c.out ? rate(c.r.outS) : '–' }}</span>
            <span class="r" role="cell" :class="c.r.windows ? 'ink2' : 'ink3'">{{ c.r.windows == null ? '–' : `${short(c.r.windows)}${c.r.exact ? '' : '+'}` }}</span>
          </div>
        </template>
        <p v-if="!cells.length" class="none">{{ show !== 'feed' ? 'None reads a queue.' : noFeeds ? 'Those that read the feed could not be read.' : 'None reads the feed.' }}</p>
      </div>
      <div v-if="ready && all.length && (s.error.value || s.absent.value || s.off.value || s.refused.value || s.feedError.value || !s.feedExact.value)" class="card-f">
        <span v-if="s.error.value" class="ink2"><QRing class="mark" />{{ s.listed.value ? 'The last read of the queues’ streams failed. This is how they were before.' : 'The streams of the queues could not be listed. These are found by their groups, without their windows.' }}</span>
        <span v-else-if="s.feedError.value" class="ink2"><QRing class="mark" />The feed streams could not be read: {{ s.feedError.value }}</span>
        <span v-else-if="s.absent.value">This broker does not list its streams: those of a queue are found by their groups, without their windows.</span>
        <span v-else-if="s.refused.value">Your role can’t list the streams of a queue: these are found by their groups, without their windows.</span>
        <span v-else-if="s.off.value">Streams of a queue are not on for this cluster. These read the feed.</span>
        <span v-else>Only the first 20,000 keys of the feed streams were read.</span>
      </div>
    </section>

    <template v-if="!bare">
    <section class="card b-side under" aria-labelledby="sr-all">
      <div class="card-h"><QIcon name="entities" /><h2 id="sr-all" class="t-title">In every stream</h2></div>
      <QNumbers :groups="numbers" halves />
    </section>

    <section class="card chart" aria-labelledby="sr-io">
      <div class="card-h"><QIcon name="workload" /><h2 id="sr-io" class="t-title">In and out</h2></div>
      <div class="card-b">
        <div class="figs">
          <QSkel v-if="!ready" :w="150" />
          <template v-else>
            <span class="fig" title="What arrives in the queues they read"><i /><b>{{ rate(mean(hour.in)) }}</b> a second in</span>
            <span class="fig s2" title="What arrives in the queues they write to"><i /><b>{{ rate(mean(hour.out)) }}</b> out</span>
          </template>
        </div>
        <QChart
          :series="ready ? series : []" :from="to - 3600000" :to="to" live :loading="!ready" :zoom="false" :format="rate" :axis="plainValue"
          label="Messages a second in what the streams read and in what they write to, last hour" :empty="all.length ? 'Nothing says what they read' : 'There are no streams'"
        />
      </div>
    </section>

    <section class="card chart" aria-labelledby="sr-open">
      <div class="card-h"><QIcon name="streams" /><h2 id="sr-open" class="t-title">Open in each</h2><span v-if="ready && !noList" class="count" title="Open in every stream now">{{ whole(openNow) }}{{ all.some((r) => !r.exact) ? '+' : '' }}</span><span class="grow" /><span class="meta">now</span></div>
      <div v-if="!ready" class="list-b" aria-busy="true"><QSkelRows :rows="isStacked ? 4 : 6" line="sr-b" bare :cols="['66%', { w: '100%' }, { r: 30 }]" /></div>
      <p v-else-if="!bars.length" class="none">{{ noList ? 'Nothing says what is open in them.' : 'Nothing is open now.' }}</p>
      <div v-else v-fit class="list-b">
        <button v-for="r in isStacked ? bars.slice(0, 6) : bars" :key="r.key" class="line bare sr-b" type="button" data-kind="b" @click="open.show(r.key)">
          <QMid class="name" :text="r.name" /><span class="level"><i :style="{ width: `${(r.windows / most) * 100}%` }" /></span><span class="r ink2">{{ short(r.windows) }}{{ r.exact ? '' : '+' }}</span>
        </button>
      </div>
    </section>

    <section class="card chart under low" aria-labelledby="sr-late">
      <div class="card-h"><QIcon name="clock" /><h2 id="sr-late" class="t-title">Past their end</h2><span v-if="late.length" class="count">{{ whole(late.length) }}</span></div>
      <p v-if="!ready" class="note"><QSkel w="90%" /><br><QSkel w="62%" /></p>
      <template v-else-if="late.length">
        <p class="note">Their windows ended more than {{ span(s.overdueAfterMs.value / 1000) }} ago and never closed, so their results were never sent.</p>
        <div v-fit class="list-b">
          <button v-for="r in late" :key="r.key" class="line bare two-rows sr-l" type="button" data-kind="l" @click="open.show(r.key)">
            <span class="two-l"><QMid class="name" :text="r.name" /><span class="sub"><QRing />{{ plural(r.overdue, 'window') }}</span></span><span class="r ink">{{ r.oldestOverdue ? ago(r.oldestOverdue) : '' }}</span>
          </button>
        </div>
      </template>
      <p v-else-if="noList" class="note">Not known: the streams of a queue can’t be listed here.</p>
      <p v-else class="note">{{ ofQueue.some((r) => r.state) ? 'None: every window closes on time.' : 'None. Only streams of a queue say when a window is late.' }}</p>
    </section>
    </template>

    <FeedDetail v-if="picked?.kind === 'feed'" :row="picked" @close="open.close()" />
    <StreamDetail v-else-if="picked" :row="picked" :overdue-ms="s.overdueAfterMs.value" :unlisted="unlisted" @close="open.close()" />
  </QBoard>
</template>

<style>
.sr-card { container: streams / inline-size; }
.sr-h { padding-right: 14px; }
.sr { grid-template-columns: minmax(0, 1.15fr) minmax(0, 1fr) 110px 70px 46px 46px 50px; }
.sr-b { grid-template-columns: minmax(0, 1fr) 24% 50px; column-gap: 14px; }
.sr-l { grid-template-columns: minmax(0, 1fr) auto; }
@container streams (max-width: 800px) {
  .sr { grid-template-columns: minmax(0, 1.2fr) minmax(0, 1fr) 106px 66px 50px; }
  .sr > .c-rate { display: none; }
}
@media (max-width: 719.98px) { .sr-h { flex-wrap: wrap; } .sr-h > .seg { flex: 1 0 100%; overflow: auto hidden; scrollbar-width: none; } .sr-h > .seg button { flex: 1 1 auto; text-align: center; } }
</style>
