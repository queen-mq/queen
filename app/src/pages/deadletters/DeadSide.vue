<script setup>
// Beside the causes: how many arrive, by minute over the last hour, and the
// newest. The newest hold still: what comes is counted, and shown when asked.
import { computed, ref, watch } from 'vue'
import { isStacked } from '@/frame/useLayout'
import { MINUTES } from '@/console/deadletters/dlGroups'
import { nowMs } from '@/console/useWindow'
import { secondTime } from '@/console/when'
import { rate } from '@/console/words'
import QChart from '@/ui/QChart.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QSkel from '@/ui/QSkel.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import { plainValue } from '@/ui/chartMath'
import { vFit } from '@/ui/fit'
import { whole } from '@/ui/numbers'

const props = defineProps({ x: { type: Object, required: true } })   // useDead()
const x = props.x
const d = x.d

// ---- arriving ----
const known = computed(() => d.ready.value && d.hour.value.known)
const to = computed(() => Math.floor(nowMs.value / 30_000) * 30_000)
const from = computed(() => to.value - MINUTES * 60_000)
const series = computed(() => [{ id: 'dead', label: 'a minute', points: d.hour.value.counts.map((v, i) => [from.value + (i + 0.5) * 60_000, v]) }])
// The last five whole minutes: the one that is not over yet says too little.
const perMinute = computed(() => d.hour.value.counts.slice(-6, -1).reduce((a, b) => a + b, 0) / 5)

// ---- the newest ----
const all = ref(false)
const out = ref({})
watch(x.focus, () => { all.value = false })
const rows = computed(() => (all.value ? d.newest.value : d.newest.value.slice(0, isStacked.value ? 6 : 20)).map((r) => ({
  key: `d${r.key}`, at: secondTime(r.at),
  id: r.raw.transactionId || '', queue: r.raw.queue || '', part: r.raw.partition || '',
})))
const total = computed(() => Math.max(d.newestTotal.value || 0, d.newest.value.length))
const left = computed(() => (all.value ? 0 : total.value - rows.value.length + (out.value.n || 0)))
const canMore = computed(() => all.value && d.newest.value.length + d.newer.value < total.value)
</script>

<template>
  <div class="b-side top">
    <section class="card chart under" aria-labelledby="dl-arr">
      <div class="card-h"><QIcon name="workload" /><h2 id="dl-arr" class="t-title">Arriving</h2></div>
      <div class="card-b">
        <div class="figs">
          <QSkel v-if="!known" :w="170" />
          <template v-else>
            <span class="fig"><i /><b>{{ rate(perMinute) }}</b> a minute now</span>
            <span><b class="ink2">{{ whole(d.hour.value.n) }}</b>{{ d.hour.value.more ? ' or more' : '' }} in the last hour</span>
          </template>
        </div>
        <QChart
          class="fixed" :height="158" :series="known ? series : []" :from="from" :to="to" live :loading="!known" :min="3" :zoom="false"
          :format="(v) => whole(v)" :axis="plainValue" label="Dead letters a minute, last hour" empty="None in the last hour"
        />
      </div>
    </section>

    <section class="card under" aria-labelledby="dl-new">
      <div class="card-h"><QIcon name="clock" /><h2 id="dl-new" class="t-title">Newest</h2></div>
      <p class="lab dl-n"><span>Failed at</span><span>{{ x.focus.value ? 'Message, and its partition' : 'Message, and its queue' }}</span></p>
      <p v-if="d.newestError.value && !d.newest.value.length" class="none" role="alert">They could not be read: {{ d.newestError.value }}</p>
      <div v-else-if="!d.newestRead.value" class="list-b" aria-busy="true"><QSkelRows :rows="isStacked ? 5 : 8" line="dl-n two-rows" bare :cols="[56, '72%']" call="GET /api/v1/dlq" /></div>
      <p v-else-if="!rows.length" class="none">There are none.</p>
      <div v-else :key="String(all)" v-fit="(o) => { out = o }" :class="all && !isStacked ? 'list-s scroll' : 'list-b'">
        <button
          v-for="r in rows" :key="r.key" class="line bare two-rows dl-n" type="button" data-kind="n" :data-key="r.key" :aria-current="x.open.is(r.key)"
          @click="x.open.toggle(r.key)"
        >
          <span class="ink2 num">{{ r.at }}</span>
          <span class="two-l"><QMid class="name" :text="r.id" /><span class="sub"><QMid class="mono dl-nq" :text="x.focus.value ? r.part : r.queue" /></span></span>
        </button>
        <p v-if="canMore" class="dl-more"><button class="btn second" type="button" :disabled="d.loadingMore.value" @click="d.moreNewest()">{{ d.loadingMore.value ? 'Reading…' : 'Show 20 more' }}</button><span>{{ whole(total - d.newest.value.length) }} not shown</span></p>
      </div>
      <div v-if="left > 0 || d.newer.value" class="card-f">
        <button v-if="d.newer.value" class="link" type="button" role="status" @click="d.showNewer()">{{ whole(d.newer.value) }} newer: show {{ d.newer.value === 1 ? 'it' : 'them' }}</button>
        <span class="grow" />
        <button v-if="left > 0" class="link" type="button" @click="all = true">{{ whole(left) }} more <QIcon name="right" sm /></button>
      </div>
    </section>
  </div>
</template>

<style>
.dl-n { grid-template-columns: 66px minmax(0, 1fr); }
.dl-nq { font-size: inherit; }
.list-s > .line.dl-n { min-height: 50px; }
.dl-more { display: flex; align-items: center; gap: 14px; margin: 0 var(--pad); padding: 12px 0; font-size: var(--t-sec); color: var(--ink3); }
</style>
