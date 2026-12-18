<script setup>
// One sub-cluster: what it says (a leader, or none; joining; one node), its
// nodes with their part, term and lag (a name opens it on the Nodes tab), its
// last hour, what it holds, the namespaces it owns (each opens the Namespaces
// tab on it), the old messages it holds for namespaces that moved away, and,
// for an operator, Retire when it owns nothing.
import { computed, onMounted, watch } from 'vue'
import { historyCharts, subClusterDetail } from '@/console/cluster/catalogRows'
import { rate } from '@/console/words'
import QChart from '@/ui/QChart.vue'
import QDetail from '@/ui/QDetail.vue'
import QMid from '@/ui/QMid.vue'
import QRing from '@/ui/QRing.vue'
import { plainValue } from '@/ui/chartMath'
import { bytes, whole } from '@/ui/numbers'

const props = defineProps({
  c: { type: Object, required: true },         // catalog.js readCluster
  id: { type: Number, required: true },
  canAct: { type: Boolean, default: false },
  history: { type: Object, default: null },    // GET /api/v1/cluster/history
  historyError: { type: String, default: '' },
  now: { type: Number, default: () => Date.now() },
  tabTo: { type: Function, required: true },
})
const emit = defineEmits(['close', 'retire', 'read-history'])
const d = computed(() => subClusterDetail(props.c, props.id, { now: props.now }))
const charts = computed(() => historyCharts(props.history, props.id))
// the last hour, read once it opens and once a minute after (the page asks; a read every refresh would be too much)
onMounted(() => emit('read-history'))
watch(() => Math.floor(props.now / 60_000), () => emit('read-history'))
const span = computed(() => {
  const h = props.history
  const from = Date.parse(h?.from || '')
  const to = Date.parse(h?.to || '')
  return Number.isFinite(from) && Number.isFinite(to) ? { from, to } : { from: props.now - 3_600_000, to: props.now }
})
const cores = (v) => `${v == null ? '–' : String(parseFloat(Number(v).toFixed(1)))} cores`
const nsTo = (x) => props.tabTo('namespaces', { namespace: x.name || '-', ...(x.tenant ? { tenant: x.tenant } : {}) })
const nodeTo = (name) => props.tabTo('nodes', { node: name })
</script>

<template>
  <QDetail icon="cluster" :title="d ? d.title : `Sub-cluster ${id}`" words tall @close="emit('close')">
    <div v-if="!d" class="d-b"><p class="d-say"><QRing grey /><span>It is not a sub-cluster of this cluster now.</span></p></div>
    <div v-else class="d-scroll">
      <div class="d-b">
        <p v-for="s in d.says" :key="s.text" class="d-say"><QRing :grey="!s.needs" /><span>{{ s.text }}</span></p>
        <dl class="dl"><template v-for="[k, v] in d.facts" :key="k"><dt>{{ k }}</dt><dd>{{ v }}</dd></template></dl>
      </div>

      <div class="d-blk">
        <p class="lab sbd-n"><span>Its nodes</span><span class="r">State</span></p>
        <RouterLink v-for="n in d.nodes" :key="n.key" class="line sbd-n" :to="nodeTo(n.name)" :title="`Open ${n.name} on the Nodes tab`">
          <QMid class="name" :text="n.name" />
          <span class="r" :class="n.needs ? 'ink' : 'ink3'"><QRing v-if="n.needs" class="mark" />{{ n.state || 'up' }}</span>
          <span class="sbd-w ink3">{{ n.line }}</span>
        </RouterLink>
      </div>

      <div class="d-blk chart-in">
        <p class="lab"><span>In and acked a second, last hour</span></p>
        <div class="figs">
          <template v-if="charts && !charts.none && charts.has">
            <span class="fig"><i /><b>{{ rate(charts.nowIn) }}</b> in</span>
            <span class="fig s2"><i /><b>{{ rate(charts.nowAck) }}</b> acked</span>
          </template>
          <span v-else-if="historyError && !history" class="ink3">{{ historyError }}</span>
        </div>
        <QChart
          :series="charts && !charts.none ? charts.traffic : []" :from="span.from" :to="span.to" live :loading="!history && !historyError" :format="rate" :axis="plainValue" :zoom="false"
          :label="`${d.title}: messages in and acked a second, last hour`" :empty="historyError ? 'Its last hour could not be read.' : 'Nothing reported in this hour.'"
        />
      </div>

      <div class="d-blk chart-in">
        <p class="lab"><span>Its busiest node, cores used</span></p>
        <div class="figs"><span v-if="charts && !charts.none && charts.hasCores" class="fig"><i /><b>{{ cores(charts.nowCores) }}</b> now</span></div>
        <QChart
          :series="charts && !charts.none ? charts.cores : []" :from="span.from" :to="span.to" live :loading="!history && !historyError" :format="cores" :axis="plainValue" :min="1" :zoom="false"
          :label="`${d.title}: cores its busiest node used, last hour`" :empty="historyError ? 'Its last hour could not be read.' : 'Nothing reported in this hour.'"
        />
      </div>

      <div class="d-blk">
        <p class="lab"><span>What it holds</span></p>
        <div v-for="[k, v] in d.holds" :key="k" class="line fact-row"><span class="ink3">{{ k }}</span><span class="fact-v"><span>{{ v }}</span></span></div>
      </div>

      <div class="d-blk">
        <p class="lab sbd-ns"><span>Its namespaces<span v-if="d.namespaces.length" class="n">{{ whole(d.namespaces.length + d.more) }}</span></span><span class="r">In /s</span><span class="r">Stored</span></p>
        <p v-if="!d.namespaces.length" class="none">{{ d.more ? `It owns ${whole(d.more)}, none among those the answer names.` : 'It owns none.' }}</p>
        <RouterLink v-for="x in d.namespaces" :key="x.key" class="line sbd-ns" :to="nsTo(x)" :title="`Open ${x.label} on the Namespaces tab`">
          <span class="name" :class="{ words: x.words }">{{ x.label }}<span v-if="x.tenant" class="tag sbd-t"> {{ x.tenant }}</span></span>
          <span class="r" :class="x.push ? 'ink2' : 'ink3'">{{ x.push == null ? '–' : rate(x.push) }}</span>
          <span class="r" :class="x.stored ? 'ink2' : 'ink3'">{{ bytes(x.stored) }}</span>
        </RouterLink>
        <p v-if="d.namespaces.length && d.more" class="note sbd-more">and {{ whole(d.more) }} more the answer does not name</p>
      </div>

      <div v-if="d.history.length" class="d-blk">
        <p class="lab sbd-ns"><span>Old messages it still holds</span><span /><span class="r">Size</span></p>
        <div v-for="h in d.history" :key="h.key" class="line sbd-ns"><span class="name soft" :class="{ words: h.words }">{{ h.label }}</span><span /><span class="r ink2">{{ bytes(h.bytes) }}</span></div>
        <p class="note sbd-more">These namespaces moved away; their old messages are read here until retention lets them go.</p>
      </div>
    </div>

    <template v-if="d && canAct && d.retire.can" #foot>
      <span class="ell ink3 sbd-f" :title="d.retire.note || 'It owns nothing: once retired, its nodes can be deleted'">{{ d.retire.note || 'It owns nothing.' }}</span>
      <span class="grow" />
      <button class="btn second danger" type="button" aria-haspopup="dialog" @click="emit('retire')"><QRing />Retire…</button>
    </template>
  </QDetail>
</template>

<style>
/* a node: its name and its state, then what it is in one line under both */
.sbd-n { grid-template-columns: minmax(0, 1fr) auto; column-gap: 12px; }
.line.sbd-n { min-height: 48px; padding: 6px 0; row-gap: 1px; align-content: center; }
.sbd-w { grid-column: 1 / -1; font-size: var(--t-label); line-height: 17px; overflow-wrap: anywhere; }
.sbd-ns { grid-template-columns: minmax(0, 1fr) 64px 64px; column-gap: 12px; }
.sbd-t { margin-left: 6px; }
.sbd-more { padding-top: 6px; color: var(--ink3); }
.sbd-f { font-size: var(--t-sec); }
</style>
