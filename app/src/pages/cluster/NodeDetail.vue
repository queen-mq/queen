<script setup>
// One node: what needs you in it, who it is, its machine, what fills its
// disk, its log and its store, and what crossed its Raft port, by what it
// carries. All of it comes from the leader's view of the members. In a
// cluster with a catalog, what the catalog says of it too: its sub-cluster
// and its part there, whether it holds the catalog, its state and its zone;
// and a node of another sub-cluster, which the members do not list, is shown
// from its last report.
import { computed } from 'vue'
import QDetail from '@/ui/QDetail.vue'
import QMid from '@/ui/QMid.vue'
import QRing from '@/ui/QRing.vue'

const props = defineProps({
  node: { type: Object, default: null },   // clusterViews nodeDetail; null: not a node of this cluster
  name: { type: String, required: true },
  issues: { type: Array, default: () => [] },
  report: { type: Object, default: null }, // console/cluster/catalogRows.js nodeReport; null: no catalog, or it does not name the node
  scTo: { type: Function, default: null }, // a sub-cluster's place on its tab
})
const emit = defineEmits(['close'])
const n = computed(() => props.node)
const role = computed(() => n.value?.facts.find((f) => f.k === 'Role')?.v || '')
const says = computed(() => {
  const r = props.report
  if (!n.value && r) {
    if (r.needs) return [{ needs: true, text: `It is not reporting to the catalog. It is in sub-cluster ${r.sc}.` }]
    return [{ needs: false, text: `A ${r.role} of sub-cluster ${r.sc}${r.state ? `, ${r.state}` : ''}. Its own reading comes from its last report to the catalog.` }]
  }
  if (!n.value) return [{ needs: false, text: 'It is not a node of this cluster now.' }]
  if (n.value.unreachable) return [{ needs: true, text: `It does not answer${n.value.error ? `: ${n.value.error.replace(/\.$/, '')}` : ''}.` }]
  const mine = props.issues.filter((i) => i.name === props.name || i.nodes?.includes(props.name))
  if (mine.length) return mine.map((i) => ({ needs: true, text: i.why ? `${i.title}. ${i.why}` : `${i.title}.` }))
  if (r?.needs) return [{ needs: true, text: 'It is not reporting to the catalog.' }]
  return [{ needs: false, text: n.value.leader ? `It leads${/term ([\d,]+)/.exec(role.value) ? ` ${/term [\d,]+/.exec(role.value)[0]}` : ''}.` : `A ${role.value.replace(/ in term.*/, '').toLowerCase()} that keeps up.` }]
})
const facts = computed(() => (n.value?.facts || []).filter((f) => f.k !== 'Role'))
</script>

<template>
  <QDetail icon="cluster" :title="name" tall @close="emit('close')">
    <div class="d-scroll">
      <div class="d-b">
        <p v-for="s in says" :key="s.text" class="d-say"><QRing :grey="!s.needs" /><span>{{ s.text }}</span></p>
        <dl v-if="facts.length" class="dl"><template v-for="f in facts" :key="f.k"><dt>{{ f.k }}</dt><dd :class="{ mono: f.mono }"><QMid v-if="f.mono" :text="f.v" :end="14" /><template v-else>{{ f.v }}</template></dd></template></dl>
      </div>

      <div v-if="!n && report?.machine.length" class="d-blk">
        <p class="lab"><span>Machine, at its last report</span></p>
        <div v-for="[k, v] in report.machine" :key="k" class="line fact-row"><span class="ink3">{{ k }}</span><span class="fact-v"><span>{{ v }}</span></span></div>
      </div>

      <template v-if="n && !n.unreachable">
        <div v-if="n.machine.length" class="d-blk">
          <p class="lab"><span>Machine</span></p>
          <div v-for="m in n.machine" :key="m.k" class="line fact-row"><span class="ink3">{{ m.k }}</span><span class="fact-v"><span>{{ m.v }}</span><span v-if="m.sub" class="ink3">{{ m.sub }}</span></span></div>
        </div>

        <div v-if="n.disk" class="d-blk">
          <p class="lab fact-row"><span>Data disk</span><span class="r">{{ n.disk.line }}</span></p>
          <div v-for="p in n.disk.parts" :key="p.label" class="line nd-p"><span class="ink3">{{ p.label }}</span><span class="level" aria-hidden="true"><i :style="{ width: `${p.share * 100}%` }" /></span><span class="r">{{ p.size }}</span></div>
          <div v-if="n.disk.io" class="line fact-row"><span class="ink3">Last minute</span><span class="fact-v"><span>{{ n.disk.io }}</span></span></div>
          <p v-if="n.disk.gate" class="note nd-n"><QRing v-if="n.disk.gateTone" class="mark" />{{ n.disk.gate }}</p>
        </div>

        <div v-if="n.log.length" class="d-blk">
          <p class="lab"><span>Log and store</span></p>
          <div v-for="l in n.log" :key="l.k" class="line fact-row"><span class="ink3">{{ l.k }}</span><span class="fact-v"><span><QRing v-if="l.tone" class="mark" />{{ l.v }}</span><span v-if="l.sub" class="ink3">{{ l.sub }}</span></span></div>
        </div>

        <div v-if="n.channels.length" class="d-blk">
          <p class="lab nd-c"><span>Raft port, {{ n.window }}</span><span class="r">In</span><span class="r">Out</span></p>
          <div v-for="x in n.channels" :key="x.key" class="line nd-c" :title="x.note || undefined"><span :class="x.idle ? 'ink3' : 'ink2'">{{ x.label }}</span><span class="r" :class="x.idle ? 'ink3' : 'ink2'">{{ x.in }}</span><span class="r" :class="x.idle ? 'ink3' : 'ink2'">{{ x.out }}</span></div>
        </div>
      </template>
      <!-- what the catalog says of it, after what the members say (nothing of that moves) -->
      <div v-if="report" class="d-blk">
        <p class="lab nd-k"><span>In the cluster</span><RouterLink v-if="scTo && report.sc != null" class="link soft" :to="scTo(report.sc)">Its sub-cluster</RouterLink></p>
        <div v-for="[k, v] in report.facts" :key="k" class="line fact-row"><span class="ink3">{{ k }}</span><span class="fact-v"><span><QRing v-if="k === 'State' && report.needs" class="mark" />{{ v }}</span></span></div>
      </div>
      <p class="note nd-n nd-last">A node can’t be restarted, or the leadership moved, from here: the broker has no call for it.</p>
    </div>
  </QDetail>
</template>

<style>
.nd-p { grid-template-columns: 112px minmax(0, 1fr) 64px; column-gap: 12px; }
.nd-c { grid-template-columns: minmax(0, 1fr) 84px 84px; column-gap: 12px; }
.nd-n { padding-top: 8px; color: var(--ink3); }
.nd-last { border-top: 1px solid var(--line); padding-top: 12px; }
.nd-k { grid-template-columns: minmax(0, 1fr) auto; }
</style>
