<script setup>
// What needs you in the rows of Workload, the worst first, then what is only
// worth a look. Each opens the place that shows it.
import { computed } from 'vue'
import { parts } from '@/console/workload/workloadViews'
import QIcon from '@/ui/QIcon.vue'
import QRing from '@/ui/QRing.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import { useHold } from '@/ui/hold'

const props = defineProps({
  w: { type: Object, required: true },
  open: { type: Object, required: true },
  call: { type: String, required: true },
})
const queue = (name) => `/queues/${encodeURIComponent(name)}`
function wayTo(f) {
  if (f.kind === 'behind') return { to: { path: queue(f.queue), query: { tab: 'groups', group: f.group } } }
  if (f.dlq) return { to: { path: '/queues', query: { view: 'dlq', queue: f.dlq } } }
  if (!f.row) return {}
  return f.row.level === 'queue' ? { key: `q:${f.key}` } : { key: `g:${f.key}` }
}
const all = computed(() => {
  const { needs, notes } = props.w.found.value
  const one = (f, red) => ({ id: `${f.kind}:${f.key}:${f.queue || ''}:${f.group || ''}`, needs: red, words: parts(f.text), more: parts(f.evidence), ...wayTo(f) })
  return [...needs.map((f) => one(f, true)), ...notes.map((f) => one(f, false))]
})
const { shown, on } = useHold(all)
</script>

<template>
  <div v-if="!w.payload.value || !w.known.value" class="list-s" aria-busy="true"><QSkelRows :rows="6" line="wlk" :cols="[{ c: 11 }, '84%', null]" :call="call" /></div>
  <p v-else-if="!all.length" class="none">Nothing here needs you, and nothing is worth a look.</p>
  <div v-else class="list-s scroll" :class="{ dim: w.stale.value }" tabindex="-1" v-bind="on">
    <component
      :is="f.to ? 'RouterLink' : f.key ? 'button' : 'div'" v-for="(f, i) in shown" :key="f.id" class="line wlk" :class="{ first: !i }"
      :to="f.to" :type="f.key ? 'button' : undefined" @click="f.key && open.show(f.key)"
    >
      <QRing :grey="!f.needs" />
      <span class="wlk-w">
        <span :class="f.needs ? 'ink' : 'ink2'"><span v-for="(p, k) in f.words" :key="k" :class="{ mono: p.mono }">{{ p.t }}</span></span>
        <span v-if="f.more.length" class="ink3"><span v-for="(p, k) in f.more" :key="k" :class="{ mono: p.mono }">{{ p.t }}</span></span>
      </span>
      <QIcon v-if="f.to || f.key" name="right" sm class="ink3" />
    </component>
  </div>
</template>

<style>
.line.wlk { grid-template-columns: 11px minmax(0, 1fr) 14px; column-gap: 12px; align-items: start; min-height: 46px; padding: 10px 0 11px; }
.line.wlk > .ring { margin-top: 4px; }
.line.wlk > .ico { margin-top: 3px; }
.wlk-w { display: grid; gap: 1px; line-height: 20px; overflow-wrap: anywhere; }
.wlk-w .mono { font-size: inherit; }
</style>
