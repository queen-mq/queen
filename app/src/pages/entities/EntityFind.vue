<script setup>
// The entities there are, the last traced first, as the body of a card. One
// that is not listed opens by its exact name. The list stands still while you
// are on it.
import { computed, ref } from 'vue'
import { roughly } from '@/console/deadletters/dlCauses'
import { nowMs } from '@/console/useWindow'
import { fullTime } from '@/console/when'
import QFind from '@/ui/QFind.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QMore from '@/ui/QMore.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QState from '@/ui/QState.vue'
import { useHold } from '@/ui/hold'
import { plural, short, whole } from '@/ui/numbers'
import { useMore } from '@/ui/rows'
import { useRouter } from 'vue-router'

const props = defineProps({
  e: { type: Object, required: true },        // useEntities()
  name: { type: String, default: '' },        // the open one
  to: { type: Function, required: true },
  rows: { type: Number, default: 12 },        // of the skeleton
})
const router = useRouter()
const find = ref('')
const all = computed(() => props.e.names.value?.rows || [])
const { shown: still, on: hold } = useHold(all)
const list = computed(() => {
  const t = find.value.trim().toLowerCase()
  return t ? still.value.filter((r) => r.name.toLowerCase().includes(t)) : still.value
})
const more = useMore(list, () => find.value, { wide: 200 })
const exact = computed(() => { const t = find.value.trim(); return t && !all.value.some((r) => r.name === t) ? t : '' })
function enter() {
  const t = find.value.trim()
  const hit = exact.value || (all.value.some((r) => r.name === t) ? t : '') || list.value[0]?.name
  if (hit) router.push(props.to(hit))
}
const total = computed(() => props.e.names.value?.total ?? 0)
const cut = computed(() => total.value > all.value.length)
const ago = (ms) => { const s = (nowMs.value - ms) / 1000; return s < 60 ? 'now' : roughly(s) }
</script>

<template>
  <div class="fbar"><QFind v-model="find" label="Find an entity by its name" placeholder="A name, or paste an id" slash @enter="enter" /></div>
  <p class="lab en-n"><span>The last traced<template v-if="e.names.value?.total != null">, of {{ whole(e.names.value.total) }}</template></span><span class="r">Events</span><span class="r">Last</span></p>
  <QState v-if="e.namesError.value && !e.names.value" title="They could not be read" failed :retry="e.loadNames">{{ e.namesError.value }}</QState>
  <div v-else-if="!e.names.value" class="list-s" aria-busy="true"><QSkelRows :rows="rows" line="en-n" bare :cols="['72%', { r: 22 }, { r: 30 }]" call="GET /api/v1/traces/names" /></div>
  <div v-else class="list-s scroll" tabindex="-1" v-bind="hold">
    <RouterLink v-if="exact" class="line bare en-n" :to="to(exact)"><span class="ell">Open <span class="mono">{{ exact }}</span></span><span /><QIcon name="right" sm class="en-go" /></RouterLink>
    <RouterLink v-for="r in more.shown.value" :key="r.name" class="line bare en-n" :to="to(r.name)" :aria-current="r.name === name ? 'true' : undefined">
      <QMid class="name" :text="r.name" /><span class="r ink2">{{ short(r.events) }}</span><span class="r ink3" :title="fullTime(r.last)">{{ r.last ? ago(r.last) : '–' }}</span>
    </RouterLink>
    <p v-if="!list.length && !exact" class="none">Nothing is traced by name yet.</p>
    <p v-else-if="!list.length" class="none">None of {{ cut ? `the ${whole(all.length)} read` : 'them' }} has “{{ find.trim() }}” in its name.</p>
    <QMore :more="more" noun="entities" />
  </div>
  <div v-if="e.names.value && total" class="card-f"><span :title="cut ? 'The broker lists them by name' : undefined">{{ cut ? `The first ${whole(all.length)} by name, of ${whole(total)}` : plural(total, 'entity', 'entities') }}</span></div>
</template>

<style>
.en-n { grid-template-columns: minmax(0, 1fr) 52px 52px; column-gap: 12px; }
.en-go { justify-self: end; color: var(--ink3); }
</style>
