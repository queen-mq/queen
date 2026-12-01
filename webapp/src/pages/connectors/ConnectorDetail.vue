<script setup>
// One connector: how it is, and its error when it has one; where it connects
// and what it moves; its work, as the node that runs it counts it; and its
// document as stored, without the password. Its actions are in the menu.
import { computed, ref } from 'vue'
import { storedDoc } from '@/console/connectors/connectorDraft'
import QDetail from '@/ui/QDetail.vue'
import QIcon from '@/ui/QIcon.vue'
import QJson from '@/ui/QJson.vue'
import QMenu from '@/ui/QMenu.vue'
import QMid from '@/ui/QMid.vue'
import QRing from '@/ui/QRing.vue'
import { copyText } from '@/ui/copy'

const props = defineProps({
  name: { type: String, required: true },
  detail: { type: Object, default: null },   // connectorsView detailOf; null: there is none
  raw: { type: Object, default: null },
})
const emit = defineEmits(['close', 'act'])
const d = computed(() => props.detail)
const doc = computed(() => storedDoc(props.raw))
const source = computed(() => props.raw?.kind !== 'sink')
const enabled = computed(() => props.raw?.enabled !== false)
const queue = (q) => `/queues/${encodeURIComponent(q)}`

const retry = computed(() => {
  const ms = d.value?.retryIn
  return ms == null ? '' : ms < 1000 ? 'It tries again in a moment.' : `It tries again in ${Math.round(ms / 1000)} s.`
})
const sentence = (s) => `${s.charAt(0).toUpperCase()}${s.slice(1)}${/[.!?]$/.test(s) ? '' : '.'}`
const says = computed(() => {
  const r = d.value.row
  if (d.value.error) return { needs: true, text: sentence(d.value.error.message || d.value.error.code || 'It stopped with an error') }
  return { needs: !!r.tone, text: r.title || `${r.word}.` }
})
const facts = computed(() => d.value.facts.filter((f) => f.k !== 'Kind'))
const menu = ref(false)
function act(what) { menu.value = false; emit('act', what) }
</script>

<template>
  <QDetail icon="connectors" :title="name" tall :expand="!!doc" @close="emit('close')">
    <template #default>
      <div v-if="!d" class="d-b"><p class="d-say"><QRing grey /><span>There is no connector called this.</span></p></div>
      <div v-else class="d-cols">
        <div class="d-l">
          <div class="d-b">
            <p class="d-say"><QRing :grey="!says.needs" /><span>{{ says.text }}</span></p>
            <p v-if="d.error?.code" class="d-why"><span class="mono code-in">{{ d.error.code }}</span>. {{ retry }}</p>
            <dl class="dl">
              <dt>Kind</dt><dd>{{ d.row.engine }} {{ d.row.kind.toLowerCase() }}</dd>
              <template v-for="f in facts" :key="f.k"><dt>{{ f.k }}</dt><dd :class="{ mono: f.mono }">{{ f.v }}</dd></template>
            </dl>
          </div>
          <div class="d-blk">
            <p class="lab"><span>{{ source ? 'Tables into queues' : 'Queue into table' }}<span v-if="d.flows.length > 1" class="n">{{ d.flows.length }}</span></span></p>
            <div v-for="(f, i) in d.flows" :key="i" class="line cd-f">
              <QMid v-if="source" class="mono" :text="f.from" /><RouterLink v-else class="in" :to="queue(f.from)"><QMid class="mono" :text="f.from" /></RouterLink>
              <QIcon name="to" sm class="ink3" />
              <RouterLink v-if="source" class="in" :to="queue(f.to)"><QMid class="mono" :text="f.to" /></RouterLink><QMid v-else class="mono" :text="f.to" />
            </div>
          </div>
          <div v-if="d.work.length" class="d-blk">
            <p class="lab"><span>Its work</span></p>
            <div v-for="f in d.work" :key="f.k" class="line fact-row"><span class="ink3">{{ f.k }}</span><span class="fact-v"><span :class="{ mono: f.mono }">{{ f.v }}</span><span v-if="f.sub" class="ink3">{{ f.sub }}</span></span></div>
          </div>
        </div>
        <div class="d-pay">
          <p class="d-pay-h"><span>Its document, without the password</span><span class="grow" /><button class="link" type="button" @click="copyText(JSON.stringify(doc, null, 2), 'Copied the document')"><QIcon name="copy" sm />Copy</button></p>
          <QJson :value="doc" label="Its document" />
        </div>
      </div>
    </template>
    <template v-if="d" #foot>
      <button class="btn second" type="button" @click="act(enabled ? 'off' : 'on')">{{ enabled ? 'Turn it off…' : 'Turn it on…' }}</button>
      <span class="grow" />
      <QMenu v-model:open="menu" side="top-end" label="More for this connector" :width="220">
        <template #trigger="{ toggle, attrs }"><button class="btn quiet" type="button" v-bind="attrs" @click="toggle">More<QIcon name="up" sm /></button></template>
        <button v-if="source" class="mi" type="button" role="menuitem" @click="act('copy')">Copy its tables again…</button>
        <button class="mi" type="button" role="menuitem" @click="act('delete')">Delete…</button>
      </QMenu>
    </template>
  </QDetail>
</template>

<style>
.cd-f { display: flex; align-items: center; gap: 9px; }
.cd-f > * { flex: 0 1 auto; min-width: 0; }
.cd-f > .ico { flex: none; }
</style>
