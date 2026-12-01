<script setup>
// One ephemeral queue: its partitions and groups on the node that answered,
// what it drops and by which rule, what survives what, and its two writes,
// reset and delete, each with what it loses and its call before it runs.
import { computed, ref, shallowRef, watch } from 'vue'
import { ephemeral as ephemeralApi } from '@/api'
import client from '@/api/client'
import { describeApiError } from '@/api/errors'
import { isQueueGone, partitionRows } from '@/composables/useEphemeralSide'
import { useAutoRefresh } from '@/composables/useRefresh'
import { SEV_WARN, lossSeverity } from '@/composables/useSeverity'
import { toast } from '@/console/toasts'
import {
  callText, deleteAnswer, deleteRequest, groupRows, heldWords, lossRows, optionsOf, resetAnswer, resetRequest, size, survival,
} from '@/console/queues/ephemeralView'
import { useFrame } from '@/frame/useFrame'
import { currentEpoch } from '@/stores/identity'
import QApi from '@/ui/QApi.vue'
import QDetail from '@/ui/QDetail.vue'
import QDialog from '@/ui/QDialog.vue'
import QMid from '@/ui/QMid.vue'
import QRing from '@/ui/QRing.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import { whole } from '@/ui/numbers'

const props = defineProps({
  name: { type: String, required: true },
  row: { type: Object, default: null },   // its row in the list, or null
})
const emit = defineEmits(['close', 'changed', 'deleted'])
const frame = useFrame()
const where = computed(() => frame.cluster.value.name)

// ---- the reads: its counts on every tick, its rules once ----
const depth = shallowRef(null)     // { name, data }
const options = shallowRef(null)   // { name, data }
const failed = ref('')
const gone = ref(false)
const asking = ref(null)           // 'reset' | 'delete'
let seq = 0
async function load(withOptions = false) {
  const n = props.name
  const my = ++seq
  const at = currentEpoch()
  try {
    const r = await ephemeralApi.depth(n, { probe: true, quiet: true })
    if (my !== seq || at !== currentEpoch()) return
    depth.value = { name: n, data: r.data }
    failed.value = ''
    gone.value = false
  } catch (e) {
    if (my !== seq || at !== currentEpoch()) return
    if (isQueueGone(e)) { depth.value = null; gone.value = true; failed.value = '' } else failed.value = describeApiError(e)
  }
  if (!withOptions) return
  try {
    const l = await ephemeralApi.queues({ probe: true, quiet: true })
    if (n === props.name && at === currentEpoch()) options.value = { name: n, data: optionsOf(l.data, n) }
  } catch { /* its rules stay unsaid; the counts are the list's */ }
}
watch(() => props.name, () => {
  depth.value = null; options.value = null; failed.value = ''; gone.value = false; asking.value = null
  load(true)
}, { immediate: true })
useAutoRefresh(() => load(false))

const d = computed(() => (depth.value?.name === props.name ? depth.value.data : null))
const missing = computed(() => gone.value && !d.value)
const declared = computed(() => props.row?.declared ?? { declared: true, implicit: false }[d.value?.tier] ?? null)
const parts = computed(() => (d.value ? partitionRows(d.value) || [] : null))
const groups = computed(() => (d.value ? groupRows(d.value) || [] : null))
const needs = (g) => lossSeverity({ dropped: g.skipped }) === SEV_WARN
const loss = computed(() => lossRows(props.row?.drops || {}, options.value?.name === props.name ? options.value.data : null))
const lasts = computed(() => survival(declared.value))
const fewer = computed(() => groups.value && props.row?.groupCount != null && props.row.groupCount !== groups.value.length)

// ---- reset and delete: any role that can push or consume ----
const canWrite = computed(() => frame.can('produce') || frame.can('consume'))
const req = computed(() => (asking.value === 'reset' ? resetRequest(props.name) : asking.value === 'delete' ? deleteRequest(props.name) : null))
const held = computed(() => heldWords(props.row?.depth ?? d.value?.pending))
const busy = ref(false)
const bad = ref('')
watch(asking, (v) => { if (v) bad.value = '' })
async function run() {
  const r = req.value
  const kind = asking.value
  if (!r || busy.value) return
  busy.value = true
  bad.value = ''
  try {
    // The request the dialog shows is the one that is sent.
    const m = r.method.toLowerCase()
    const res = r.body === undefined ? await client[m](r.path, { quiet: true }) : await client[m](r.path, r.body, { quiet: true })
    asking.value = null
    if (kind === 'reset') {
      toast(`${props.name} is empty`, resetAnswer(res.data))
      emit('changed')
      load(false)
    } else {
      toast(`${props.name} is deleted`, deleteAnswer(res.data))
      emit('deleted')
    }
  } catch (e) {
    bad.value = describeApiError(e)
  } finally { busy.value = false }
}
</script>

<template>
  <QDetail icon="queues" :title="name" tall @close="emit('close')">
    <div class="d-scroll">
      <div v-if="missing" class="d-b"><p class="d-say"><span>The node that answered has no ephemeral queue with this name. It was deleted, or removed once it was empty and idle.</span></p></div>
      <template v-else>
        <div class="d-b">
          <p class="d-say"><span>{{ declared === true ? 'Declared: its options are kept, its messages are not.' : declared === false ? 'Made by the first push or read that named it. Once empty and idle it goes.' : 'In memory only.' }}</span></p>
          <p v-if="failed" class="d-why" role="alert">The last read failed: {{ failed }}</p>
          <p class="d-api"><QApi :call="`GET /api/v1/ephemeral/queues/${encodeURIComponent(name)}/depth`" /></p>
        </div>

        <div class="d-blk">
          <p class="lab ep-3"><span>Partitions here<span v-if="parts" class="n">{{ whole(parts.length) }}</span></span><span class="r">Waiting</span><span class="r">In memory</span></p>
          <QSkelRows v-if="!parts && !failed" :rows="2" line="ep-3" :cols="['60%', { r: 24 }, { r: 40 }]" />
          <p v-else-if="parts && !parts.length" class="none">The node that answered holds none of them now.</p>
          <div v-for="p in parts || []" :key="p.name" class="line ep-3">
            <QMid class="name soft" :text="p.name" /><span class="r" :class="p.depth ? 'ink2' : 'ink3'">{{ whole(p.depth) }}</span><span class="r" :class="p.bytes ? 'ink2' : 'ink3'">{{ size(p.bytes) }}</span>
          </div>
        </div>

        <div class="d-blk">
          <p class="lab ep-3"><span>Consumer groups<span v-if="groups" class="n">{{ whole(groups.length) }}</span></span><span class="r">Not read</span><span class="r" title="Dropped before the group read them, by the rules below">Skipped</span></p>
          <QSkelRows v-if="!groups && !failed" :rows="2" line="ep-3" :cols="['60%', { r: 24 }, { r: 24 }]" />
          <p v-else-if="groups && !groups.length" class="none">No group has read from the partitions here.</p>
          <div v-for="g in groups || []" :key="g.name" class="line ep-3">
            <QMid class="name soft" :class="{ words: g.label !== g.name }" :text="g.label" />
            <span class="r" :class="g.pending ? 'ink2' : 'ink3'">{{ whole(g.pending) }}</span>
            <span class="r" :class="needs(g) ? 'ink' : g.skipped ? 'ink2' : 'ink3'"><QRing v-if="needs(g)" class="mark" />{{ whole(g.skipped) }}</span>
          </div>
          <p v-if="fewer" class="none ep-fewer">The list counts every group that ever read it. Only those with a place on the node that answered show here.</p>
        </div>

        <div class="d-blk">
          <p class="lab ep-2"><span>What it drops</span><span class="r">So far</span></p>
          <div v-for="l in loss" :key="l.key" class="line ep-2 ep-words"><span>{{ l.label }}<span v-if="l.rule" class="sub">{{ l.rule }}</span></span><span class="r" :class="l.n ? 'ink2' : 'ink3'">{{ whole(l.n) }}</span></div>
        </div>

        <div class="d-blk">
          <p class="lab ep-2"><span>What happens to its messages</span><span /></p>
          <div v-for="s in lasts" :key="s.when" class="line ep-2 ep-words"><span>{{ s.when }}<span class="sub">{{ s.why }}</span></span><span class="r" :class="s.kept ? 'strong' : 'ink3'">{{ s.kept ? 'kept' : 'lost' }}</span></div>
        </div>
      </template>
    </div>

    <template v-if="!missing" #foot>
      <template v-if="canWrite">
        <button class="btn second" type="button" aria-haspopup="dialog" @click="asking = 'reset'">Empty it…</button>
        <button class="btn second" type="button" aria-haspopup="dialog" @click="asking = 'delete'">Delete it…</button>
      </template>
      <span v-else>Emptying or deleting it needs a role that can push or consume.</span>
    </template>
  </QDetail>

  <QDialog
    :open="!!asking" :title="asking === 'delete' ? 'Delete this queue?' : 'Empty this queue?'" :where="where" :call="req ? callText(req) : ''" :typed="name"
    :confirm-label="asking === 'delete' ? 'Delete it' : 'Empty it'" danger :busy="busy" @confirm="run" @cancel="asking = null"
  >
    <template v-if="asking === 'delete'">
      <p>Every node drops its messages now ({{ held }}) and forgets <span class="mono">{{ name }}</span>.</p>
      <p>{{ declared === true ? 'Its options are deleted too: a later push makes it again, with the defaults.' : 'A later push or read makes it again, empty.' }} Nothing can bring the messages back.</p>
    </template>
    <template v-else>
      <p>Every node drops the messages of <span class="mono">{{ name }}</span> now ({{ held }}), ends every lease and moves every group to the end. The queue and its options stay.</p>
      <p>Nothing can bring the messages back.</p>
    </template>
    <p v-if="bad" class="dlg-bad" role="alert"><QRing /><span>{{ bad }}</span></p>
  </QDialog>
</template>

<style>
.ep-3 { grid-template-columns: minmax(0, 1fr) 64px 72px; column-gap: 12px; }
.ep-2 { grid-template-columns: minmax(0, 1fr) auto; }
.detail .line.ep-words { align-items: start; padding: 8px 0; line-height: 20px; }
.ep-words .sub { display: block; color: var(--ink3); font-size: var(--t-label); line-height: 1.45; }
.d-blk > .ep-fewer { padding: 6px var(--pad) 8px; color: var(--ink3); font-size: var(--t-label); }
</style>
