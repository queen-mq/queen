<script setup>
// One cause: whether it still happens, its error in full, where and how it
// failed, its newest dead letters or the queues it is in, and the payload of
// the newest one. Replay and discard say what changes first (DeadAct.vue);
// download sends nothing.
import { computed, ref } from 'vue'
import { describeApiError } from '@/api/errors'
import { payloadToText, isEncryptedEnvelope } from '@/composables/usePushVerdict'
import { dlqRowKey } from '@/composables/useDlqReplay'
import { markdownOf, saveFile } from '@/console/deadletters/dlActions'
import { SAMPLE, asJson, breakable, countText, countedLine, fileName, markdownHead, retriesWords } from '@/console/deadletters/dlCauses'
import { groupWord } from '@/console/queues/messagesView'
import { toast } from '@/console/toasts'
import { useFrame } from '@/frame/useFrame'
import { isStacked } from '@/frame/useLayout'
import { useIdentity } from '@/stores/identity'
import { copyText } from '@/ui/copy'
import QDetail from '@/ui/QDetail.vue'
import QIcon from '@/ui/QIcon.vue'
import QJson from '@/ui/QJson.vue'
import QMenu from '@/ui/QMenu.vue'
import QMid from '@/ui/QMid.vue'
import QRing from '@/ui/QRing.vue'
import QSkel from '@/ui/QSkel.vue'
import { bytes, plural, short, whole } from '@/ui/numbers'
import { ago, atTime, dayTime, secondTime } from '@/console/when'
import { causeText, live, reach } from './useDead'

const props = defineProps({
  x: { type: Object, required: true },        // useDead()
  cause: { type: Object, default: null },     // null: not among the causes
})
const emit = defineEmits(['close'])
const x = props.x
const d = x.d
const frame = useFrame()
const { actingTenantSlug, actingClusterSlug, actingCellSlug } = useIdentity()
const canAct = computed(() => frame.can('queueAdmin'))

const c = computed(() => props.cause)
const here = computed(() => c.value?.members.filter((m) => !m.gone && !m.dropped) || [])
const many = computed(() => here.value.length > 1)
const title = computed(() => {
  const n = c.value?.count
  if (!c.value) return 'Not among the causes'
  return n == null ? 'A cause' : `${countText(c.value)} ${n === 1 ? 'dead letter' : 'dead letters'}`
})
const says = computed(() => {
  const v = c.value
  if (v.unknown) return { text: `The broker did not say why they failed: ${v.error}` }
  if (v.gone) return { text: 'None left: no dead letter has this cause any more.' }
  if (v.dropped) return { text: `It is no longer among the newest ${SAMPLE} dead letters of its queue, so it is not counted now.` }
  if (v.newest == null) return null
  if (live(v)) return { text: `Still arriving: the last one failed ${ago(v.newest)}, so a replay now would fail the same way.`, needs: true }
  return { text: `It stopped ${atTime(v.newest)}. Replay them once what broke is fixed.` }
})
const error = computed(() => (c.value.rest || c.value.unknown ? '' : c.value.full || causeText(c.value)))
const facts = computed(() => {
  const v = c.value
  const out = []
  if (!many.value && !x.here) out.push({ k: 'Queue', v: here.value[0]?.queue || v.members[0].queue, to: true })
  const named = v.groups.map(groupWord)
  if (named.length) out.push({ k: named.length === 1 ? 'Group' : 'Groups', v: named.length > 4 ? `${named.slice(0, 3).join(', ')} and ${whole(named.length - 3)} more` : named.join(', '), mono: v.groups[0] !== named[0] ? false : true })
  const r = retriesWords(v.retries)
  if (r) out.push({ k: 'Failed', v: r })
  if (!v.gone && v.newest != null) {
    if (v.oldest != null && v.newest - v.oldest >= 60_000) out.push({ k: 'First', v: dayTime(v.oldest) })
    out.push({ k: 'Last', v: dayTime(v.newest) })
  }
  return out
})
const counted = computed(() => {
  const v = c.value
  if (many.value) return v.exact ? '' : `Counts with ≈ are scaled from the newest ${SAMPLE} of each queue.`
  const m = here.value[0]
  if (!m) return ''
  return m.rest ? `The broker names a queue’s eight most common causes. These are the rest. ${countedLine(m)}` : countedLine(m)
})

// ---- its newest, and the payload of the first ----
const newest = computed(() => d.samples.value.map((m) => ({
  key: `d${dlqRowKey(m)}`, id: m.transactionId || '', part: m.partition || '',
  at: secondTime(Date.parse(m.failedAt) || null),
})))
const reading = computed(() => here.value.length > 0 && !c.value.unknown && !d.samplesRead.value)
const first = computed(() => d.samples.value[0] || null)
const value = computed(() => (first.value ? first.value.payload ?? first.value.data : undefined))
const sealed = computed(() => isEncryptedEnvelope(value.value))
const size = computed(() => (value.value === undefined ? '' : bytes(new TextEncoder().encode(JSON.stringify(value.value) ?? '').length)))

// ---- what you can do ----
const take = computed(() => (c.value ? reach(c.value) : { n: 0 }))
const of = computed(() => (take.value.all ? whole(take.value.n) : `${whole(take.value.n)} newest`))
const menu = ref(false)
const saving = ref(false)
async function download(kind) {
  menu.value = false
  if (saving.value) return
  saving.value = true
  const v = c.value
  try {
    const rows = []
    for (const m of here.value.filter((k) => !k.unknown)) rows.push(...await d.freshRows(m))
    if (!rows.length) { toast('Nothing to download', 'No dead letter has this cause now.'); return }
    const name = fileName(many.value ? 'several-queues' : here.value[0].queue, kind)
    if (kind === 'json') saveFile(name, asJson(rows))
    else {
      const context = { tenant: actingTenantSlug.value, cluster: actingClusterSlug.value || frame.cluster.value.name, cell: actingCellSlug.value }
      const head = markdownHead(many.value ? { ...v, queue: here.value.map((m) => m.queue).join(', ') } : here.value[0], rows.length, { where: frame.cluster.value.name })
      saveFile(name, `${markdownOf(rows, context, head)}\n`, 'text/markdown')
    }
    toast(`Downloaded ${plural(rows.length, 'dead letter')}`, `${name}: the newest with this cause.`)
  } catch (e) {
    toast('Not downloaded', describeApiError(e), 'red')
  } finally { saving.value = false }
}
</script>

<template>
  <QDetail icon="dlq" :title="title" words tall :expand="value !== undefined" @close="emit('close')">
    <template #default="{ wide }"><div class="d-cols">
      <div v-if="!c" class="d-b"><p class="d-say"><span>No dead letter has this cause now: they were replayed or discarded, or the link is from another cluster.</span></p></div>
      <template v-else>
        <div class="d-l">
          <div class="d-b">
            <p v-if="says" class="d-say"><QRing :grey="!says.needs" /><span>{{ says.text }}</span></p>
            <p v-if="error" class="d-err"><template v-for="(p, i) in breakable(error)" :key="i">{{ p }}<wbr></template></p>
            <dl class="dl">
              <template v-for="f in facts" :key="f.k"><dt>{{ f.k }}</dt><dd><RouterLink v-if="f.to" class="in mono" :to="`/queues/${encodeURIComponent(f.v)}`">{{ f.v }}</RouterLink><span v-else :class="{ mono: f.mono }">{{ f.v }}</span></dd></template>
            </dl>
            <p v-if="counted" class="d-why cd-note">{{ counted }}</p>
          </div>

          <div v-if="many" class="d-blk">
            <p class="lab cd-q"><span>Queues<span class="n">{{ whole(here.length) }}</span></span><span class="r">Dead</span></p>
            <RouterLink v-for="m in here.slice(0, 12)" :key="m.queue" class="line cd-q" :to="{ path: `/queues/${encodeURIComponent(m.queue)}`, query: { tab: 'dead' } }">
              <QMid class="name soft" :text="m.queue" /><span class="r ink2">{{ m.exact ? '' : '≈ ' }}{{ short(m.count) }}</span>
            </RouterLink>
            <p v-if="here.length > 12" class="none">and {{ whole(here.length - 12) }} more</p>
          </div>
          <div v-else-if="here.length && !c.unknown" class="d-blk">
            <p class="lab cd-n"><span>Newest</span><span>Message</span></p>
            <template v-if="reading"><div v-for="i in 3" :key="i" class="line cd-n" aria-hidden="true"><QSkel :w="56" /><QSkel w="72%" /></div></template>
            <p v-else-if="d.samplesRead.value?.error && !newest.length" class="none" role="alert">They could not be read: {{ d.samplesRead.value.error }}</p>
            <p v-else-if="!newest.length" class="none">None of the newest {{ whole(d.samplesRead.value?.limit) }} of its queue has this cause now.</p>
            <button v-for="r in wide || isStacked ? newest : newest.slice(0, 3)" :key="r.key" class="line cd-n" type="button" :title="`Partition ${r.part}`" @click="x.open.show(r.key)"><span class="ink2 num">{{ r.at }}</span><QMid class="name soft" :text="r.id" /></button>
          </div>
        </div>

        <div v-if="value !== undefined" class="d-pay">
          <div class="d-pay-h">
            <p>{{ sealed ? 'The stored envelope' : 'A payload' }}<span class="n">the newest, {{ size }}</span></p>
            <span class="grow" />
            <button class="link" type="button" @click="copyText(payloadToText(value), 'Copied the payload')">Copy</button>
          </div>
          <p v-if="sealed" class="none">It is stored encrypted, and the broker that answered has no key for it.</p>
          <QJson v-else :value="value" label="The payload of the newest" />
        </div>
      </template>
    </div></template>

    <template v-if="c && here.length" #foot>
      <template v-if="canAct">
        <button class="btn second" type="button" aria-haspopup="dialog" :disabled="!take.n" @click="x.acting.value = { kind: 'replay', cause: c }">Replay {{ of }}…</button>
        <button class="btn second" type="button" aria-haspopup="dialog" :disabled="!take.n" @click="x.acting.value = { kind: 'discard', cause: c }">Discard{{ take.whole ? '' : ` ${of}` }}…</button>
      </template>
      <span v-else>Replaying needs the admin role.</span>
      <span class="grow" />
      <QMenu v-model:open="menu" side="top-end" :width="240" label="Download the newest">
        <template #trigger="{ toggle, attrs }"><button class="iconbtn" type="button" v-bind="attrs" aria-label="Download the newest" title="Download" :disabled="saving" @click="toggle"><QIcon name="more" /></button></template>
        <button class="mi" type="button" role="menuitem" @click="download('json')">Download as JSON</button>
        <button class="mi" type="button" role="menuitem" @click="download('md')">Download as Markdown</button>
        <p class="say">At most the newest {{ SAMPLE }} of {{ many ? 'each queue' : 'the queue' }}, read now. Nothing is changed.</p>
      </QMenu>
    </template>
  </QDetail>
</template>

<style>
.cd-note { margin-top: 12px; }
.cd-q { grid-template-columns: minmax(0, 1fr) auto; }
.cd-n { grid-template-columns: 72px minmax(0, 1fr); }
</style>
