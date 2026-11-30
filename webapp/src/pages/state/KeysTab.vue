<script setup>
// The keys of one namespace, by name, 50 at a time: KV has no queries, so a
// key is found by how it starts. One opens beside the list, with its value.
// With none open, that column has the namespaces (a click lists one's keys)
// and what is held now.
import { computed, nextTick, onBeforeUnmount, ref, watch } from 'vue'
import { useRouter } from 'vue-router'
import { roughly } from '@/console/deadletters/dlCauses'
import { PAGE, expiresText, keyRows, leaseLeft } from '@/console/state/stateViews'
import { clock, nowMs } from '@/console/useWindow'
import { ago, fullTime, shortTime } from '@/console/when'
import { span } from '@/console/words'
import { isPhone, isStacked } from '@/frame/useLayout'
import QApi from '@/ui/QApi.vue'
import QBoard from '@/ui/QBoard.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QPick from '@/ui/QPick.vue'
import QRing from '@/ui/QRing.vue'
import QSkel from '@/ui/QSkel.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QState from '@/ui/QState.vue'
import QTabs from '@/ui/QTabs.vue'
import { vFit } from '@/ui/fit'
import { bytes, plural, short, whole } from '@/ui/numbers'
import { makeSteady } from '@/ui/steady'
import { useOpen } from '@/ui/useOpen'
import KeyAct from './KeyAct.vue'
import KeyDetail from './KeyDetail.vue'
import LockDetail from './LockDetail.vue'

const props = defineProps({
  s: { type: Object, required: true },        // useStatePage()
  tabs: { type: Array, required: true },
  where: { type: String, default: '' },
  wrote: { type: Object, default: null },     // { ns, key }: a key just written, to open
  to: { type: Function, required: true },
})
const emit = defineEmits(['shown'])
const router = useRouter()
const s = props.s

// ---- what its keys start with: read once the typing stops, or on Enter ----
const draft = ref(s.prefix.value)
let timer = null
watch(draft, (v) => {
  clearTimeout(timer)
  if (v !== s.prefix.value) timer = setTimeout(() => { s.prefix.value = v }, 300)
})
watch(s.prefix, (v) => { if (v !== draft.value) draft.value = v })
function apply() { clearTimeout(timer); s.prefix.value = draft.value }
function clear() { draft.value = ''; apply() }
function escape(e) { if (draft.value) { e.stopPropagation(); clear() } else e.target.blur() }
onBeforeUnmount(() => clearTimeout(timer))

// ---- the namespaces ----
const kvOff = computed(() => ({ absent: 'absent', gated: 'gated' })[s.kvVerdict.value] || '')
const steady = makeSteady()
const spaces = computed(() => steady([...(s.nsData.value || [])].sort((a, b) => (b.keys || 0) - (a.keys || 0) || (a.namespace < b.namespace ? -1 : 1)), (o) => o.namespace))
const most = computed(() => Math.max(1, ...spaces.value.map((o) => o.keys || 0)))
const nsOptions = computed(() => {
  const list = [...(s.nsData.value || [])].map((o) => ({ value: o.namespace, label: o.namespace, note: whole(o.keys) }))
  return s.ns.value && !list.some((o) => o.value === s.ns.value) ? [...list, { value: s.ns.value, label: s.ns.value }] : list
})
const pickNs = (ns) => router.push(props.to('keys', ns))
const nsKeys = computed(() => (s.nsData.value || []).find((o) => o.namespace === s.ns.value)?.keys ?? null)
const allSpaces = ref(false)
const out = ref({})
const spacesLeft = computed(() => (allSpaces.value ? 0 : out.value.ns || 0))

// ---- the keys ----
const page = computed(() => s.keysPage.value)
const rows = computed(() => keyRows(page.value).map((r) => {
  const p = s.prefix.value
  const cut = p && r.key.startsWith(p) && r.key.length > p.length ? p.length : 0
  return { ...r, id: `k${r.key}`, head: r.key.slice(0, cut), tail: r.key.slice(cut) }
}))
const anyExpiry = computed(() => rows.value.some((r) => r.expiresMs != null || r.expired))
const box = ref(null)
watch([s.ns, s.prefix, s.pageNo], () => { if (box.value) box.value.scrollTop = 0 })
const expires = (r) => (r.expired ? 'expired' : r.expiresMs == null ? '–' : r.expiresMs - nowMs.value < 1000 ? 'now' : `in ${roughly((r.expiresMs - nowMs.value) / 1000)}`)
const said = computed(() => {
  const n = rows.value.length
  const first = s.pageNo.value * PAGE + 1
  const cut = page.value?.truncated && n < PAGE ? ', as much as one read may bring' : ''
  if (!s.pageNo.value && !page.value?.truncated) return s.prefix.value ? plural(n, 'key') : `${plural(n, 'key')}, by name`
  const of = !s.prefix.value && nsKeys.value != null ? ` of ${whole(nsKeys.value)}` : ''
  return `${whole(first)}–${whole(first + n - 1)}${of}, by name${cut}`
})

// ---- what is held now ----
const locks = computed(() => s.lockList.value?.rows || [])
const HELD = 3
const who = (l) => (l.kind === 'lock' ? l.holders[0]?.owner || 'no owner given' : `${whole(l.holders.length)} ${l.holders.length === 1 ? 'holder' : 'holders'}`)

// ---- what is open: k<key> or l<lock> ----
const open = useOpen({ local: 'state' }, () => (open.key.value?.[0] === 'l' ? [] : rows.value.map((r) => r.id)))
const last = ref(null)   // the key as it was last listed
watch([() => open.key.value, rows], ([k]) => {
  const r = k?.[0] === 'k' ? rows.value.find((x) => x.id === k) : null
  if (r) last.value = r
  else if (!k || last.value?.id !== k) last.value = null
}, { immediate: true })
const gone = computed(() => !!last.value && !!page.value && !rows.value.some((r) => r.id === last.value.id))
const lock = computed(() => (open.key.value?.[0] === 'l' ? locks.value.find((l) => l.name === open.key.value.slice(1)) || null : null))
watch(s.ns, () => { if (open.key.value?.[0] === 'k') open.close() })
// A key that was just written: what starts with it, and it open.
watch(() => props.wrote, async (w) => {
  if (!w || w.ns !== s.ns.value) return
  draft.value = w.key
  apply()
  await nextTick()
  open.show(`k${w.key}`)
  emit('shown')
}, { immediate: true, flush: 'post' })

const acting = ref(null)   // { kind: 'edit' | 'delete', row }
function acted({ kind, applied }) { if (kind === 'delete' && applied) open.close() }
</script>

<template>
  <QBoard shape="list">
    <section class="card b-main ky-card" aria-label="Keys">
      <QTabs :tabs="tabs" current="keys" label="What is kept" />

      <QState v-if="kvOff" :title="kvOff === 'gated' ? 'This cluster’s plan has no KV' : 'This broker does not list KV'" :retry="kvOff === 'gated' ? null : s.loadNamespaces">
        {{ kvOff === 'gated' ? 'An administrator can add it.' : 'It is older than the release that brought it, or the proxy in front of it does not pass it.' }}
      </QState>
      <QState v-else-if="s.nsError.value && !s.nsData.value && !s.ns.value" title="The keys could not be read" failed :retry="s.loadNamespaces">{{ s.nsError.value }}</QState>
      <QState v-else-if="s.nsData.value && !s.nsData.value.length && !s.ns.value" title="Nothing is kept in KV yet">A namespace appears with its first key. An app writes keys in the transactions of its steps.</QState>

      <template v-else>
        <div class="fbar ky-bar">
          <QPick v-if="isStacked" :model-value="s.ns.value" :options="nsOptions" label="Namespace" prefix="In" mono side="bottom-start" @update:model-value="pickNs" />
          <span v-else class="t-sec ink3 ky-in" :title="s.ns.value || undefined">In <span v-if="s.ns.value" class="mono ink">{{ s.ns.value }}</span><QSkel v-else :w="112" /></span>
          <label class="field">
            <QIcon name="search" sm />
            <input
              v-model="draft" class="mono" type="text" placeholder="A key starts with…" aria-label="Keys that start with" enterkeyhint="search" autocomplete="off" autocapitalize="off" spellcheck="false" data-own-esc
              @keydown.enter="apply" @keydown.esc.prevent="escape"
            />
            <button v-if="draft" class="link soft" type="button" @click="clear">Clear</button>
          </label>
        </div>

        <QState v-if="s.keysError.value && !page" title="Its keys could not be read" failed :retry="s.loadKeys" :busy="s.keysLoading.value">{{ s.keysError.value }}</QState>
        <div v-else-if="!page" class="list-s" aria-busy="true">
          <p v-if="!isPhone" class="lab ky"><span>Key</span><span class="c-val">Value</span><span class="r">Size</span><span class="r">Updated</span><span class="r c-exp">Expires</span></p>
          <QSkelRows v-if="isPhone" :rows="9" line="small-row" :cols="['74%', { r: 44 }, '50%', { r: 48 }]" call="POST /api/v1/resources/kv/list" />
          <QSkelRows v-else :rows="15" line="ky" :cols="['72%', { w: '90%', cls: 'c-val' }, { r: 40 }, { r: 34 }, { r: 34, cls: 'c-exp' }]" call="POST /api/v1/resources/kv/list" />
        </div>
        <QState v-else-if="!rows.length" :title="s.prefix.value ? `No key starts with “${s.prefix.value}”` : s.pageNo.value ? 'There are no more keys' : `${s.ns.value} has no keys`">
          <template v-if="s.prefix.value">Keys come by name, so one is found by how it starts, not by what is inside it.</template>
          <template #act>
            <button v-if="s.pageNo.value" class="btn second" type="button" @click="s.firstPage()">Back to the first</button>
            <button v-else-if="s.prefix.value" class="btn second" type="button" @click="clear">Show every key</button>
          </template>
        </QState>

        <div v-else ref="box" class="list-s scroll" :role="isPhone ? undefined : 'table'" :aria-label="`Keys of ${s.ns.value}`" tabindex="-1">
          <template v-if="isPhone">
            <button v-for="r in rows" :key="r.key" class="line small-row" type="button" :data-key="r.id" :aria-current="open.is(r.id)" aria-haspopup="dialog" @click="open.toggle(r.id)">
              <QMid class="name" :class="{ soft: r.expired }" :text="r.key" :end="16" /><span class="r ink2"><QRing v-if="r.flag?.tone" class="mark" />{{ bytes(r.size) }}</span>
              <span class="small-sub"><span class="mono ink3 ell ky-pre">{{ r.kind === 'binary' ? 'binary or encrypted' : r.preview }}</span></span><span class="r ink3">{{ shortTime(r.updatedMs) }}</span>
            </button>
          </template>
          <template v-else>
            <div class="lab ky" :class="{ never: !anyExpiry }" role="row"><span role="columnheader">Key</span><span role="columnheader" class="c-val">Value</span><span role="columnheader" class="r">Size</span><span role="columnheader" class="r">Updated</span><span v-if="anyExpiry" role="columnheader" class="r c-exp">Expires</span></div>
            <div v-for="r in rows" :key="r.key" class="line click ky" :class="{ never: !anyExpiry }" role="row" :data-key="r.id" :aria-current="open.is(r.id)" @click="open.toggle(r.id)">
              <span role="rowheader"><button class="open ky-k" type="button" :aria-expanded="open.is(r.id)" :aria-label="r.key" :title="r.key"><span v-if="r.head" class="ink3 ky-p" aria-hidden="true">{{ r.head }}</span><QMid :text="r.tail" :class="{ ink3: r.expired }" /></button></span>
              <span class="c-val ell" role="cell" :class="r.kind === 'binary' ? 'ink3' : 'mono ink3 ky-pre'">{{ r.kind === 'binary' ? 'binary or encrypted' : r.preview }}</span>
              <span class="r" role="cell" :class="r.flag ? 'ink' : 'ink2'" :title="r.flag?.long"><QRing v-if="r.flag?.tone" class="mark" />{{ bytes(r.size) }}</span>
              <span class="r ink2" role="cell" :title="`${fullTime(r.updatedMs)}, ${ago(r.updatedMs)}`">{{ shortTime(r.updatedMs) }}</span>
              <span v-if="anyExpiry" class="r c-exp" role="cell" :class="r.expiresMs == null && !r.expired ? 'ink3' : 'ink2'" :title="r.expiresMs ? `${fullTime(r.expiresMs)}, ${expiresText(r, nowMs)}` : 'It never expires'">{{ expires(r) }}</span>
            </div>
          </template>
        </div>

        <div v-if="page && rows.length" class="card-f">
          <template v-if="s.keysError.value"><QRing /><span class="ink2">The last read failed. These are the keys of {{ clock(page.at) }}.</span></template>
          <template v-else>
            <span class="num">{{ said }}</span>
            <button v-if="page.truncated" class="link" type="button" :disabled="s.keysLoading.value" @click="s.nextPage()">Next {{ PAGE }} <QIcon name="right" sm /></button>
            <button v-if="s.pageNo.value" class="link soft" type="button" @click="s.firstPage()">Back to the first</button>
          </template>
          <span class="grow" /><QApi class="ky-api" call="POST /api/v1/resources/kv/list" :full="`POST /api/v1/resources/kv/list ${JSON.stringify(page.body)}`" />
        </div>
      </template>
    </section>

    <div class="b-side" :class="{ two: !kvOff && !isStacked }">
      <section v-if="!isStacked" class="card under" aria-labelledby="ky-nss">
        <div class="card-h"><QIcon name="state" /><h2 id="ky-nss" class="t-title">Namespaces</h2><span v-if="s.nsData.value" class="count">{{ whole(spaces.length) }}</span><span class="grow" /><span class="meta">keys</span></div>
        <p v-if="kvOff" class="none">There are none here.</p>
        <div v-else-if="!s.nsData.value" class="list-b" aria-busy="true"><QSkelRows v-if="!s.nsError.value" :rows="7" line="ky-s" bare :cols="['60%', { w: '100%' }, { r: 40 }]" call="GET /api/v1/resources/kv/namespaces" /></div>
        <p v-else-if="!spaces.length" class="none">None yet.</p>
        <div v-else :key="String(allSpaces)" v-fit="(o) => { out = o }" :class="allSpaces ? 'list-s scroll' : 'list-b'">
          <button
            v-for="o in spaces" :key="o.namespace" class="line bare ky-s" type="button" data-kind="ns" :aria-pressed="s.ns.value === o.namespace" :title="`${plural(o.keys, 'key')}, with the expired ones not swept yet`"
            @click="pickNs(o.namespace)"
          >
            <QMid class="name" :text="o.namespace" /><span class="level"><i :style="{ width: `${((o.keys || 0) / most) * 100}%` }" /></span><span class="r ink">{{ short(o.keys) }}</span>
          </button>
        </div>
        <div v-if="spaces.length" class="card-f"><span>A click lists its keys</span><span class="grow" /><button v-if="spacesLeft" class="link" type="button" @click="allSpaces = true">{{ whole(spacesLeft) }} more <QIcon name="right" sm /></button></div>
      </section>

      <section v-if="!kvOff" class="card under" aria-labelledby="ky-held">
        <div class="card-h"><QIcon name="lock" /><h2 id="ky-held" class="t-title">Held now</h2><span v-if="s.lockList.value" class="count">{{ whole(locks.length) }}</span></div>
        <p v-if="s.lockList.value && !locks.length" class="none">No lock and no semaphore is held.</p>
        <p v-else-if="s.locksError.value && !s.lockList.value" class="none" role="alert">The locks could not be read: {{ s.locksError.value }}</p>
        <p v-else class="lab ky-l"><span>Name, and who holds it</span><span class="r">Held for</span><span class="r c-left">Lease left</span></p>
        <QSkelRows v-if="!s.lockList.value && !s.locksError.value" :rows="HELD" line="two-rows ky-l" bare :cols="['60%', { r: 48 }, { r: 40, cls: 'c-left' }]" />
        <button v-for="l in locks.slice(0, HELD)" :key="l.name" class="line bare two-rows ky-l" type="button" :data-key="`l${l.name}`" :aria-current="open.is(`l${l.name}`)" @click="open.toggle(`l${l.name}`)">
          <span class="two-l"><QMid class="name" :text="l.name" /><span class="sub"><span class="ell">{{ l.kind }}, {{ who(l) }}</span></span></span>
          <span class="r ink">{{ l.sinceMs == null ? '–' : span((nowMs - l.sinceMs) / 1000) }}</span><span class="r ink2 c-left">{{ leaseLeft(l.endsMs, nowMs) }}</span>
        </button>
        <div v-if="!s.lockList.value || locks.length" class="card-f"><span>Not renewed, a lease ends by itself</span><span class="grow" /><RouterLink v-if="locks.length > HELD" class="link" :to="to('locks')">{{ whole(locks.length - HELD) }} more <QIcon name="right" sm /></RouterLink></div>
      </section>
    </div>

    <LockDetail v-if="open.key.value?.[0] === 'l'" :lock="lock" @close="open.close()" />
    <KeyDetail v-else-if="open.key.value" :row="last" :ns="s.ns.value" :gone="gone" :reading="!page" :can-write="s.canWrite.value" @close="open.close()" @act="acting = { kind: $event, row: last }" />
  </QBoard>

  <KeyAct :act="acting" :s="s" :where="where" :keys="nsKeys" @close="acting = null" @done="acted" />
</template>

<style>
.ky-card { container: keys / inline-size; }
/* one width, so the field beside it never moves */
.ky-in { flex: 0 0 190px; max-width: 40%; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.ky-bar .pick { max-width: 45%; }
.ky { grid-template-columns: minmax(0, 1.5fr) minmax(0, 1fr) 66px 70px 62px; }
.ky.never { grid-template-columns: minmax(0, 1.5fr) minmax(0, 1fr) 66px 70px; }
.ky-pre { font-size: var(--t-label); }
.ky-p { flex: 0 100 auto; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: pre; font-weight: 400; }
.ky-k > .mid { flex: 0 1 auto; }
.ky-s { grid-template-columns: minmax(0, 1fr) 30% 60px; column-gap: 16px; }
.ky-l { grid-template-columns: minmax(0, 1fr) 76px 66px; column-gap: 12px; }
.line.ky-l { min-height: 50px; }
@container keys (max-width: 760px) {
  .ky { grid-template-columns: minmax(0, 1fr) 66px 70px 62px; }
  .ky.never { grid-template-columns: minmax(0, 1fr) 66px 70px; }
  .ky > .c-val, .ky-api { display: none; }
}
@media (max-width: 719.98px) { .ky-bar .pick, .ky-bar > .field { flex: 1 0 100%; max-width: none; } }
</style>
