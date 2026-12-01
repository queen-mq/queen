<script setup>
// The alert lines: past one, a queue, a group or a node needs you. Each is
// typed as a person says it ("90 s", "5 min", "1%"); an empty one is the
// built-in line. Beside them: what the saved lines catch now, and what your
// changes would do to it, then the lines that only one queue has. ?queue=
// looks at one queue's.
import { computed, nextTick, ref, watch } from 'vue'
import { useRoute } from 'vue-router'
import { DOC_PATH, parts } from '@/console/settings/alertLines'
import { SAYS, caughtNow, sayOf } from '@/console/settings/caught'
import { when } from '@/console/useSettingsPage'
import { useFrame } from '@/frame/useFrame'
import { isPhone } from '@/frame/useLayout'
import { useGroupsStore } from '@/stores/groupsStore'
import { useJudged } from '@/stores/judged'
import { useQueueOpsStore } from '@/stores/queueOpsStore'
import { useQueuesStore } from '@/stores/queuesStore'
import QApi from '@/ui/QApi.vue'
import QBoard from '@/ui/QBoard.vue'
import QDialog from '@/ui/QDialog.vue'
import QFormRow from '@/ui/QFormRow.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QPick from '@/ui/QPick.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QState from '@/ui/QState.vue'
import QSuggest from '@/ui/QSuggest.vue'
import QTabs from '@/ui/QTabs.vue'
import { plural, whole } from '@/ui/numbers'
import { useHold } from '@/ui/hold'
import SettingsHead from './SettingsHead.vue'

const props = defineProps({
  a: { type: Object, required: true },   // useAlertLines(), reactive
  tabs: { type: Array, required: true },
  where: { type: String, default: '' },
})
const route = useRoute()
const frame = useFrame()
const qs = useQueuesStore()
const gs = useGroupsStore()
const os = useQueueOpsStore()
const read = computed(() => props.a.state !== 'unread')
const GET = `GET ${DOC_PATH}`

// ---- the header ----
const own = computed(() => props.a.groups.reduce((n, g) => n + g.rows.filter((r) => r.own).length, 0))
const answer = computed(() => {
  if (!read.value) return null
  if (props.a.state !== 'ready') return { text: 'The built-in lines are in force' }
  return { text: own.value ? `${plural(own.value, 'line')} of your own` : 'Every line is the built-in one' }
})
const OFF = {
  absent: 'This broker has no KV to keep them in.',
  gated: 'They are kept in KV, which is not in this cluster’s plan.',
  paused: 'They are kept in KV, which is paused on this cell.',
}
const note = computed(() => {
  const { state, error, verdict, canEdit } = props.a
  if (state === 'off') return { text: `The lines can’t be changed here. ${OFF[verdict] || OFF.absent}` }
  if (state === 'error') return { needs: true, text: `The saved lines could not be read: ${error}. The built-in ones are in force.` }
  if (error) return { needs: true, text: `The last read failed: ${error}. These are the lines from before.` }
  if (state === 'ready' && !canEdit) return { text: `Changing them needs the admin role on ${props.where}.` }
  return null
})
const saved = computed(() => {
  const d = props.a.doc
  return !d?.version ? 'Saved for everyone on this cluster.' : `Saved for everyone on this cluster${d.updatedAt ? `, last on ${when(d.updatedAt)}` : ''}.`
})
const enter = (e) => { e.target.blur(); props.a.openSave() }

// ---- what they catch now, and what the changes would do ----
const { judged } = useJudged()
const caught = computed(() => caughtNow({
  queues: judged.value && qs.lastFetched.value ? qs.queues.value : null, groups: gs.groups.value, ops: os.ops.value,
  raw: props.a.raw, cell: frame.cell.value.issues,
}))
const unread = computed(() => {
  if (caught.value) return ''
  if (qs.error.value && !qs.lastFetched.value) return 'The queues could not be read.'
  return gs.error.value && !gs.groups.value ? 'The consumer groups could not be read.' : ''
})
const { shown: caughtRows, on: hold } = useHold(caught)
const count = computed(() => caught.value?.length ?? null)

// ---- the lines of one queue, one row each ----
const lines = computed(() => props.a.blocks.flatMap((b) => b.rows.map((row) => ({ ...row, id: `${b.name}\u0000${row.key}`, queue: b.name, missing: b.missing }))))
const focus = computed(() => (typeof route.query.queue === 'string' ? route.query.queue : ''))
const without = computed(() => (focus.value && props.a.state === 'ready' && !lines.value.some((l) => l.queue === focus.value) ? focus.value : ''))
const box = ref(null)
let scrolled = ''
watch(() => (read.value ? focus.value : ''), async (q) => {
  if (!q || scrolled === q) return
  scrolled = q
  await nextTick()
  box.value?.querySelector(`[data-queue="${CSS.escape(q)}"]`)?.scrollIntoView({ block: 'nearest' })
}, { immediate: true })
const options = computed(() => props.a.addOptions.map((o) => ({ value: o.value, label: sayOf(o.value) })))
const queues = computed(() => props.a.queueChoices.map((value) => ({ value })))
const YES_NO = [{ value: true, label: 'Yes' }, { value: false, label: 'No' }]
</script>

<template>
  <SettingsHead :a="a" :where="where" :answer="answer" />

  <QBoard shape="list">
    <section class="card b-main al-card" aria-label="Alert lines">
      <QTabs :tabs="tabs" current="alerts" label="Parts of Settings" />
      <p class="note al-top">Past a line, a queue, a group or a node needs you, and shows on the Overview.<template v-if="a.canEdit"> Write a number and its unit, like 90 s, 5 min or 5%. An empty one is the built-in line.</template></p>
      <p v-if="note" class="note al-note" :role="note.needs ? 'alert' : undefined"><QRing v-if="note.needs" class="mark" />{{ note.text }}</p>

      <div v-if="!read" class="list-s" aria-busy="true">
        <p class="lab">Consumer lag</p>
        <QSkelRows :rows="7" line="al" :cols="['46%', { w: '100%' }, { w: 92, cls: 'al-k' }]" :call="GET" />
      </div>
      <div v-else class="list-s scroll" tabindex="-1">
        <template v-for="(g, i) in a.groups" :key="g.id">
          <p class="lab" :class="{ apart: i }"><span>{{ g.title }}</span></p>
          <div v-for="(row, k) in g.rows" :key="row.key" class="line al" :class="{ bare: !k }">
            <span class="two-l"><label class="strong" :for="`al-${row.key}`">{{ SAYS[row.key][0] }}</label><span class="sub" :title="SAYS[row.key][1]"><span class="ell">{{ SAYS[row.key][1] }}</span></span></span>
            <span v-if="a.canEdit" class="field al-f" :class="{ bad: row.error, changed: row.changed && !row.error }">
              <input
                :id="`al-${row.key}`" class="num" type="text" :value="row.text" :placeholder="row.builtIn" autocomplete="off" autocapitalize="off" spellcheck="false"
                :aria-invalid="!!row.error || undefined" :aria-describedby="row.error ? `al-e-${row.key}` : undefined"
                @input="a.setTenant(row.key, $event.target.value)" @blur="a.tidy('', row.key)" @keydown.enter.prevent="enter"
              />
            </span>
            <span v-else :id="`al-${row.key}`" class="al-v" :class="row.own ? 'ink2' : 'ink3'">{{ row.inForce }}</span>
            <span class="two-l al-k"><span class="mono" :title="row.key">{{ row.key }}</span><span v-if="row.changed" class="sub">was {{ row.was }}</span></span>
            <p v-if="row.error" :id="`al-e-${row.key}`" class="frow-n bad al-e" role="alert"><QRing /><span>{{ row.error }}</span></p>
          </div>
        </template>
      </div>
      <div v-if="read" class="card-f">
        <template v-if="isPhone && (a.count || a.bad)">
          <button class="btn quiet" type="button" @click="a.discard()">Discard</button><span class="grow" />
          <button class="btn primary" type="button" :disabled="!a.count || a.bad > 0" @click="a.openSave()">Save {{ plural(a.count, 'change') }}</button>
        </template>
        <template v-else><span :class="{ ell: !isPhone }">{{ saved }}</span><span class="grow" /><QApi v-if="!isPhone" class="al-api" :call="GET" /></template>
      </div>
    </section>

    <div class="b-side even">
      <section class="card" aria-labelledby="al-now">
        <div class="card-h"><QIcon name="needs" /><h2 id="al-now" class="t-title">What they catch now</h2><span v-if="count" class="count">{{ whole(count) }}</span></div>
        <p v-if="unread" class="none" role="alert">{{ unread }}</p>
        <div v-else-if="!caught" class="list-s" aria-busy="true"><QSkelRows :rows="4" line="al-c" bare :cols="['64%', { r: 72 }]" /></div>
        <p v-else-if="!count" class="none">Nothing: no queue and no node is past a line.</p>
        <div v-else class="list-s scroll" tabindex="-1" v-bind="hold">
          <RouterLink v-for="c in caughtRows || []" :key="c.key" class="line bare two-rows al-c" :to="c.to">
            <span class="two-l"><QMid v-if="c.mono" class="mono ink" :text="c.name" /><span v-else class="ink">{{ c.name }}</span><span class="sub"><QRing /><span class="ell">{{ c.line }}</span></span></span>
            <span class="r ink" :title="c.value">{{ c.value }}</span>
          </RouterLink>
        </div>
        <div v-if="a.count && !a.bad && caught" class="card-f al-moves">
          <span v-if="!a.moves.length">With your changes, they catch the same.</span>
          <span v-else><span class="ink2">With your changes: </span><span v-for="(m, i) in a.moves" :key="m"><template v-if="i">{{ ' ' }}</template><span v-for="(p, k) in parts(m)" :key="k" :class="{ 'mono ink code-in': p.mono }">{{ p.t }}</span></span></span>
        </div>
      </section>

      <section class="card" aria-labelledby="al-own">
        <div class="card-h"><QIcon name="queues" /><h2 id="al-own" class="t-title">Lines for one queue</h2><span v-if="lines.length" class="count">{{ whole(lines.length) }}</span></div>
        <div v-if="!read" class="list-s" aria-busy="true"><QSkelRows :rows="2" line="al-q" bare :cols="['60%', { w: '100%' }, null]" /></div>
        <QState v-else-if="a.state !== 'ready'" title="They could not be read" />
        <div v-else ref="box" class="list-s scroll" tabindex="-1">
          <p v-if="without" class="note"><span class="mono ink code-in">{{ without }}</span> has no lines of its own. <button v-if="a.canEdit" class="in" type="button" @click="a.openAdd(without)">Add one</button></p>
          <p v-if="!lines.length" class="none">None: the lines of the cluster judge every queue. A queue’s own line takes their place, for that queue only.</p>
          <div v-for="l in lines" :key="l.id" class="line bare al-q" :class="{ on: focus === l.queue, gone: l.removed || (l.kind === 'flag' && !l.on) }" :data-queue="l.queue">
            <span class="two-l">
              <RouterLink v-if="!l.missing" class="al-ql" :to="`/queues/${encodeURIComponent(l.queue)}`"><QMid class="mono ink2" :text="l.queue" /></RouterLink><QMid v-else class="mono ink3" :text="l.queue" />
              <span class="sub"><span class="ell">{{ l.missing ? 'Not a queue of this cluster. ' : '' }}{{ sayOf(l.key) }}{{ l.added ? ', new' : l.changed && l.was ? `, was ${l.was}` : l.changed ? ', was yes' : '' }}</span></span>
            </span>
            <template v-if="l.kind === 'line'">
              <span v-if="a.canEdit" class="field al-f" :class="{ bad: l.error, changed: l.changed && !l.error }">
                <input
                  class="num" type="text" :value="l.text" :placeholder="l.inherit" autocomplete="off" spellcheck="false" :aria-label="`${l.queue}: ${sayOf(l.key)}`" :aria-invalid="!!l.error || undefined"
                  @input="a.setQueue(l.queue, l.key, $event.target.value)" @blur="a.tidy(l.queue, l.key)" @keydown.enter.prevent="enter"
                />
              </span>
              <span v-else class="al-v ink2">{{ l.text || l.inherit }}</span>
            </template>
            <QSeg v-else-if="a.canEdit" :model-value="l.on" :options="YES_NO" :label="`${l.queue}: ${sayOf(l.key)}`" @update:model-value="(v) => a.setQueue(l.queue, l.key, v)" />
            <span v-else class="al-v ink2">yes</span>
            <button v-if="a.canEdit && l.removed" class="link" type="button" :aria-label="`Keep the line of ${l.queue}`" @click="a.keep(l.queue, l.key)">Keep</button>
            <button v-else-if="a.canEdit" class="iconbtn" type="button" :aria-label="`Remove the line of ${l.queue}`" title="Remove it" @click="a.remove(l.queue, l)"><QIcon name="close" sm /></button>
            <p v-if="l.error" class="frow-n bad al-e" role="alert"><QRing /><span>{{ l.error }}</span></p>
          </div>
        </div>
        <div v-if="a.canEdit" class="card-f"><button class="btn second" type="button" aria-haspopup="dialog" @click="a.openAdd(without)">Add a line…</button></div>
      </section>
    </div>
  </QBoard>

  <QDialog :open="a.adding.open" title="Add a line for one queue" :where="where" confirm-label="Add it" :blocked="a.addCheck.blocked" @confirm="a.confirmAdd()" @cancel="a.adding.open = false">
    <p class="t-sec al-add">It takes the place of the cluster’s line, for that queue only. Nothing is sent until you save.</p>
    <div class="form">
      <QFormRow v-slot="{ id, noteId }" label="Queue" wide><QSuggest :id="id" v-model="a.adding.queue" :note-id="noteId" :options="queues" placeholder="Its name" /></QFormRow>
      <QFormRow label="Line" group :wide="a.addCheck.isFlag" :note="SAYS[a.adding.key][1]"><QPick v-model="a.adding.key" :options="options" label="Which line" block /></QFormRow>
      <QFormRow v-if="!a.addCheck.isFlag" v-slot="{ id, noteId }" label="Value" :note="`The cluster’s is ${a.addCheck.inherit}.`">
        <span class="field"><input :id="id" v-model="a.adding.text" class="num" type="text" autocomplete="off" spellcheck="false" :placeholder="a.addCheck.inherit" :aria-describedby="noteId" /></span>
      </QFormRow>
    </div>
    <p v-if="a.addCheck.hint" class="t-sec al-hint" :role="a.addCheck.tone ? 'alert' : undefined"><QRing v-if="a.addCheck.tone" class="mark" />{{ a.addCheck.hint }}</p>
  </QDialog>
</template>

<style>
.al-card { container: alerts / inline-size; }
.al-top { padding-top: 14px; }
.al-note { padding-top: 0; color: var(--ink); }
.al { grid-template-columns: minmax(0, 1fr) 128px 148px; column-gap: 22px; }
.line.al { min-height: 58px; }
.line .field.al-f { width: 100%; padding: 0 12px; flex: none; }
.field.changed:not(:focus-within) { box-shadow: inset 0 0 0 1.5px var(--ink3); }
.al .al-k .mono { font-size: var(--t-label); color: var(--ink3); }
.al-v { font-size: var(--t-sec); font-variant-numeric: tabular-nums; }
.line > .al-e { grid-column: 1 / -1; padding-bottom: 10px; }
.al-c { grid-template-columns: minmax(0, 1fr) auto; }
.al-c > .r { max-width: 170px; }
.line.al-c { min-height: 52px; }
.al-moves { min-height: 0; line-height: 1.45; }
.al-q { grid-template-columns: minmax(0, 1fr) 84px 28px; column-gap: 8px; }
.line.al-q { min-height: 56px; }
.al-q > .iconbtn { width: 28px; height: 28px; }
.al-q > .seg { grid-column: 2 / 4; justify-self: end; }
.al-q > .seg + .iconbtn { display: none; }
.al-q > .link { justify-self: end; }
.al-q:has(> .link) { grid-template-columns: minmax(0, 1fr) 84px 40px; }
.al-q.on { --ink3: var(--ink2); }
.al-q.on::before { background: var(--row-on); }
.al-q.gone .mono { color: var(--ink3); text-decoration: line-through; }
.al-ql:hover { text-decoration: underline; text-underline-offset: 3px; }
.al-add { margin-bottom: 16px; }
.al-hint { margin-top: 14px; }
@container alerts (max-width: 620px) {
  .al { grid-template-columns: minmax(0, 1fr) 112px; column-gap: 14px; }
  .al > .al-k { display: none; }
  .al-api { display: none; }
}
@media (max-width: 1179.98px) { .al-q { grid-template-columns: minmax(0, 1fr) 112px 36px; } .al-q > .iconbtn { width: 36px; height: 36px; } .al .sub .ell, .al-c .sub .ell, .al-q .sub .ell { white-space: normal; } .line:is(.al-c, .al-q) { padding: 6px 0; } .line.al { padding: 8px 0; } }
</style>
