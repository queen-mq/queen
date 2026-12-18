<script setup>
// What you can do to a move or a piece of advice, one dialog at a time: call
// a move off (until the switch), undo it (a move back, while the old copy is
// kept), start what a piece of advice says, or dismiss it. Each says what
// changes, on which cluster, and the call it makes. What the broker refuses is
// said in plain words, and the dialog stays open.
import { computed, ref, shallowRef, watch } from 'vue'
import { cluster as clusterApi } from '@/api'
import { namesText, scName } from '@/console/cluster/catalog'
import { costWords, sentence } from '@/console/cluster/moves'
import { refusalText } from '@/console/cluster/refusals'
import { toast } from '@/console/toasts'
import { clock } from '@/console/useWindow'
import QDialog from '@/ui/QDialog.vue'
import QIcon from '@/ui/QIcon.vue'
import QRing from '@/ui/QRing.vue'

const props = defineProps({
  // { kind: 'cancel'|'undo', move } | { kind: 'startAdvice'|'dismissAdvice', advice }; null: closed
  act: { type: Object, default: null },
  where: { type: String, default: '' },
})
const emit = defineEmits(['close', 'done'])
const busy = ref(false)
const bad = ref('')
const a = shallowRef(null)   // what it showed stays while it closes
watch(() => props.act, (x) => { if (x) { a.value = x; bad.value = '' } }, { immediate: true })

const kind = computed(() => a.value?.kind || '')
const m = computed(() => a.value?.move || null)
const adv = computed(() => a.value?.advice || null)
const names = computed(() => (m.value ? namesText(m.value.namespaces) : adv.value?.move ? namesText(adv.value.move.namespaces) : ''))
const keep = computed(() => (m.value?.keepUntil ? Date.parse(m.value.keepUntil) : null))
const title = computed(() => ({
  cancel: `Call off the move of ${names.value}?`,
  undo: `Move ${names.value} back?`,
  startAdvice: 'Start this move?',
  dismissAdvice: 'Dismiss this advice?',
})[kind.value] || '')
const confirm = computed(() => ({ cancel: 'Call it off', undo: 'Move it back', startAdvice: 'Start the move', dismissAdvice: 'Dismiss' })[kind.value] || 'Confirm')
const call = computed(() => {
  if (m.value && kind.value === 'cancel') return `POST /api/v1/cluster/moves/${m.value.id}/cancel`
  if (m.value && kind.value === 'undo') return `POST /api/v1/cluster/moves/${m.value.id}/undo`
  if (adv.value && kind.value === 'startAdvice') return `POST /api/v1/cluster/advice/${adv.value.id}/start`
  if (adv.value && kind.value === 'dismissAdvice') return `POST /api/v1/cluster/advice/${adv.value.id}/dismiss`
  return ''
})
const cost = computed(() => costWords(adv.value?.cost ?? null))
// the cost of a piece of advice comes as words from adviceRows; a raw one as numbers
const costText = computed(() => (Array.isArray(adv.value?.cost) ? adv.value.cost : cost.value).join(', '))

async function run() {
  if (busy.value || !a.value) return
  busy.value = true
  bad.value = ''
  const x = a.value
  try {
    if (x.kind === 'cancel') {
      await clusterApi.cancelMove(x.move.id, { quiet: true })
      toast(`The move of ${names.value} is called off`, `Nothing changed for clients: ${names.value} stays in ${scName(x.move.from)}.`)
      emit('done', x.move.id)
    } else if (x.kind === 'undo') {
      const r = await clusterApi.undoMove(x.move.id, { quiet: true })
      toast(`${names.value} is moving back to ${scName(x.move.from)}`, r.data?.id ? `The move back is ${r.data.id}.` : '')
      emit('done', r.data?.id || x.move.id)
    } else if (x.kind === 'startAdvice') {
      const r = await clusterApi.startAdvice(x.advice.id, { quiet: true })
      toast(`${names.value || 'The move'} is moving to ${scName(x.advice.move?.to)}`, r.data?.id ? `The move is ${r.data.id}.` : '')
      emit('done', r.data?.id || null)
    } else if (x.kind === 'dismissAdvice') {
      await clusterApi.dismissAdvice(x.advice.id, { quiet: true })
      toast('The advice is dismissed', 'Nothing changed in the cluster.')
      emit('done', null)
    }
    emit('close')
  } catch (e) {
    const ctx = x.move ? { names: x.move.namespaces, from: x.move.from, to: x.kind === 'undo' ? x.move.from : x.move.to } : { names: x.advice?.move?.namespaces || [], from: x.advice?.move?.from, to: x.advice?.move?.to }
    bad.value = refusalText(e, ctx)
  } finally { busy.value = false }
}
</script>

<template>
  <QDialog :open="!!act" :title="title" :where="where" :call="call" :confirm-label="confirm" :busy="busy" @confirm="run" @cancel="emit('close')">
    <template v-if="a">
      <template v-if="kind === 'cancel' && m">
        <p>The move stops. <span class="mono">{{ names }}</span> {{ m.namespaces.length > 1 ? 'stay' : 'stays' }} in {{ scName(m.from) }}, and what was copied into {{ scName(m.to) }} is removed.</p>
        <p class="t-sec">Nothing changes for clients: before the switch, {{ scName(m.from) }} still owns {{ m.namespaces.length > 1 ? 'them' : 'it' }}.</p>
      </template>
      <template v-else-if="kind === 'undo' && m">
        <p>A move back: <span class="mono">{{ names }}</span> {{ m.namespaces.length > 1 ? 'go' : 'goes' }} from {{ scName(m.to) }} to {{ scName(m.from) }}, which still keeps the old copy. Only what changed since is copied.</p>
        <p class="t-sec">It is paused again for a moment while the last changes go over.{{ keep ? ` The old copy is kept until ${clock(keep)}.` : '' }}</p>
        <div class="diff"><div><span class="k mono">{{ names }}</span><span class="was">{{ scName(m.to) }}</span><QIcon name="to" sm /><span class="is">{{ scName(m.from) }}</span></div></div>
      </template>
      <template v-else-if="kind === 'startAdvice' && adv">
        <p class="strong">{{ adv.what }}</p>
        <p class="t-sec">{{ sentence(adv.why) }}</p>
        <p v-if="costText" class="t-sec">It costs {{ costText }}.</p>
        <p v-if="adv.after" class="t-sec">After it: {{ sentence(adv.after) }}</p>
        <p class="t-sec">It can be called off until the switch, and undone while the old copy is kept.</p>
      </template>
      <template v-else-if="kind === 'dismissAdvice' && adv">
        <p class="strong">{{ adv.what }}</p>
        <p class="t-sec">It goes to the advice of the last 24 hours. Nothing changes in the cluster.</p>
      </template>
      <p v-if="bad" class="dlg-bad" role="alert"><QRing /><span>{{ bad }}</span></p>
    </template>
  </QDialog>
</template>
