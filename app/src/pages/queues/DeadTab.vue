<script setup>
// The dead letters of every queue, by cause (pages/deadletters): why they
// failed, how many arrive, the newest of them, and replay or discard. With
// ?queue= they are one queue's.
import { computed, nextTick, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import PageHead from '@/frame/PageHead.vue'
import { useFrame } from '@/frame/useFrame'
import { replayChoices } from '@/console/deadletters/dlGroups'
import { nowMs } from '@/console/useWindow'
import CauseDetail from '@/pages/deadletters/CauseDetail.vue'
import DeadAct from '@/pages/deadletters/DeadAct.vue'
import DeadList from '@/pages/deadletters/DeadList.vue'
import DeadSide from '@/pages/deadletters/DeadSide.vue'
import LetterDetail from '@/pages/deadletters/LetterDetail.vue'
import { causeFlow, causeState, causeText, reach, useDead } from '@/pages/deadletters/useDead'
import QBoard from '@/ui/QBoard.vue'
import QChoose from '@/ui/QChoose.vue'
import QTabs from '@/ui/QTabs.vue'
import { whole } from '@/ui/numbers'
import { makeSteady } from '@/ui/steady'
import { seen, useQueuesTabs } from './tabs'

const route = useRoute()
const router = useRouter()
const frame = useFrame()
const tabs = useQueuesTabs()
const x = useDead()
const where = computed(() => frame.cluster.value.name)
watch([x.d.ready, x.still, x.focus], ([ready, n, only]) => { if (ready && !only) seen.arriving = n }, { immediate: true })

// ---- replay, from the Actions menu (?do=replay): first, which ones ----
const choosing = ref(false)
let steady = makeSteady()
watch(() => route.query.do, (what) => {
  if (what !== 'replay') return
  if (frame.can('queueAdmin')) { steady = makeSteady(); choosing.value = true }
  const query = { ...route.query }
  delete query.do
  router.replace({ query })
}, { immediate: true })
const choices = computed(() => {
  if (!choosing.value || !x.d.ready.value) return null
  return steady(replayChoices(x.d.causes.value, { now: nowMs.value }), (c) => c.key).map((c) => {
    const flow = causeFlow(c)
    const state = causeState(c)
    const take = reach(c)
    return {
      key: c.key, name: causeText(c), as: 'error', state: state.word, needs: !!state.needs,
      sub: `${flow.queue}${flow.group ? ` → ${flow.group}` : ''}${flow.more ? ` and ${whole(flow.more)} more` : ''}`,
      value: whole(take.n), note: take.all ? (take.n === 1 ? 'dead letter' : 'dead letters') : `of ${whole(c.count)}`,
    }
  })
})
// It opens beside the list too, so its errors and what it takes are seen. Its
// row has the focus before the dialog opens: that is where it goes back.
async function chose(key) {
  choosing.value = false
  const cause = x.d.causes.value.find((c) => c.key === key)
  if (!cause) return
  x.open.show(`c${key}`)
  await nextTick()
  x.acting.value = { kind: 'replay', cause }
}
</script>

<template>
  <PageHead icon="queues" title="Queues" :answer="x.answer.value" :facts="x.facts.value" />

  <QBoard shape="list">
    <section class="card b-main dl-card" aria-label="Dead letters">
      <QTabs :tabs="tabs" current="dlq" label="Lists of this page" />
      <DeadList :x="x" />
    </section>
    <DeadSide :x="x" />
    <CauseDetail v-if="x.openCause.value && x.d.ready.value" :x="x" :cause="x.d.picked.value" @close="x.open.close()" />
    <LetterDetail v-else-if="x.openLetter.value" :x="x" @close="x.open.close()" />
  </QBoard>

  <QChoose
    :open="choosing" title="Replay which ones?" :where="where" hint="Find an error, or a queue" :rows="choices"
    :none="x.d.total.value ? 'None of them can be replayed now. Their list says why.' : 'There are no dead letters.'"
    :failed="x.d.failed.value ? `The dead letters could not be read. ${x.d.failed.value}` : ''" @pick="chose" @cancel="choosing = false"
  />
  <DeadAct :act="x.acting.value" :where="where" :d="x.d" @close="x.acting.value = null" @done="x.acted" />
</template>
