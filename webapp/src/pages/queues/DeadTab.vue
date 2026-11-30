<script setup>
// The dead letters of every queue, by cause (pages/deadletters): why they
// failed, how many arrive, the newest of them, and replay or discard. With
// ?queue= they are one queue's.
import { computed, watch } from 'vue'
import PageHead from '@/frame/PageHead.vue'
import { useFrame } from '@/frame/useFrame'
import CauseDetail from '@/pages/deadletters/CauseDetail.vue'
import DeadAct from '@/pages/deadletters/DeadAct.vue'
import DeadList from '@/pages/deadletters/DeadList.vue'
import DeadSide from '@/pages/deadletters/DeadSide.vue'
import LetterDetail from '@/pages/deadletters/LetterDetail.vue'
import { useDead } from '@/pages/deadletters/useDead'
import QBoard from '@/ui/QBoard.vue'
import QTabs from '@/ui/QTabs.vue'
import { seen, useQueuesTabs } from './tabs'

const frame = useFrame()
const tabs = useQueuesTabs()
const x = useDead()
const where = computed(() => frame.cluster.value.name)
watch([x.d.ready, x.still, x.focus], ([ready, n, only]) => { if (ready && !only) seen.arriving = n }, { immediate: true })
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

  <DeadAct :act="x.acting.value" :where="where" :d="x.d" @close="x.acting.value = null" @done="x.acted" />
</template>
