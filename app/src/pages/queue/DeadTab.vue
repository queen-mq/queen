<script setup>
// This queue's dead letters by cause, with replay and discard, as on Queues.
import { computed } from 'vue'
import { useFrame } from '@/frame/useFrame'
import CauseDetail from '@/pages/deadletters/CauseDetail.vue'
import DeadAct from '@/pages/deadletters/DeadAct.vue'
import DeadList from '@/pages/deadletters/DeadList.vue'
import DeadSide from '@/pages/deadletters/DeadSide.vue'
import LetterDetail from '@/pages/deadletters/LetterDetail.vue'
import { useDead } from '@/pages/deadletters/useDead'
import QBoard from '@/ui/QBoard.vue'
import QTabs from '@/ui/QTabs.vue'

const props = defineProps({
  q: { type: Object, required: true },
  name: { type: String, required: true },
  tabs: { type: Array, required: true },
})
const frame = useFrame()
const x = useDead(props.name)
const where = computed(() => frame.cluster.value.name)
function acted(what) { x.acted(what); props.q.refresh(true) }
</script>

<template>
  <QBoard shape="list">
    <section class="card b-main dl-card" :aria-label="`Dead letters of ${name}`">
      <QTabs :tabs="tabs" current="dead" label="Parts of this queue" />
      <DeadList :x="x" />
    </section>
    <DeadSide :x="x" />
    <CauseDetail v-if="x.openCause.value && x.d.ready.value" :x="x" :cause="x.d.picked.value" @close="x.open.close()" />
    <LetterDetail v-else-if="x.openLetter.value" :x="x" @close="x.open.close()" />
  </QBoard>

  <DeadAct :act="x.acting.value" :where="where" :d="x.d" @close="x.acting.value = null" @done="acted" />
</template>
