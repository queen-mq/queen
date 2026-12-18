<script setup>
// One namespace: where it lives and how (moving, paused), its numbers, the
// namespaces its steps touch (each opens it here; whether they share a
// sub-cluster today), a link to its queues (the Queues page, narrowed to it),
// and, for an operator, a move to another sub-cluster. The default namespace
// stays in its tenant's home.
import { computed } from 'vue'
import { namespaceDetail } from '@/console/cluster/catalogRows'
import { rate } from '@/console/words'
import { spellNs } from '@/console/namespaces'
import QDetail from '@/ui/QDetail.vue'
import QRing from '@/ui/QRing.vue'

const props = defineProps({
  c: { type: Object, required: true },       // catalog.js readCluster
  rowKey: { type: String, required: true },  // catalogRows.js nsKey
  canAct: { type: Boolean, default: false },
  tabTo: { type: Function, required: true },
})
const emit = defineEmits(['close', 'go', 'move'])
const d = computed(() => namespaceDetail(props.c, props.rowKey))
const name = computed(() => props.rowKey.split('\u0000')[1] ?? '')
// the shared namespace filter of the pages whose rows belong to queues (console/namespaces.js)
const queues = computed(() => ({ path: '/queues', query: { ns: spellNs(name.value) } }))
const moveTo = computed(() => (d.value?.move ? props.tabTo('moves', { move: d.value.move }) : null))
</script>

<template>
  <QDetail icon="entities" :title="d ? d.label : name || 'no namespace'" :words="!name" tall @close="emit('close')">
    <div v-if="!d" class="d-b"><p class="d-say"><QRing grey /><span>The answer no longer names it.</span></p></div>
    <div v-else class="d-scroll">
      <div class="d-b">
        <p v-for="s in d.says" :key="s.text" class="d-say"><QRing grey /><span>{{ s.text }} <RouterLink v-if="moveTo" class="in" :to="moveTo">The move</RouterLink></span></p>
        <dl class="dl"><template v-for="[k, v] in d.facts" :key="k"><dt>{{ k }}</dt><dd>{{ v }}</dd></template></dl>
      </div>

      <div class="d-blk">
        <p class="lab"><span>Its numbers</span></p>
        <div v-for="[k, v] in d.numbers" :key="k" class="line fact-row"><span class="ink3">{{ k }}</span><span class="fact-v"><span>{{ v }}</span></span></div>
      </div>

      <div class="d-blk">
        <p class="lab nmd-p"><span>Steps with other namespaces</span><span class="r">A second</span></p>
        <p v-if="!d.pairs.length" class="none">No step touches it and another namespace.</p>
        <button v-for="p in d.pairs" :key="p.key" class="line nmd-p" type="button" :title="`Open ${p.label}`" @click="emit('go', p.key)">
          <span class="two-l"><span class="name" :class="{ words: p.words }">{{ p.label }}</span><span class="sub">{{ p.same ? 'in the same sub-cluster today' : 'in another sub-cluster: they cross' }}</span></span>
          <span class="r" :class="p.same ? 'ink3' : 'ink2'">{{ p.steps == null ? '–' : rate(p.steps) }}</span>
        </button>
      </div>
      <p v-if="!d.canMove && d.noMove" class="note nmd-n">{{ d.noMove }}</p>
    </div>

    <template v-if="d" #foot>
      <RouterLink class="btn second" :to="queues">Its queues</RouterLink>
      <span class="grow" />
      <button v-if="canAct && d.canMove" class="btn second" type="button" aria-haspopup="dialog" @click="emit('move')">Move to another sub-cluster…</button>
    </template>
  </QDetail>
</template>

<style>
.nmd-p { grid-template-columns: minmax(0, 1fr) 72px; column-gap: 12px; }
.line.nmd-p { min-height: 46px; }
.nmd-n { padding-top: 12px; color: var(--ink3); border-top: 1px solid var(--line); margin: 6px var(--pad) 0; padding-left: 0; padding-right: 0; }
</style>
