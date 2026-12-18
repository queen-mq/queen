<script setup>
// One move: where it is, in plain words; its steps as a timeline, rings on a
// pipe as the Entities timeline draws them (the first step at the top); when
// it started and ended, its estimated pause and the pause it made; what it
// copied; its error when it failed; and, for an operator, Cancel (until the
// switch) and Undo (while the old copy is kept), each behind its dialog.
import { computed } from 'vue'
import { moveDetail } from '@/console/cluster/moves'
import { clock } from '@/console/useWindow'
import { dayTime } from '@/console/when'
import QDetail from '@/ui/QDetail.vue'
import QRing from '@/ui/QRing.vue'

const props = defineProps({
  move: { type: Object, required: true },   // a move of catalog.js readCluster
  canAct: { type: Boolean, default: false },
  tabTo: { type: Function, required: true },
})
const emit = defineEmits(['close', 'cancel', 'undo'])
const d = computed(() => moveDetail(props.move, { clock: (ms) => clock(ms), when: dayTime }))
const many = computed(() => props.move.namespaces.length > 1)
const nsTo = (name) => props.tabTo('namespaces', { namespace: name || '-', ...(props.move.tenant ? { tenant: props.move.tenant } : {}) })
</script>

<template>
  <QDetail icon="to" :title="d.title" :words="many" tall @close="emit('close')">
    <div class="d-scroll">
      <div class="d-b">
        <p class="d-say"><QRing :grey="!d.says.needs" /><span>{{ d.says.text }}</span></p>
        <p class="d-on apart mvd-on"><RouterLink v-for="n in move.namespaces" :key="n" class="in" :class="{ mono: !!n }" :to="nsTo(n)">{{ n || 'no namespace' }}</RouterLink><span class="mono">{{ move.id }}</span></p>
      </div>

      <div class="d-blk">
        <p class="lab"><span>Its steps</span></p>
        <ol class="mvd-t" aria-label="Its steps">
          <li v-for="(s, i) in d.steps" :key="s.key" class="mvd-r" :class="[s.state, { 'mvd-first': i === 0, 'mvd-last': i === d.steps.length - 1 }]">
            <span class="mvd-at num">{{ s.at ? clock(s.at, true) : '' }}</span>
            <span class="mvd-m" aria-hidden="true"><QRing :grey="!s.needs" class="mvd-o" /></span>
            <span class="mvd-w">{{ s.words }}<span v-if="s.until" class="ink3"> until {{ clock(s.until) }}</span><span v-if="s.state === 'now'" class="vh"> (now)</span></span>
          </li>
        </ol>
      </div>

      <div class="d-blk">
        <p class="lab"><span>When</span></p>
        <div v-for="[k, v] in d.facts.filter(([k]) => !['Namespaces', 'Tenant'].includes(k))" :key="k" class="line fact-row"><span class="ink3">{{ k }}</span><span class="fact-v"><span>{{ v }}</span></span></div>
      </div>

      <div class="d-blk">
        <p class="lab"><span>What it copied</span></p>
        <div v-for="[k, v] in d.copied" :key="k" class="line fact-row"><span class="ink3">{{ k }}</span><span class="fact-v"><span>{{ v }}</span></span></div>
      </div>

      <div v-if="d.error" class="d-blk mvd-e">
        <p class="lab"><span>Its error</span></p>
        <p class="d-err">{{ d.error.code ? `${d.error.code}: ` : '' }}{{ d.error.message || 'The broker said no more.' }}</p>
      </div>
    </div>

    <template v-if="canAct && (d.canCancel || d.canUndo)" #foot>
      <span class="ell ink3 mvd-f">{{ d.canUndo ? (d.until ? `It can be undone until ${clock(d.until)}` : 'It can be undone while the old copy is kept') : 'It can be called off until the switch' }}</span>
      <span class="grow" />
      <button v-if="d.canCancel" class="btn second" type="button" aria-haspopup="dialog" @click="emit('cancel')">Cancel…</button>
      <button v-if="d.canUndo" class="btn second" type="button" aria-haspopup="dialog" @click="emit('undo')">Undo…</button>
    </template>
  </QDetail>
</template>

<style>
.mvd-on { margin: 10px 0 0; }
/* its steps: rings on a pipe, the first at the top (the Entities timeline's shape) */
.mvd-t { margin: 0; padding: 0 var(--pad) 8px; list-style: none; }
.mvd-r { display: grid; grid-template-columns: 62px 22px minmax(0, 1fr); column-gap: 12px; align-items: center; min-height: 34px; font-size: var(--t-sec); }
.mvd-at { color: var(--ink3); font-size: var(--t-label); }
.mvd-m { position: relative; align-self: stretch; display: grid; place-items: center; }
.mvd-m::before { content: ''; position: absolute; top: 0; bottom: 0; left: calc(50% - 1px); width: 2px; background: var(--track); }
.mvd-r.mvd-first > .mvd-m::before { top: 50%; }
.mvd-r.mvd-last > .mvd-m::before { bottom: 50%; }
.mvd-r.mvd-first.mvd-last > .mvd-m::before { display: none; }
.ring.mvd-o { position: relative; box-sizing: content-box; padding: 3px; border-radius: 50%; background: var(--card); }
.mvd-w { min-width: 0; color: var(--ink2); overflow-wrap: anywhere; }
.mvd-r.now > .mvd-w, .mvd-r.end > .mvd-w { color: var(--ink); font-weight: 500; }
.mvd-r.next > .mvd-w { color: var(--ink3); }
.mvd-e .d-err { margin: 0 var(--pad) 12px; }
.mvd-f { font-size: var(--t-sec); }
</style>
