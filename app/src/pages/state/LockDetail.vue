<script setup>
// One lock or semaphore (stateViews.lockRows): who holds it, since when, and
// when its lease ends. Nothing here takes or frees one: its holder renews it,
// and a lease that is not renewed ends by itself.
import { computed } from 'vue'
import { inOrAgo, leaseLeft } from '@/console/state/stateViews'
import { nowMs } from '@/console/useWindow'
import { ago, fullTime } from '@/console/when'
import { span } from '@/console/words'
import QDetail from '@/ui/QDetail.vue'
import { plural, whole } from '@/ui/numbers'

const props = defineProps({ lock: { type: Object, default: null } })   // null: not held now
const emit = defineEmits(['close'])
const l = computed(() => props.lock)
const one = computed(() => (l.value?.kind === 'lock' ? l.value.holders[0] : null))
const left = (ms) => { const t = leaseLeft(ms, nowMs.value); return t === 'ending' ? t : `${t} left` }
</script>

<template>
  <QDetail icon="lock" :title="l?.name || 'Not held now'" :words="!l" @close="emit('close')">
    <div class="d-scroll">
      <div v-if="!l" class="d-b"><p class="d-say"><span>It was released, or its lease ended.</span></p></div>
      <template v-else>
        <div class="d-b">
          <p class="d-say"><span>{{ l.kind === 'lock' ? 'A lock: one holder at a time.' : `A semaphore, with ${plural(l.holders.length, 'holder')} now.` }}</span></p>
          <dl v-if="one" class="dl">
            <template v-if="l.namespace"><dt>Namespace</dt><dd class="mono">{{ l.namespace }}</dd></template>
            <dt>Held by</dt><dd :class="one.owner ? 'mono' : 'ink3'">{{ one.owner || 'no owner given' }}</dd>
            <dt>Since</dt><dd>{{ fullTime(l.sinceMs) }}<span v-if="l.sinceMs" class="ink3"> for {{ span((nowMs - l.sinceMs) / 1000) }}</span></dd>
            <dt>Lease</dt><dd>{{ one.lifetime ? `${span(one.lifetime)} from each renewal` : '–' }}</dd>
            <dt>Renewed</dt><dd>{{ one.renewedMs ? ago(one.renewedMs) : '–' }}</dd>
            <dt>Ends</dt><dd>{{ leaseLeft(l.endsMs, nowMs) === 'ending' ? 'now, unless it is renewed' : `${inOrAgo(l.endsMs, nowMs)}, unless it is renewed` }}</dd>
            <dt>Token</dt><dd>{{ whole(one.token) }}</dd>
          </dl>
          <dl v-else-if="l.namespace" class="dl">
            <dt>Namespace</dt><dd class="mono">{{ l.namespace }}</dd>
          </dl>
          <p class="d-why ld-note">{{ one ? 'A transaction guarded by this lock commits only while its holder still has it.' : 'Its limit is what its holders ask for: the broker does not keep it.' }} To free it, stop {{ one ? 'its holder' : 'a holder' }}.</p>
        </div>
        <div v-if="!one" class="d-blk">
          <p class="lab ld-h"><span>Held by</span><span class="r">For</span><span class="r">Lease</span></p>
          <div v-for="h in l.holders" :key="h.key" class="line ld-h" :title="`Slot ${h.slot}`">
            <span class="name soft" :class="{ words: !h.owner }">{{ h.owner || 'no owner given' }}</span>
            <span class="r ink2">{{ h.sinceMs ? span((nowMs - h.sinceMs) / 1000) : '–' }}</span><span class="r ink2">{{ left(h.endsMs) }}</span>
          </div>
        </div>
      </template>
    </div>
  </QDetail>
</template>

<style>
.ld-note { margin-top: 14px; }
.ld-h { grid-template-columns: minmax(0, 1fr) 76px 76px; column-gap: 12px; }
</style>
