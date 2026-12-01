<script setup>
// One stream of a queue: whether it keeps up and closes its windows, what it
// reads and as which group, where its results go, and what its state holds.
import { computed } from 'vue'
import { ago, fullTime } from '@/console/when'
import { span } from '@/console/words'
import QDetail from '@/ui/QDetail.vue'
import QRing from '@/ui/QRing.vue'
import { plural, whole } from '@/ui/numbers'

const props = defineProps({
  row: { type: Object, required: true },
  overdueMs: { type: Number, default: 300_000 },   // a window is past its end this long after it
  unlisted: { type: String, default: '' },         // why the streams of the queues are not listed
})
const emit = defineEmits(['close'])
const r = computed(() => props.row)
const queue = (name) => `/queues/${encodeURIComponent(name)}`
const says = computed(() => {
  const x = r.value
  const out = []
  if (x.overdue) out.push({ needs: true, text: `${plural(x.overdue, 'window')} ended more than ${span(props.overdueMs / 1000)} ago and never closed${x.oldestOverdue ? `, the oldest ${ago(x.oldestOverdue)}` : ''}, so ${x.overdue === 1 ? 'its result was' : 'their results were'} never sent.` })
  if (x.needs && !x.overdue) out.push({ needs: true, text: `It is ${span(x.lag)} behind, with ${plural(x.waiting, 'message')} waiting on ${plural(x.partitionsBehind, 'partition')}.` })
  else if (x.lag > 0) out.push({ text: `${span(x.lag)} behind, and within its queue’s lines.` })
  else if (!out.length) out.push({ text: x.group ? 'It keeps up.' : 'Its group has not read yet.' })
  return out
})
</script>

<template>
  <QDetail icon="streams" :title="r.name" @close="emit('close')">
    <div class="d-scroll"><div class="d-b">
      <p v-for="s in says" :key="s.text" class="d-say"><QRing :grey="!s.needs" /><span>{{ s.text }}</span></p>
      <p v-if="r.overdue" class="d-why">A runner closes a quiet window on its next idle pass. If none does, look at the runner, and at who holds those partitions.</p>
      <dl class="dl">
        <dt>Reads</dt><dd><RouterLink class="in mono" :to="queue(r.source)">{{ r.source }}</RouterLink></dd>
        <template v-if="r.groupName"><dt>As group</dt><dd><RouterLink class="in mono" :to="{ path: queue(r.source), query: { tab: 'groups', group: r.groupName } }">{{ r.groupName }}</RouterLink></dd></template>
        <template v-if="r.sink"><dt>Writes to</dt><dd><RouterLink class="in mono" :to="queue(r.sink)">{{ r.sink }}</RouterLink></dd></template>
        <template v-if="r.state">
          <dt>Windows</dt><dd>{{ whole(r.state.windows) }}{{ r.exact ? '' : ' or more' }} open, on {{ plural(r.state.partitions, 'partition') }}</dd>
          <dt>State</dt><dd>{{ plural(r.state.rows, 'row') }}<span v-if="r.lastWrite" class="ink3">, written {{ ago(r.lastWrite) }}</span></dd>
        </template>
        <template v-if="r.created"><dt>Since</dt><dd>{{ fullTime(r.created) }}<span v-if="r.updated && r.updated !== r.created" class="ink3">, changed {{ ago(r.updated) }}</span></dd></template>
        <template v-if="r.hash"><dt>Config</dt><dd class="mono">{{ r.hash }}</dd></template>
        <template v-if="r.queryId"><dt>Query id</dt><dd class="mono">{{ r.queryId }}</dd></template>
      </dl>
      <p v-if="r.derived" class="d-why sd-note">{{ unlisted }}, so this one is known only by its group: not where it writes, nor its windows.</p>
    </div></div>
    <template #foot>
      <RouterLink class="btn second" :to="queue(r.source)">Open its queue</RouterLink>
      <RouterLink v-if="r.sink" class="btn second" :to="queue(r.sink)">Where it writes</RouterLink>
    </template>
  </QDetail>
</template>

<style>
.sd-note { margin-top: 14px; }
</style>
