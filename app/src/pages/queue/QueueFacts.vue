<script setup>
// What a queue holds and the options that matter most, each opening its tab.
import { computed } from 'vue'
import { useRoute } from 'vue-router'
import { groupAttention } from '@/composables/useAttention'
import { span } from '@/console/words'
import QIcon from '@/ui/QIcon.vue'
import QNumbers from '@/ui/QNumbers.vue'
import { bytes, whole } from '@/ui/numbers'
import { tabTo } from './tabs'
import { readerRows, taskRow } from '@/console/queues/queueFactsRows'

const props = defineProps({
  q: { type: Object, required: true },      // useQueuePage()
  name: { type: String, required: true },
  tight: { type: Boolean, default: false },
})
const route = useRoute()
const to = (id, more) => tabTo(props.name, id, route.query, more)
const num = (v) => (v == null ? null : whole(v))
const time = (s) => (Number(s) > 0 ? span(Number(s)) : 'off')

const rows = computed(() => {
  const r = props.q.row.value
  const groups = props.q.groupsKnown.value ? props.q.groups.value : null
  const behind = (groups || []).filter((g) => ['warn', 'bad'].includes(groupAttention(g, props.q.linesFor))).length
  const o = r?.options || {}
  const keep = o.retentionEnabled === true
  const t = props.q.timers.value
  return [
    [
      { label: 'Messages stored', value: r ? num(r.messages?.total ?? 0) : null, note: r?.retainedBytes ? bytes(r.retainedBytes) : '', to: to('messages') },
      { label: 'Partitions', value: r ? num(r.partitions ?? 0) : null, note: '', to: to('partitions') },
      { label: 'Consumer groups', value: props.q.readersUnknown.value ? '–' : groups ? whole(groups.length) : null, note: groups?.length ? `${whole(behind)} behind` : '', to: to('groups') },
    ],
    [
      { label: 'Dead letters', value: r ? num(r.messages?.deadLetter ?? 0) : null, to: to('dead'), chevron: !!r?.messages?.deadLetter },
      ...(['absent', 'gated'].includes(props.q.timersOff.value) ? [] : [{ label: 'Scheduled', value: t ? `${whole(t.rows.length)}${t.more ? '+' : ''}` : props.q.timersError.value ? '–' : null, title: t?.more ? `The first ${whole(t.rows.length)} by key were read` : '', to: to('scheduled') }]),
      ...readerRows(r),
    ],
    [
      { label: 'Namespace', value: r ? r.namespace || 'none' : null, mono: !!r?.namespace, to: to('settings') },
      taskRow(r, to('settings')),
      { label: 'Lease time', value: r ? (o.leaseTime == null ? '–' : `${whole(o.leaseTime)} s`) : null, to: to('settings') },
      { label: 'Retry limit', value: r ? (o.retryLimit == null ? '–' : whole(o.retryLimit)) : null, quiet: false, to: to('settings') },
      { label: 'Dedup window', value: r ? time(o.dedupWindowSeconds) : null, to: to('settings') },
      { label: 'Retention window', value: r ? (keep ? time(o.retentionSeconds) : 'off') : null, note: keep && Number(o.retentionSeconds) > 0 ? 'read or not' : '', title: 'Messages older than this are deleted, read or not', to: to('settings') },
      { label: 'Completed retention', value: r ? (keep ? time(o.completedRetentionSeconds) : 'off') : null, note: keep && Number(o.completedRetentionSeconds) > 0 ? 'once all read' : '', title: 'Messages older than this are deleted once every group has read them', to: to('settings') },
    ],
  ]
})
</script>

<template>
  <section class="card under" aria-labelledby="qf-title">
    <div class="card-h"><QIcon name="entities" /><h2 id="qf-title" class="t-title">In this queue</h2></div>
    <QNumbers :groups="rows" :tight="tight" halves :settled="!!(q.error.value || q.groupsError.value)" />
  </section>
</template>
