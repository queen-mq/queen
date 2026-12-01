<script setup>
// Which queues to read: every queue, one queue, a namespace or a task. A
// button that says which; its list has the namespaces, and the queues and
// tasks that match what you type.
import { computed, ref, watch } from 'vue'
import QIcon from '@/ui/QIcon.vue'
import QMenu from '@/ui/QMenu.vue'
import QMid from '@/ui/QMid.vue'
import { plural } from '@/ui/numbers'

const props = defineProps({
  queue: { type: String, default: '' },
  namespace: { type: String, default: '' },
  task: { type: String, default: '' },
  queues: { type: Array, default: () => [] },   // the queue list: [{ name, namespace, task }]
})
const emit = defineEmits(['pick'])
const open = ref(false)
const find = ref('')
watch(open, (o) => { if (o) find.value = '' })

function counted(key) {
  const m = new Map()
  for (const q of props.queues || []) {
    const v = q?.[key]
    if (typeof v === 'string' && v) m.set(v, (m.get(v) || 0) + 1)
  }
  return [...m.entries()].map(([value, n]) => ({ kind: key, value, note: plural(n, 'queue') })).sort((a, b) => a.value.localeCompare(b.value))
}
const namespaces = computed(() => counted('namespace'))
const tasks = computed(() => counted('task'))
const text = computed(() => find.value.trim().toLowerCase())
const options = computed(() => {
  const t = text.value
  if (!t) return namespaces.value
  const has = (v) => v.toLowerCase().includes(t)
  const starts = (v) => (v.toLowerCase().startsWith(t) ? 0 : 1)
  const queues = (props.queues || [])
    .filter((q) => typeof q?.name === 'string' && has(q.name))
    .sort((a, b) => starts(a.name) - starts(b.name) || a.name.localeCompare(b.name))
    .slice(0, 12)
    .map((q) => ({ kind: 'queue', value: q.name, note: '' }))
  // A namespace first: there are few of them, and each is the widest choice.
  return [...namespaces.value.filter((o) => has(o.value)).slice(0, 4), ...queues, ...tasks.value.filter((o) => has(o.value)).slice(0, 4)]
})
const on = computed(() => {
  for (const kind of ['queue', 'namespace', 'task']) if (props[kind]) return { kind, value: props[kind] }
  return null
})
const isOn = (o) => on.value?.kind === o.kind && on.value.value === o.value
function pick(o, close) {
  emit('pick', { queue: '', namespace: '', task: '', ...(o ? { [o.kind]: o.value } : {}) })
  close()
}
</script>

<template>
  <QMenu v-model:open="open" side="bottom-start" :width="380" label="Which queues" role="dialog" match-width>
    <template #trigger="{ toggle, attrs }">
      <button class="pick wp" type="button" v-bind="attrs" :aria-label="`Which queues: ${on ? `${on.kind} ${on.value}` : 'every queue'}`" @click="toggle">
        <span v-if="!on">Every queue</span>
        <template v-else><span v-if="on.kind !== 'queue'" class="wp-kind">{{ on.kind }}</span><QMid class="mono" :text="on.value" /></template>
        <QIcon name="down" sm />
      </button>
    </template>
    <template #default="{ close }">
      <label class="field wp-find">
        <QIcon name="search" sm />
        <input
          v-model="find" type="search" placeholder="Find a queue, a namespace or a task" aria-label="Find a queue, a namespace or a task"
          autocomplete="off" autocapitalize="off" spellcheck="false" @keydown.enter.prevent="text && options[0] && pick(options[0], close)"
        />
      </label>
      <button class="mi wp-i" type="button" :aria-current="!on || undefined" @click="pick(null, close)">Every queue</button>
      <span class="sep" aria-hidden="true" />
      <button
        v-for="(o, i) in options" :key="`${o.kind}:${o.value}`" class="mi wp-i" :class="{ next: text && i === 0 }" type="button"
        :aria-current="isOn(o) || undefined" @click="pick(o, close)"
      >
        <span v-if="text && o.kind !== 'queue'" class="wp-kind">{{ o.kind }}</span>
        <QMid class="mono" :text="o.value" />
        <span v-if="o.note" class="note">{{ o.note }}</span>
      </button>
      <p v-if="text && !options.length" class="say">No queue, namespace or task has “{{ find.trim() }}” in its name.</p>
      <p v-else-if="!text" class="say">{{ options.length ? 'These are the namespaces. ' : '' }}Type to find a queue or a task.</p>
    </template>
  </QMenu>
</template>

<style>
.wp { flex: 1 1 0; gap: 8px; text-align: left; }
.wp .mono { font-size: var(--t-sec); }
.wp-find { margin: 2px 2px 6px; }
.wp-kind { flex: none; font-weight: 400; color: var(--ink3); }
.menu .wp-i.next:not(:hover), .menu .wp-i[aria-current] { background: var(--hover); }
</style>
