<script setup>
// The keys, and what the marks mean.
import QDialog from '@/ui/QDialog.vue'
import QRing from '@/ui/QRing.vue'
import { SECTIONS } from './sections'

defineProps({ open: { type: Boolean, default: false } })
const emit = defineEmits(['close'])
const KEYS = [
  ['Search', '⌘ K'],
  ['Find in the list', '/'],
  ['Refresh now', 'R'],
  ['Back to live', 'L'],
  ['Next or previous row, with a detail open', '↑ ↓'],
  ['Read a chart, when it is focused', '← →'],
  ['Close what is open', 'Esc'],
  ['This help', '?'],
]
</script>

<template>
  <QDialog :open="open" title="Help and keys" plain @cancel="emit('close')">
    <div class="help">
      <dl>
        <div v-for="[what, key] in KEYS" :key="what"><dt>{{ what }}</dt><dd class="kbd">{{ key }}</dd></div>
      </dl>
      <div>
        <dl>
          <div v-for="s in SECTIONS" :key="s.id"><dt>{{ s.label }}</dt><dd class="kbd">{{ s.key ? `G ${s.key}` : '⌘ ,' }}</dd></div>
          <div><dt>Dead letters</dt><dd class="kbd">G D</dd></div>
        </dl>
      </div>
    </div>
    <div class="marks">
      <p><QRing />A red ring: it needs you. It will not fix itself.</p>
      <p><QRing grey />A grey ring: it is fine, or it is catching up on its own.</p>
    </div>
  </QDialog>
</template>

<style scoped>
.help { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 0 32px; }
.help dl > div { display: flex; align-items: baseline; justify-content: space-between; gap: 16px; padding: 6px 0; font-size: var(--t-sec); }
.help dt { color: var(--ink2); }
.help dd { flex: none; white-space: nowrap; }
.marks { display: grid; gap: 6px; margin-top: 14px; padding-top: 14px; border-top: 1px solid var(--line); font-size: var(--t-sec); color: var(--ink2); }
.marks p { display: flex; align-items: center; gap: 10px; }
@media (max-width: 599.98px) { .help { grid-template-columns: minmax(0, 1fr); } }
</style>
