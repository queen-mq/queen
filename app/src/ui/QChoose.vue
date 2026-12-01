<script setup>
// "Which one?", for an action that is about one of many: the list of them, and
// a field that narrows it. It says which was picked; what comes next is the
// page's. Picking changes nothing by itself.
import { computed, ref, watch } from 'vue'
import QDialog from './QDialog.vue'
import QFind from './QFind.vue'
import QMid from './QMid.vue'
import QRing from './QRing.vue'
import QSkelRows from './QSkelRows.vue'
import { whole } from './numbers'

const MOST = 100
const props = defineProps({
  open: { type: Boolean, default: false },
  title: { type: String, required: true },
  where: { type: String, default: '' },     // the cluster
  hint: { type: String, required: true },   // what the field finds
  // [{ key, name, as?, sub, state?, needs?, value, note? }]; null: still being read.
  // `as`: 'words' for a name that is no code, 'error' for a text of up to two
  // lines. Then what it is in, its state, its number, and what that counts.
  rows: { type: Array, default: null },
  none: { type: String, required: true },   // there is nothing to pick
  failed: { type: String, default: '' },    // why they could not be read
})
const emit = defineEmits(['pick', 'cancel'])

const text = ref('')
watch(() => props.open, (on) => { if (on) text.value = '' })
const words = computed(() => text.value.trim().toLowerCase())
const found = computed(() => (props.rows || []).filter((r) => !words.value || `${r.name} ${r.sub}`.toLowerCase().includes(words.value)))
const shown = computed(() => found.value.slice(0, MOST))
// Enter picks the first one found. Its key press ends here (.prevent): the
// dialog that opens next has the focus by then, and would take it as a yes.
function first() { if (words.value && found.value.length) emit('pick', found.value[0].key) }
</script>

<template>
  <QDialog :open="open" :title="title" :where="where" plain @cancel="emit('cancel')">
    <p v-if="failed" class="dlg-bad" role="alert"><QRing /><span>{{ failed }}</span></p>
    <p v-else-if="rows && !rows.length">{{ none }}</p>
    <template v-else>
      <div class="ch-find" @keydown.enter.prevent="first"><QFind v-model="text" :label="hint" :placeholder="hint" /></div>
      <div v-if="!rows" aria-busy="true"><QSkelRows :rows="5" line="ch" bare :cols="['70%', { r: 64 }]" /></div>
      <p v-else-if="!found.length" class="none ch-none" role="status">Nothing here matches “{{ text.trim() }}”.</p>
      <template v-else>
        <button v-for="(r, i) in shown" :key="r.key" class="line ch" :class="{ bare: !i, next: words && !i }" type="button" aria-haspopup="dialog" @click="emit('pick', r.key)">
          <span class="two-l">
            <span v-if="r.as === 'error'" class="ch-err">{{ r.name }}</span>
            <span v-else class="name" :class="{ words: r.as === 'words' }"><QMid :text="r.name" /></span>
            <span class="sub">
              <span v-if="r.state" class="state" :class="{ calm: !r.needs }"><QRing :grey="!r.needs" />{{ r.state }}</span>
              <QMid class="mono code-in" :text="r.sub" :end="10" />
            </span>
          </span>
          <span class="ch-n"><span class="ink">{{ r.value }}</span><span v-if="r.note" class="ink3">{{ r.note }}</span></span>
        </button>
        <p v-if="found.length > MOST" class="none ch-none">The first {{ whole(MOST) }} of {{ whole(found.length) }}. Write a few letters to find another.</p>
      </template>
    </template>
  </QDialog>
</template>

<style>
.ch-find { position: sticky; top: -4px; z-index: 1; padding: 4px 0 8px; background: var(--card); }
.ch-find .field { width: 100%; max-width: none; }
.dlg .line.ch { width: 100%; margin: 0; min-height: 56px; padding: 8px 0; grid-template-columns: minmax(0, 1fr) auto; column-gap: 18px; }
.ch.next:not(:hover)::before { background: var(--hover); }
.ch .sub { gap: 0 10px; }
.ch .sub > .state { flex: none; gap: 6px; font-size: inherit; color: inherit; }
.two-l > .ch-err { display: -webkit-box; -webkit-line-clamp: 2; -webkit-box-orient: vertical; font: 500 var(--t-sec)/1.45 var(--mono); font-feature-settings: var(--code); white-space: normal; overflow-wrap: anywhere; }
.ch-n { display: grid; justify-items: end; line-height: 18px; white-space: nowrap; font-variant-numeric: tabular-nums; }
.ch-n > .ink3:last-child:not(:first-child) { font-size: var(--t-label); }
.dlg-b > .ch-none { padding: 14px 0 2px; font-size: var(--t-sec); }
</style>
