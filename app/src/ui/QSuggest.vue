<script setup>
// A field with what the cluster already uses under it, each with a note (how
// many queues have it). Anything else is typed as it is. Escape closes the
// list before what is around it.
import { computed, ref } from 'vue'
import { useEscape, useId } from './overlay'

const props = defineProps({
  modelValue: { type: String, default: '' },
  options: { type: Array, default: () => [] },   // [{ value, note? }]
  id: { type: String, default: undefined },
  noteId: { type: String, default: undefined },
  label: { type: String, default: undefined },   // when no <label> names it
  placeholder: { type: String, default: '' },
  most: { type: Number, default: 7 },
  bad: { type: Boolean, default: false },
})
const emit = defineEmits(['update:modelValue', 'enter'])
const listId = useId('sug')
const open = ref(false)
const at = ref(-1)
const list = computed(() => {
  const t = (props.modelValue || '').trim().toLowerCase()
  return props.options.filter((o) => o.value && o.value !== props.modelValue && (!t || o.value.toLowerCase().includes(t))).slice(0, props.most)
})
const shown = computed(() => open.value && list.value.length > 0)
useEscape(shown, () => { open.value = false })

function pick(v) { emit('update:modelValue', v); open.value = false; at.value = -1 }
function type(e) { emit('update:modelValue', e.target.value); open.value = true; at.value = -1 }
function key(e) {
  if (e.key === 'ArrowDown') { e.preventDefault(); open.value = true; at.value = Math.min(list.value.length - 1, at.value + 1) }
  else if (e.key === 'ArrowUp') { e.preventDefault(); at.value = Math.max(-1, at.value - 1) }
  else if (e.key === 'Enter') {
    if (shown.value && list.value[at.value]) { e.preventDefault(); pick(list.value[at.value].value) } else { open.value = false; emit('enter', e) }
  }
}
</script>

<template>
  <div class="sug">
    <span class="field" :class="{ bad }">
      <slot />
      <input
        :id="id" class="mono" type="text" autocomplete="off" autocapitalize="off" spellcheck="false" role="combobox" aria-autocomplete="list" :value="modelValue" :placeholder="placeholder"
        :aria-label="label" :aria-describedby="noteId" :aria-invalid="bad || undefined" :aria-expanded="shown" :aria-controls="shown ? listId : undefined" :aria-activedescendant="shown && at >= 0 ? `${listId}-${at}` : undefined"
        @input="type" @focus="open = true" @blur="open = false" @keydown="key"
      />
    </span>
    <div v-if="shown" :id="listId" class="sug-list menu scroll" role="listbox">
      <button
        v-for="(o, i) in list" :id="`${listId}-${i}`" :key="o.value" class="mi" type="button" role="option" tabindex="-1" :aria-selected="i === at"
        @mousedown.prevent @click="pick(o.value)"
      >
        <span class="mono ell">{{ o.value }}</span><span v-if="o.note" class="note">{{ o.note }}</span>
      </button>
    </div>
  </div>
</template>

<style>
.sug { position: relative; min-width: 0; }
.sug .field { width: 100%; }
.sug-list.menu { position: absolute; inset: calc(100% + 4px) 0 auto; max-height: 290px; }
</style>
