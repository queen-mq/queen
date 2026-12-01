<script setup>
// A field that narrows a list. "/" focuses the page's field (the one with
// `slash`); Escape clears it, then leaves it; × clears it.
import { onBeforeUnmount, onMounted, ref } from 'vue'
import { overlayOpen } from './overlay'
import { isPhone, isTouch } from '@/frame/useLayout'
import QIcon from './QIcon.vue'

const props = defineProps({
  modelValue: { type: String, default: '' },
  label: { type: String, required: true },
  placeholder: { type: String, default: '' },
  slash: { type: Boolean, default: false },
  mono: { type: Boolean, default: false },
  list: { type: String, default: null },     // an id of a <datalist>
})
const emit = defineEmits(['update:modelValue', 'enter'])
const input = ref(null)
defineExpose({ focus: () => input.value?.focus() })

function key(e) {
  if (e.key === 'Escape') {
    if (props.modelValue) { e.stopPropagation(); e.preventDefault(); emit('update:modelValue', '') } else input.value?.blur()
  }
  if (e.key === 'Enter') emit('enter')
}
function toField(e) {
  if (e.key !== '/' || e.metaKey || e.ctrlKey || e.altKey || overlayOpen(document.querySelector('.detail') ? 1 : 0)) return
  const t = e.target
  if (t.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/.test(t.tagName)) return
  e.preventDefault()
  input.value?.focus()
  input.value?.select()
}
onMounted(() => { if (props.slash) document.addEventListener('keydown', toField) })
onBeforeUnmount(() => document.removeEventListener('keydown', toField))
</script>

<template>
  <label class="field">
    <QIcon name="search" sm />
    <input
      ref="input" :class="{ mono }" type="search" enterkeyhint="search" :value="modelValue" :placeholder="placeholder || label" :aria-label="label" :list="list"
      autocomplete="off" autocapitalize="off" spellcheck="false" data-own-esc @input="emit('update:modelValue', $event.target.value)" @keydown="key"
    />
    <button v-if="modelValue" class="clear" type="button" aria-label="Clear" title="Clear (Esc)" @click.prevent="emit('update:modelValue', ''); input?.focus()"><QIcon name="close" sm /></button>
    <span v-else-if="slash && !isTouch && !isPhone" class="kbd">/</span>
  </label>
</template>

<style scoped>
.clear { flex: none; display: grid; place-items: center; width: 24px; height: 24px; margin-right: -5px; border-radius: 6px; color: var(--ink2); }
.clear:hover { color: var(--ink); }
.clear:focus-visible { outline: none; box-shadow: inset 0 0 0 2px var(--ink3); }
</style>
