<script setup>
// One choice of a list, in a button that says it: "Measure pushed".
import { computed, ref } from 'vue'
import QIcon from './QIcon.vue'
import QMenu from './QMenu.vue'

const props = defineProps({
  modelValue: { type: [String, Number, Boolean], default: null },
  options: { type: Array, required: true },  // [{ value, label, note?, short?, words? }]: `words` is not a name, so never mono
  label: { type: String, required: true },   // what is being picked
  prefix: { type: String, default: '' },     // quiet words before the value
  side: { type: String, default: 'bottom-end' },
  width: { type: Number, default: 220 },
  block: { type: Boolean, default: false },  // as wide as its place
  mono: { type: Boolean, default: false },
  disabled: { type: Boolean, default: false },
  placeholder: { type: String, default: 'Pick one' },
  icon: { type: String, default: '' },       // only this icon in the button; the choice is in its label
})
const emit = defineEmits(['update:modelValue'])
const open = ref(false)
const picked = computed(() => props.options.find((o) => o.value === props.modelValue) || null)
function pick(o, close) { emit('update:modelValue', o.value); close() }
</script>

<template>
  <QMenu v-model:open="open" :side="side" :width="width" :label="label" role="listbox" match-width>
    <template #trigger="{ toggle, attrs }">
      <button v-if="icon" class="pick only" type="button" v-bind="attrs" :aria-label="`${label}: ${picked?.label ?? placeholder}`" :title="`${label}: ${picked?.label ?? placeholder}`" :disabled="disabled" @click="toggle"><QIcon :name="icon" /></button>
      <button v-else class="pick" :class="{ block }" type="button" v-bind="attrs" :aria-label="`${label}: ${picked?.label ?? placeholder}`" :disabled="disabled" @click="toggle">
        <span class="ell"><span v-if="prefix" class="k">{{ prefix }}</span><span :class="{ mono: mono && !picked?.words, ink3: !picked }">{{ picked ? picked.short || picked.label : placeholder }}</span></span>
        <QIcon name="down" sm />
      </button>
    </template>
    <template #default="{ close }">
      <button v-for="o in options" :key="String(o.value)" class="mi" type="button" role="option" :aria-selected="o.value === modelValue" @click="pick(o, close)">
        <span :class="{ mono: mono && !o.words }">{{ o.label }}</span>
        <span v-if="o.note" class="note">{{ o.note }}</span>
      </button>
    </template>
  </QMenu>
</template>

<style scoped>
.pick.block { width: 100%; }
.pick.only { flex: none; width: 40px; justify-content: center; padding: 0; }
.pick.only > .ico { margin: 0; }
</style>
