<script setup>
// A switch between a few choices, each a button.
defineProps({
  modelValue: { type: [String, Number, Boolean], default: null },
  options: { type: Array, required: true }, // [{ value, label, n? }]
  label: { type: String, required: true },
})
const emit = defineEmits(['update:modelValue'])
</script>

<template>
  <div class="seg" role="group" :aria-label="label">
    <button v-for="o in options" :key="String(o.value)" type="button" :aria-pressed="modelValue === o.value" @click="emit('update:modelValue', o.value)">
      {{ o.label }}<span v-if="o.n != null" class="n">{{ o.n }}</span>
    </button>
  </div>
</template>
