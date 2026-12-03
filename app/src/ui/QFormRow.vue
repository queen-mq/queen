<script setup>
// A field of a form: what it is, the control, and a note under it. An error
// takes the note's place, with a yellow ring, and the control says so too.
import { computed, provide } from 'vue'
import QRing from './QRing.vue'
import { useId } from './overlay'

const props = defineProps({
  label: { type: String, required: true },
  note: { type: String, default: '' },
  error: { type: String, default: '' },
  group: { type: Boolean, default: false },   // the control is several buttons, not one field
  wide: { type: Boolean, default: false },    // both columns of a form
})
const id = useId('field')
const noteId = `${id}-note`
provide('field', { id, noteId: computed(() => (props.error || props.note ? noteId : undefined)), error: computed(() => !!props.error) })
</script>

<template>
  <div class="frow" :class="{ wide }" :role="group ? 'group' : undefined" :aria-labelledby="group ? `${id}-label` : undefined">
    <component :is="group ? 'span' : 'label'" :id="`${id}-label`" class="frow-l" :for="group ? undefined : id">{{ label }}</component>
    <slot :id="id" :note-id="error || note || $slots.note ? noteId : undefined" :bad="!!error" />
    <p v-if="error" :id="noteId" class="frow-n bad" role="alert"><QRing /><span>{{ error }}</span></p>
    <p v-else-if="$slots.note || note" :id="noteId" class="frow-n"><slot name="note">{{ note }}</slot></p>
  </div>
</template>
