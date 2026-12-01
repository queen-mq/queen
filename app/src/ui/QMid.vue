<script setup>
// A name or an id that may not fit: it is cut before its last characters, so
// names that start the same still differ. The whole of it is read out, and
// shows on hover.
import { computed } from 'vue'

const props = defineProps({
  text: { type: String, default: '' },
  end: { type: Number, default: 8 },   // how many characters always show
  noTip: { type: Boolean, default: false },  // what it is in has a tooltip
})
// Not in the middle of a character made of two.
const at = computed(() => {
  const t = props.text
  if (t.length <= props.end + 4) return t.length
  const i = t.length - props.end
  return /[\uDC00-\uDFFF]/.test(t[i]) ? i - 1 : i
})
</script>

<template>
  <span class="mid" :title="noTip ? undefined : text"><span class="vh">{{ text }}</span><span class="mid-a" aria-hidden="true" :style="{ '--mid-b': text.length - at }">{{ text.slice(0, at) }}</span><span v-if="at < text.length" class="mid-b" aria-hidden="true">{{ text.slice(at) }}</span></span>
</template>

<style>
.mid { display: flex; min-width: 0; max-width: 100%; }
/* a whole number of characters (the names are all one width), so nothing is
   left between the … and the end. Widths are rounded to a 64th of a pixel, so
   a tenth of one more, or a width a hair too small would lose a character */
.mid-a { flex: 0 1 auto; min-width: 0; max-width: calc(round(down, calc(100% - var(--mid-b) * 1ch + .05px), 1ch) + .1px); overflow: hidden; text-overflow: ellipsis; white-space: pre; }
.mid-b { flex: none; white-space: pre; }
</style>
