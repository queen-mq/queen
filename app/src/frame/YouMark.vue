<script setup>
// You, in a disc: the first letter of your name, or a person with no sign-in.
import { computed, onMounted, ref, watch } from 'vue'
import QIcon from '@/ui/QIcon.vue'
import { useFrame } from './useFrame'
import { inkMiddle, letterOf } from './you'

const frame = useFrame()
const letter = computed(() => (frame.user.value.email ? letterOf(frame.user.value.name) : ''))

// The middle of the letter's ink goes in the middle of the disc, measured in
// the font it is drawn in (Jost, where there is no Futura, loads a bit later).
const text = ref(null)
const mid = ref({ x: 0, y: 0 })
function center() {
  if (!text.value) return
  const { fontWeight, fontSize, fontFamily } = getComputedStyle(text.value)
  const pen = document.createElement('canvas').getContext('2d')
  if (!pen) return
  pen.font = `${fontWeight} ${fontSize} ${fontFamily}`
  mid.value = inkMiddle(pen.measureText(letter.value))
}
onMounted(() => { center(); document.fonts?.ready?.then(center) })
watch(letter, center, { flush: 'post' })
</script>

<template>
  <span class="you-mark" aria-hidden="true">
    <svg v-if="letter" viewBox="0 0 30 30"><text ref="text" :x="15 - mid.x" :y="15 + mid.y">{{ letter }}</text></svg>
    <QIcon v-else name="user" />
  </span>
</template>

<style>
.you-mark { flex: none; width: 30px; height: 30px; display: grid; place-items: center; border-radius: 50%; background: var(--tile-on); color: var(--ink2); }
.you-mark > svg:not(.ico) { width: 100%; height: 100%; }
.you-mark text { fill: currentColor; font: 500 var(--t-title)/1 var(--display); }
.you-mark > .ico { width: 60%; height: 60%; color: var(--ink2); }
</style>
