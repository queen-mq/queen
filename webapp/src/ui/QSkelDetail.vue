<script setup>
// A detail that is still being read: what it says, its facts, and the value
// under them (or beside them, when it is read across the page).
import QSkel from './QSkel.vue'

defineProps({
  facts: { type: Array, default: () => ['40%', '62%', '50%', '34%'] },   // a width each
  value: { type: Boolean, default: false },
})
const LINES = ['8%', '46%', '58%', '38%', '64%', '30%', '52%', '42%', '8%']
</script>

<template>
  <div class="d-l" aria-busy="true">
    <div class="d-b">
      <p class="d-say"><QSkel w="72%" :h="12" /></p>
      <dl class="dl">
        <template v-for="(w, i) in facts" :key="i"><dt><QSkel :w="52" /></dt><dd><QSkel :w="w" /></dd></template>
      </dl>
    </div>
  </div>
  <div v-if="value" class="d-pay" aria-hidden="true">
    <p class="d-pay-h"><QSkel :w="54" :h="9" /></p>
    <p class="code sk-code"><span v-for="(w, i) in LINES" :key="i" :class="{ in2: i && i < LINES.length - 1 }"><QSkel :w="w" :h="9" /></span></p>
  </div>
</template>

<style>
.sk-code > span { display: block; height: 19px; }
.sk-code > .in2 { padding-left: 16px; }
</style>
