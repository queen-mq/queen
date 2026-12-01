<script setup>
// What the standby link says, as this cluster knows it: whether it follows
// another one, or others follow it, and how far behind. A standby can be
// promoted from here.
import QApi from '@/ui/QApi.vue'
import QDetail from '@/ui/QDetail.vue'
import QRing from '@/ui/QRing.vue'
import QSkel from '@/ui/QSkel.vue'

defineProps({
  link: { type: Object, required: true },   // clusterViews linkModel
  words: { type: Array, required: true },   // its text, in parts
})
const emit = defineEmits(['close', 'promote'])
</script>

<template>
  <QDetail icon="cluster" title="Standby" words @close="emit('close')">
    <div class="d-b">
      <p v-if="link.loading" class="d-say"><QSkel w="76%" :h="12" /></p>
      <p v-else class="d-say"><QRing :grey="!link.tone" /><span><span v-for="(p, i) in words" :key="i" :class="{ 'mono code-in': p.mono }">{{ p.t }}</span></span></p>
      <p v-if="link.canPromote" class="d-why">Promoting it makes it take writes itself. Its source is not told, so stop that one first.</p>
      <p v-else-if="link.role === 'primary'" class="d-why">A standby is another cluster that replays this one’s log, to take its place. It is promoted from its own console.</p>
      <p class="d-api"><QApi call="GET /api/v1/system/link" /></p>
    </div>
    <template v-if="link.canPromote" #foot>
      <button class="btn second danger" type="button" @click="emit('promote')"><QRing />Promote…</button>
    </template>
  </QDetail>
</template>
