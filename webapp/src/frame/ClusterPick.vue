<script setup>
// The cluster you are on, by name; with more than one, a click changes it. A
// change reads everything again for the new one (stores/identity.js).
import { computed, ref } from 'vue'
import QIcon from '@/ui/QIcon.vue'
import QMenu from '@/ui/QMenu.vue'
import { useFrame } from './useFrame'

const frame = useFrame()
const open = ref(false)
const many = computed(() => frame.clusters.value.length > 1)
function pick(c, close) { close(); if (!c.on) frame.switchCluster(c.id) }
</script>

<template>
  <QMenu v-if="many" v-model:open="open" side="top-start" :width="200" label="Cluster" role="listbox" match-width>
    <template #trigger="{ toggle, attrs }">
      <button class="srow" type="button" v-bind="attrs" :title="`${frame.cluster.value.name}: change cluster`" @click="toggle">
        <span class="ell">{{ frame.cluster.value.name }}</span><QIcon :name="open ? 'up' : 'down'" sm />
      </button>
    </template>
    <template #default="{ close }">
      <button v-for="c in frame.clusters.value" :key="c.id" class="mi" type="button" role="option" :aria-selected="c.on" @click="pick(c, close)">
        <span class="mono ell">{{ c.label }}</span><QIcon v-if="c.on" name="check" sm style="margin-left: auto" />
      </button>
    </template>
  </QMenu>
  <span v-else class="srow still" :title="frame.cluster.value.name"><span class="ell">{{ frame.cluster.value.name }}</span></span>
</template>

<style>
/* a row of the sidebar: a name, and what opens from it */
.srow { width: 100%; height: 32px; display: flex; align-items: center; justify-content: space-between; gap: 8px; padding: 0 5px 0 8px; border-radius: var(--inner); font: 400 var(--t-sec)/1.2 var(--mono); font-feature-settings: var(--code); color: var(--ink); text-align: left; }
button.srow:hover, .srow[aria-expanded='true'] { background: var(--hover); }
.srow:focus-visible { outline: none; box-shadow: inset 0 0 0 2px var(--ink3); }
.srow .ico { color: var(--ink2); }
</style>
