<script setup>
// Search, the time window and Refresh: the right end of every page's header,
// and of the phone's top bar (`phone`). There, and on a narrow tablet, search
// is its icon and the window its short name.
import { computed, inject, ref } from 'vue'
import QIcon from '@/ui/QIcon.vue'
import { clock } from '@/console/useWindow'
import { isNarrow, oneColumn } from './useLayout'
import TimeWindow from './TimeWindow.vue'

defineProps({ phone: { type: Boolean, default: false }, noSearch: { type: Boolean, default: false } })
const openSearch = inject('openSearch', () => {})
const refreshAll = inject('refreshAll', () => {})
const refreshing = inject('refreshing', ref(false))
const refreshedAt = inject('refreshedAt', ref(0))
const title = computed(() => (refreshedAt.value ? `Refresh now (R). Last one at ${clock(refreshedAt.value, true)}` : 'Refresh now (R). Everything also refreshes every 30 s'))
const mac = typeof navigator !== 'undefined' && /Mac|iPhone|iPad/.test(navigator.platform || navigator.userAgent || '')
</script>

<template>
  <template v-if="noSearch" />
  <button v-else-if="phone || isNarrow || oneColumn" class="iconbtn" type="button" aria-haspopup="dialog" aria-label="Search" title="Search" @click="openSearch()"><QIcon name="search" /></button>
  <button v-else class="find" type="button" aria-haspopup="dialog" aria-label="Search" @click="openSearch()">
    <QIcon name="search" sm /><span class="find-w">Search</span><span class="kbd">{{ mac ? '⌘K' : 'Ctrl K' }}</span>
  </button>
  <TimeWindow :short="phone || isNarrow" />
  <button class="iconbtn turn" :class="{ busy: refreshing }" type="button" :aria-busy="refreshing" :aria-label="refreshing ? 'Refreshing' : 'Refresh now'" :title="title" @click="refreshAll()">
    <QIcon name="refresh" />
  </button>
</template>

<style scoped>
.find { flex: 1 1 0; min-width: 0; height: 100%; display: flex; align-items: center; gap: 10px; padding: 0 2px 0 0; color: var(--ink3); font-size: var(--t-sec); cursor: text; }
.find:hover { color: var(--ink2); }
.find:focus-visible { outline: none; box-shadow: inset 0 0 0 2px var(--ink3); border-radius: var(--inner); }
.find-w { flex: 1 1 0; min-width: 0; text-align: left; overflow: hidden; text-overflow: clip; white-space: nowrap; }
/* a read that takes a moment is seen turning */
@media (prefers-reduced-motion: no-preference) { .turn.busy .ico { animation: turn .8s linear infinite; } }
.turn.busy { color: var(--ink); }
@keyframes turn { to { transform: rotate(360deg); } }
</style>
