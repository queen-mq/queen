<script setup>
// The frame around every page, drawn once: the sidebar (or the rail, or the
// phone's bars), search, help, the answers after an action, and the keys:
//   ⌘K search · G then a letter, a page · / the list's field (QFind.vue)
//   R refresh · L back to live · ⌘, settings · ? help
import { computed, inject, onBeforeUnmount, onMounted, provide, ref } from 'vue'
import { useRouter } from 'vue-router'
import QRing from '@/ui/QRing.vue'
import QToasts from '@/ui/QToasts.vue'
import { useUiStore } from '@/stores/ui'
import { clock, nowMs, useWindow } from '@/console/useWindow'
import { partNotice } from '@/composables/usePartial'
import { hasSidebar, isPhone, oneColumn } from './useLayout'
import { provideFrame } from './useFrame'
import { SECTIONS } from './sections'
import FrameSide from './FrameSide.vue'
import TopBar from './TopBar.vue'
import FramePhone from './FramePhone.vue'
import SearchBox from './SearchBox.vue'
import HelpBox from './HelpBox.vue'
import LeaveBox from './LeaveBox.vue'
import { useFrameEdges } from './useFrameEdges'

const frame = provideFrame()
// the sides of each card on the frame, which its lines stop short of (12-07)
const pageEl = ref(null)
useFrameEdges(pageEl)
const router = useRouter()
const { live } = useWindow()

const search = ref(false)
const help = ref(false)
provide('openSearch', () => { search.value = true })
provide('openHelp', () => { help.value = true })

// ---- Refresh now: every read on screen, past every cache ----
const refreshNow = inject('refreshNow')
const refreshing = ref(false)
const refreshedAt = ref(0)
async function refreshAll() {
  if (refreshing.value) return
  refreshing.value = true
  const t0 = Date.now()
  try { await refreshNow() } catch { /* each read says its own failure */ }
  // long enough to be seen turning, even when the answers are instant
  setTimeout(() => { refreshing.value = false; refreshedAt.value = Date.now() }, Math.max(0, 500 - (Date.now() - t0)))
}
provide('refreshAll', refreshAll)
provide('refreshing', refreshing)
provide('refreshedAt', refreshedAt)

// ---- the keys ----
let gAt = 0
const typing = (t) => t && (t.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/.test(t.tagName))
function onKey(e) {
  const command = e.metaKey || e.ctrlKey
  if (command && !e.altKey && e.key.toLowerCase() === 'k') { e.preventDefault(); search.value = !search.value; return }
  if (command && e.key === ',') { e.preventDefault(); router.push(frame.paths.settings); return }
  if (command || e.altKey || typing(e.target) || document.querySelector('dialog[open]')) return
  const k = e.key.toLowerCase()
  if (gAt && Date.now() - gAt < 1200) {
    gAt = 0
    const to = k === 'd' ? { path: '/queues', query: { view: 'dlq' } } : SECTIONS.find((s) => s.key?.toLowerCase() === k && (!s.operator || frame.canOperate.value))?.to
    if (to) { e.preventDefault(); router.push(to) }
    return
  }
  if (k === 'g') { gAt = Date.now(); return }
  if (k === 'r' && !e.shiftKey) { refreshAll(); return }
  if (k === 'l') { live(); return }
  if (e.key === '?') { e.preventDefault(); help.value = true }
}
onMounted(() => document.addEventListener('keydown', onKey))
onBeforeUnmount(() => document.removeEventListener('keydown', onKey))

// ---- what is wrong with the whole page ----
// The wire's own state, not a health check: a read that could not reach the broker.
const { offline, offlineSince, lacking } = useUiStore()
// A part of the cluster that the reads on screen lack. All of them are made
// again within a minute; one that is not belonged to a page that was left.
const lacks = computed(() => {
  const now = [...lacking.value.values()].filter((x) => nowMs.value - x.at < 90_000)
  return now.length ? [...new Set(now.flatMap((x) => x.lacks))].sort((a, b) => a - b) : null
})
const notice = computed(() => {
  if (offline.value) {
    const t = offlineSince.value ? new Date(offlineSince.value).getTime() : null
    return { needs: true, title: 'Cannot reach the broker.', text: `Everything here is from before ${t ? clock(t, true) : 'its last answer'} and may be wrong.` }
  }
  if (!frame.cluster.value.id) return { needs: false, title: 'No cluster.', text: 'This account belongs to none, so there is nothing to show. An administrator can add it to one.' }
  const part = partNotice(lacks.value)
  if (part) return { needs: true, ...part }
  return null
})
</script>

<template>
  <div class="frame" :class="{ phone: isPhone, rail: (!hasSidebar || oneColumn) && !isPhone }">
    <a class="skip" href="#page">Skip to the page</a>
    <FramePhone v-if="isPhone" />
    <FrameSide v-else />
    <TopBar v-if="!isPhone && oneColumn" />
    <main id="page" ref="pageEl" class="page" tabindex="-1">
      <p v-if="notice" class="card notice" role="alert"><QRing :grey="!notice.needs" /><span><b>{{ notice.title }}</b> {{ notice.text }}</span></p>
      <slot />
    </main>
    <SearchBox v-model:open="search" />
    <HelpBox :open="help" @close="help = false" />
    <LeaveBox />
    <QToasts />
  </div>
</template>

<style>
/* The page's cards have its tone, and its controls stand on that. Its labels, and
   a chart's second line, can be fainter there than on what opens over it. What
   has a tone of its own on the page keeps the labels it would have over it:
   test/theme.test.js finds one that is not in the list. */
.page { --card: var(--bg); --ctl2: var(--ctl); --ink3: var(--page-ink3); --series2: var(--page-series2); margin-left: 192px; outline: none; }
.page :is(.btn, .field, .area, .seg, .pick, .code, .diff, .choice, .live.away, .tip, .d-err) { --ink3: var(--label); }
.frame.rail .page { margin-left: 88px; }
/* trial 12-02, A: the page starts under the top bar (48 px and its line; 56
   until 12-07, her pick with the smaller text and word), then
   its own bar (--head and its line), so a board fills what is left of the
   window; a page without that bar (12-03: only tabs and buttons have one,
   PageHead.vue) starts its board under the top bar */
.frame.rail { --tb: 48px; --top: calc(var(--tb) + 1px + var(--head-top) + var(--head) + var(--gap)); }
.frame.rail .page:not(:has(> .phead)) { --top: calc(var(--tb) + 1px); }
.frame.rail .page { padding-top: calc(var(--tb) + 1px); }
.frame.phone .page { margin: 0; padding-bottom: calc(64px + env(safe-area-inset-bottom)); }
.notice { flex-direction: row; gap: 10px; padding: 11px var(--pad); margin-bottom: var(--gap); font-size: var(--t-sec); line-height: 1.45; color: var(--ink2); }
.notice .ring { margin-top: 5px; }
.notice b { font-weight: 500; color: var(--ink); }
.skip { position: fixed; left: 12px; top: -60px; z-index: 90; padding: 10px 16px; border-radius: var(--inner); background: var(--ink); color: var(--bg); font-size: var(--t-sec); font-weight: 500; }
.skip:focus { top: 12px; }
</style>
