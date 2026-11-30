<script setup>
// Nothing is drawn until /auth/me says who this is: a frame drawn before that
// has to guess what you may do. Until then, the boot frame index.html painted
// first stays up, so the page never goes empty and nothing is drawn twice.
import { computed, onUnmounted, provide, watch } from 'vue'
import { useRoute } from 'vue-router'
import word from '@/assets/queenmq-wordmark.svg?raw'
import { markRefreshNow } from '@/composables/useRefresh'
import { toast } from '@/console/toasts'
import { useIdentity } from '@/stores/identity'
import { useUiStore } from '@/stores/ui'
import AppFrame from '@/frame/AppFrame.vue'

const props = defineProps({ boot: { type: String, default: '' } })
const route = useRoute()
const { status, loadError, epoch, ensureIdentity } = useIdentity()
const retry = () => { ensureIdentity().catch(() => {}) }
// Inside the frame, while the first page's own code arrives: the boot frame's cards.
const bootPage = computed(() => (/<div class="boot-page">[\s\S]*?<\/div>/.exec(props.boot) || [''])[0])

// The app's own notices (a page you may not open, a failed call nobody
// caught) show as the console's toasts. The store keeps its dedupe.
const { toasts: notices } = useUiStore()
const TONE = { error: 'red', warn: 'amber' }
const passed = new Set()
watch(notices, (list) => {
  for (const n of list) {
    if (passed.has(n.id)) continue
    passed.add(n.id)
    toast(n.title, n.detail || '', TONE[n.level] || '')
  }
}, { deep: true })

// ---- what refreshes: each page and part says how, by its own key -----------
const AUTO_REFRESH_MS = 30_000
const parts = new Map()
provide('registerRefreshCallback', (key, callback, opts = {}) => { parts.set(key, { callback, auto: opts.auto === true }) })
provide('unregisterRefreshCallback', (key) => { parts.delete(key) })
function fire(onlyAuto) {
  const runs = []
  for (const part of parts.values()) {
    if (onlyAuto && !part.auto) continue
    try { runs.push(part.callback()) } catch (e) { console.error('[refresh]', e) }
  }
  return runs
}
// "Refresh now": everything on screen again, past every time to live. It
// settles when the reads have, so the button can say it is working.
provide('refreshNow', () => {
  markRefreshNow()
  return Promise.allSettled(fire(false))
})
// Another cluster: the stores have already cleared themselves; this reads the
// new one, so nobody looks at an empty page and wonders.
watch(epoch, () => fire(false))

// One ticker for the whole app, and none while the tab is hidden: behind the
// proxy every read counts against the cluster's limits. Back in view, what is
// older than one tick is read at once.
let last = Date.now()
const tick = () => { last = Date.now(); fire(true) }
const ticker = setInterval(() => { if (!document.hidden) tick() }, AUTO_REFRESH_MS)
const seen = () => { if (!document.hidden && Date.now() - last > AUTO_REFRESH_MS) tick() }
document.addEventListener('visibilitychange', seen)
onUnmounted(() => {
  clearInterval(ticker)
  document.removeEventListener('visibilitychange', seen)
})
</script>

<template>
  <div v-if="status === 'loading' || status === 'idle'" aria-busy="true">
    <span class="vh" role="status">Starting the console</span>
    <div v-html="boot" />
  </div>

  <main v-else-if="status === 'error'" class="sorry">
    <span class="sorry-word" aria-label="QueenMQ" v-html="word" />
    <h1 class="t-head">The console cannot start</h1>
    <p class="t-sec"><span class="mono">/auth/me</span> did not answer ({{ loadError }}). The server may be down, or your session may have ended.</p>
    <p class="sorry-acts">
      <button class="btn primary" type="button" @click="retry">Try again</button>
      <a class="btn second" href="/auth/login">Sign in again</a>
    </p>
  </main>

  <AppFrame v-else>
    <div v-if="!route.matched.length" class="boot boot-in" aria-hidden="true" v-html="bootPage" />
    <RouterView v-else />
  </AppFrame>
</template>

<style>
.boot-in .boot-page { margin: 0 !important; padding-left: 0; padding-right: 0; min-height: calc(100dvh - var(--m)); }
.sorry { min-height: 100dvh; display: flex; flex-direction: column; align-items: center; justify-content: center; gap: 10px; padding: 32px; text-align: center; }
.sorry-word svg { width: 148px; height: auto; margin-bottom: 24px; }
.sorry .t-sec { max-width: 440px; }
.sorry-acts { display: flex; flex-wrap: wrap; justify-content: center; gap: 8px; margin-top: 14px; }
</style>
