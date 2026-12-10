<script setup>
// The frame on a phone: the word and the tools at the top, and under the
// thumb the pages you go to most, then Menu. Menu holds everything the
// sidebar does, in the same blocks: every page, what you can make, the
// cluster with its numbers, and you.
import { computed, nextTick, ref, watch } from 'vue'
import { useRoute } from 'vue-router'
import word from '@/assets/queenmq-wordmark.svg?raw'
import lockup from '@/assets/queenmq-lockup.svg?raw'
import QIcon from '@/ui/QIcon.vue'
import { focusables, useEscape, useScrollLock } from '@/ui/overlay'
import { useFrame } from './useFrame'
import { ACTIONS } from './sections'
import NavTiles from './NavTiles.vue'
import SystemNumbers from './SystemNumbers.vue'
import YouMenu from './YouMenu.vue'
import HeadTools from './HeadTools.vue'

const frame = useFrame()
const route = useRoute()
const bar = computed(() => ['overview', 'queues', 'workload', frame.canOperate.value ? 'cluster' : 'state'])
// Menu is lit on the pages the bar does not have.
const other = computed(() => !!route.meta?.section && !bar.value.includes(route.meta.section))
const actions = computed(() => ACTIONS.filter((a) => a.can.some((c) => frame.can(c))))

const open = ref(false)
const panel = ref(null)
const button = ref(null)
function close(back = true) {
  if (!open.value) return
  open.value = false
  if (back) nextTick(() => button.value?.focus({ preventScroll: true }))
}
useEscape(open, () => close())
useScrollLock(open)
watch(() => route.fullPath, () => close(false))
watch(open, async (on) => { if (on) { await nextTick(); panel.value?.focus({ preventScroll: true }) } })
function keys(e) {
  if (e.key !== 'Tab') return
  const all = focusables(panel.value)
  const at = all.indexOf(document.activeElement)
  if (e.shiftKey ? at <= 0 : at === all.length - 1) { e.preventDefault(); all[e.shiftKey ? all.length - 1 : 0]?.focus() }
}
</script>

<template>
  <header class="pbar">
    <RouterLink to="/" class="pbar-word" aria-label="QueenMQ: overview" draggable="false"><span class="pbar-w" v-html="lockup" /></RouterLink>
    <span class="grow" />
    <HeadTools phone />
  </header>

  <nav class="ptabs" aria-label="Main pages">
    <NavTiles bar :only="bar" />
    <button ref="button" class="tile bar" type="button" aria-haspopup="dialog" :aria-expanded="open" :aria-current="other ? 'true' : undefined" @click="open = !open">
      <QIcon name="menu" /><span class="nm">Menu</span>
    </button>
  </nav>

  <Teleport to="body">
    <Transition name="pmenu">
      <div v-if="open" class="pmenu">
        <div class="pmenu-scrim" @click="close()" />
        <section ref="panel" class="pmenu-in" role="dialog" aria-modal="true" aria-label="Menu" tabindex="-1" @keydown="keys">
          <header class="pmenu-h">
            <span class="pmenu-word" aria-hidden="true"><span class="pmenu-w" v-html="word" /></span>
            <button class="iconbtn" type="button" aria-label="Close" @click="close()"><QIcon name="close" /></button>
          </header>
          <nav class="pmenu-pages" aria-label="Pages"><NavTiles /></nav>
          <div v-if="actions.length" class="pmenu-acts">
            <RouterLink v-for="a in actions" :key="a.id" :to="a.to" class="go">
              <QIcon :name="a.id" /><span class="tx"><span class="t">{{ a.label }}</span><span class="w">{{ a.where }}</span></span><QIcon name="to" sm />
            </RouterLink>
          </div>
          <div v-if="frame.system.value.length" class="pmenu-sys"><SystemNumbers /></div>
          <YouMenu inline />
        </section>
      </div>
    </Transition>
  </Teleport>
</template>

<style scoped>
.pbar { --ink2: var(--bar-ink2); --ink3: var(--bar-ink3); position: sticky; top: 0; z-index: 20; display: flex; align-items: center; gap: 4px; height: calc(52px + env(safe-area-inset-top)); padding: env(safe-area-inset-top) 6px 0 16px; background: var(--side); }
.pbar-word { flex: none; display: flex; align-items: center; padding: 10px 6px 10px 0; color: var(--ink); transform: translateY(2.4px); border-radius: var(--inner); }
.pbar-word:focus-visible { outline: none; box-shadow: inset 0 0 0 2px var(--ink3); }
/* the duck beside the word, as in the top bar on a computer (12-10; the word alone until then),
   the word at its 108 px; the bill in the yellow, gold on paper */
.pbar-w :deep(svg) { display: block; width: 154px; height: auto; }
.pbar-w :deep(.accent) { stroke: var(--yellow); }
.ptabs {
  --tile-h: 64px; --ink2: var(--bar-ink2); --ink3: var(--bar-ink3);   /* the frame's inks, as on a computer (TopBar.vue, FrameSide.vue) */
  position: fixed; inset: auto 0 0; z-index: 30; display: grid; grid-template-columns: repeat(5, minmax(0, 1fr));
  padding-bottom: env(safe-area-inset-bottom); background: var(--side);
}
.ptabs :deep(.tile) { border-radius: 0; }
.ptabs .tile[aria-expanded='true'] { color: var(--ink); }

.pmenu { position: fixed; inset: 0; z-index: 50; }
.pmenu-scrim { position: absolute; inset: 0; background: var(--scrim); }
.pmenu-in {
  --tile-h: 64px;
  position: absolute; inset: auto 0 0; max-height: calc(100dvh - 20px); padding: 6px 16px calc(20px + env(safe-area-inset-bottom));
  display: grid; grid-template-columns: minmax(0, 1fr); gap: 14px; overflow: hidden auto; overscroll-behavior: contain; border-radius: 16px 16px 0 0; background: var(--side); outline: none;
}
.pmenu-h { display: flex; align-items: center; justify-content: space-between; height: 48px; margin-right: -10px; }
.pmenu-word { display: flex; align-items: center; color: var(--ink); transform: translateY(2.4px); }
.pmenu-w :deep(svg) { display: block; width: 108px; height: auto; }
.pmenu-pages { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); margin-top: -6px; padding: 4px; border-radius: var(--inner); background: var(--tile); }
/* eight pages, with no Cluster: the last one fills its row */
.pmenu-pages > :deep(.tile:last-child:nth-child(3n + 2)) { grid-column: span 2; }
.pmenu-acts { display: grid; margin: 0 -8px; }
.pmenu-sys :deep(.stats) { grid-template-columns: repeat(3, minmax(0, 1fr)); }
.pmenu-enter-active, .pmenu-leave-active { transition: opacity .18s ease; }
.pmenu-enter-active .pmenu-in, .pmenu-leave-active .pmenu-in { transition: transform .24s var(--rise); }
.pmenu-enter-from, .pmenu-leave-to { opacity: 0; }
.pmenu-enter-from .pmenu-in, .pmenu-leave-to .pmenu-in { transform: translateY(48px); }
</style>
