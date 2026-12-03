<script setup>
// Charts on the whole screen, for what a page has too many of to draw beside
// its list: a section for each group (a namespace, say), with its total, and a
// smaller chart for each of its members (its queues), each on its own scale.
// The browser's own dialog, as QDialog, so the page behind is out of reach;
// it scrolls inside, and its header (what it shows, the page's choices for it,
// Close) stays in view. A section's name and a chart's name are links: the
// page gives them, and following one leaves this view.
import { computed, nextTick, onBeforeUnmount, shallowRef, watch } from 'vue'
import { provideOverlayRoot, useEscape, useId, useScrollLock } from './overlay'
import QChart from './QChart.vue'
import QIcon from './QIcon.vue'
import QMid from './QMid.vue'
import QSkel from './QSkel.vue'
import QState from './QState.vue'
import { plainValue } from './chartMath'

const props = defineProps({
  open: { type: Boolean, default: false },
  title: { type: String, required: true },
  sub: { type: String, default: '' },          // the window: "last hour, live"
  // [{ key, name, mono, to, note, figures: [{ value, words, s2? }], series, label, after,
  //    charts: [{ key, name, mono, to, figure: { value, words?, title? }, series, label }] }];
  // null: on the way
  sections: { type: Array, default: null },
  after: { type: String, default: '' },        // under the last section: what has no chart
  none: { type: String, default: '' },         // no section at all
  from: { type: Number, required: true },
  to: { type: Number, required: true },
  live: { type: Boolean, default: false },
  format: { type: Function, default: plainValue },
  axis: { type: Function, default: null },
  error: { type: String, default: '' },
  retry: { type: Function, default: null },
})
const emit = defineEmits(['close'])

const box = shallowRef(null)
const body = shallowRef(null)
// What opens inside it (the page's pickers) is drawn inside it.
provideOverlayRoot(computed(() => box.value || 'body'))
const id = useId('cp')
useScrollLock(() => props.open)
const shut = () => emit('close')
useEscape(() => props.open, shut, { modal: true })

let before = null
watch([() => props.open, box], async ([open, el]) => {
  if (!el) return
  if (open && !el.open) {
    before = document.activeElement
    el.showModal()
    await nextTick()
    // The charts scroll with the keys from the start.
    body.value?.focus({ preventScroll: true })
  } else if (!open && el.open) {
    el.close()
    before?.focus?.({ preventScroll: true })
  }
}, { flush: 'post', immediate: true })
onBeforeUnmount(() => { if (box.value?.open) box.value.close() })
</script>

<template>
  <Teleport to="body">
    <dialog ref="box" class="cp" :aria-labelledby="open ? id : undefined" @cancel.prevent="shut">
      <div v-if="open" class="cp-in">
        <header class="cp-h">
          <h2 :id="id" class="t-title ell">{{ title }}</h2>
          <span v-if="sub" class="cp-sub">{{ sub }}</span>
          <span class="grow" />
          <span v-if="$slots.head" class="cp-acts"><slot name="head" /></span>
          <button class="iconbtn" type="button" aria-label="Close" title="Close (Esc)" @click="shut"><QIcon name="close" /></button>
        </header>

        <div ref="body" class="cp-b scroll" tabindex="-1">
          <QState v-if="error" title="The charts could not be read" failed :retry="retry">{{ error }}</QState>
          <template v-else-if="!sections">
            <div v-for="i in 2" :key="i" class="cp-s" aria-busy="true">
              <div class="cp-sh"><QSkel :w="140" :h="12" /></div>
              <QChart :series="[]" :from="from" :to="to" :live="live" :height="132" :zoom="false" loading label="On the way" />
            </div>
          </template>
          <p v-else-if="!sections.length" class="cp-none">{{ none }}</p>
          <template v-else>
            <section v-for="s in sections" :key="s.key" class="cp-s" :aria-label="s.name">
              <div class="cp-sh">
                <h3 class="t-title cp-n">
                  <RouterLink v-if="s.to" class="tlink" :to="s.to" :title="`Open ${s.name}`">
                    <QMid v-if="s.mono" class="mono" :text="s.name" no-tip /><span v-else class="ell">{{ s.name }}</span><QIcon name="right" sm />
                  </RouterLink>
                  <template v-else><QMid v-if="s.mono" class="mono" :text="s.name" /><span v-else class="ell">{{ s.name }}</span></template>
                </h3>
                <span v-if="s.note" class="cp-note">{{ s.note }}</span>
                <span class="grow" />
                <span v-for="(f, k) in s.figures || []" :key="k" class="fig" :class="{ s2: f.s2 }"><i /><b>{{ f.value }}</b> {{ f.words }}</span>
              </div>
              <QChart :series="s.series" :from="from" :to="to" :live="live" :height="132" :zoom="false" :format="format" :axis="axis" :label="s.label" />
              <div v-if="s.charts?.length" class="cp-g">
                <div v-for="c in s.charts" :key="c.key" class="cp-c">
                  <div class="cp-ch">
                    <RouterLink v-if="c.to" class="tlink cp-cn" :to="c.to" :title="`Open ${c.name}`">
                      <QMid v-if="c.mono" class="mono" :text="c.name" no-tip /><span v-else class="ell">{{ c.name }}</span>
                    </RouterLink>
                    <span v-else class="cp-cn"><QMid v-if="c.mono" class="mono" :text="c.name" /><span v-else class="ell">{{ c.name }}</span></span>
                    <span class="grow" />
                    <span v-if="c.figure" class="cp-cf" :title="c.figure.title || undefined"><b>{{ c.figure.value }}</b>{{ c.figure.words ? ` ${c.figure.words}` : '' }}</span>
                  </div>
                  <QChart :series="c.series" :from="from" :to="to" :live="live" :height="88" :zoom="false" :format="format" :axis="axis" :label="c.label" />
                </div>
              </div>
              <p v-if="s.after" class="cp-after">{{ s.after }}</p>
            </section>
            <p v-if="after" class="cp-after cp-last">{{ after }}</p>
          </template>
        </div>
      </div>
    </dialog>
  </Teleport>
</template>

<style>
.cp { width: 100vw; height: 100dvh; max-width: none; max-height: none; margin: 0; padding: 0; border: 0; background: var(--card); color: var(--ink); overflow: hidden; }
.cp[open] { display: flex; }
.cp::backdrop { background: var(--scrim); }
.cp-in { flex: 1 1 0; min-width: 0; display: flex; flex-direction: column; }
.cp-h { flex: none; display: flex; align-items: center; gap: 12px; min-height: 64px; padding: 12px 14px 12px var(--pad); box-shadow: 0 1px 0 var(--rule); }
.cp-sub { flex: none; font-size: var(--t-sec); color: var(--ink3); white-space: nowrap; }
.cp-acts { flex: none; display: flex; align-items: center; gap: 8px; min-width: 0; }
.cp-b { position: relative; flex: 1 1 auto; min-height: 0; overflow: hidden auto; padding: 4px var(--pad) calc(40px + env(safe-area-inset-bottom)); outline: none; }
/* a section, apart from the next by a line inside the padding */
.cp-s { padding: 22px 0 28px; }
.cp-s + .cp-s { border-top: 1px solid var(--line); }
.cp-sh { display: flex; align-items: baseline; gap: 12px; min-width: 0; min-height: 28px; margin-bottom: 12px; }
.cp-n { display: flex; min-width: 0; }
.cp-n .tlink { max-width: calc(100% + 16px); min-width: 0; }
.cp-n .mono { font-size: var(--t-body); }
.cp-note { flex: none; font-size: var(--t-sec); color: var(--ink3); white-space: nowrap; }
.cp-sh .fig { font-size: var(--t-sec); color: var(--ink3); }
.cp-sh .fig b, .cp-cf b { font-weight: 500; color: var(--ink); font-variant-numeric: tabular-nums; }
/* its members: as many across as are 360 px wide (three in most windows) */
.cp-g { display: grid; grid-template-columns: repeat(auto-fill, minmax(360px, 1fr)); gap: 26px 40px; margin-top: 26px; }
.cp-c { min-width: 0; }
.cp-ch { display: flex; align-items: baseline; gap: 10px; min-width: 0; margin-bottom: 6px; font-size: var(--t-sec); }
.cp-cn { min-width: 0; color: var(--ink); }
.cp-cn.tlink { margin: -4px -8px; padding: 4px 8px; }
.cp-cf { flex: none; color: var(--ink3); white-space: nowrap; }
.cp-after { margin-top: 18px; font-size: var(--t-sec); line-height: 1.45; color: var(--ink3); }
.cp-last { padding-top: 18px; border-top: 1px solid var(--line); }
.cp-none { padding: 22px 0; font-size: var(--t-sec); color: var(--ink2); }

@media (prefers-reduced-motion: no-preference) {
  .cp[open] { animation: cp-in .14s ease; }
}
@keyframes cp-in { from { opacity: 0; } }

@media (max-width: 719.98px) {
  /* the title and Close on the first line, the page's choices under them */
  .cp-h { flex-wrap: wrap; row-gap: 8px; padding-left: 16px; }
  .cp-h > .t-title { flex: 1 1 0; }
  .cp-h > .grow, .cp-sub { display: none; }
  .cp-acts { order: 3; flex: 1 0 100%; }
  .cp-acts > * { flex: 1 1 auto; }
  .cp-b { padding-left: 16px; padding-right: 16px; }
  /* a section's number under its name */
  .cp-sh { flex-wrap: wrap; row-gap: 2px; }
  .cp-sh > .grow { display: none; }
  .cp-sh > .fig { flex: 1 0 100%; }
  .cp-g { grid-template-columns: minmax(0, 1fr); }
}
</style>
