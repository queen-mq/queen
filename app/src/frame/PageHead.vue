<script setup>
// A page's header, on the cards' columns. On two of them: the page's icon and
// name, its answer, its facts, and the page's own buttons. On the third:
// search, the time and refresh (a phone has those in its top bar).
//
// A long name takes the room it needs: the facts go first, from the last one,
// then the buttons' words (their icons stay), then the way back, which the
// pages' list has too. After that the name is cut before its end.
import { computed, nextTick, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { useRoute } from 'vue-router'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QRing from '@/ui/QRing.vue'
import QSkel from '@/ui/QSkel.vue'
import { isPhone, oneColumn } from './useLayout'
import { SECTIONS } from './sections'
import HeadTools from './HeadTools.vue'

const props = defineProps({
  icon: { type: String, required: true },
  title: { type: String, required: true },
  name: { type: Boolean, default: false },      // the title is a thing's name
  up: { type: Object, default: null },          // { label, to }: the page it is in
  // { text, needs, to?, act?, title?, keep? }: what the page says first. `needs`
  // is a yellow ring. null: not known yet. false: the page has none. On a
  // computer the bar shows it only with `keep`: what no card on the page says
  // (12-03, her ask: no words to fill the bar)
  answer: { type: [Object, Boolean], default: false },
  facts: { type: Array, default: () => [] },    // [{ value, label, to?, after? }]; null values are still being read
  // its tabs change every card of the page, and with its name need the page's
  // width (a queue's seven, 12-03): the bar is not only over the main card
  wide: { type: Boolean, default: false },
})
const route = useRoute()
const head = ref(null)
const dropped = ref(0)
const short = ref(false)
const tight = ref(false)
const answerTag = computed(() => (props.answer?.to ? 'RouterLink' : props.answer?.act ? 'button' : 'span'))
// trial 12-02: the page bar of the one-column frame, on a computer
const split = computed(() => oneColumn && !isPhone.value)
// 12-03, her ask: there a page has the bar only for its tabs and buttons
// (sections.js `bar`), or for the name of the thing it is about; the others
// start their cards under the top bar. A phone keeps it on every page.
const shown = computed(() => !split.value || props.name || !!SECTIONS.find((s) => s.id === route.meta?.section)?.bar)

const frame = () => new Promise((done) => requestAnimationFrame(() => done()))
let running = false
let again = false
async function fit() {
  if (running) { again = true; return }
  running = true
  do {
    again = false
    dropped.value = 0
    short.value = false
    tight.value = false
    await nextTick()
    const el = head.value
    const h1 = el?.querySelector('h1')
    if (!h1 || isPhone.value) break
    // Its last part stops where its padding starts (a button that is only an icon, a little after).
    const cut = () => {
      const last = el.lastElementChild
      const inset = parseFloat(getComputedStyle(el).paddingRight) + (last.classList.contains('hacts') ? parseFloat(getComputedStyle(last).marginRight) : 0)
      const words = h1.querySelector('.mid-a') || h1
      // 12-03: the tabs shrink and scroll in a bar as wide as its card; a tab
      // out of view counts as cut, so the buttons' words and the name go first
      const tabs = el.querySelector('.htabs .tabs')
      return words.scrollWidth > words.clientWidth + 1 || last.getBoundingClientRect().right > el.getBoundingClientRect().right - inset + 1 || (tabs && tabs.scrollWidth > tabs.clientWidth + 1)
    }
    while (cut() && dropped.value < props.facts.length) { dropped.value++; await nextTick() }
    if (cut()) { short.value = true; await nextTick() }
    if (cut()) { tight.value = true; await nextTick() }
    await frame()
  } while (again)
  running = false
}
let watcher = null
let width = 0
onMounted(() => {
  watcher = new ResizeObserver(() => { const w = head.value?.clientWidth || 0; if (Math.abs(w - width) > 1) { width = w; fit() } })
  if (head.value) watcher.observe(head.value)
  document.fonts?.ready?.then(fit)
})
// the bar comes and goes with the width (a phone has it on every page)
watch(head, (el, was) => {
  if (!watcher) return
  if (was) watcher.unobserve(was)
  if (el) { watcher.observe(el); fit() }
})
onBeforeUnmount(() => watcher?.disconnect())
watch(() => [props.title, props.answer?.text, props.facts.map((f) => `${f.value}${f.label}${f.after || ''}`).join()], fit)
const shownFacts = computed(() => props.facts.slice(0, props.facts.length - dropped.value))
</script>

<template>
  <header v-if="shown" class="phead" :class="{ split, wide }">
    <div ref="head" class="card hname" :class="{ short, tight }">
      <QIcon :name="icon" class="hico" />
      <RouterLink v-if="up" class="up" :to="up.to">{{ up.label }} /</RouterLink>
      <h1 :class="name ? 't-page' : 't-head'"><QMid v-if="name && !isPhone" :text="title" :end="12" /><template v-else>{{ title }}</template></h1>
      <template v-if="!split">
        <component
          :is="answerTag" v-if="answer" class="state ans" :class="{ fine: !answer.needs }" :to="answer.to" :type="answer.act ? 'button' : undefined" :title="answer.title || undefined"
          @click="answer.act?.()"
        ><QRing :grey="!answer.needs" /><span class="ans-w">{{ answer.text }}</span></component>
        <span v-else-if="answer === null" class="ans" aria-label="Looking"><QSkel :w="150" :h="12" /></span>
      </template>
      <!-- The page's tabs teleport here (QTabs). v-show, not v-if: a Teleport keeps the element it
           found, so a slot made again after a phone width would leave the tabs in a lost one. -->
      <div v-show="split" class="htabs" />
      <span class="grow" />
      <!-- 12-03: on a computer the answer only where no card says it (its `keep`), before the buttons -->
      <template v-if="split && answer?.keep">
        <component
          :is="answerTag" class="state ans" :class="{ fine: !answer.needs }" :to="answer.to" :type="answer.act ? 'button' : undefined" :title="answer.title || undefined"
          @click="answer.act?.()"
        ><QRing :grey="!answer.needs" /><span class="ans-w">{{ answer.text }}</span></component>
      </template>
      <div v-if="facts.length && !oneColumn" class="facts">
        <template v-for="f in shownFacts" :key="f.label">
          <component :is="f.to ? 'RouterLink' : 'span'" class="fact" :to="f.to">
            <template v-if="f.after">{{ f.label }}&nbsp;</template><b v-if="f.value != null">{{ f.value }}</b><QSkel v-else :w="36" /><template v-if="!f.after">&nbsp;{{ f.label }}</template>
          </component>
        </template>
      </div>
      <div v-if="$slots.default" class="hacts"><slot :short="short || isPhone" /></div>
    </div>
    <div v-if="!isPhone && !oneColumn" class="card tools"><HeadTools /></div>
  </header>
</template>

<style>
.phead { position: sticky; top: 0; z-index: 9; display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: var(--gap); padding-bottom: var(--gap); background: var(--bg); }
.phead > .card { height: var(--head); flex-direction: row; align-items: center; }
.hname { grid-column: span 2; gap: 12px; padding: 0 var(--pad); }
.hname > .hico { color: var(--ink3); }
.hname h1 { min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
/* Futura sits a pixel lower in its line than the rest: up, its baseline is theirs, and the word's */
.hname h1.t-head { flex: none; position: relative; top: -1px; }
.hname .up { flex: none; border-radius: 4px; font-size: var(--t-sec); color: var(--ink3); white-space: nowrap; }
.hname .up:hover { color: var(--ink); }
.hname .up:focus-visible, .fact:focus-visible { outline: none; box-shadow: 0 0 0 2px var(--ink3); border-radius: 4px; }
.hname.tight .up { display: none; }
.hname.tight > .hico { display: none; }
.hname.tight h1.t-page { font-size: var(--t-sec); }
.ans { flex: none; display: inline-flex; align-items: center; gap: 9px; margin: -6px -8px -6px 0; padding: 6px 8px; border-radius: var(--inner); font: 500 var(--t-sec)/1.5 var(--text); color: var(--ink); white-space: nowrap; }
/* when nothing needs you, it says so quietly */
.ans.fine { color: var(--ink2); }
a.ans:hover, button.ans:hover { background: var(--hover); }
a.ans:focus-visible, button.ans:focus-visible { outline: none; box-shadow: inset 0 0 0 2px var(--ink3); }
.facts { flex: none; display: flex; align-items: center; gap: 24px; font-size: var(--t-sec); color: var(--ink3); white-space: nowrap; }
.facts b { font-weight: 500; color: var(--ink2); font-variant-numeric: tabular-nums; }
a.fact:hover, a.fact:hover b { color: var(--ink); }
/* the last button ends on the edge of the column under it; of one that is only an icon, the icon does */
.hacts { flex: none; display: flex; align-items: center; gap: 4px; }
.hacts:has(> .menu-root:last-child) { margin-right: -8px; }
.hacts .btn { height: 32px; }
.hacts .btn .bi { display: none; }
.hacts .btn .bi.always { display: inline-flex; }
.hname.short .hacts .btn .bi { display: inline-flex; }
.hname.short .hacts .btn .bt { display: none; }
.hname.short .hacts .btn:has(.bi) { width: 32px; padding: 0; }
.tools { gap: 6px; padding: 0 14px 0 var(--pad); }
.tools > .tw { margin-right: -6px; }
.tools .iconbtn { width: 32px; height: 32px; }

/* trial 12-02, A: the page's own bar, under the top bar, one line under it */
.frame.rail .phead { top: calc(var(--tb, 48px) + 1px); }
/* room above its row (12-07, --head-top): its words start a card's padding under the top bar, level with the column's first words */
.frame.rail .phead.split { padding-top: var(--head-top); }
/* 12-03, her ask: one zone, as wide as the card it drives: the main card, when
   a column of cards stands beside it, which then starts under the top bar
   (QBoard.vue's .b-side, and a detail over it); the page's name, its tabs, the
   answer where it is kept, then its buttons */
.frame.rail .phead.split { grid-template-columns: minmax(0, 1fr); }
/* its line (12-07, as every card's, parts.css): --pad short of the column and
   of the window's edge; a bar over the main card only, beside a column of
   cards (wide windows, below), meets the line beside that card */
.frame.rail .phead.split::after { content: ''; position: absolute; left: var(--pad); right: var(--pad); bottom: 0; height: 1px; background: var(--rule); pointer-events: none; }
@media (min-width: 1180px) {
  .frame.rail .phead.split:not(.wide):has(+ .board > .b-side)::after { right: 0; }
}
.frame.rail .phead.split > .card { grid-column: 1 / -1; }
.frame.rail .phead.split > .card::before, .frame.rail .phead.split > .card::after { content: none; }
@media (min-width: 1180px) {
  .frame.rail .phead.split:not(.wide):has(+ .board > .b-side) { width: calc((100% - 2 * var(--gap)) / 3 * 2 + var(--gap)); }
  .frame.rail .phead.split:not(.wide) + .board:has(> .b-side) > :is(.b-side, .detail-slot:not(.wide)) { margin-top: calc(-1 * (var(--head-top) + var(--head) + var(--gap))); }
}
/* the page bar, engineered: name and state, then the page's tabs (moved up
   from their card, so there is no third bar); at the right end the page's
   buttons, the time and Refresh. Its facts stay in the page. */
.phead .htabs { flex: 0 1 auto; min-width: 0; align-self: stretch; display: flex; margin-left: 14px; }
.phead .htabs .tabs { flex: 0 1 auto; min-width: 0; height: 100%; padding: 0 4px; gap: 22px; box-shadow: none; }
.phead .htabs .tab { padding-top: 0; }
/* the tab you are on: a white line, as the page you are on in the column */
.phead .htabs .tab[aria-current]::after { background: var(--ink); }
/* buttons and the time are quiet: no block of their own until you point at them */
.frame.rail .hacts .btn { background: none; box-shadow: none; }
.frame.rail .hacts .btn:hover { background: var(--hover); filter: none; }
.frame.rail .tools .tw { max-width: none; }
.frame.rail .tools .live.away { background: none; }

/* the tools take what they need, the name the rest */
@media (max-width: 1179.98px) {
  .phead { grid-template-columns: minmax(0, 1fr) clamp(236px, 32%, 320px); }
  .hname { grid-column: auto; }
  .hname .up, a.fact { position: relative; }
  .hname .up::after, a.fact::after { content: ''; position: absolute; inset: -8px -6px; }
}
@media (max-width: 899.98px) {
  .phead { grid-template-columns: minmax(0, 1fr) auto; }
  .tools { gap: 0; padding: 0 14px; }
  .facts { display: none; }
}

/* a phone: the name, with its buttons; the answer under it; the facts last */
@media (max-width: 719.98px) {
  .phead { position: static; display: block; padding: 0 0 var(--gap); }
  .phead > .hname { height: auto; min-height: 52px; flex-wrap: wrap; gap: 0 10px; padding: 12px 16px 14px; }
  .hname > .grow { order: 1; flex: 1 1 0; }
  .hname > .hacts { order: 2; margin: -6px 0; }
  .hname > .hacts:has(> .menu-root:last-child) { margin-right: -12px; }
  .hname > .ans { order: 3; flex: 1 0 100%; min-height: 32px; margin: 8px -8px -6px; padding: 6px 8px; font-size: var(--t-body); white-space: normal; align-items: baseline; }
  .hname > .ans:has(> .sk) { align-items: center; }
  .hname h1.t-head { top: 0; }
  .hname > .facts { order: 4; flex: 1 0 100%; display: flex; flex-wrap: wrap; gap: 2px 16px; margin-top: 8px; }
  .hname h1.t-page { white-space: normal; overflow-wrap: anywhere; flex: 0 1 auto; max-width: 100%; }
  .hname:has(.t-page) > .hico { display: none; }
  .hname > .up { flex: 1 1 0; }
  .hname:has(> .up) > .grow { display: none; }
  .hname:has(> .up) > .hacts { order: 1; margin-bottom: -2px; }
  .hname:has(> .up) > h1.t-page { order: 2; flex: 1 0 100%; margin-top: 2px; }
  .hname.tight .up { display: inline; }
  .hacts .btn, .hacts .iconbtn { height: 40px; min-width: 40px; }
  .hacts .btn:has(.bi) { width: 40px; padding: 0; }
  .hacts .btn .bi, .hacts .btn .bi.always { display: inline-flex; }
  .hacts .btn .bt { display: none; }
}
</style>
