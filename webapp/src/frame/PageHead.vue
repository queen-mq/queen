<script setup>
// A page's header, on the cards' columns. On two of them: the page's icon and
// name, its answer, its facts, and the page's own buttons. On the third:
// search, the time and refresh (a phone has those in its top bar).
//
// A long name takes the room it needs: the facts go first, from the last one,
// then the buttons' words (their icons stay), then the way back, which the
// pages' list has too. After that the name is cut before its end.
import { computed, nextTick, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QRing from '@/ui/QRing.vue'
import QSkel from '@/ui/QSkel.vue'
import { isPhone } from './useLayout'
import HeadTools from './HeadTools.vue'

const props = defineProps({
  icon: { type: String, required: true },
  title: { type: String, required: true },
  name: { type: Boolean, default: false },      // the title is a thing's name
  up: { type: Object, default: null },          // { label, to }: the page it is in
  // { text, needs, to?, act?, title? }: what the page says first. `needs` is a
  // red ring. null: not known yet. false: the page has none.
  answer: { type: [Object, Boolean], default: false },
  facts: { type: Array, default: () => [] },    // [{ value, label, to?, after? }]; null values are still being read
})
const head = ref(null)
const dropped = ref(0)
const short = ref(false)
const tight = ref(false)
const answerTag = computed(() => (props.answer?.to ? 'RouterLink' : props.answer?.act ? 'button' : 'span'))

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
    // Its last part stops where its padding starts (the buttons, 4 px from the edge).
    const cut = () => {
      const last = el.lastElementChild
      const inset = last.classList.contains('hacts') ? 4 : parseFloat(getComputedStyle(el).paddingRight)
      const words = h1.querySelector('.mid-a') || h1
      return words.scrollWidth > words.clientWidth + 1 || last.getBoundingClientRect().right > el.getBoundingClientRect().right - inset + 1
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
  watcher.observe(head.value)
  document.fonts?.ready?.then(fit)
})
onBeforeUnmount(() => watcher?.disconnect())
watch(() => [props.title, props.answer?.text, props.facts.map((f) => `${f.value}${f.label}${f.after || ''}`).join()], fit)
const shownFacts = computed(() => props.facts.slice(0, props.facts.length - dropped.value))
</script>

<template>
  <header class="phead">
    <div ref="head" class="card hname" :class="{ short, tight }">
      <QIcon :name="icon" class="hico" />
      <RouterLink v-if="up" class="up" :to="up.to">{{ up.label }} /</RouterLink>
      <h1 :class="name ? 't-page' : 't-head'"><QMid v-if="name && !isPhone" :text="title" :end="12" /><template v-else>{{ title }}</template></h1>
      <component
        :is="answerTag" v-if="answer" class="state ans" :to="answer.to" :type="answer.act ? 'button' : undefined" :title="answer.title || undefined"
        @click="answer.act?.()"
      ><QRing :grey="!answer.needs" /><span class="ans-w">{{ answer.text }}</span></component>
      <span v-else-if="answer === null" class="ans" aria-label="Looking"><QSkel :w="150" :h="12" /></span>
      <span class="grow" />
      <div v-if="facts.length" class="facts">
        <template v-for="f in shownFacts" :key="f.label">
          <component :is="f.to ? 'RouterLink' : 'span'" class="fact" :to="f.to">
            <template v-if="f.after">{{ f.label }}&nbsp;</template><b v-if="f.value != null">{{ f.value }}</b><QSkel v-else :w="36" /><template v-if="!f.after">&nbsp;{{ f.label }}</template>
          </component>
        </template>
      </div>
      <div v-if="$slots.default" class="hacts"><slot :short="short || isPhone" /></div>
    </div>
    <div v-if="!isPhone" class="card tools"><HeadTools /></div>
  </header>
</template>

<style>
.phead { position: sticky; top: 0; z-index: 9; display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: var(--gap); padding: var(--m) 0 var(--gap); background: var(--bg); }
.phead > .card { height: var(--head); flex-direction: row; align-items: center; }
.hname { grid-column: span 2; gap: 12px; padding: 0 var(--pad); }
.hname > .hico { color: var(--ink3); }
.hname h1 { min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.hname h1.t-head { flex: none; }
.hname .up { flex: none; border-radius: 4px; font-size: var(--t-sec); color: var(--ink3); white-space: nowrap; }
.hname .up:hover { color: var(--ink); }
.hname .up:focus-visible, .fact:focus-visible { outline: none; box-shadow: 0 0 0 2px var(--ink3); border-radius: 4px; }
.hname.tight .up { display: none; }
.hname.tight > .hico { display: none; }
.hname.tight h1.t-page { font-size: 18px; }
.ans { flex: none; display: inline-flex; align-items: center; gap: 9px; margin: -6px -8px -6px 0; padding: 6px 8px; border-radius: var(--inner); font: 500 var(--t-title)/1.25 var(--display); color: var(--ink); white-space: nowrap; }
.ans .ring { transform: translateY(1px); }
a.ans:hover, button.ans:hover { background: var(--hover); }
a.ans:focus-visible, button.ans:focus-visible { outline: none; box-shadow: inset 0 0 0 2px var(--ink3); }
.facts { flex: none; display: flex; align-items: center; gap: 24px; font-size: var(--t-sec); color: var(--ink3); white-space: nowrap; }
.facts b { font-weight: 500; color: var(--ink); font-variant-numeric: tabular-nums; }
a.fact:hover { color: var(--ink); }
/* a 32 px button, 4 px inside the block: 8 px corners in its 12 px ones */
.hacts { flex: none; display: flex; align-items: center; gap: 4px; margin-right: calc(4px - var(--pad)); }
.hacts .btn { height: 32px; }
.hacts .btn .bi { display: none; }
.hacts .btn .bi.always { display: inline-flex; }
.hname.short .hacts .btn .bi { display: inline-flex; }
.hname.short .hacts .btn .bt { display: none; }
.hname.short .hacts .btn:has(.bi) { width: 32px; padding: 0; }
.tools { gap: 6px; padding: 0 4px 0 18px; }
.tools > .tw { margin-right: -6px; }
.tools .iconbtn { width: 32px; height: 32px; }

/* the tools take what they need, the name the rest */
@media (max-width: 1179.98px) {
  .phead { grid-template-columns: minmax(0, 1fr) clamp(236px, 32%, 320px); }
  .hname { grid-column: auto; padding: 0 16px; }
  .hacts { margin-right: -12px; }
}
@media (max-width: 899.98px) {
  .phead { grid-template-columns: minmax(0, 1fr) auto; }
  .tools { gap: 0; padding: 0 4px; }
  .facts { display: none; }
}

/* a phone: the name, with its buttons; the answer under it; the facts last */
@media (max-width: 719.98px) {
  .phead { position: static; display: block; padding: 0 0 var(--gap); }
  .phead > .hname { height: auto; min-height: 52px; flex-wrap: wrap; gap: 0 10px; padding: 12px 16px 14px; }
  .hname > .grow { order: 1; flex: 1 1 0; }
  .hname > .hacts { order: 2; margin: -6px -10px -6px 0; }
  .hname > .ans { order: 3; flex: 1 0 100%; min-height: 32px; margin: 8px -8px -6px; padding: 6px 8px; white-space: normal; align-items: baseline; }
  .hname > .ans:has(> .sk) { align-items: center; }
  .hname > .ans .ring { transform: none; }
  .hname > .facts { order: 4; flex: 1 0 100%; display: flex; flex-wrap: wrap; gap: 2px 16px; margin-top: 8px; }
  .hname h1.t-page { font-size: 18px; white-space: normal; overflow-wrap: anywhere; flex: 0 1 auto; max-width: 100%; }
  .hname:has(.t-page) > .hico { display: none; }
  .hname > .up { flex: 1 1 0; }
  .hname:has(> .up) > .grow { display: none; }
  .hname:has(> .up) > .hacts { order: 1; margin: -6px -10px -2px 0; }
  .hname:has(> .up) > h1.t-page { order: 2; flex: 1 0 100%; margin-top: 2px; }
  .hname.tight .up { display: inline; }
  .hacts .btn, .hacts .iconbtn { height: 40px; min-width: 40px; }
  .hacts .btn:has(.bi) { width: 40px; padding: 0; }
  .hacts .btn .bi, .hacts .btn .bi.always { display: inline-flex; }
  .hacts .btn .bt { display: none; }
}
</style>
