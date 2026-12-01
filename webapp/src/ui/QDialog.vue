<script setup>
// A question, or a form. It says which cluster the change lands on and the
// call it makes, and asks for the name before what cannot be undone. The
// browser's own dialog, so the page behind it is out of reach; on a phone it
// is a sheet, its buttons always in view.
import { computed, nextTick, onBeforeUnmount, ref, shallowRef, watch } from 'vue'
import { provideOverlayRoot, useEscape, useId, useScrollLock } from './overlay'
import { isTouch } from '@/frame/useLayout'
import QIcon from './QIcon.vue'
import QRing from './QRing.vue'

const props = defineProps({
  open: { type: Boolean, default: false },
  title: { type: String, required: true },
  where: { type: String, default: '' },        // the cluster: "on stage"
  call: { type: String, default: '' },         // "POST /api/v1/configure {…}"
  confirmLabel: { type: String, default: 'Confirm' },
  cancelLabel: { type: String, default: 'Cancel' },
  danger: { type: Boolean, default: false },   // it cannot be undone
  typed: { type: String, default: '' },        // the name to type first
  busy: { type: Boolean, default: false },
  blocked: { type: Boolean, default: false },  // the form is not ready
  wide: { type: Boolean, default: false },
  plain: { type: Boolean, default: false },    // only its content and Close
})
const emit = defineEmits(['confirm', 'cancel'])

const box = shallowRef(null)
provideOverlayRoot(computed(() => box.value || 'body'))
const id = useId('dlg')
const text = ref('')
const ready = computed(() => !props.busy && !props.blocked && (!props.typed || text.value.trim() === props.typed))
useScrollLock(computed(() => props.open))

let before = null
function shut() { if (!props.busy) emit('cancel') }
useEscape(computed(() => props.open), shut, { modal: true })
watch([() => props.open, box], async ([open, el]) => {
  if (!el) return
  if (open && !el.open) {
    text.value = ''
    before = document.activeElement
    el.showModal()
    await nextTick()
    const first = el.querySelector('[data-first]') || (isTouch.value ? null : el.querySelector('.dlg-b input, .dlg-b textarea')) || el.querySelector('[data-cancel]') || el
    first.focus?.({ preventScroll: true })
  } else if (!open && el.open) {
    el.close()
    before?.focus?.({ preventScroll: true })
  }
}, { flush: 'post', immediate: true })
// What the broker refused comes into view: a long form on a phone hides it.
watch(() => props.busy, (busy) => {
  if (!busy && box.value?.open) box.value.querySelector('.dlg-bad')?.scrollIntoView({ block: 'nearest' })
}, { flush: 'post' })
onBeforeUnmount(() => { if (box.value?.open) { box.value.close(); before?.focus?.({ preventScroll: true }) } })

// A press that starts on the page behind it closes it; one that ends there
// after selecting text inside does not.
let pressed = false
function down(e) { pressed = e.target === box.value }
function up(e) { if (pressed && e.target === box.value) shut(); pressed = false }
function submit() { if (ready.value && !props.plain) emit('confirm') }
// Enter still held from the button that opened it is no yes.
function held(e) { if (e.repeat && e.target.tagName !== 'TEXTAREA') e.preventDefault() }
</script>

<template>
  <Teleport to="body">
    <dialog ref="box" class="dlg" :class="{ wide }" :aria-labelledby="open ? id : undefined" @cancel.prevent="shut" @pointerdown="down" @click="up">
      <form v-if="open" class="dlg-in" method="dialog" novalidate @submit.prevent="submit" @keydown.enter="held">
        <header class="dlg-h">
          <h2 :id="id" class="t-title ell">{{ title }}</h2>
          <span v-if="where" class="dlg-where">on <span class="mono">{{ where }}</span></span>
          <span class="grow" />
          <button class="iconbtn" type="button" aria-label="Close" title="Close (Esc)" :disabled="busy" @click="shut"><QIcon name="close" /></button>
        </header>
        <div class="dlg-b scroll">
          <slot />
          <label v-if="typed" class="dlg-typed">
            <span class="t-sec">Type <span class="mono ink">{{ typed }}</span> to confirm</span>
            <span class="field"><input v-model="text" class="mono" type="text" autocomplete="off" autocapitalize="off" spellcheck="false" :data-first="isTouch ? null : ''" /></span>
          </label>
          <p v-if="call" class="code dlg-call"><span class="vh">The call it makes: </span>{{ call }}</p>
        </div>
        <footer v-if="!plain" class="dlg-f">
          <slot name="foot" />
          <button class="btn second" type="button" data-cancel :disabled="busy" @click="shut">{{ cancelLabel }}</button>
          <button class="btn primary" :class="{ danger }" type="submit" :disabled="!ready" :aria-busy="busy">
            <QRing v-if="danger && ready" />{{ busy ? 'Sending…' : confirmLabel }}
          </button>
        </footer>
      </form>
    </dialog>
  </Teleport>
</template>

<style>
.dlg { width: 560px; max-width: calc(100vw - 32px); max-height: calc(100dvh - 64px); margin: auto; padding: 0; border: 0; border-radius: var(--radius); background: var(--card); color: var(--ink); box-shadow: var(--float); overflow: hidden; }
.dlg.wide { width: 760px; }
.dlg[open] { display: flex; }
.dlg::backdrop { background: var(--scrim); }
.dlg-in { flex: 1 1 0; min-width: 0; display: flex; flex-direction: column; max-height: inherit; }
.dlg-h { flex: none; display: flex; align-items: center; gap: 12px; min-height: 58px; padding: 14px 14px 8px var(--pad); }
.dlg-where { flex: none; max-width: 45%; padding: 3px 9px; border-radius: 6px; background: var(--ctl2); font-size: var(--t-label); color: var(--ink2); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.dlg-where .mono { font-size: inherit; color: var(--ink); }
.dlg-b { position: relative; flex: 1 1 auto; min-height: 0; overflow: hidden auto; padding: 4px var(--pad) 20px; }
.dlg-b > p { font-size: var(--t-body); }
.dlg-b > p + p { margin-top: 10px; }
.dlg-b > p.t-sec { font-size: var(--t-sec); }
.dlg-b > p.code { font-size: var(--t-label); }
.dlg-typed { display: grid; gap: 8px; margin-top: 18px; }
.dlg-call { position: relative; margin-top: 18px !important; max-height: 30vh; overflow: auto; }
/* a change the broker refused: what it said, above the buttons */
.dlg-bad { display: flex; gap: 9px; scroll-margin: 12px; margin-top: 16px !important; padding: 11px 14px; border-radius: var(--inner); background: var(--ctl2); font-size: var(--t-sec) !important; line-height: 1.45; overflow-wrap: anywhere; }
.dlg-bad .ring { margin-top: 4px; }
.dlg-f { flex: none; display: flex; flex-wrap: wrap; align-items: center; justify-content: flex-end; gap: 8px; padding: 12px var(--pad) 14px; border-top: 1px solid var(--line); }
.dlg .btn.primary:disabled { background: var(--ctl2); color: var(--ink3); }

@media (prefers-reduced-motion: no-preference) {
  .dlg[open] { animation: dlg-in .14s ease; }
  .dlg[open]::backdrop { animation: dlg-back .14s ease; }
}
@keyframes dlg-in { from { opacity: 0; transform: translateY(6px); } }
@keyframes dlg-back { from { opacity: 0; } }

@media (max-width: 719.98px) {
  .dlg, .dlg.wide { width: 100%; max-width: none; max-height: calc(100dvh - 28px); margin: auto 0 0; border-radius: 16px 16px 0 0; }
  .dlg-f { padding: 12px 16px calc(12px + env(safe-area-inset-bottom)); }
  .dlg-f .btn { flex: 1 1 120px; height: 44px; }
  @media (prefers-reduced-motion: no-preference) { .dlg[open] { animation: dlg-up .24s var(--rise); } }
}
@keyframes dlg-up { from { transform: translateY(48px); opacity: 0; } }
</style>
