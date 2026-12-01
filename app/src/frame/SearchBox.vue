<script setup>
// ⌘K: a page, a queue or a consumer group, by name. The arrows move, Enter
// opens, Escape closes. What looks like an id can be looked up as an entity
// or found among the messages. The whole screen on a phone.
import { computed, nextTick, ref, shallowRef, watch } from 'vue'
import { useRouter } from 'vue-router'
import QIcon from '@/ui/QIcon.vue'
import { useEscape, useScrollLock } from '@/ui/overlay'
import { useFrame } from './useFrame'
import { findItems } from './searchItems'

const props = defineProps({ open: { type: Boolean, default: false } })
const emit = defineEmits(['update:open'])
const frame = useFrame()
const router = useRouter()

const box = shallowRef(null)
const input = ref(null)
const list = ref(null)
const q = ref('')
const at = ref(0)
useScrollLock(computed(() => props.open))

const groups = computed(() => findItems(frame.searchItems.value, q.value))
const flat = computed(() => groups.value.flatMap((g) => g.rows))
watch(q, () => { at.value = 0; if (list.value) list.value.scrollTop = 0 })

const close = () => emit('update:open', false)
useEscape(computed(() => props.open), close, { modal: true })
function go(item) {
  if (!item) return
  close()
  router.push(item.to)
}
function keys(e) {
  const n = flat.value.length
  const to = { ArrowDown: at.value + 1, ArrowUp: at.value - 1, PageDown: at.value + 8, PageUp: at.value - 8 }[e.key]
  if (to !== undefined) {
    e.preventDefault()
    at.value = Math.max(0, Math.min(n - 1, to))
    nextTick(() => list.value?.querySelector('[aria-selected="true"]')?.scrollIntoView({ block: 'nearest' }))
  } else if (e.key === 'Enter') { e.preventDefault(); go(flat.value[at.value]) }
}
let before = null
watch([() => props.open, box], async ([open, el]) => {
  if (!el) return
  if (open && !el.open) {
    before = document.activeElement
    q.value = ''
    at.value = 0
    el.showModal()
    await nextTick()
    input.value?.focus()
  } else if (!open && el.open) {
    el.close()
    before?.focus?.({ preventScroll: true })
  }
}, { flush: 'post' })
</script>

<template>
  <Teleport to="body">
    <dialog ref="box" class="search" aria-label="Search" @cancel.prevent="close" @click.self="close">
      <div v-if="open" class="search-in">
        <label class="search-q">
          <QIcon name="search" />
          <input
            ref="input" v-model="q" type="text" placeholder="A page, a queue, a group, an id" aria-label="Search" role="combobox" aria-expanded="true" aria-controls="search-list"
            :aria-activedescendant="flat.length ? `search-${at}` : undefined" autocomplete="off" autocapitalize="off" spellcheck="false" enterkeyhint="go" @keydown="keys"
          />
          <button class="iconbtn" type="button" aria-label="Close" @click="close"><QIcon name="close" /></button>
        </label>
        <div id="search-list" ref="list" class="search-list scroll" role="listbox" aria-label="Results">
          <template v-for="g in groups" :key="g.title">
            <p class="search-g">{{ g.title }}</p>
            <button
              v-for="r in g.rows" :id="`search-${r.i}`" :key="r.kind + r.label" class="search-r" type="button" role="option" tabindex="-1" :aria-selected="r.i === at"
              @mousemove="at = r.i" @click="go(r)"
            >
              <QIcon :name="r.icon" />
              <span class="ell" :class="{ mono: r.kind === 'queue' || r.kind === 'group' || r.mono }">{{ r.label }}</span>
              <span v-if="r.sub" class="sub ell">{{ r.sub }}</span>
            </button>
          </template>
          <p v-if="!flat.length" class="none">Nothing is called “{{ q.trim() }}”.</p>
        </div>
      </div>
    </dialog>
  </Teleport>
</template>

<style scoped>
.search { width: 640px; max-width: calc(100vw - 32px); margin: 12vh auto auto; padding: 0; border: 0; border-radius: var(--radius); background: var(--card); color: var(--ink); box-shadow: var(--float); overflow: hidden; }
.search::backdrop { background: var(--scrim); }
.search-in { display: flex; flex-direction: column; max-height: min(620px, 72vh); }
.search-q { flex: none; display: flex; align-items: center; gap: 12px; height: 54px; padding: 0 11px 0 20px; border-bottom: 1px solid var(--line); color: var(--ink3); }
.search-q input { flex: 1 1 0; min-width: 0; height: 100%; padding: 0; border: 0; outline: 0; background: none; font-size: 16px; color: var(--ink); }
.search-q input::placeholder { color: var(--ink3); opacity: 1; }
.search-list { position: relative; flex: 1 1 auto; min-height: 0; padding: 6px 8px 10px; overflow: hidden auto; }
.search-g { padding: 10px 12px 4px; font-size: var(--t-label); color: var(--ink3); }
.search-r { display: flex; align-items: center; gap: 12px; width: 100%; min-height: 40px; padding: 0 12px; border-radius: var(--inner); font-size: var(--t-sec); text-align: left; }
.search-r > .ico { color: var(--ink3); }
.search-r > .ell:not(.sub) { flex: 0 1 auto; font-weight: 500; }
.search-r .sub { flex: 1 1 60px; text-align: right; color: var(--ink3); }
.search-r[aria-selected='true'] { --ink3: var(--ink2); background: var(--row-on); }
.search-r[aria-selected='true'] > .ico { color: var(--ink); }
.none { padding: 16px 12px; }
@media (max-width: 719.98px) {
  .search { width: 100%; max-width: none; height: 100dvh; max-height: none; margin: 0; border-radius: 0; background: var(--bg); box-shadow: none; }
  .search-in { height: 100dvh; max-height: none; padding-top: env(safe-area-inset-top); }
  .search-q { padding: 0 6px 0 16px; }
  .search-r { min-height: 48px; }
}
</style>
