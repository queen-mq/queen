// Which row of a list is open. The address keeps it, so a link, Back and
// Forward open and close details too: opening one is a step that Back undoes;
// going from one to the next is not a new step.
//
//   const it = useOpen('name', () => rows.value.map((r) => r.key))
//   it.key.value, it.toggle(key), it.show(key), it.close(), it.is(key)
//
// The first argument is one of:
//   'name'                    the field of the address that holds the key
//   { fields, read, write }   a key made of several: read(query) → key | null,
//                             write(key) → { field: value }
//   { local: 'name' }         not in the address but in this browser's history:
//                             for names that must not be in an address, like a
//                             KV key. Back still closes it; a link cannot open it.
// The second lists the rows on screen, in their order.
//
// Up and Down go through them while the focus is on the open row, or nowhere;
// a row says its key with data-key, and its button is .open.
import { computed, nextTick, onBeforeUnmount, onMounted, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { overlayOpen } from './overlay'
import { isStacked } from '@/frame/useLayout'

const textOf = (v) => (typeof v === 'string' && v !== '' ? v : null)
const state = () => window.history.state || {}

// Where the key is kept: { id, key, push(key), replace(key | null) }.
function inAddress(spec, route, router) {
  const { fields, read, write } = typeof spec === 'string'
    ? { fields: [spec], read: (q) => textOf(q[spec]), write: (k) => ({ [spec]: k }) }
    : spec
  const path = route.path
  const query = (k) => {
    const q = { ...route.query }
    for (const f of fields) delete q[f]
    return k == null ? q : { ...q, ...write(k) }
  }
  return {
    id: fields[0],
    key: computed(() => (route.path === path ? read(route.query) : null)),
    push: (k) => router.push({ query: query(k), state: { opened: fields[0] } }),
    replace: (k) => router.replace({ query: query(k), ...(k == null ? {} : { state: { opened: state().opened ?? null } }) }),
  }
}
function inHistory(name, route, router) {
  const key = ref(textOf(state()[name]))
  const path = route.path
  const off = router.afterEach((to) => { key.value = to.path === path ? textOf(state()[name]) : null })
  onBeforeUnmount(off)
  // The same address again, with another state: `force`, or it is no step at all.
  const go = (how, k, opened) => router[how]({ query: route.query, force: true, state: { opened, [name]: k } })
  return {
    id: name,
    key,
    push: (k) => go('push', k, name),
    replace: (k) => go('replace', k, k == null ? null : state().opened ?? null),
  }
}

/**
 * Leave `field` out of the address, for a view that opened as a step (useOpen
 * `show`): back, when the step before is this very page without it, so Back
 * does not open it again; else in place, so what was picked while it was open
 * (a measure, say) stays.
 */
export function closeField(route, router, field) {
  const query = { ...route.query }
  delete query[field]
  const to = { path: route.path, query }
  if (window.history.state?.back === router.resolve(to).fullPath) router.back()
  else router.replace(to)
}

export function useOpen(spec, keys) {
  const route = useRoute()
  const router = useRouter()
  const at = spec?.local ? inHistory(spec.local, route, router) : inAddress(spec, route, router)
  const key = computed(() => at.key.value)
  const row = (k) => [...document.querySelectorAll('[data-key]')].find((el) => el.dataset.key === k)
  const button = (k) => { const el = row(k); return el?.querySelector('.open') || el }

  function show(k) {
    if (k == null || k === key.value) return
    if (key.value == null) at.push(k)
    else at.replace(k)
    nextTick(() => {
      row(k)?.scrollIntoView?.({ block: 'nearest' })
      if (!isStacked.value) button(k)?.focus?.({ preventScroll: true })
    })
  }
  function close() {
    const k = key.value
    if (k == null) return
    // When this page opened it, the step before is the list: go back to it, so
    // Back does not open the detail again.
    if (state().opened === at.id) router.back()
    else at.replace(null)
    setTimeout(() => { if (!document.activeElement || document.activeElement === document.body) button(k)?.focus?.({ preventScroll: true }) }, 60)
  }
  function toggle(k) {
    if (String(window.getSelection?.() || '')) return
    if (k === key.value) close()
    else show(k)
  }
  function onKey(e) {
    if (key.value == null || (e.key !== 'ArrowDown' && e.key !== 'ArrowUp')) return
    if (e.metaKey || e.ctrlKey || e.altKey || e.shiftKey || isStacked.value || overlayOpen(1)) return
    const t = e.target
    if (t.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/.test(t.tagName)) return
    // A detail's own lists, code and charts keep their keys.
    if (t !== document.body && !t.closest?.('[data-key]')) return
    const all = keys()
    const i = all.indexOf(key.value)
    if (i < 0) return
    e.preventDefault()
    const next = all[i + (e.key === 'ArrowDown' ? 1 : -1)]
    if (next != null) show(next)
  }
  onMounted(() => document.addEventListener('keydown', onKey))
  onBeforeUnmount(() => document.removeEventListener('keydown', onKey))

  return { key, show, close, toggle, is: (k) => k === key.value }
}
