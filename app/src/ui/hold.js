// A list that follows its reads, but stands still while the pointer or the
// focus is on it: no row moves from under a press. It catches up once they
// leave.
//
//   const { shown, on, sync } = useHold(rows)
//   <div v-bind="on"> … v-for="r in shown"
//
// sync() catches up at once: after a change of your own, what you removed has
// to be gone, even with the pointer on the list.
import { onBeforeUnmount, ref, shallowRef, watch } from 'vue'

export function useHold(source) {
  const shown = shallowRef(source.value)
  const held = ref(false)
  let timer = null
  watch([source, held], () => { if (!held.value) shown.value = source.value })
  const hold = () => { clearTimeout(timer); held.value = true }
  // A touch ends as it begins: a moment, so its own press finds its row.
  const release = () => { clearTimeout(timer); timer = setTimeout(() => { held.value = false }, 400) }
  onBeforeUnmount(() => clearTimeout(timer))
  const sync = () => { shown.value = source.value }
  return { shown, held, sync, on: { onPointerenter: hold, onPointerleave: release, onFocusin: hold, onFocusout: release } }
}
