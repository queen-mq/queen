// Changes that are not saved. Going to another page, or to another tab of
// this one, asks first (frame/LeaveBox.vue); closing the browser tab asks in
// the browser's own words.
//
//   useUnsaved(dirty, (to, from) => to.query.tab !== from.query.tab)
//
// The second argument says which changes of address, on the same page, leave
// the form. A detail or another time window does not.
import { onBeforeUnmount, onMounted, shallowRef } from 'vue'
import { onBeforeRouteLeave, onBeforeRouteUpdate } from 'vue-router'

/** The question on screen: { answer(leave) }, or null. */
export const leaving = shallowRef(null)

function ask() {
  return new Promise((done) => {
    leaving.value = { answer: (leave) => { leaving.value = null; done(leave) } }
  })
}

export function useUnsaved(dirty, leaves = () => false) {
  onBeforeRouteLeave(() => (dirty.value ? ask() : true))
  onBeforeRouteUpdate((to, from) => (dirty.value && (to.path !== from.path || leaves(to, from)) ? ask() : true))
  const unload = (e) => { if (dirty.value) { e.preventDefault(); e.returnValue = '' } }
  onMounted(() => window.addEventListener('beforeunload', unload))
  onBeforeUnmount(() => window.removeEventListener('beforeunload', unload))
}
