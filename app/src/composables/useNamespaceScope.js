// The namespace the console is narrowed to (console/namespaces.js), shared by
// the pages whose rows belong to queues: Queues' tabs, Streams, Connectors and
// Workload. Picked on one page, it holds on the others: a page that opens
// without `ns` in its address takes the console's and writes it there; an
// address that says one wins, so a link or Back opens the same view. Only
// this page's address is read: once the route moves to another page, what
// its address says (or not) is that page's business.

import { computed, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { replaceQueryFields } from './useRouteState'
import { nsOf, spellNs } from '@/console/namespaces'

// the address's spelling: '' every namespace, '-' the queues with none, a name
const space = ref('')

// `address: false`: a page that says the namespace in its own address (Workload's
// `wkey`) keeps `ns` out of it, so two writes of one address never race.
export function useNamespaceScope({ address = true } = {}) {
  const ns = computed(() => nsOf(space.value))
  /** Pick by the address's spelling ('' every namespace, '-' none, a name). */
  const pick = (spelled) => { space.value = typeof spelled === 'string' ? spelled : '' }
  /** Narrow to a namespace (null, '' or a name), or back to every one when it is the one picked. */
  const toggle = (n) => { space.value = ns.value === n ? '' : spellNs(n) }
  if (!address) return { space, ns, pick, toggle }
  const route = useRoute()
  const router = useRouter()
  const page = route.path
  const here = () => route.path === page
  const said = typeof route.query.ns === 'string' ? route.query.ns : null
  if (said !== null) space.value = said
  else if (space.value) replaceQueryFields(router, route, { ns: space.value })
  // The address moved on this page. One that names a namespace wins (Back,
  // Forward, a link); one that lost `ns` (the page wrote its own address from
  // its own fields) gets it back: only a pick goes back to every namespace.
  watch(() => route.query.ns, (v) => {
    if (!here()) return
    if (typeof v === 'string') {
      if (v !== space.value) space.value = v
    } else if (space.value) replaceQueryFields(router, route, { ns: space.value })
  })
  // A pick: the address says it.
  watch(space, (v) => {
    if (here() && (typeof route.query.ns === 'string' ? route.query.ns : '') !== v) replaceQueryFields(router, route, { ns: v || null })
  })
  return { space, ns, pick, toggle }
}
