// What the Dead letters tab and a queue's own Dead letters tab share: their
// data, what is listed, what is open, and the words of a cause.
//
// In the address: ?dfind= ?dshow=, ?queue= (on Queues: one queue's only), and
// what is open: ?cause= (an error's fold) or ?dead= (one dead letter's row).
import { computed, ref, shallowRef, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { useRouteState } from '@/composables/useRouteState'
import { SAMPLE, countText, isLive } from '@/console/deadletters/dlCauses'
import { listedCauses, plan } from '@/console/deadletters/dlGroups'
import { useDeadLetters } from '@/console/useDeadLetters'
import { clock, nowMs } from '@/console/useWindow'
import { ago, atTime, dayTime } from '@/console/when'
import { groupWord } from '@/console/queues/messagesView'
import { plural, whole } from '@/ui/numbers'
import { useOpen } from '@/ui/useOpen'
import { useNamespaceScope } from '@/composables/useNamespaceScope'

const text = (v) => (typeof v === 'string' ? v : '')
const sameDay = (a, b) => new Date(a).toDateString() === new Date(b).toDateString()

export const live = (c) => isLive(c, nowMs.value)

/** Its state: a ring and a word or two. */
export function causeState(c) {
  if (c.unknown) return { word: 'Not read' }
  if (c.gone) return { word: 'None left' }
  if (c.dropped) return { word: `Not in the newest ${SAMPLE}` }
  if (c.newest == null) return { word: '' }
  return live(c) ? { word: 'Still arriving', needs: true } : { word: `Stopped ${atTime(c.newest)}` }
}

/** The error, as the list says it. */
export const causeText = (c) => (c.unknown ? 'Its causes could not be read' : c.rest ? 'Other causes' : c.text + (c.cut ? '…' : ''))

/** "288 dead letters, 41 in the last hour. First at 11:02, the last 1 min ago." */
export function told(c, hour) {
  if (c.unknown) return c.error
  if (c.gone) return 'No dead letter has this cause any more.'
  if (c.dropped) return 'Not counted now: newer dead letters of other causes came after it.'
  const n = `${countText(c)} ${c.count === 1 ? 'dead letter' : 'dead letters'}`
  const recent = hour?.known && hour.n ? `, ${hour.more ? 'at least ' : ''}${whole(hour.n)} in the last hour` : ''
  if (c.newest == null) return `${n}.`
  const long = c.oldest != null && c.newest - c.oldest >= 60_000
  if (live(c)) return `${n}${recent}. ${long ? `First ${atTime(c.oldest)}, the` : 'The'} last ${ago(c.newest)}.`
  if (!long) return `${n}${recent}, the last ${atTime(c.newest)}.`
  return `${n}${recent}, from ${dayTime(c.oldest)} to ${sameDay(c.oldest, c.newest) ? clock(c.newest) : dayTime(c.newest)}.`
}

/** Where it happens: { queue, group, groupWords, more }. */
export function causeFlow(c) {
  const here = c.members.filter((m) => !m.gone && !m.dropped)
  const list = here.length ? here : c.members
  const one = list.length === 1 && c.groups.length === 1
  return { queue: list[0].queue, group: one ? groupWord(c.groups[0]) : '', words: one && groupWord(c.groups[0]) !== c.groups[0], more: list.length - 1 }
}

/** What Replay takes: the newest 200 of each queue at most. */
export function reach(c) {
  const steps = c.gone || c.dropped || c.unknown ? [] : plan(c)
  const n = steps.reduce((s, p) => s + p.n, 0)
  return { steps, n, all: n >= (c.count || 0), whole: steps.length > 0 && steps.length === c.members.filter((m) => !m.gone && !m.dropped).length && steps.every((p) => p.whole) }
}

export function useDead(queue = '') {
  const route = useRoute()
  const router = useRouter()

  // On the way to another page the address is already that page's.
  const path = route.path
  const query = shallowRef(route.query)
  watch(() => route.query, (q) => { if (route.path === path) query.value = q })
  const focus = computed(() => queue || text(query.value.queue).trim())
  function narrow(name) {
    const q = { ...route.query }
    for (const k of ['cause', 'dead', 'queue']) delete q[k]
    if (name) q.queue = name
    router.replace({ query: q })
  }

  const find = ref('')
  const show = ref('all')
  useRouteState({ dfind: find, dshow: show })
  const SHOWS = ['all', 'now', 'stopped']
  watch(show, (v) => { if (!SHOWS.includes(v)) show.value = 'all' }, { immediate: true })
  function showAll() { find.value = ''; show.value = 'all' }

  // ---- what is open ----
  // Its key starts with c (a cause) or d (a dead letter).
  const open = useOpen({
    fields: ['cause', 'dead'],
    read: (q) => (text(q.dead) ? `d${text(q.dead)}` : text(q.cause) ? `c${text(q.cause)}` : null),
    write: (k) => (k[0] === 'd' ? { dead: k.slice(1) } : { cause: k.slice(1) }),
  }, () => (open.key.value?.[0] === 'd' ? d.newest.value.map((x) => `d${x.key}`) : shown.value.map((c) => `c${c.key}`)))
  const openCause = computed(() => (open.key.value?.[0] === 'c' ? open.key.value.slice(1) : null))
  const openLetter = computed(() => (open.key.value?.[0] === 'd' ? open.key.value.slice(1) : null))

  // The Queues tab (no queue of its own) follows the console's namespace.
  const scope = queue ? null : useNamespaceScope()
  const d = useDeadLetters(focus, openCause, scope ? scope.ns : null)
  const shown = computed(() => listedCauses(d.causes.value, { find: find.value, show: show.value, now: nowMs.value }))
  const still = computed(() => d.causes.value.filter(live).length)
  const stopped = computed(() => d.causes.value.filter((c) => !live(c) && !c.unknown && !c.gone).length)
  const shows = computed(() => [
    { value: 'all', label: 'All' },
    { value: 'now', label: 'Still arriving', n: d.ready.value ? whole(still.value) : null },
    { value: 'stopped', label: 'Stopped', n: d.ready.value ? whole(stopped.value) : null },
  ])
  const narrowed = computed(() => !!find.value.trim() || show.value !== 'all')

  // One dead letter stays what it was when opened: a replay takes it off the list.
  const letter = shallowRef(null)
  watch([openLetter, d.newest, d.samples], ([id]) => {
    if (!id) { letter.value = null; return }
    const m = d.letter(id)
    if (m) letter.value = { id, m, gone: false }
    else if (letter.value?.id !== id) letter.value = null
  }, { immediate: true })

  // ---- what the header says ----
  const answer = computed(() => {
    if (d.failed.value) return false
    if (!d.ready.value) return null
    const here = d.causes.value.filter((c) => !c.gone && !c.unknown)
    if (!d.total.value) return { text: 'No dead letters' }
    if (still.value) return { text: `${plural(still.value, 'cause')} ${still.value === 1 ? 'is' : 'are'} still arriving`, needs: true, title: still.value === 1 ? 'Show the cause still arriving' : 'Show the causes still arriving', act: () => { showAll(); show.value = 'now' } }
    if (!here.length) return { text: 'Their causes could not be read' }
    return { text: here.length === 1 ? 'The only cause has stopped' : 'Every cause has stopped' }
  })
  const facts = computed(() => [
    { value: d.ready.value || d.deadQueues.value.length ? whole(d.total.value) : null, label: d.total.value === 1 ? 'dead letter' : 'dead letters' },
    ...(d.ready.value && d.total.value ? [{ value: whole(d.causes.value.filter((c) => !c.gone && !c.unknown).length), label: d.causes.value.length === 1 ? 'cause' : 'causes' }] : []),
  ])

  // ---- replay and discard ----
  const acting = ref(null)   // { kind: 'replay' | 'discard', cause } or { kind, letter }
  function acted(what) {
    if (what?.letter && letter.value) letter.value = { ...letter.value, gone: true }
    d.refresh(true)
    d.showNewer()
  }

  return {
    scope,
    here: !!queue, focus, narrow, find, show, shows, showAll, narrowed, d, shown, still, stopped,
    open, openCause, openLetter, letter, answer, facts, acting, acted,
  }
}
