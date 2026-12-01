// How the rows of Workload are sorted: by what reads the most, as they were
// first read, or by a column, as it was when it was pressed. Another tab or
// another choice of rows starts over.
import { computed, ref, shallowRef, watch } from 'vue'
import { clock } from '@/console/useWindow'
import { columnsOf, sortValue, sortedKeys } from './workRows'

/**
 * @param {object} w useWorkloadPage()
 * @param {import('vue').Ref<string>} tab
 * @param {import('vue').Ref<boolean>} compared
 */
export function useWorkSort(w, tab, compared) {
  const sort = ref(null)        // { key, dir }
  const taken = shallowRef([])
  const at = ref(0)
  const columns = computed(() => columnsOf({
    tab: tab.value, level: w.shownScope.value.level, measure: w.measureNow.value, compared: compared.value, kafka: w.fetchSeen.value,
  }))
  const usual = (key) => (key === 'name' ? 'asc' : 'desc')

  function set(next) {
    sort.value = next
    at.value = Date.now()
    if (next) {
      const listBy = w.shownScope.value.listBy
      const first = new Map(w.order.value.map((k, i) => [k, i]))
      const rows = [...w.rows.value].sort((a, b) => first.get(a.key) - first.get(b.key))
      taken.value = sortedKeys(rows, next, (key, r) => sortValue(key, r, { listBy, trend: key === 'change' ? w.trendOf(r.key) : null }))
    }
  }
  /** A press on a column: its usual way, then the other, then back to the usual order. */
  function by(key) {
    const s = sort.value
    if (s?.key !== key) set({ key, dir: usual(key) })
    else if (s.dir === usual(key)) set({ key, dir: usual(key) === 'asc' ? 'desc' : 'asc' })
    else set(null)
  }
  watch([tab, () => `${w.shownAt.value.sig}|${w.shownAt.value.win}`, () => w.measureNow.value], () => { sort.value = null })

  return {
    keys: computed(() => (sort.value ? taken.value : w.order.value)),
    dir: (key) => (sort.value?.key === key ? sort.value.dir : ''),
    by,
    sorted: computed(() => !!sort.value),
    reset: () => set(null),
    // as one choice, where the columns have no names (a phone, a tablet)
    options: computed(() => [{ value: 'usual', label: 'Reads the most' }, ...columns.value.filter((c) => c.key !== 'share').map((c) => ({ value: c.key, label: c.label.replace(/ \/s$/, '') }))]),
    choice: computed({ get: () => sort.value?.key || 'usual', set: (key) => set(key === 'usual' ? null : { key, dir: usual(key) }) }),
    says: computed(() => {
      const s = sort.value
      if (!s) return 'What reads the most first. Rows never move while you look.'
      const c = columns.value.find((x) => x.key === s.key)
      return `By ${c?.says || s.key}, ${s.key === 'name' ? (s.dir === 'asc' ? 'A to Z' : 'Z to A') : s.dir === 'desc' ? 'largest first' : 'smallest first'}, as of ${clock(at.value)}.`
    }),
  }
}
