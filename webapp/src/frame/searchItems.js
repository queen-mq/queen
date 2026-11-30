// What a search finds, in order. Pure: test/search-items.test.js.

const TITLES = { page: 'Pages', queue: 'Queues', group: 'Consumer groups', look: 'Look it up' }
const MOST = { page: 8, queue: 10, group: 8 }

/** Text that may be an id rather than a name: long, or with digits, and no spaces. */
export function looksLikeId(text) {
  const t = text.trim()
  return t.length >= 3 && !/\s/.test(t) && (/\d/.test(t) || t.length >= 20)
}

// A name that starts with the words comes first, then one with a word that
// does, then one that only holds them; then what the note beside it says.
function score(item, t) {
  const label = item.label.toLowerCase()
  if (label === t) return 0
  if (label.startsWith(t)) return 1
  if (label.split(/[\s._:/-]+/).some((w) => w.startsWith(t))) return 2
  if (label.includes(t)) return 3
  if ((item.sub || '').toLowerCase().includes(t)) return 4
  return -1
}

/**
 * `[{ title, rows }]`, each row with its place `i` in the whole list. With no
 * words: every page. An id can also be looked up, always last.
 * @param {{ kind: string, label: string, sub?: string, to: any, icon: string }[]} items
 * @param {string} text
 */
export function findItems(items, text) {
  const t = text.trim().toLowerCase()
  const out = []
  let i = 0
  for (const kind of ['page', 'queue', 'group']) {
    const all = items.filter((x) => x.kind === kind)
    let rows
    if (!t) rows = kind === 'page' ? all : []
    else {
      rows = all.map((x, at) => ({ x, at, s: score(x, t) })).filter((r) => r.s >= 0)
        .sort((a, b) => a.s - b.s || a.at - b.at).slice(0, MOST[kind]).map((r) => r.x)
    }
    if (rows.length) out.push({ title: TITLES[kind], rows: rows.map((x) => ({ ...x, i: i++ })) })
  }
  if (looksLikeId(text)) {
    const id = text.trim()
    const rows = [
      { kind: 'look', label: id, mono: true, sub: 'its timeline, in Entities', icon: 'entities', to: { path: '/entities', query: { name: id } } },
      { kind: 'look', label: id, mono: true, sub: 'a transaction id, in Messages', icon: 'message', to: { path: '/queues', query: { view: 'messages', mtx: id } } },
    ]
    out.push({ title: TITLES.look, rows: rows.map((x) => ({ ...x, kind: `look-${x.icon}`, i: i++ })) })
  }
  return out
}
