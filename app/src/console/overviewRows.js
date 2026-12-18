// Rows of the Overview's "In this cluster" card that say a count the page
// header said until the one-column frame (which shows no header facts), and
// the top of its first card: the nodes, from the health score.
// Pure: test/overview-rows.test.js.

import { whole } from '../ui/numbers.js'
import { compact } from './workload/workloadViews.js'

/**
 * The partitions: how many the queues have now (GET /api/v1/resources/overview,
 * `partitions`), and beside it how many were made and removed in the window
 * (the queue ops rows). `total` null: not read yet, or `–` once the reads are
 * `settled`. `made` / `gone` null or 0: nothing to say beside it.
 */
export function partitionsRow({ total = null, made = null, gone = null, settled = false, windowLong = '' } = {}) {
  // The note column holds both, short: "+343/−481", "+1.2k/−12k" ("343 new,
  // 481 removed" did not fit, 12-02); the tooltip says them in words.
  const note = made || gone ? `+${compact(made || 0)}/−${compact(gone || 0)}` : ''
  const churn = made || gone ? ` ${whole(made || 0)} new and ${whole(gone || 0)} removed, ${windowLong}.` : ''
  return {
    label: 'Partitions',
    value: total != null ? whole(total) : settled ? '–' : null,
    note,
    title: `Now, in every queue.${churn}`,
    to: '/queues',
  }
}

// The checks of the health score's cluster part that are about the voters and
// the log; its other checks, and its capacity part's, are about each node's
// limits. Its data-at-risk part is the third check. (server/src/health_score.rs)
const VOTERS = new Set(['leader', 'majority', 'voters', 'replication', 'heartbeat', 'restart', 'setup'])
const toneOf = (score) => (score >= 90 ? 'ok' : score >= 70 ? 'watch' : 'needs')
const RANK = { ok: 0, watch: 1, needs: 2 }
const sentence = (s) => (s ? s[0].toUpperCase() + s.slice(1) : '')

/**
 * The top of the Overview's card (her design, 12-03): the nodes, from the health
 * score's cluster, capacity and data-at-risk parts. Not its apps part (her word):
 * the queues that need you are listed under it. Three checks: the voters, each
 * node's limits, the messages at risk. A check says its worst check of the score
 * under 100: 90 and up, what went well (grey ring); 70 to 89, what to watch (grey
 * ring); lower, what needs you (yellow ring), with a button where it is mended.
 * With no score (it could not be read), the console's own reading of the nodes
 * (useFrame.js `cell.issues`) says the first two; with neither, null.
 *
 * @param {object|null} health  GET /api/v1/status/health: { reasons: [{ part, check, subject, score, text }] }
 * @param {object} o
 * @param {{ id: string, value: string|null }[]} o.system  the top bar's numbers (useFrame.js)
 * @param {{ key: string, words: string, why?: string }[]|null} o.cell  the console's node issues; null: not read
 * @param {boolean} o.canOperate  an operator: a node that needs you gets Open Cluster
 * @param {{ key: string, title: string, why: string, node?: string, tab: string, open: object }[]} o.cluster
 *   what of the sub-clusters needs a person (console/cluster/catalog.js clusterNeeds): a
 *   sub-cluster without a leader, a node not reporting, a failed move. With the voters, as
 *   they are about who leads and who answers; each opens its tab of Cluster.
 * @returns {null | { tone: 'ok'|'watch'|'needs', title: string,
 *   checks: { id: 'voters'|'limits'|'risk', tone: string, name: string, fact: string, act?: string, to?: string|object }[] }}
 */
export function overviewTop(health, { system = [], cell = null, canOperate = false, cluster = [] } = {}) {
  if (!health && !cell) return null
  const at = Object.fromEntries(system.filter((s) => s.value != null).map((s) => [s.id, String(s.value)]))
  const commits = at.commits ? at.commits.replace(/\/s$/, '') : ''
  const fine = {
    voters: {
      name: at.voting ? `${at.voting} ${/ of 1$/.test(at.voting) ? 'node' : 'nodes'} voting` : 'Every voter answers',
      fact: commits ? `${commits} ${commits === '1' ? 'commit' : 'commits'} a second, none behind` : 'None behind',
    },
    limits: { name: 'Every node under its limits', fact: at.disk && at.mem && at.cpu ? `Disk ${at.disk}, memory ${at.mem}, CPU ${at.cpu}` : '' },
    risk: { name: 'No message at risk', fact: 'None near its queue’s retention' },
  }

  // What lowers each check, the worst first: { tone, name, fact, node, queue }
  const low = { voters: [], limits: [], risk: [] }
  if (health) {
    for (const r of health.reasons || []) {
      if (r.part === 'apps' || typeof r.score !== 'number' || toneOf(r.score) === 'ok') continue
      const id = r.part === 'dataAtRisk' ? 'risk' : VOTERS.has(r.check) ? 'voters' : 'limits'
      // "node 2 (queen-1) memory at 86% of its limit (…): over …" -> its host, then the fact
      const text = String(r.text || '').replace(/^node \d+ \(([^)]+)\)/, '$1').replace(/^node (\d+)/, 'Node $1')
      const cut = text.indexOf(': ')
      low[id].push({
        score: r.score, tone: toneOf(r.score),
        name: cut > 0 ? text.slice(0, cut) : text, fact: cut > 0 ? sentence(text.slice(cut + 2)) : '',
        node: r.subject?.nodeId ?? r.subject?.hostname ?? null, queue: r.subject?.queue || null,
      })
    }
    for (const id of Object.keys(low)) low[id].sort((a, b) => a.score - b.score)
  } else {
    for (const i of cell) {
      const id = /^cell:(quorum|.*:(heartbeat|lag|snapshot))$/.test(i.key) ? 'voters' : 'limits'
      const node = /^cell:([^:]+):/.exec(i.key)?.[1] || null
      low[id].push({ tone: 'needs', name: i.words, fact: i.why || '', node, queue: null })
    }
  }
  // the sub-clusters' (PLAN_GROUPS_AND_MOVES_API.md), first: each needs a person
  low.voters.unshift(...(cluster || []).map((x) => ({
    // its first sentence, as the health score's facts are: one fact, no full stop
    score: -1, tone: 'needs', name: x.title, fact: String(x.why || '').split(/\.\s/)[0].replace(/\.$/, ''), node: x.node ?? null, queue: null,
    to: { path: '/cluster', query: { tab: x.tab, ...x.open } },
  })))

  const ids = health ? ['voters', 'limits', 'risk'] : ['voters', 'limits']
  const checks = ids.map((id) => {
    const [worst, ...rest] = low[id]
    if (!worst) return { id, tone: 'ok', ...fine[id] }
    const more = rest.length ? `${worst.fact ? ', and' : 'And'} ${rest.length} more` : ''
    const check = { id, tone: worst.tone, name: worst.name, fact: `${worst.fact}${more}` }
    if (worst.tone !== 'needs') return check
    if (id === 'risk' && worst.queue) return { ...check, act: 'Open the queue', to: `/queues/${encodeURIComponent(worst.queue)}` }
    if (id !== 'risk' && canOperate) return { ...check, act: 'Open Cluster', to: worst.to || (health ? { path: '/cluster', query: { tab: 'health' } } : '/cluster') }
    return check
  })

  const tone = checks.reduce((t, c) => (RANK[c.tone] > RANK[t] ? c.tone : t), 'ok')
  let title = 'Cluster is up'   // her words, 12-07 (until then 'Everything is OK': it judged only the cluster, above the queues that need you)
  if (tone === 'watch') {
    const n = ids.reduce((s, id) => s + low[id].length, 0)
    title = n === 1 ? 'One thing to watch' : `${whole(n)} things to watch`
  } else if (tone === 'needs') {
    const ofNodes = [...low.voters, ...low.limits].filter((x) => x.tone === 'needs')
    const nodes = new Set(ofNodes.map((x) => x.node).filter((x) => x != null))
    title = !ofNodes.length ? 'Messages are at risk'
      : ofNodes.some((x) => x.node == null) || !nodes.size ? 'The cluster needs you'
        : nodes.size === 1 ? 'A node needs you' : `${whole(nodes.size)} nodes need you`
  }
  return { tone, title, checks }
}
