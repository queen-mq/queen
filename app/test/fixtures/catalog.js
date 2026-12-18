// A made-up cluster of three sub-clusters of three nodes, as GET /api/v1/cluster
// answers (PLAN_GROUPS_AND_MOVES_API.md 2.1), for the catalog tests. Invented
// names only.

export const NOW = Date.parse('2026-12-18T09:00:05.123Z')
export const iso = (msAgo) => new Date(NOW - msAgo).toISOString()
export const node = (name, sc, over = {}) => ({ name, subCluster: sc, id: Number(name.slice(-1)), state: 'up', role: name.endsWith('-0') ? 'leader' : 'follower', term: 12, lagEntries: 0, holdsCatalog: sc === 0, reportedAt: iso(2000), ...over })
export const sub = (id, over = {}) => ({ id, state: 'active', nodes: [0, 1, 2].map((i) => `queen-${id}-${i}`), leader: `queen-${id}-0`, term: 12, namespaces: 2, ...over })
export const move = (id, over = {}) => ({ id, tenant: '', namespaces: ['billing'], from: 0, to: 1, step: 'copyingMessages', startedBy: 'person', startedAt: iso(600_000), endedAt: null, messages: {}, rows: {}, canCancel: true, canUndo: false, ...over })
export function payload(over = {}) {
  return {
    catalogVersion: 1287, at: iso(0),
    catalog: { members: ['queen-0-0', 'queen-0-1', 'queen-0-2'], leader: 'queen-0-1', hasMajority: true },
    totals: { nodes: 9, nodesUp: 9, subClusters: 3, namespaces: 4, movesRunning: 0, adviceWaiting: 0 },
    nodes: [0, 1, 2].flatMap((sc) => [0, 1, 2].map((i) => node(`queen-${sc}-${i}`, sc))),
    subClusters: [sub(0), sub(1), sub(2)],
    namespaces: { total: 4, shown: [{ tenant: '', name: 'billing', subCluster: 0 }, { tenant: '', name: 'orders', subCluster: 1 }, { tenant: '', name: '', subCluster: 0 }, { tenant: '', name: 'mail', subCluster: 2 }], rest: null },
    pairs: [],
    moves: [],
    advice: [],
    ...over,
  }
}

