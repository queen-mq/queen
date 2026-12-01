// What stands around every page: who you are, the cluster and its nodes, what
// needs you, and what ⌘K can find. There is one for the whole app (App.vue
// makes it, pages get it with useFrame()), so going from page to page reads
// nothing again and nothing in the sidebar blinks. It also ticks the shared
// stores, which every page reads.
//
// Reads, every 30 s (the app's ticker, paused while the tab is hidden):
//   the shared stores: resources/queues, consumer-groups,
//                      analytics/workload?groupBy=queue, the alert lines
//   operators only:
//   GET /api/v1/raft/members              the nodes
//   GET /api/v1/analytics/system-metrics  the last hour, once (hour.js)
import { computed, inject, provide, shallowRef, watch } from 'vue'
import { operator } from '@/api'
import { useApi } from '@/composables/useApi'
import { readSinceRefresh, useAutoRefresh } from '@/composables/useRefresh'
import { brokerStatus, cellIssues, workChip } from '@/composables/useBrokerStatus'
import { formatRate } from '@/composables/useTraffic'
import { SEV_BAD, SEV_WARN } from '@/composables/useSeverity'
import { queueAttention } from '@/composables/useAttention'
import { currentEpoch, useIdentity } from '@/stores/identity'
import { routeSupport } from '@/stores/routeSupport'
import { useQueuesStore } from '@/stores/queuesStore'
import { useGroupsStore } from '@/stores/groupsStore'
import { useJudged } from '@/stores/judged'
import { useQueueOpsStore } from '@/stores/queueOpsStore'
import { useSettingsStore } from '@/stores/settingsStore'
import { nowMs } from '@/console/useWindow'
import { addReading, hourOf, lineOf, newest } from './hour'

const KEY = Symbol('frame')

export const PATHS = {
  overview: '/',
  queues: '/queues',
  streams: '/streams',
  connectors: '/connectors',
  workload: '/workload',
  entities: '/entities',
  state: '/state',
  cluster: '/cluster',
  settings: '/settings',
}

const tone = (sev) => (sev === SEV_BAD ? 'red' : sev === SEV_WARN ? 'amber' : '')
const pct = (share) => (share == null ? '–' : share > 0 && share < 0.01 ? '<1%' : `${Math.round(share * 100)}%`)
function size(b) {
  if (b == null) return '–'
  const u = ['B', 'KB', 'MB', 'GB', 'TB']
  let v = b
  let i = 0
  while (v >= 1024 && i < u.length - 1) { v /= 1024; i++ }
  return `${v < 10 && i > 0 ? v.toFixed(1).replace(/\.0$/, '') : Math.round(v)} ${u[i]}`
}

export function provideFrame() {
  const id = useIdentity()

  const user = computed(() => {
    const email = id.email.value
    const name = email ? email.replace(/@.*/, '') : (id.standalone.value ? 'no sign-in' : 'you')
    return { name, email, role: id.role.value }
  })

  // Behind the proxy: the cluster you are on. Straight to a broker (its auth
  // is off) the one cluster is called "local", so its cell names it.
  const cluster = computed(() => {
    const c = id.actingCluster.value
    if (id.standalone.value) return { name: id.actingCellSlug.value || c?.slug || 'broker', id: c?.id }
    return { name: c?.slug || c?.name || 'no cluster', id: c?.id }
  })
  const clusters = computed(() => {
    if (id.standalone.value) return []
    const on = id.actingCluster.value?.id
    return (id.clusters.value || []).map((c) => ({ id: c.id, label: c.slug || c.name || c.id, on: c.id === on }))
  })
  const canOperate = computed(() => id.can('operator'))

  // ---- the nodes: an operator's, because they serve every tenant ----
  const members = useApi(
    routeSupport.guard('raft-members', (config) => operator.getRaftMembers({ ...config, probe: true })),
    { immediate: false },
  )
  const status = computed(() => brokerStatus(members.data.value))
  const cell = computed(() => {
    const st = status.value
    const read = { payload: members.data.value, error: members.error.value, status: st }
    if (!st) return { issues: [], summary: canOperate.value ? '' : 'Its nodes are shown to operators.', ...read }
    const voters = st.raft.voters || st.nodes.length
    const up = st.raft.up ?? st.nodes.filter((n) => !n.unreachable).length
    const leader = st.raft.leader
    return {
      summary: st.raft.single ? 'one node' : `${leader ? `${leader} leads` : 'no leader'}, ${up === voters ? `all ${voters} voting` : `${up} of ${voters} voting`}`,
      issues: cellIssues(st).map((i) => ({ tone: tone(i.sev), words: i.title, why: i.why, key: i.key, sev: i.sev })),
      ...read,
    }
  })

  // ---- their last hour: read once, then a minute at a time ----
  const hour = shallowRef(null)
  let hourEpoch = -1
  let hourAt = 0
  let reading = false
  async function readHour() {
    const now = Date.now()
    const gap = hour.value ? now - (newest(hour.value) ?? 0) : Infinity
    const asked = hourAt > 0 && !readSinceRefresh(hourAt) && now - hourAt > 60_000
    if (reading || (hourEpoch === currentEpoch() && gap < 4 * 60_000 && !asked)) return
    const epoch = currentEpoch()
    reading = true
    try {
      const from = new Date(now - 3600_000).toISOString()
      const to = new Date(now).toISOString()
      const { data } = await operator.getSystemMetrics({ from, to }, { quiet: true, probe: true })
      if (epoch === currentEpoch()) hour.value = hourOf(data)
    } catch { /* the lines start empty, and fill from here */ } finally {
      reading = false
      if (epoch === currentEpoch()) { hourEpoch = epoch; hourAt = Date.now() }
    }
  }
  const netOf = (st) => st.nodes.reduce((sum, n) => (n.traffic?.network ? (sum ?? 0) + (n.traffic.network.received || 0) + (n.traffic.network.sent || 0) : sum), null)
  watch(status, (st) => {
    if (!st) { hour.value = null; return }
    hour.value = addReading(hour.value, Date.now(), { net: netOf(st), commits: st.work?.commits ?? null })
  })

  const refreshCell = () => {
    if (!canOperate.value) return undefined
    return Promise.allSettled([members.refresh(), readHour()])
  }
  refreshCell()
  useAutoRefresh(refreshCell)
  watch(canOperate, (live) => { if (live) refreshCell() })

  // The six tiles. A share is the node that runs out first; its level is how
  // full it is. A rate has its last hour. Voting has a ring for each node.
  const tiles = computed(() => {
    if (!canOperate.value) return []
    const st = status.value
    if (!st) {
      // Not read yet: their names, so the numbers land where they will stay.
      // A broker without the route says nothing, and there are no tiles.
      return members.error.value ? [] : ['CPU', 'Mem', 'Disk', 'Net', 'Commits', 'Voting'].map((label) => ({ id: label, label, value: null }))
    }
    const now = nowMs.value
    const out = []
    const share = (key, label, s, title, sev) => out.push({ id: key, label, value: pct(s), level: s, tone: tone(sev), title })
    const c = st.cpu.top
    const m = st.mem.top
    const d = st.disk.top
    if (c) share('cpu', 'CPU', c.share, `${c.name} is the busiest node: ${pct(c.share)} of the ${c.cpus} cores it may use`, st.cpu.sev)
    if (m) share('mem', 'Mem', m.share, `${m.name} holds the most memory: ${size(m.held)} of ${size(m.limit)}`, st.mem.sev)
    if (d && d.usedPct != null) share('disk', 'Disk', d.usedPct / 100, `${d.name} has the fullest disk: ${Math.round(d.usedPct)}% used${d.gate && d.highPct != null ? `. Writes stop at ${d.highPct}%` : ''}`, st.disk.sev)
    const net = netOf(st)
    if (net != null) out.push({ id: 'net', label: 'Net', value: formatRate(net), line: lineOf(hour.value?.net, now), title: 'Every node’s network, in and out' })
    else if (st.raft.wire != null) out.push({ id: 'net', label: 'Raft', value: formatRate(st.raft.wire), line: [], title: 'The Raft port of every node. This broker does not measure its network' })
    const commits = workChip(st.work)
    if (commits) out.push({ id: 'commits', label: 'Commits', value: commits.value, line: lineOf(hour.value?.commits, now), title: commits.title.replace('Commits: e', 'E') })
    const voters = st.raft.voters || st.nodes.length
    const up = st.raft.up ?? voters
    out.push({
      id: 'voting', label: 'Voting', value: `${up} of ${voters}`, tone: up < voters ? 'red' : '', title: cell.value.summary,
      rings: Array.from({ length: Math.min(voters, 9) }, (_, i) => i < up),
    })
    return out
  })

  // ---- the shared stores ----
  const qs = useQueuesStore()
  const gs = useGroupsStore()
  const os = useQueueOpsStore()
  const ss = useSettingsStore()
  const tick = () => Promise.allSettled([
    qs.fetchQueues({ ttlMs: 25_000 }),
    gs.fetchGroups(),
    os.fetchOps(),
    ss.fetchSettings(),
  ])
  tick()
  useAutoRefresh(tick)

  // What needs you, for the Overview's dot on every page: the Overview's rule.
  const { judged } = useJudged()
  const attention = computed(() => {
    const cellSevs = cell.value.issues.map((i) => i.sev)
    const queues = judged.value && qs.queues.value?.length ? queueAttention(qs.queues.value, gs.groups.value, ss.linesFor, os.ops.value).map((i) => i.sev) : []
    return { count: cellSevs.length + queues.length }
  })

  // ---- ⌘K ----
  const PAGES = [
    { label: 'Overview', to: '/', icon: 'overview' },
    { label: 'Queues', to: '/queues', icon: 'queues' },
    { label: 'Consumer groups', sub: 'Queues', to: { path: '/queues', query: { view: 'groups' } }, icon: 'queues' },
    { label: 'Workers', sub: 'Queues', to: { path: '/queues', query: { view: 'workers' } }, icon: 'queues' },
    { label: 'Messages', sub: 'Queues', to: { path: '/queues', query: { view: 'messages' } }, icon: 'queues' },
    { label: 'Dead letters', sub: 'Queues', to: { path: '/queues', query: { view: 'dlq' } }, icon: 'queues' },
    { label: 'Ephemeral queues', sub: 'Queues', to: { path: '/queues', query: { view: 'ephemeral' } }, icon: 'queues' },
    { label: 'Streams', to: '/streams', icon: 'streams' },
    { label: 'Connectors', sub: 'PostgreSQL sources and sinks', to: '/connectors', icon: 'connectors' },
    { label: 'Workload', sub: 'who does the work', to: '/workload', icon: 'workload' },
    { label: 'Entities', sub: 'one entity’s timeline', to: '/entities', icon: 'entities' },
    { label: 'Keys', sub: 'State', to: '/state', icon: 'state' },
    { label: 'Locks and semaphores', sub: 'State', to: { path: '/state', query: { view: 'locks' } }, icon: 'state' },
    { label: 'Timers', sub: 'State', to: { path: '/state', query: { view: 'timers' } }, icon: 'state' },
    { label: 'Cluster', sub: 'the nodes', to: '/cluster', icon: 'cluster', operator: true },
    { label: 'Alerts', sub: 'Settings', to: '/settings', icon: 'settings' },
    { label: 'Access', sub: 'Settings: members and API keys', to: { path: '/settings', query: { view: 'access' } }, icon: 'settings' },
  ]
  const searchItems = computed(() => {
    const out = PAGES.filter((p) => !p.operator || canOperate.value).map((p) => ({ kind: 'page', ...p }))
    for (const q of qs.queues.value || []) {
      out.push({ kind: 'queue', label: q.name, sub: q.namespace || '', to: `/queues/${encodeURIComponent(q.name)}`, icon: 'queues' })
    }
    const seen = new Map()
    for (const g of gs.groups.value || []) {
      if (!g.name || g.name === '__QUEUE_MODE__') continue
      seen.set(g.name, [...(seen.get(g.name) || []), g.queueName].filter(Boolean))
    }
    for (const [name, queues] of seen) {
      out.push({ kind: 'group', label: name, sub: queues.length === 1 ? queues[0] : `${queues.length} queues`, to: { path: '/queues', query: { view: 'groups', group: name } }, icon: 'group' })
    }
    return out
  })

  const frame = {
    paths: PATHS,
    user,
    standalone: id.standalone,
    canSignOut: computed(() => !id.standalone.value),
    signOut: () => id.logout(),
    cluster,
    clusters,
    switchCluster: (c) => id.setActingCluster(c),
    cell,
    tiles,
    refreshCell,
    attention,
    canOperate,
    can: id.can,
    searchItems,
  }
  provide(KEY, frame)
  return frame
}

/** The app's one frame. */
export function useFrame() {
  const frame = inject(KEY, null)
  if (!frame) throw new Error('useFrame() outside the frame')
  return frame
}
