import { createRouter, createWebHistory } from 'vue-router'

import { can, ensureIdentity } from '@/stores/identity'
import { notifyError } from '@/stores/ui'
import { windowFor } from './keepWindow'

// What a page needs and where it is, said once. The guard and the frame read
// it; nothing else decides either.
//
//   requires  the permission it needs (stores/identity.js): 'read',
//             'produce', 'consume', 'queueAdmin' or 'operator', the proxy's
//             own route classes (proxy/src/routes.rs).
//   section   the page's tile, lit while you are on it.

const text = (v) => (typeof v === 'string' && v ? v : '')
const queuePath = (name) => `/queues/${encodeURIComponent(name)}`

const PAGES = {
  overview: () => import('@/pages/overview/OverviewPage.vue'),
  queues: () => import('@/pages/queues/QueuesPage.vue'),
  queue: () => import('@/pages/queue/QueuePage.vue'),
  streams: () => import('@/pages/streams/StreamsPage.vue'),
  connectors: () => import('@/pages/connectors/ConnectorsPage.vue'),
  workload: () => import('@/pages/workload/WorkloadPage.vue'),
  entities: () => import('@/pages/entities/EntitiesPage.vue'),
  state: () => import('@/pages/state/StatePage.vue'),
  cluster: () => import('@/pages/cluster/ClusterPage.vue'),
  settings: () => import('@/pages/settings/SettingsPage.vue'),
  missing: () => import('@/pages/MissingPage.vue'),
}

/** Fetch every page's code (main.js, once the first page is up). */
export const loadPages = () => Promise.allSettled(Object.values(PAGES).map((load) => load()))

// The two Performance pages of the first console: what they showed is on a
// queue's own page and on Workload.
function performanceMoved(to) {
  const query = {}
  for (const key of ['range', 'from', 'to']) if (text(to.query[key])) query[key] = to.query[key]
  return text(to.query.queue) ? { path: queuePath(to.query.queue), query } : { path: '/workload', query }
}

// An older address's filters, under the names they have now.
function carried(query, names) {
  const out = {}
  for (const [old, now] of names) if (text(query[old])) out[now] = query[old]
  return out
}

const routes = [
  { path: '/', name: 'overview', component: PAGES.overview, meta: { title: 'Overview', requires: 'read', section: 'overview' } },
  { path: '/queues', name: 'queues', component: PAGES.queues, meta: { title: 'Queues', requires: 'read', section: 'queues' } },
  { path: '/queues/:queueName', name: 'queue', component: PAGES.queue, meta: { title: 'Queue', requires: 'read', section: 'queues' } },
  { path: '/streams', name: 'streams', component: PAGES.streams, meta: { title: 'Streams', requires: 'read', section: 'streams' } },
  { path: '/connectors', name: 'connectors', component: PAGES.connectors, meta: { title: 'Connectors', requires: 'read', section: 'connectors' } },
  { path: '/workload', name: 'workload', component: PAGES.workload, meta: { title: 'Workload', requires: 'read', section: 'workload' } },
  { path: '/entities', name: 'entities', component: PAGES.entities, meta: { title: 'Entities', requires: 'read', section: 'entities' } },
  { path: '/state', name: 'state', component: PAGES.state, meta: { title: 'State', requires: 'read', section: 'state' } },
  // The nodes serve every tenant, so only an operator may open them.
  { path: '/cluster', name: 'cluster', component: PAGES.cluster, meta: { title: 'Cluster', requires: 'operator', section: 'cluster' } },
  // Anyone may read the lines in force; changing them is offered to who may.
  { path: '/settings', name: 'settings', component: PAGES.settings, meta: { title: 'Settings', requires: 'read', section: 'settings' } },

  // ---- addresses that moved: bookmarks, and links in other tools ----
  // Dead letters are a tab of Queues (2026-11-30).
  { path: '/dlq', redirect: (to) => ({ path: '/queues', query: { ...to.query, view: 'dlq' } }) },
  { path: '/queues/:queueName/alerts', redirect: (to) => ({ path: '/settings', query: { queue: to.params.queueName } }) },
  { path: '/ephemeral', redirect: (to) => ({ path: '/queues', query: { view: 'ephemeral', ...carried(to.query, [['name', 'name']]) } }) },
  {
    path: '/consumers',
    redirect: (to) => (text(to.query.queue)
      ? { path: queuePath(to.query.queue) }
      : { path: '/queues', query: { view: 'groups', ...carried(to.query, [['group', 'group']]) } }),
  },
  // Other tools link /messages?queue=…&status=…, and one message by its
  // partitionId and transactionId.
  {
    path: '/messages',
    redirect: (to) => ({
      path: '/queues',
      query: { view: 'messages', ...carried(to.query, [['queue', 'mq'], ['status', 'mstatus'], ['partition', 'mpart'], ['partitionId', 'mpid'], ['transactionId', 'mtx']]) },
    }),
  },
  { path: '/kv', redirect: (to) => ({ path: '/state', query: carried(to.query, [['ns', 'ns']]) }) },
  { path: '/locks', redirect: { path: '/state', query: { view: 'locks' } } },
  {
    path: '/timers',
    redirect: (to) => (text(to.query.queue)
      ? { path: queuePath(to.query.queue), query: { tab: 'scheduled' } }
      : { path: '/state', query: { view: 'timers' } }),
  },
  { path: '/traces', redirect: (to) => ({ path: '/entities', query: carried(to.query, [['trace', 'name']]) }) },
  { path: '/supervisors', redirect: (to) => ({ path: '/queues', query: { view: 'workers', ...carried(to.query, [['queue', 'queue']]) } }) },
  { path: '/analytics', redirect: performanceMoved },
  { path: '/operations', redirect: performanceMoved },
  { path: '/access', redirect: { path: '/settings', query: { view: 'access' } } },
  { path: '/members', redirect: { path: '/settings', query: { view: 'access' } } },
  { path: '/keys', redirect: { path: '/settings', query: { view: 'access' } } },
  { path: '/users', redirect: { path: '/settings', query: { view: 'users' } } },
  { path: '/system', redirect: '/cluster' },
  { path: '/classic/:rest(.*)*', redirect: (to) => ({ path: `/${[].concat(to.params.rest || []).join('/')}`, query: to.query }) },

  { path: '/:pathMatch(.*)*', name: 'missing', component: PAGES.missing, meta: { title: 'Not found', requires: 'read', section: '' } },
]

const router = createRouter({
  // BASE_URL: the same bundle can be served at / or under a prefix.
  history: createWebHistory(import.meta.env.BASE_URL),
  routes,
  // A new page starts at its top; Back and Forward return to where you were;
  // a tab, a filter or a detail leaves the page where it is.
  scrollBehavior(to, from, saved) {
    if (saved && to.path !== from.path) return saved
    return to.path === from.path ? false : { top: 0 }
  },
})

// Back and Forward have their own addresses: the window is not carried onto them.
let popping = false
window.addEventListener('popstate', () => {
  popping = true
  setTimeout(() => { popping = false }, 0)
}, true)

router.beforeEach(async (to, from) => {
  const popped = popping
  // Nothing is shown before we know who this is. A 401 inside goes to the
  // proxy's sign-in and never comes back here.
  try {
    await ensureIdentity()
  } catch {
    return true // App.vue says what failed, and needs somewhere to say it
  }

  const requires = to.meta.requires || 'read'
  if (!can(requires) && to.path !== '/') {
    // '/' is never refused, or an account with no cluster would go round for
    // ever; the frame says there why there is nothing to show.
    notifyError(
      requires === 'operator'
        ? 'It shows the nodes under every tenant, so only an operator may open it'
        : `It needs the ${requires} permission on this cluster`,
      'You may not open that page',
    )
    return from.matched.length ? false : { path: '/', replace: true }
  }

  const query = popped ? null : windowFor(to, from)
  return query ? { path: to.path, query, hash: to.hash } : true
})

router.afterEach((to) => { document.title = `${to.params.queueName || to.meta.title || 'Console'} · QueenMQ` })

// A new version was deployed while this tab was open: the files of its pages
// are gone from the server. Load the new version where you were going.
router.onError((error, to) => {
  if (!/dynamically imported module|Importing a module script failed|error loading dynamically/i.test(error?.message || '')) return
  const key = 'queen.reloaded'
  if (Date.now() - Number(sessionStorage.getItem(key) || 0) < 10_000) return
  sessionStorage.setItem(key, String(Date.now()))
  window.location.assign(router.resolve(to.fullPath).href)
})

export default router
