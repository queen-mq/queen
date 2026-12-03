// The console's pages, as the sidebar, the phone's menu and the keys list them,
// in her order (12-03). The phone's bar has its own four (FramePhone.vue).
// `bar`: its page has tabs or buttons, so on a computer it has a bar over the
// card they drive (PageHead.vue); a page without one starts its cards under
// the top bar (12-03, her ask). index.html's boot frame knows the same pages.
import { PATHS } from './useFrame'

export const SECTIONS = [
  { id: 'overview', label: 'Overview', key: 'O', to: PATHS.overview },
  { id: 'queues', label: 'Queues', key: 'Q', to: PATHS.queues, bar: true },
  { id: 'streams', label: 'Streams', key: 'S', to: PATHS.streams },
  { id: 'state', label: 'State', key: 'K', to: PATHS.state, bar: true },
  { id: 'entities', label: 'Entities', key: 'E', to: PATHS.entities },
  { id: 'connectors', label: 'Connectors', key: 'N', to: PATHS.connectors },
  { id: 'workload', label: 'Workload', key: 'W', to: PATHS.workload, bar: true },
  // The nodes serve every tenant: only an operator may open them.
  { id: 'cluster', label: 'Cluster', key: 'C', to: PATHS.cluster, operator: true, bar: true },
  { id: 'settings', label: 'Settings', key: null, to: PATHS.settings, bar: true },
]

// What you can do from anywhere, each on the page where it is done: its
// `do` opens it there. Seek and Replay ask which one first (ui/QChoose.vue).
// `can` lists the permissions that allow it, any one of them
// (stores/identity.js).
export const ACTIONS = [
  { id: 'push', label: 'Push a message', where: 'Queues › Messages', to: { path: '/queues', query: { view: 'messages', do: 'push' } }, can: ['produce'] },
  { id: 'newqueue', label: 'New queue', where: 'Queues', to: { path: '/queues', query: { do: 'new' } }, can: ['queueAdmin'] },
  { id: 'putkey', label: 'Put a key', where: 'State', to: { path: '/state', query: { do: 'put' } }, can: ['produce', 'consume'] },
  { id: 'seek', label: 'Seek a consumer group', where: 'Queues › Consumer groups', to: { path: '/queues', query: { view: 'groups', do: 'seek' } }, can: ['queueAdmin'] },
  { id: 'replay', label: 'Replay dead letters', where: 'Queues › Dead letters', to: { path: '/queues', query: { view: 'dlq', do: 'replay' } }, can: ['queueAdmin'] },
]
