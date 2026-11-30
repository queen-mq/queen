// The console's pages, as the sidebar, the phone's bar and the keys list them.
import { PATHS } from './useFrame'

export const SECTIONS = [
  { id: 'overview', label: 'Overview', key: 'O', to: PATHS.overview },
  { id: 'queues', label: 'Queues', key: 'Q', to: PATHS.queues },
  { id: 'streams', label: 'Streams', key: 'S', to: PATHS.streams },
  { id: 'connectors', label: 'Connectors', key: 'N', to: PATHS.connectors },
  { id: 'workload', label: 'Workload', key: 'W', to: PATHS.workload },
  { id: 'entities', label: 'Entities', key: 'E', to: PATHS.entities },
  { id: 'state', label: 'State', key: 'K', to: PATHS.state },
  // The nodes serve every tenant: only an operator may open them.
  { id: 'cluster', label: 'Cluster', key: 'C', to: PATHS.cluster, operator: true },
  { id: 'settings', label: 'Settings', key: null, to: PATHS.settings },
]

// What you can make, each on the page where it is done. `can` lists the
// permissions that allow it, any one of them (stores/identity.js).
export const ACTIONS = [
  { id: 'push', label: 'Push a message', where: 'Queues › Messages', to: { path: '/queues', query: { view: 'messages', do: 'push' } }, can: ['produce'] },
  { id: 'newqueue', label: 'New queue', where: 'Queues', to: { path: '/queues', query: { do: 'new' } }, can: ['queueAdmin'] },
  { id: 'putkey', label: 'Put a key', where: 'State', to: { path: '/state', query: { do: 'put' } }, can: ['produce', 'consume'] },
]
