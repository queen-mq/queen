// Who may use the cluster (its members and their roles), the API keys apps
// call it with, and the clients a scoped key refuses. The proxy owns all
// three (proxy/src/console.rs, behind require_admin), so straight to a broker
// there are none.
//
//   GET /api/console/members, /keys and /blocks   on the app's 30 s ticker
import { computed, ref, watch } from 'vue'
import { access } from '@/api'
import { describeApiError } from '@/api/errors'
import { ROLES, inScopeOrder } from '@/composables/accessGroups'
import { blockRows, grantText, grantsSummary } from '@/composables/scopedKeys'
import { useAutoRefresh } from '@/composables/useRefresh'
import { dayMonth } from '@/console/useSettingsPage'
import { span } from '@/console/words'
import { currentEpoch, useIdentity } from '@/stores/identity'

const WHAT = { admin: 'an admin', producer: 'a producer', consumer: 'a consumer', viewer: 'a viewer' }
/** "an admin"; a role this console does not know, by its name. */
export const roleWord = (role) => WHAT[role] || role
/** What a role may do, starting low: "push messages, and read". */
export const roleCan = (role) => (ROLES.find((r) => r.name === role)?.can || '').replace(/^./, (c) => c.toLowerCase())

/** How long ago, or the day when it was over a week ago; "never" for no date. */
export function since(v) {
  const t = v ? Date.parse(v) : NaN
  if (!Number.isFinite(t)) return 'never'
  const s = (Date.now() - t) / 1000
  return s < 60 ? 'just now' : s < 7 * 86400 ? `${span(s)} ago` : dayMonth(t)
}

/** What a key can do, in one line: its scopes, or its grants. */
export const keyCan = (k) => (k?.scoped ? grantsSummary(k.grants) : inScopeOrder(k?.scopes).join(', '))

export function useAccess() {
  const id = useIdentity()
  const direct = computed(() => id.standalone.value)
  const allowed = computed(() => id.can('clusterAdmin'))
  const members = ref(null)
  const keys = ref(null)
  const blocks = ref(null)   // null until read, and on a proxy without the block list
  const failed = ref('')

  async function load() {
    if (direct.value || !allowed.value) return
    const epoch = currentEpoch()
    const [m, k, b] = await Promise.allSettled([access.listMembers({ quiet: true }), access.listKeys({ quiet: true }), access.listBlocks({ quiet: true })])
    if (epoch !== currentEpoch()) return
    const rows = (r) => (Array.isArray(r.value?.data) ? r.value.data : [])
    if (m.status === 'fulfilled') members.value = rows(m)
    if (k.status === 'fulfilled') keys.value = rows(k)
    if (b.status === 'fulfilled') blocks.value = rows(b)
    // A proxy without the block list answers 404: there is nothing to show, and nothing failed.
    const bad = [m, k, b].find((x) => x.status === 'rejected' && !(x === b && x.reason?.status === 404))
    failed.value = bad ? describeApiError(bad.reason).replace(/[.\s]+$/, '') : ''
  }
  useAutoRefresh(load)
  load()
  watch(id.epoch, () => { members.value = null; keys.value = null; blocks.value = null; failed.value = ''; load() })

  const me = (m) => !!id.email.value && String(m?.email).toLowerCase() === id.email.value.toLowerCase()
  const memberRows = computed(() => [...(members.value || [])]
    .sort((x, y) => String(x.email).localeCompare(String(y.email)))
    .map((m) => ({ ...m, me: me(m) })))
  const keyRows = computed(() => [...(keys.value || [])]
    .sort((x, y) => (!!x.revoked_at - !!y.revoked_at) || String(y.created_at).localeCompare(String(x.created_at)))
    .map((k) => ({ ...k, can: keyCan(k), canAll: k.scoped ? (k.grants || []).map(grantText) : [], used: since(k.last_used_at) })))
  const scopedLive = computed(() => keyRows.value.filter((k) => k.scoped && !k.revoked_at))
  const blockList = computed(() => blockRows(blocks.value, keys.value))

  return {
    direct, allowed, members, keys, blocks, failed, load,
    memberRows, keyRows, scopedLive, blockList,
    read: computed(() => members.value !== null && keys.value !== null),
    // There is something to block a client with, or something blocked.
    hasBlocks: computed(() => blocks.value !== null && (scopedLive.value.length > 0 || blockList.value.length > 0)),
  }
}
