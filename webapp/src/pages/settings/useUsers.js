// Every account of the cell and the tenants they belong to, for its operators
// (proxy/src/operator.rs). The proxy owns them, so straight to a broker there
// are none.
//
//   GET /api/operator/users   { cell, tenants, clusters, users }, every 30 s
//
// No row moves while you look: a user is ranked once (tenant, then email), a
// change updates the row where it is, and a new user comes last. Who a filter
// shows is decided when the filter changes.
import { computed, ref, shallowRef, watch } from 'vue'
import { operator } from '@/api'
import { describeApiError } from '@/api/errors'
import { userGroups } from '@/composables/accessGroups'
import { useAutoRefresh } from '@/composables/useRefresh'
import { currentEpoch, useIdentity } from '@/stores/identity'
import {
  grantsText, inRank, listingOf, patchCreated, patchName, patchRole, rankNew, roleChoices, shownSet, withShown,
} from '@/console/settings/usersActions'
import { since } from './useAccess'

/** @param {{ find: Ref<string>, tenant: Ref<string>, role: Ref<string> }} filter */
export function useUsers(filter, where) {
  const id = useIdentity()
  const direct = computed(() => id.standalone.value)
  const allowed = computed(() => id.can('operator'))
  const data = shallowRef(null)
  const failed = ref('')
  const ranks = shallowRef(new Map())
  let writes = 0   // a read that started before a change may not land after it
  function keep(next) {
    ranks.value = rankNew(ranks.value, next.users)
    data.value = next
  }
  async function load() {
    if (direct.value || !allowed.value) return
    const epoch = currentEpoch()
    const before = writes
    try {
      const r = await operator.listUsers({ quiet: true })
      if (epoch !== currentEpoch() || before !== writes) return
      keep(listingOf(r?.data))
      failed.value = ''
    } catch (e) {
      if (epoch === currentEpoch()) failed.value = describeApiError(e).replace(/[.\s]+$/, '')
    }
  }
  useAutoRefresh(load)
  load()

  const users = computed(() => data.value?.users || [])
  const tenants = computed(() => [...(data.value?.tenants || [])].sort((a, b) => String(a.slug).localeCompare(String(b.slug))))
  const clusters = computed(() => data.value?.clusters || [])
  const me = (u) => !!id.email.value && String(u?.email).toLowerCase() === id.email.value.toLowerCase()

  const shown = shallowRef(null)
  watch([users, filter.find, filter.tenant, filter.role], () => {
    shown.value = shownSet(users.value, { q: filter.find.value, tenant: filter.tenant.value, role: filter.role.value }, shown.value)
  }, { immediate: true })
  watch(id.epoch, () => { data.value = null; ranks.value = new Map(); shown.value = null; failed.value = ''; load() })

  return {
    direct, allowed, data, failed, load, users, tenants, clusters,
    cell: computed(() => data.value?.cell?.slug || id.actingCellSlug.value || where.value),
    actingId: computed(() => id.actingCluster.value?.id || ''),
    actingTenant: computed(() => id.actingCluster.value?.tenant_id || ''),
    many: computed(() => tenants.value.length > 1),
    rows: computed(() => inRank(users.value, ranks.value).filter((u) => shown.value?.ids.has(u.id))
      .map((u) => ({ ...u, me: me(u), grants: grantsText(u), seen: since(u.last_login_at) }))),
    /** The roles held, each with how many; their counts follow the search and the tenant. */
    roles: computed(() => roleChoices(userGroups(
      users.value.filter((u) => !filter.tenant.value || u.tenant_slug === filter.tenant.value), tenants.value,
      { search: filter.find.value, role: filter.role.value },
    ))),
    /** After a change the proxy took: the row as it is now, before the next read. */
    took(kind, { user, cluster, plan, answer }) {
      writes++
      if (kind === 'add') {
        keep(patchCreated(data.value, answer, plan))
        shown.value = withShown(shown.value, String(answer.id))
      } else if (kind === 'rename') keep(patchName(data.value, user.id, answer.name ?? plan.name))
      else keep(patchRole(data.value, user.id, cluster, kind === 'role' ? plan.to : ''))
      load()
    },
  }
}
