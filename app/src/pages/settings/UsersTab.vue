<script setup>
// Every account of the cell, and the tenants they belong to, for its
// operators: the proxy owns them. A row opens one (?uid=) beside the list,
// with their role on each cluster. ?ut= is a tenant and ?ur= a role; what you
// search is not in the address, since it can be somebody's email.
import { computed, ref } from 'vue'
import { useRouteState } from '@/composables/useRouteState'
import { isPhone } from '@/frame/useLayout'
import QApi from '@/ui/QApi.vue'
import QBoard from '@/ui/QBoard.vue'
import QFind from '@/ui/QFind.vue'
import QIcon from '@/ui/QIcon.vue'
import QMore from '@/ui/QMore.vue'
import QPick from '@/ui/QPick.vue'
import QRing from '@/ui/QRing.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QState from '@/ui/QState.vue'
import QTabs from '@/ui/QTabs.vue'
import { plural, whole } from '@/ui/numbers'
import { useMore } from '@/ui/rows'
import { useOpen } from '@/ui/useOpen'
import SettingsHead from './SettingsHead.vue'
import UserAct from './UserAct.vue'
import UserDetail from './UserDetail.vue'
import { useUsers } from './useUsers'

const props = defineProps({
  a: { type: Object, required: true },
  tabs: { type: Array, required: true },
  where: { type: String, default: '' },
})
const find = ref('')
const tenant = ref('')
const role = ref('')
useRouteState({ ut: tenant, ur: role })
const u = useUsers({ find, tenant, role }, computed(() => props.where))
const off = computed(() => u.direct.value || !u.allowed.value)
const read = computed(() => !!u.data.value)

const answer = computed(() => {
  if (off.value || (u.failed.value && !read.value)) return false
  if (!read.value) return null
  return { text: `${plural(u.users.value.length, 'user')} in ${plural(u.tenants.value.length, 'tenant')}` }
})
const narrowed = computed(() => !!(find.value.trim() || tenant.value || role.value))
function showAll() { find.value = ''; tenant.value = ''; role.value = '' }
const roles = computed(() => u.roles.value.map((r) => ({ value: r.value, label: r.value ? r.label : 'Every role', note: r.count == null ? '' : whole(r.count) })))
const tenants = computed(() => [{ value: '', label: 'Every tenant', words: true }, ...u.tenants.value.map((t) => ({ value: t.slug, label: t.slug, note: t.name && t.name !== t.slug ? t.name : '' }))])

const more = useMore(u.rows, () => `${find.value}|${tenant.value}|${role.value}`)
const open = useOpen('uid', () => u.rows.value.map((r) => r.id))
const picked = computed(() => {
  const x = u.users.value.find((y) => y.id === open.key.value)
  return x ? u.rows.value.find((y) => y.id === x.id) || { ...x, me: false } : null
})
const asking = ref(null)
function done(x) {
  u.took(x.kind, x)
  if (x.kind === 'add') open.show(String(x.answer.id))
}
const usersOf = (t) => u.users.value.filter((y) => y.tenant_id === t.id).length
const clustersOf = (t) => u.clusters.value.filter((c) => c.tenant_id === t.id).map((c) => c.slug).sort().join(', ')
const CALL = 'GET /api/operator/users'
</script>

<template>
  <SettingsHead :a="a" :where="where" :answer="answer">
    <template v-if="!off && read" #default="{ short }">
      <button class="btn primary" type="button" aria-haspopup="dialog" :disabled="!u.tenants.value.length" :aria-label="short ? 'Add a user' : undefined" :title="short ? 'Add a user' : undefined" @click="asking = { kind: 'add', tenant }"><QIcon name="plus" class="bi" /><span class="bt">Add a user</span></button>
    </template>
  </SettingsHead>

  <QBoard shape="list">
    <section class="card b-main us-card" aria-label="Users">
      <QTabs :tabs="tabs" current="users" label="Parts of Settings" />
      <QState v-if="u.direct.value" title="There is no proxy here">Users and tenants belong to queen-proxy. This console talks straight to the broker, so there are none.</QState>
      <QState v-else-if="!u.allowed.value" title="Only an operator can see the users of the cell">They are of every tenant on it.</QState>
      <QState v-else-if="u.failed.value && !read" title="The users could not be read" failed :retry="u.load">{{ u.failed.value }}</QState>
      <template v-else>
        <div class="fbar us-bar" :class="{ many: u.many.value }">
          <QFind v-model="find" label="Find a user, by name, email or tenant" :placeholder="isPhone ? 'Name or email' : 'Name, email or tenant'" slash />
          <QPick v-model="role" :options="roles" label="Role on a cluster" />
          <QPick v-if="u.many.value" v-model="tenant" :options="tenants" label="Which tenant" mono />
        </div>
        <div v-if="!read" class="list-s" aria-busy="true">
          <p v-if="!isPhone" class="lab us"><span>User</span><span class="us-t">Tenant</span><span>Clusters and roles</span><span class="r">Last sign-in</span></p>
          <QSkelRows v-if="isPhone" :rows="6" line="small-row" :cols="['66%', { r: 54 }, '50%', null]" :call="CALL" />
          <QSkelRows v-else :rows="8" line="us" :cols="['66%', { w: '60%', cls: 'us-t' }, '72%', { r: 60 }]" :call="CALL" />
        </div>
        <div v-else class="list-s scroll" :role="isPhone ? undefined : 'table'" aria-label="Users" tabindex="-1">
          <template v-if="isPhone">
            <button v-for="r in more.shown.value" :key="r.id" class="line small-row" type="button" :data-key="r.id" :aria-current="open.is(r.id)" aria-haspopup="dialog" @click="open.toggle(r.id)">
              <span class="ell">{{ r.name || r.email }}</span><span class="r ink2">{{ r.seen }}</span>
              <span class="small-sub ink3"><span class="ell">{{ r.grants || 'no access' }}</span></span><span class="r ink3">{{ u.many.value ? r.tenant_slug : '' }}</span>
            </button>
          </template>
          <template v-else>
            <div class="lab us" role="row"><span role="columnheader">User</span><span role="columnheader" class="us-t">Tenant</span><span role="columnheader">Clusters and roles</span><span role="columnheader" class="r">Last sign-in</span></div>
            <div v-for="r in more.shown.value" :key="r.id" class="line click us" role="row" :data-key="r.id" :aria-current="open.is(r.id)" @click="open.toggle(r.id)">
              <span class="two-l" role="rowheader">
                <span class="with-tag"><button class="open words" type="button" :aria-expanded="open.is(r.id)" :title="r.email">{{ r.name || r.email }}</button><span v-if="r.me" class="tag">you</span><span v-if="r.is_operator" class="tag">operator</span></span>
                <span class="sub"><span class="ell">{{ r.name ? r.email : '' }}</span></span>
              </span>
              <span role="cell" class="us-t"><span class="name soft">{{ r.tenant_slug }}</span></span>
              <span role="cell" class="ell" :class="r.grants ? 'ink2' : 'ink3'" :title="r.grants || undefined">{{ r.grants || 'no access' }}</span>
              <span role="cell" class="r" :class="r.last_login_at ? 'ink2' : 'ink3'">{{ r.seen }}</span>
            </div>
          </template>
          <p v-if="!u.users.value.length" class="none">There are no accounts on this cell yet.</p>
          <p v-else-if="!u.rows.value.length" class="none">No user matches{{ find.trim() ? ` “${find.trim()}”` : '' }}.</p>
          <QMore :more="more" noun="users" />
        </div>
        <div v-if="read" class="card-f">
          <span v-if="u.failed.value" class="ink2"><QRing class="mark" />The last read failed: {{ u.failed.value }}. This is how it was before.</span>
          <span v-else>{{ narrowed ? `${whole(u.rows.value.length)} of ${plural(u.users.value.length, 'user')}` : `Every tenant of ${u.cell.value}` }}</span>
          <button v-if="narrowed" class="link" type="button" @click="showAll">Show everyone</button>
          <span class="grow" /><QApi v-if="!isPhone" :call="CALL" />
        </div>
      </template>
    </section>

    <div v-if="!off" class="b-side">
      <section class="card under" aria-labelledby="us-tenants">
        <div class="card-h"><QIcon name="group" /><h2 id="us-tenants" class="t-title">Tenants</h2><span v-if="read" class="count">{{ whole(u.tenants.value.length) }}</span></div>
        <p v-if="!read && u.failed.value" class="none">They could not be read.</p>
        <div v-else-if="!read" class="list-s" aria-busy="true"><QSkelRows :rows="3" line="us-n" bare :cols="['54%', { r: 24 }]" /></div>
        <div v-else class="list-s scroll" tabindex="-1">
          <p class="lab us-n"><span>Tenant, and its clusters</span><span class="r">Users</span></p>
          <button v-for="t in u.tenants.value" :key="t.id" class="line bare two-rows us-n" type="button" :aria-pressed="tenant === t.slug" :title="tenant === t.slug ? 'Show everyone' : `Show the users of ${t.slug}`" @click="tenant = tenant === t.slug ? '' : t.slug">
            <span class="two-l"><span class="mono ink2 ell">{{ t.slug }}</span><span class="sub"><span class="ell">{{ clustersOf(t) || 'no cluster here' }}</span></span></span><span class="r ink2">{{ whole(usersOf(t)) }}</span>
          </button>
          <p v-if="!u.tenants.value.length" class="none">There are none on this cell.</p>
        </div>
      </section>
    </div>

    <UserDetail v-if="picked && read" :u="u" :row="picked" @close="open.close()" @act="asking = $event" />
  </QBoard>

  <UserAct :ask="asking" :u="u" @close="asking = null" @done="done" />
</template>

<style>
.us-card { container: users / inline-size; }
.us { grid-template-columns: minmax(0, 1.2fr) 110px minmax(0, 1fr) 96px; }
.line.us { min-height: 52px; }
.us-n { grid-template-columns: minmax(0, 1fr) 48px; }
.line.us-n { min-height: 52px; }
@container users (max-width: 700px) {
  .us { grid-template-columns: minmax(0, 1.2fr) minmax(0, 1fr) 88px; }
  .us > .us-t { display: none; }
}
@media (max-width: 719.98px) {
  .us-bar.many > .field { flex-basis: 100%; }
  .us-bar.many .pick { flex: 1 1 0; }
}
</style>
