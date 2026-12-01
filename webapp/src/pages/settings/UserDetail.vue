<script setup>
// One account: who they are and how they sign in, and their role on each
// cluster of their tenant, each with its changes. A cluster keeps at least
// one admin, so its only admin can't be changed here.
import { computed } from 'vue'
import { accessRows, onlyAdmin } from '@/console/settings/usersActions'
import { dayMonth, when } from '@/console/useSettingsPage'
import QDetail from '@/ui/QDetail.vue'
import QIcon from '@/ui/QIcon.vue'
import QRing from '@/ui/QRing.vue'

const props = defineProps({
  u: { type: Object, required: true },   // useUsers()
  row: { type: Object, required: true },
})
const emit = defineEmits(['close', 'act'])
const access = computed(() => accessRows(props.row, props.u.clusters.value))
const tenant = computed(() => props.u.tenants.value.find((t) => t.id === props.row.tenant_id))
const says = computed(() => {
  const n = access.value.filter((x) => x.role).length
  const you = props.row.me ? 'This is you. ' : ''
  return `${you}${props.row.is_operator ? 'An operator of the cell. ' : ''}${n ? `Has a role on ${n === 1 ? 'one cluster' : `${n} clusters`}.` : 'Has no access to a cluster.'}`
})
</script>

<template>
  <QDetail icon="user" :title="row.name || row.email" words tall @close="emit('close')">
    <div class="d-scroll">
      <div class="d-b">
        <p class="d-say"><QRing grey /><span>{{ says }}</span></p>
        <dl class="dl">
          <template v-if="row.name"><dt>Email</dt><dd>{{ row.email }}</dd></template>
          <dt>Tenant</dt><dd><span class="mono">{{ row.tenant_slug }}</span><span v-if="tenant?.name && tenant.name !== tenant.slug" class="ink3"> {{ tenant.name }}</span></dd>
          <dt>Signs in</dt><dd>{{ row.has_local_password ? 'with a password' : 'with Google or GitHub' }}</dd>
          <dt>Operator</dt><dd>{{ row.is_operator ? 'yes' : 'no' }}<span class="ink3">, set on the proxy</span></dd>
          <dt>Made</dt><dd>{{ dayMonth(row.created_at) }}</dd>
          <dt>Last sign-in</dt><dd>{{ row.last_login_at ? when(row.last_login_at) : 'never' }}</dd>
        </dl>
      </div>
      <div class="d-blk">
        <p class="lab ud"><span>On each cluster</span><span>Role</span></p>
        <div v-for="x in access" :key="x.cluster.id" class="line ud">
          <span class="two-l"><span class="mono ell" :title="x.cluster.slug">{{ x.cluster.slug }}</span><span v-if="x.cluster.status && x.cluster.status !== 'active'" class="sub">{{ x.cluster.status }}</span><span v-else-if="x.role && onlyAdmin(u.users.value, row, x.cluster.id)" class="sub" title="A cluster keeps at least one admin: make someone else its admin first">its only admin</span></span>
          <button class="link ud-r" type="button" aria-haspopup="dialog" :aria-label="`Role on ${x.cluster.slug}: ${x.role || 'no access'}. Change it`" @click="emit('act', { kind: 'role', user: row, cluster: x.cluster })">{{ x.role || 'no access' }}<QIcon name="right" sm /></button>
          <button v-if="x.role && !onlyAdmin(u.users.value, row, x.cluster.id)" class="iconbtn" type="button" aria-haspopup="dialog" :aria-label="`Take away the access to ${x.cluster.slug}`" title="Take this access away" @click="emit('act', { kind: 'remove', user: row, cluster: x.cluster })"><QIcon name="close" sm /></button>
        </div>
        <p v-if="!access.length" class="none">{{ row.tenant_slug }} has no cluster on this cell.</p>
      </div>
    </div>
    <template #foot><button class="btn second" type="button" aria-haspopup="dialog" @click="emit('act', { kind: 'rename', user: row })">Rename…</button></template>
  </QDetail>
</template>

<style>
.ud { grid-template-columns: minmax(0, 1fr) 96px 28px; column-gap: 8px; }
.ud > .iconbtn { width: 28px; height: 28px; }
.detail .line.ud { min-height: 44px; }
.ud-r { justify-self: start; }
</style>
