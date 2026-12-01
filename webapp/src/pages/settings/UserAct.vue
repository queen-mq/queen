<script setup>
// An operator's change to one account: add it, rename it, give or change its
// role on a cluster, or take that access away (which asks for the email).
// What each sends, and every check, is console/settings/usersActions.js.
import { computed, reactive, ref, shallowRef, watch } from 'vue'
import { operator } from '@/api'
import { describeApiError } from '@/api/errors'
import { ROLES } from '@/composables/accessGroups'
import {
  PROVIDERS, createPlan, doneWords, failWords, onlyAdminSay, providerLabel, removePlan, renamePlan, roleCan, roleOn, rolePlan, roleSentence, roleWord, whoOf,
} from '@/console/settings/usersActions'
import { toast } from '@/console/toasts'
import QDialog from '@/ui/QDialog.vue'
import QFormRow from '@/ui/QFormRow.vue'
import QIcon from '@/ui/QIcon.vue'
import QPick from '@/ui/QPick.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'

const props = defineProps({
  ask: { type: Object, default: null },   // { kind: 'add' | 'rename' | 'role' | 'remove', user?, cluster?, tenant? }
  u: { type: Object, required: true },    // useUsers()
})
const emit = defineEmits(['close', 'done'])
const a = shallowRef(null)   // what it showed stays while it closes
const busy = ref(false)
const bad = ref('')
const form = reactive({ tenant: '', cluster: '', name: '', email: '', provider: 'google', password: '', role: 'viewer' })
const renameTo = ref('')
const roleTo = ref('')

const clustersOf = (tenant) => props.u.clusters.value.filter((c) => c.tenant_id === tenant).sort((x, y) => String(x.slug).localeCompare(String(y.slug)))
function firstOf(tenant) {
  const own = clustersOf(tenant)
  return (own.find((c) => c.id === props.u.actingId.value) || own[0])?.id || ''
}
watch(() => form.tenant, (t) => { if (!clustersOf(t).some((c) => c.id === form.cluster)) form.cluster = firstOf(t) })
watch(() => props.ask, (v) => {
  if (!v) { form.password = ''; return }
  a.value = v
  bad.value = ''
  if (v.kind === 'add') {
    const all = props.u.tenants.value
    const t = all.find((y) => y.slug === v.tenant) || all.find((y) => y.id === props.u.actingTenant.value) || all[0]
    Object.assign(form, { tenant: t?.id || '', name: '', email: '', provider: 'google', password: '', role: 'viewer' })
    form.cluster = firstOf(form.tenant)
  } else if (v.kind === 'rename') renameTo.value = v.user.name || ''
  else if (v.kind === 'role') roleTo.value = roleOn(v.user, v.cluster.id) || 'viewer'
})
watch([form, renameTo, roleTo], () => { bad.value = '' }, { deep: true })

const d = computed(() => {
  const v = a.value
  if (!v || !props.u.data.value) return null
  if (v.kind === 'add') {
    const p = createPlan(form, props.u.data.value)
    return { plan: p, title: 'Add a user', where: p.cluster?.slug || '', confirm: 'Add the user' }
  }
  const who = whoOf(v.user)
  if (v.kind === 'rename') return { plan: renamePlan(v.user, renameTo.value), title: 'Rename this user?', where: props.u.cell.value, confirm: 'Rename' }
  if (v.kind === 'role') {
    const p = rolePlan(v.user, v.cluster, roleTo.value, props.u.users.value)
    return { plan: p, who, title: p.from ? 'Change the role?' : 'Give access?', where: v.cluster.slug, confirm: p.to && p.to !== p.from ? `Make them ${roleWord(p.to)}` : 'Change the role' }
  }
  return { plan: removePlan(v.user, v.cluster, props.u.users.value), who, title: 'Take this access away?', where: v.cluster.slug, confirm: 'Take it away', danger: true, typed: v.user.email }
})
const tenants = computed(() => props.u.tenants.value.map((t) => ({ value: t.id, label: t.slug })))
const clusters = computed(() => (d.value?.plan.clusters || []).map((c) => ({ value: c.id, label: c.slug })))
const roles = ROLES.map((r) => ({ value: r.name, label: r.name }))

async function run() {
  const v = a.value
  const p = d.value?.plan
  if (!p?.ok || busy.value) return
  busy.value = true
  bad.value = ''
  try {
    const r = await operator[p.request.fn](...p.request.args, { quiet: true })
    const answer = r?.data || {}
    const w = doneWords(v.kind, { status: r?.status || 200, user: v.user, cluster: v.cluster, plan: p, answer })
    toast(w.text, w.sub)
    emit('close')
    emit('done', { kind: v.kind, user: v.user, cluster: v.cluster, plan: p, answer })
  } catch (e) {
    const status = Number.isFinite(e?.status) ? e.status : 0
    // A 5xx's own sentence ("store unavailable") says more than "Server error".
    bad.value = failWords(v.kind, status, status >= 500 && e?.message ? e.message : describeApiError(e)).sub
  } finally { busy.value = false }
}
</script>

<template>
  <QDialog
    :open="!!ask" :title="d?.title || ''" :where="d?.where || ''" :call="d?.plan.call || ''" :confirm-label="d?.confirm || ''" :danger="!!d?.danger" :typed="d?.typed || ''"
    :busy="busy" :blocked="!d?.plan.ok" :wide="a?.kind === 'add'" @confirm="run" @cancel="emit('close')"
  >
    <template v-if="a?.kind === 'add' && d">
      <div class="form">
        <QFormRow v-slot="{ id }" label="Name"><span class="field"><input :id="id" v-model="form.name" type="text" maxlength="160" autocomplete="off" placeholder="Ada Lovelace" /></span></QFormRow>
        <QFormRow v-slot="{ id }" label="Email"><span class="field"><input :id="id" v-model="form.email" type="email" autocomplete="off" autocapitalize="off" spellcheck="false" placeholder="name@example.com" /></span></QFormRow>
        <QFormRow v-if="tenants.length > 1" label="Tenant" group><QPick v-model="form.tenant" :options="tenants" label="Tenant" block mono /></QFormRow>
        <QFormRow label="Signs in with" group :wide="tenants.length <= 1" :note="form.provider === 'local' ? '' : `Linked at their first ${providerLabel(form.provider)} sign-in with this address.`"><QSeg v-model="form.provider" :options="PROVIDERS" label="Signs in with" /></QFormRow>
        <QFormRow v-if="form.provider === 'local'" v-slot="{ id, noteId }" label="Password to start with" wide note="At least 12 characters.">
          <span class="field"><input :id="id" v-model="form.password" type="password" maxlength="128" autocomplete="new-password" :aria-describedby="noteId" /></span>
        </QFormRow>
        <QFormRow label="Role to start with" group :note="roleSentence(form.role)"><QPick v-model="form.role" :options="roles" label="Role to start with" block /></QFormRow>
        <QFormRow label="On the cluster" group><QPick v-model="form.cluster" :options="clusters" label="On the cluster" block mono :disabled="clusters.length < 2" /></QFormRow>
      </div>
      <p v-if="d.plan.say" class="frow-n bad ua-say" role="alert"><QRing /><span>{{ d.plan.say }}</span></p>
      <p v-else-if="d.plan.ok" class="t-sec ua-say">{{ d.plan.email }} joins the tenant {{ d.plan.tenant.slug }} as {{ roleWord(form.role) }} on {{ d.plan.cluster.slug }}.</p>
    </template>

    <template v-else-if="a?.kind === 'rename' && d">
      <QFormRow v-slot="{ id, noteId, bad: wrong }" label="Name" :error="d.plan.say" note="Their email, how they sign in and their access stay as they are.">
        <span class="field" :class="{ bad: wrong }"><input :id="id" v-model="renameTo" type="text" maxlength="160" autocomplete="off" :aria-describedby="noteId" /></span>
      </QFormRow>
      <div v-if="d.plan.ok" class="diff"><div><span class="k">{{ a.user.email }}</span><span class="was">{{ d.plan.was || 'no name' }}</span><QIcon name="to" sm /><span class="is">{{ d.plan.name }}</span></div></div>
    </template>

    <template v-else-if="a?.kind === 'role' && d">
      <p><span class="strong">{{ d.who }}</span> {{ d.plan.from ? `is ${roleWord(d.plan.from)}` : 'has no access' }} on <span class="mono">{{ a.cluster.slug }}</span>.</p>
      <fieldset class="choices">
        <legend class="vh">Role</legend>
        <label v-for="r in ROLES" :key="r.name" class="choice"><input v-model="roleTo" type="radio" name="user-role" :value="r.name" :disabled="d.plan.guard && r.name !== 'admin'" /><span>{{ r.name }}<span class="sub">{{ roleCan(r.name) }}</span></span></label>
      </fieldset>
      <p class="t-sec">{{ d.plan.guard ? onlyAdminSay(a.user, a.cluster) : 'Their access to other clusters stays as it is.' }}</p>
    </template>

    <template v-else-if="a?.kind === 'remove' && d">
      <p>The next request of <span class="strong">{{ d.who }}</span> to <span class="mono">{{ a.cluster.slug }}</span> is refused. Their account, their name and their access to other clusters stay.</p>
      <div class="diff"><div><span class="k mono">{{ a.cluster.slug }}</span><span class="was">{{ d.plan.from || 'no access' }}</span><QIcon name="to" sm /><span class="is">no access</span></div></div>
      <p v-if="d.plan.say" class="dlg-bad" role="alert"><QRing /><span>{{ d.plan.say }}</span></p>
    </template>
    <p v-if="bad" class="dlg-bad" role="alert"><QRing /><span>{{ bad }}</span></p>
  </QDialog>
</template>

<style>
.ua-say { margin-top: 16px; }
</style>
