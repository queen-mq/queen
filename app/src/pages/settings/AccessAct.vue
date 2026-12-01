<script setup>
// Every change to who may use the cluster, one at a time: a member added,
// given another role or removed; an API key made, changed, rotated or
// revoked; a client blocked or let in again. Each shows its call first, and
// what cannot be taken back asks for the name. A new secret goes to the page,
// which shows it until it is stored (`secret`).
import { computed, reactive, ref, shallowRef, watch } from 'vue'
import { access } from '@/api'
import { describeApiError } from '@/api/errors'
import { ROLES, SCOPES, inScopeOrder } from '@/composables/accessGroups'
import {
  BLOCK_REASON_MAX, DEFAULT_TOKEN_TTL_MAX_S, ROTATE_GRACES, blankRow, grantOf, grantProblem, lengthOf, limitsOf, rowOf, rpsProblem, validSub,
} from '@/composables/scopedKeys'
import { toast } from '@/console/toasts'
import QDialog from '@/ui/QDialog.vue'
import QFormRow from '@/ui/QFormRow.vue'
import QPick from '@/ui/QPick.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'
import GrantsForm from './GrantsForm.vue'
import { keyCan, roleCan, roleWord, since } from './useAccess'

const props = defineProps({
  ask: { type: Object, default: null },   // { kind: 'add' | 'role' | 'remove' | 'key' | 'edit' | 'rotate' | 'revoke' | 'block' | 'unblock', m?, k?, b? }
  x: { type: Object, required: true },    // useAccess()
  where: { type: String, default: '' },
})
const emit = defineEmits(['close', 'done', 'secret'])
const a = shallowRef(null)   // what it showed stays while it closes
const busy = ref(false)
const bad = ref('')
const form = reactive({
  email: '', role: 'viewer', name: '', scopes: ['read'], reach: 'cluster', policy: null,
  grace: 3600, blockKey: '', sub: '', reason: '',
})
const keyPath = (id) => `/api/console/keys/${encodeURIComponent(id)}`
const shortName = (email) => String(email || '').split('@')[0]

// ---- a scoped key's grants, limits and longest token, as GrantsForm has them ----
let rowId = 1
const policyForm = (k) => ({
  rows: k?.grants?.length ? k.grants.map((g) => ({ ...rowOf(g), id: rowId++ })) : [{ ...blankRow(), id: rowId++ }],
  keyRps: k?.limits?.key_rps != null ? String(k.limits.key_rps) : '',
  subRps: k?.limits?.sub_rps != null ? String(k.limits.sub_rps) : '',
  ttl: Number(k?.token_ttl_max_s) || DEFAULT_TOKEN_TTL_MAX_S,
})
// A burst set through the API stays (limitsOf); the usual longest token is
// left out, which the proxy reads as the same day.
function policyBody(p, before) {
  const body = { grants: p.rows.map(grantOf) }
  const limits = limitsOf(before?.limits, p.keyRps, p.subRps)
  if (Object.keys(limits).length) body.limits = limits
  if (p.ttl !== DEFAULT_TOKEN_TTL_MAX_S) body.token_ttl_max_s = p.ttl
  return body
}
function policyProblem(p) {
  if (!p.rows.length) return 'A scoped key needs a grant.'
  for (const r of p.rows) { const e = grantProblem(grantOf(r)); if (e) return e }
  return rpsProblem(p.keyRps) || rpsProblem(p.subRps)
}

let before = ''
watch(() => props.ask, (v) => {
  if (!v) return
  a.value = v
  bad.value = ''
  const live = props.x.scopedLive.value
  Object.assign(form, {
    email: '', role: v.kind === 'role' ? v.m.role : 'viewer', name: '', scopes: ['read'], reach: 'cluster', policy: policyForm(v.k),
    grace: 3600, blockKey: v.k?.id || (live.length === 1 ? live[0].id : ''), sub: '', reason: '',
  })
  before = v.kind === 'edit' ? JSON.stringify(policyBody(form.policy, v.k)) : ''
})
watch(form, () => { bad.value = '' }, { deep: true })
function scope(s, on) {
  const rest = form.scopes.filter((y) => y !== s)
  form.scopes = on ? inScopeOrder([...rest, s]) : rest
}

// ---- each one: its title, its call, what it waits for ----
const emailOk = (s) => /^[^\s@]+@[^\s@]+\.[^\s@]{2,}$/.test(s)
const d = computed(() => {
  const v = a.value
  if (!v) return null
  const J = JSON.stringify
  if (v.kind === 'add') {
    const email = form.email.trim().toLowerCase()
    const twice = !!email && props.x.memberRows.value.some((m) => String(m.email).toLowerCase() === email)
    return {
      title: 'Add a member', confirm: `Add as ${roleWord(form.role)}`, call: `POST /api/console/members ${J({ email: email || '…', role: form.role })}`,
      blocked: !emailOk(email) || twice, email,
      error: !email ? '' : twice ? `${email} is already a member. Change the role in the list.` : !emailOk(email) && /@./.test(email) ? 'Write the whole address, like name@example.com.' : '',
    }
  }
  if (v.kind === 'role') {
    return { title: 'Change the role?', confirm: form.role === v.m.role ? 'Change the role' : `Make them ${roleWord(form.role)}`, call: `POST /api/console/members ${J({ email: v.m.email, role: form.role })}`, blocked: form.role === v.m.role }
  }
  if (v.kind === 'remove') return { title: 'Remove this member?', confirm: 'Remove', danger: true, typed: v.m.email, call: `DELETE /api/console/members ${J({ email: v.m.email })}` }
  if (v.kind === 'key') {
    const name = form.name.trim()
    const twice = !!name && props.x.keyRows.value.some((k) => !k.revoked_at && k.name === name)
    const scoped = form.reach === 'scoped'
    const body = scoped ? { name, ...policyBody(form.policy) } : { name, scopes: [...form.scopes] }
    return {
      title: 'New API key', confirm: 'Make the key', call: `POST /api/console/keys ${J({ ...body, name: name || '…' })}`, body, name, scoped,
      blocked: !name || twice || (scoped ? !!policyProblem(form.policy) : !form.scopes.length),
      error: twice ? `There is already an active key called ${name}.` : '', none: !scoped && !form.scopes.length,
    }
  }
  if (v.kind === 'edit') {
    const body = policyBody(form.policy, v.k)
    return { title: 'What it reaches', confirm: 'Save', body, call: `PUT ${keyPath(v.k.id)}/policy ${J(body)}`, blocked: J(body) === before || !!policyProblem(form.policy) }
  }
  if (v.kind === 'rotate') {
    const now = form.grace === 0
    return { title: 'Make a new secret?', confirm: now ? 'Rotate now' : 'Rotate', danger: now, typed: now ? v.k.name : '', call: `POST ${keyPath(v.k.id)}/rotate ${J({ grace_seconds: form.grace })}` }
  }
  if (v.kind === 'block') {
    const k = props.x.scopedLive.value.find((y) => y.id === form.blockKey)
    const sub = form.sub.trim()
    const reason = form.reason.trim()
    const again = k && sub && props.x.blockList.value.some((b) => b.key === k.id && b.sub === sub)
    return {
      title: 'Block a client', confirm: 'Block it', danger: true, key: k, sub, reason,
      call: `POST ${k ? keyPath(k.id) : '/api/console/keys/…'}/blocks ${J(reason ? { sub: sub || '…', reason } : { sub: sub || '…' })}`,
      blocked: !k || !validSub(sub) || [...reason].length > BLOCK_REASON_MAX,
      error: sub && !validSub(sub) ? 'A client is 1 to 128 letters, digits and . _ - @ +, as its token names it.' : '',
      again: !!again,
    }
  }
  if (v.kind === 'unblock') return { title: 'Let this client in again?', confirm: 'Unblock', call: `DELETE ${keyPath(v.b.key)}/blocks/${encodeURIComponent(v.b.sub)}` }
  return { title: 'Revoke this key?', confirm: 'Revoke', danger: true, typed: v.k.name, call: `DELETE ${keyPath(v.k.id)}` }
})
const blockKeys = computed(() => props.x.scopedLive.value.map((k) => ({ value: k.id, label: k.name })))
const graces = ROTATE_GRACES.map((g) => ({ value: g.s, label: g.name }))

async function run() {
  const v = a.value
  if (!v || busy.value || d.value?.blocked) return
  const p = d.value
  const quiet = { quiet: true }
  busy.value = true
  bad.value = ''
  try {
    let secret = null
    if (v.kind === 'add') {
      await access.grantMember(p.email, form.role, quiet)
      toast(`${p.email} is a member`, `As ${roleWord(form.role)}.`)
    } else if (v.kind === 'role') {
      await access.grantMember(v.m.email, form.role, quiet)
      toast(`${shortName(v.m.email)} is now ${roleWord(form.role)}`, 'Nothing else changed.')
    } else if (v.kind === 'remove') {
      await access.revokeMember(v.m.email, quiet)
      toast(`${v.m.email} is no longer a member`, 'Their next request is refused.')
    } else if (v.kind === 'key') {
      const r = await access.createKey(p.body, quiet)
      secret = { name: p.name, key: r?.data?.key || '', id: r?.data?.id || '', mints: p.scoped, rotated: false, until: 0 }
    } else if (v.kind === 'edit') {
      await access.setKeyPolicy(v.k.id, p.body, quiet)
      toast(`${v.k.name} is changed`, 'The tokens it minted follow within about a second.')
    } else if (v.kind === 'rotate') {
      const r = await access.rotateKey(v.k.id, form.grace, quiet)
      secret = { name: v.k.name, key: r?.data?.key || '', id: v.k.id, mints: !!v.k.scoped, rotated: true, until: form.grace ? Date.now() + form.grace * 1000 : 0 }
    } else if (v.kind === 'block') {
      await access.blockClient(p.key.id, p.sub, p.reason, quiet)
      toast(`${p.sub} is blocked`, `Its tokens from ${p.key.name} are refused within about a second.`)
    } else if (v.kind === 'unblock') {
      await access.unblockClient(v.b.key, v.b.sub, quiet)
      toast(`${v.b.sub} is let in again`, 'Its tokens work from their next request.')
    } else {
      await access.revokeKey(v.k.id, quiet)
      toast(`${v.k.name} is revoked`, `Requests with it${v.k.scoped ? ', and with the tokens it minted,' : ''} now get 401.`)
    }
    if (secret) emit('secret', secret)
    emit('close')
    emit('done', v)
  } catch (e) {
    bad.value = describeApiError(e)
  } finally { busy.value = false }
}
</script>

<template>
  <QDialog
    :open="!!ask" :title="d?.title || ''" :where="where" :call="d?.call || ''" :confirm-label="d?.confirm || ''" :danger="!!d?.danger" :typed="d?.typed || ''"
    :busy="busy" :blocked="!!d?.blocked" :wide="a?.kind === 'key' || a?.kind === 'edit'" @confirm="run" @cancel="emit('close')"
  >
    <template v-if="a?.kind === 'add' || a?.kind === 'role'">
      <QFormRow v-if="a.kind === 'add'" v-slot="{ id, noteId, bad: wrong }" label="Email" :error="d.error" note="They must have signed in once: that makes their account.">
        <span class="field" :class="{ bad: wrong }"><input :id="id" v-model="form.email" type="email" autocomplete="off" autocapitalize="off" spellcheck="false" placeholder="name@example.com" :aria-describedby="noteId" /></span>
      </QFormRow>
      <p v-else><span class="strong">{{ a.m.email }}</span> is {{ roleWord(a.m.role) }} now.</p>
      <fieldset class="choices">
        <legend class="vh">Role</legend>
        <label v-for="r in ROLES" :key="r.name" class="choice"><input v-model="form.role" type="radio" name="role" :value="r.name" /><span>{{ r.name }}<span class="sub">{{ roleCan(r.name) }}</span></span></label>
      </fieldset>
      <p v-if="a.kind === 'role' && form.role !== a.m.role" class="t-sec">{{ a.m.role === 'admin' ? 'They can no longer change members, keys or settings. ' : '' }}Their roles on other clusters stay as they are.</p>
    </template>

    <p v-else-if="a?.kind === 'remove'"><span class="strong">{{ a.m.email }}</span> is {{ roleWord(a.m.role) }} here. Their next request is refused. Their account, and their roles on other clusters, stay.</p>

    <template v-else-if="a?.kind === 'key'">
      <div class="form">
        <QFormRow v-slot="{ id, noteId, bad: wrong }" label="Name" wide :error="d.error" note="Its secret shows once, when it is made.">
          <span class="field" :class="{ bad: wrong }"><input :id="id" v-model="form.name" class="mono" type="text" maxlength="120" autocomplete="off" autocapitalize="off" spellcheck="false" :placeholder="form.reach === 'scoped' ? 'devices' : 'billing-worker'" :aria-describedby="noteId" /></span>
        </QFormRow>
      </div>
      <fieldset class="choices">
        <legend class="frow-l">It reaches</legend>
        <label class="choice"><input v-model="form.reach" type="radio" name="reach" value="cluster" /><span>The whole cluster<span class="sub">For your own services: every queue, with what you tick</span></span></label>
        <label class="choice"><input v-model="form.reach" type="radio" name="reach" value="scoped" /><span>Only what its grants name<span class="sub">Some queues, partitions, KV keys or timers. It mints a token for each device or user</span></span></label>
      </fieldset>
      <fieldset v-if="form.reach === 'cluster'" class="choices ticks">
        <legend class="frow-l">It can</legend>
        <label v-for="s in SCOPES" :key="s.name" class="check"><input type="checkbox" :checked="form.scopes.includes(s.name)" @change="scope(s.name, $event.target.checked)" /><span>{{ s.name }}<span class="sub">{{ s.can }}</span></span></label>
        <p v-if="d.none" class="frow-n bad" role="alert"><QRing /><span>Pick at least one.</span></p>
      </fieldset>
      <GrantsForm v-else v-model="form.policy" class="ac-grants" />
    </template>

    <template v-else-if="a?.kind === 'edit'">
      <p class="t-sec ac-top">The tokens <span class="mono code-in">{{ a.k.name }}</span> minted follow within about a second, on every node: what it no longer grants is refused from their next request.</p>
      <GrantsForm v-model="form.policy" />
    </template>

    <template v-else-if="a?.kind === 'rotate'">
      <p><span class="mono">{{ a.k.name }}</span> gets a new secret. What it can do{{ a.k.scoped ? ', the tokens it minted' : '' }} and its history stay, and apps then send the new one.</p>
      <QFormRow class="ac-grace" label="The old secret stops working" group><QSeg v-model="form.grace" :options="graces" label="The old secret stops working" /></QFormRow>
      <p class="t-sec">{{ form.grace === 0 ? 'Apps that still send the old one get 401 from their next request.' : `Apps have ${lengthOf(form.grace)} to change. After that the old one gets 401.` }}</p>
    </template>

    <template v-else-if="a?.kind === 'block'">
      <div class="form">
        <QFormRow v-if="blockKeys.length > 1" label="Its key" group wide><QPick v-model="form.blockKey" :options="blockKeys" label="Its key" placeholder="Pick its key" block mono /></QFormRow>
        <QFormRow v-slot="{ id, noteId, bad: wrong }" label="Client" wide :error="d.error" :note="d.again ? 'It is already blocked: this changes the reason.' : 'As its token names it (sub).'">
          <span class="field" :class="{ bad: wrong }"><input :id="id" v-model="form.sub" class="mono" type="text" maxlength="128" autocomplete="off" autocapitalize="off" spellcheck="false" placeholder="dev-8f3a" :aria-describedby="noteId" /></span>
        </QFormRow>
        <QFormRow v-slot="{ id, noteId }" label="Reason" wide note="For the list. It can stay empty.">
          <span class="field"><input :id="id" v-model="form.reason" type="text" :maxlength="BLOCK_REASON_MAX" autocomplete="off" placeholder="device reported stolen" :aria-describedby="noteId" /></span>
        </QFormRow>
      </div>
      <p class="t-sec ac-after">Every token {{ d.key ? d.key.name : 'its key' }} minted for this client is refused on every node within about a second, and no new one is made for it, until you unblock it.</p>
    </template>

    <p v-else-if="a?.kind === 'unblock'"><span class="mono">{{ a.b.sub }}</span> was blocked {{ since(a.b.at) }}{{ a.b.reason ? `: ${a.b.reason}` : '' }}. Its tokens from <span class="mono">{{ a.b.keyName }}</span> that have not expired work again, and the key can mint new ones for it.</p>

    <template v-else-if="a?.kind === 'revoke'">
      <p><span class="mono">{{ a.k.name }}</span> {{ a.k.scoped ? 'reaches' : 'can' }} <span class="ink2">{{ keyCan(a.k) }}</span>, and {{ a.k.last_used_at ? `was last used ${since(a.k.last_used_at)}` : 'was never used' }}.</p>
      <p class="t-sec">Apps that send it{{ a.k.scoped ? ', and the tokens it minted,' : '' }} get 401 from their next request. A revoked key can’t come back: make a new one instead.</p>
    </template>
    <p v-if="bad" class="dlg-bad" role="alert"><QRing /><span>{{ bad }}</span></p>
  </QDialog>
</template>

<style>
.ac-grants { margin-top: 18px; }
.ac-top { margin-bottom: 16px; }
.ac-grace { margin: 16px 0 12px; }
.ac-after { margin-top: 16px; }
</style>
