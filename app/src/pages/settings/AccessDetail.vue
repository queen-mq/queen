<script setup>
// One member, API key or blocked client: what they are, and what you can do.
import { computed } from 'vue'
import { ROLES } from '@/composables/accessGroups'
import { DEFAULT_TOKEN_TTL_MAX_S, grantText, lengthOf } from '@/composables/scopedKeys'
import { dayMonth } from '@/console/useSettingsPage'
import QDetail from '@/ui/QDetail.vue'
import QRing from '@/ui/QRing.vue'
import { whole } from '@/ui/numbers'
import { roleCan, roleWord, since } from './useAccess'

const props = defineProps({
  kind: { type: String, required: true },   // members | keys | blocks
  row: { type: Object, required: true },
})
const emit = defineEmits(['close', 'act'])
const r = computed(() => props.row)
const capital = (s) => `${s.charAt(0).toUpperCase()}${s.slice(1)}`
const title = computed(() => (props.kind === 'members' ? r.value.email : props.kind === 'keys' ? r.value.name : r.value.sub))
const says = computed(() => {
  if (props.kind === 'members') return `${capital(roleWord(r.value.role))} here${r.value.me ? ', and it is you' : ''}.`
  if (props.kind === 'blocks') return r.value.reason ? `${capital(r.value.reason.replace(/[.\s]+$/, ''))}.` : 'Blocked, with no reason given.'
  if (r.value.revoked_at) return `Revoked on ${dayMonth(r.value.revoked_at)}: it can’t come back.`
  return r.value.scoped ? 'It reaches only what its grants name, and mints a token for each client.' : 'It reaches the whole cluster.'
})
const limit = (v) => (v == null ? '' : `${whole(v)} requests a second, on each node`)
const facts = computed(() => {
  const x = r.value
  if (props.kind === 'members') return [['Can', ROLES.some((y) => y.name === x.role) ? roleCan(x.role) : ''], ['Since', dayMonth(x.granted_at)]]
  if (props.kind === 'blocks') return [['Its key', x.keyName, true], ['Blocked', since(x.at)]]
  return [
    ...(x.scoped ? [] : [['Can', x.can]]),
    ['All its clients', limit(x.limits?.key_rps)], ['Each client', limit(x.limits?.sub_rps)],
    ['Longest token', x.scoped ? lengthOf(x.token_ttl_max_s || DEFAULT_TOKEN_TTL_MAX_S) : ''],
    ['Made', dayMonth(x.created_at)], ['Last used', x.used],
  ]
})
const live = computed(() => props.kind === 'keys' && !r.value.revoked_at)
</script>

<template>
  <QDetail :icon="kind === 'members' ? 'user' : kind === 'keys' ? 'key' : 'dlq'" :title="title" :words="kind === 'members'" @close="emit('close')">
    <div class="d-scroll">
      <div class="d-b">
        <p class="d-say"><QRing grey /><span>{{ says }}</span></p>
        <dl class="dl"><template v-for="[k, v, code] in facts" :key="k"><template v-if="v"><dt>{{ k }}</dt><dd :class="{ mono: code }">{{ v }}</dd></template></template></dl>
      </div>
      <div v-if="kind === 'keys' && row.scoped" class="d-blk">
        <p class="lab"><span>Its grants<span class="n">{{ row.grants?.length || 0 }}</span></span></p>
        <p v-for="(g, i) in row.grants || []" :key="i" class="line ad-g"><span class="mono">{{ grantText(g) }}</span></p>
      </div>
    </div>
    <template v-if="kind !== 'members' || !row.me" #foot>
      <template v-if="kind === 'members'">
        <button class="btn second" type="button" aria-haspopup="dialog" @click="emit('act', { kind: 'role', m: row })">Change the role…</button>
        <button class="btn second danger" type="button" aria-haspopup="dialog" @click="emit('act', { kind: 'remove', m: row })"><QRing />Remove…</button>
      </template>
      <template v-else-if="kind === 'blocks'"><button class="btn second" type="button" aria-haspopup="dialog" @click="emit('act', { kind: 'unblock', b: row })">Unblock…</button></template>
      <template v-else-if="live">
        <button v-if="row.scoped" class="btn second" type="button" aria-haspopup="dialog" @click="emit('act', { kind: 'edit', k: row })">Edit…</button>
        <button class="btn second" type="button" aria-haspopup="dialog" @click="emit('act', { kind: 'rotate', k: row })">Rotate…</button>
        <button class="btn second danger" type="button" aria-haspopup="dialog" @click="emit('act', { kind: 'revoke', k: row })"><QRing />Revoke…</button>
      </template>
      <span v-else>Make a new key instead.</span>
    </template>
    <template v-else #foot><span>Another admin can change your role.</span></template>
  </QDetail>
</template>

<style>
.ad-g { overflow-wrap: anywhere; }
.detail .line.ad-g { padding: 9px 0; line-height: 19px; color: var(--ink2); }
</style>
