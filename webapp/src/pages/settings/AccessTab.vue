<script setup>
// Who may use the cluster: its members, its API keys, and the clients a
// scoped key refuses (?list=). A row opens beside the list, with what you can
// do to it. Who is open is never in the address: it is an email, or a
// client's name. A new secret stays over the list until you say it is
// stored, since the proxy keeps only its hash.
import { computed, ref, watch } from 'vue'
import { useRouteState } from '@/composables/useRouteState'
import { ROLES, SCOPES } from '@/composables/accessGroups'
import { clock } from '@/console/useWindow'
import { dayMonth } from '@/console/useSettingsPage'
import { isPhone } from '@/frame/useLayout'
import QApi from '@/ui/QApi.vue'
import QBoard from '@/ui/QBoard.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QState from '@/ui/QState.vue'
import QTabs from '@/ui/QTabs.vue'
import { copyText } from '@/ui/copy'
import { plural, whole } from '@/ui/numbers'
import { useOpen } from '@/ui/useOpen'
import AccessAct from './AccessAct.vue'
import AccessDetail from './AccessDetail.vue'
import SettingsHead from './SettingsHead.vue'
import { roleCan, since, useAccess } from './useAccess'

defineProps({
  a: { type: Object, required: true },
  tabs: { type: Array, required: true },
  where: { type: String, default: '' },
})
const x = useAccess()
const list = ref('members')
useRouteState({ list })
const lists = computed(() => [
  { value: 'members', label: 'Members', n: x.read.value ? whole(x.memberRows.value.length) : null },
  { value: 'keys', label: 'API keys', n: x.read.value ? whole(x.keyRows.value.length) : null },
  ...(x.hasBlocks.value || list.value === 'blocks' ? [{ value: 'blocks', label: isPhone.value ? 'Blocked' : 'Blocked clients', n: x.blocks.value ? whole(x.blockList.value.length) : null }] : []),
])
const kind = computed(() => (['members', 'keys', 'blocks'].includes(list.value) ? list.value : 'members'))

// ---- the header ----
const off = computed(() => x.direct.value || !x.allowed.value)
const answer = computed(() => {
  if (off.value || (x.failed.value && !x.read.value)) return false
  if (!x.read.value) return null
  const admins = x.memberRows.value.filter((m) => m.role === 'admin').length
  if (admins === 1) return { text: 'Only one admin' }
  return { text: `${plural(x.memberRows.value.length, 'member')}, ${plural(x.keyRows.value.filter((k) => !k.revoked_at).length, 'active key')}` }
})
const main = computed(() => ({
  members: { label: 'Add a member', icon: 'plus', act: { kind: 'add' } },
  keys: { label: 'New API key', icon: 'plus', act: { kind: 'key' } },
  blocks: x.scopedLive.value.length ? { label: 'Block a client', icon: 'plus', act: { kind: 'block' } } : null,
}[kind.value]))

// ---- the rows, and the open one ----
const rows = computed(() => ({
  members: x.memberRows.value.map((m) => ({ key: `m:${m.email}`, row: m })),
  keys: x.keyRows.value.map((k) => ({ key: `k:${k.id}`, row: k })),
  blocks: x.blockList.value.map((b) => ({ key: `b:${b.key}/${b.sub}`, row: b })),
}[kind.value]))
const open = useOpen({ local: 'access' }, () => rows.value.map((r) => r.key))
const picked = computed(() => rows.value.find((r) => r.key === open.key.value)?.row || null)
watch(kind, () => { if (open.key.value) open.close() })
const asking = ref(null)
function done(v) {
  x.load()
  if (['remove', 'unblock'].includes(v.kind)) open.close()
}

// ---- a new secret, shown this once ----
const secret = ref(null)   // { name, key, id, mints, rotated, until }
const origin = window.location.origin
const until = (ms) => (ms - Date.now() < 20 * 3600_000 ? clock(ms) : `${dayMonth(ms)}, ${clock(ms)}`)
const example = computed(() => {
  const s = secret.value
  if (!s) return ''
  const bearer = `-H "Authorization: Bearer ${s.key.slice(0, 10)}…"`
  return s.mints
    ? `curl -X POST ${bearer} -d '{"sub":"dev-8f3a","ttlSeconds":3600}' ${origin}/api/v1/tokens`
    : `curl ${bearer} ${origin}/api/v1/resources/queues`
})
const CALLS = { members: 'GET /api/console/members', keys: 'GET /api/console/keys', blocks: 'GET /api/console/blocks' }
</script>

<template>
  <SettingsHead :a="a" :where="where" :answer="answer">
    <template v-if="!off && x.read.value && main" #default="{ short }">
      <button class="btn primary" type="button" aria-haspopup="dialog" :aria-label="short ? main.label : undefined" :title="short ? main.label : undefined" @click="asking = main.act"><QIcon :name="main.icon" class="bi" /><span class="bt">{{ main.label }}</span></button>
    </template>
  </SettingsHead>

  <QBoard shape="list">
    <section class="card b-main ax-card" aria-label="Access">
      <QTabs :tabs="tabs" current="access" label="Parts of Settings" />
      <QState v-if="x.direct.value" title="There is no proxy here">Members and API keys belong to queen-proxy. This console talks straight to the broker, so there are none.</QState>
      <QState v-else-if="!x.allowed.value" title="Only an admin can see who uses this cluster">Members and API keys show to the admins of {{ where }}.</QState>
      <QState v-else-if="x.failed.value && !x.read.value" title="Who may use the cluster could not be read" failed :retry="x.load">{{ x.failed.value }}</QState>
      <template v-else>
        <div class="fbar"><QSeg v-model="list" :options="lists" label="What to list" /></div>

        <section v-if="secret && kind === 'keys'" class="ax-secret" aria-live="polite">
          <p class="strong">The {{ secret.rotated ? 'new ' : '' }}secret of <span class="mono">{{ secret.name }}</span></p>
          <p class="code ax-key">{{ secret.key }}</p>
          <p class="t-sec">
            It shows this once: the proxy keeps only its hash.
            <template v-if="secret.rotated">{{ secret.until ? `The old one works until ${until(secret.until)}.` : 'The old one no longer works.' }}</template>
            <template v-else-if="secret.mints">Your backend mints a token with it for each device or user, and gives them only that.</template>
            <template v-else>Apps send it as a bearer token.</template>
          </p>
          <p class="code">{{ example }}</p>
          <div class="ax-done">
            <button class="btn second" type="button" @click="copyText(secret.key, 'Copied the secret')"><QIcon name="copy" sm />Copy</button>
            <button class="btn primary" type="button" @click="secret = null">I have stored it</button>
          </div>
        </section>

        <div v-if="!x.read.value" class="list-s" aria-busy="true">
          <p v-if="!isPhone" class="lab ax-m"><span>Member</span><span>Role</span><span class="r">Since</span></p>
          <QSkelRows v-if="isPhone" :rows="5" line="small-row" :cols="['64%', { r: 44 }, '30%', null]" :call="CALLS.members" />
          <QSkelRows v-else :rows="6" line="ax-m" :cols="['58%', { w: 60 }, { r: 48 }]" :call="CALLS.members" />
        </div>

        <div v-else class="list-s scroll" :role="isPhone ? undefined : 'table'" :aria-label="lists.find((l) => l.value === kind)?.label" tabindex="-1">
          <template v-if="kind === 'members'">
            <div v-if="!isPhone" class="lab ax-m" role="row"><span role="columnheader">Member</span><span role="columnheader">Role</span><span role="columnheader" class="r">Since</span></div>
            <template v-for="r in rows" :key="r.key">
              <button v-if="isPhone" class="line small-row" type="button" :data-key="r.key" :aria-current="open.is(r.key)" aria-haspopup="dialog" @click="open.toggle(r.key)">
                <span class="ell">{{ r.row.email }}</span><span class="r ink2">{{ r.row.role }}</span><span class="small-sub ink3">{{ r.row.me ? 'you' : '' }}</span><span class="r ink3">{{ dayMonth(r.row.granted_at) }}</span>
              </button>
              <div v-else class="line click ax-m" role="row" :data-key="r.key" :aria-current="open.is(r.key)" @click="open.toggle(r.key)">
                <span role="rowheader" class="with-tag"><button class="open words" type="button" :aria-expanded="open.is(r.key)" :title="r.row.email">{{ r.row.email }}</button><span v-if="r.row.me" class="tag">you</span></span>
                <span role="cell" :class="r.row.role === 'admin' ? 'ink' : 'ink2'">{{ r.row.role }}</span><span role="cell" class="r ink2">{{ dayMonth(r.row.granted_at) }}</span>
              </div>
            </template>
            <p v-if="!rows.length" class="none">Nobody is a member of {{ where }} yet.</p>
          </template>

          <template v-else-if="kind === 'keys'">
            <div v-if="!isPhone && rows.length" class="lab ax-k" role="row"><span role="columnheader">Name</span><span role="columnheader">Can</span><span role="columnheader" class="r ax-made">Made</span><span role="columnheader" class="r">Last used</span></div>
            <template v-for="r in rows" :key="r.key">
              <button v-if="isPhone" class="line small-row" type="button" :data-key="r.key" :aria-current="open.is(r.key)" aria-haspopup="dialog" @click="open.toggle(r.key)">
                <QMid class="name" :class="{ soft: r.row.revoked_at }" :text="r.row.name" /><span class="r ink2">{{ r.row.revoked_at ? 'revoked' : r.row.used }}</span>
                <span class="small-sub ink3"><span class="ell">{{ r.row.can }}</span></span><span />
              </button>
              <div v-else class="line click ax-k" role="row" :data-key="r.key" :aria-current="open.is(r.key)" @click="open.toggle(r.key)">
                <span role="rowheader"><button class="open" type="button" :class="{ soft: r.row.revoked_at }" :aria-expanded="open.is(r.key)"><QMid :text="r.row.name" /></button></span>
                <span role="cell" class="ell" :class="r.row.revoked_at ? 'ink3' : 'ink2'" :title="r.row.canAll.join('\n') || r.row.can">{{ r.row.can }}</span>
                <span role="cell" class="r ink3 ax-made">{{ dayMonth(r.row.created_at) }}</span>
                <span role="cell" class="r" :class="r.row.revoked_at || !r.row.last_used_at ? 'ink3' : 'ink2'">{{ r.row.revoked_at ? 'revoked' : r.row.used }}</span>
              </div>
            </template>
            <p v-if="!rows.length" class="none">There are no API keys. An app needs one to reach {{ where }} from outside.</p>
          </template>

          <template v-else>
            <div v-if="!isPhone && rows.length" class="lab ax-b" role="row"><span role="columnheader">Client</span><span role="columnheader">Its key</span><span role="columnheader" class="ax-why">Reason</span><span role="columnheader" class="r">Blocked</span></div>
            <template v-for="r in rows" :key="r.key">
              <button v-if="isPhone" class="line small-row" type="button" :data-key="r.key" :aria-current="open.is(r.key)" aria-haspopup="dialog" @click="open.toggle(r.key)">
                <QMid class="name" :text="r.row.sub" /><span class="r ink2">{{ since(r.row.at) }}</span><span class="small-sub ink3"><span class="ell">{{ r.row.reason || r.row.keyName }}</span></span><span />
              </button>
              <div v-else class="line click ax-b" role="row" :data-key="r.key" :aria-current="open.is(r.key)" @click="open.toggle(r.key)">
                <span role="rowheader"><button class="open" type="button" :aria-expanded="open.is(r.key)"><QMid :text="r.row.sub" /></button></span>
                <span role="cell"><QMid class="name soft" :text="r.row.keyName" /></span><span role="cell" class="ell ax-why" :class="r.row.reason ? 'ink2' : 'ink3'" :title="r.row.reason || undefined">{{ r.row.reason || 'none given' }}</span><span role="cell" class="r ink2">{{ since(r.row.at) }}</span>
              </div>
            </template>
            <p v-if="!rows.length" class="none">No client is blocked. Blocking one refuses the tokens its key minted for it, on every node, within about a second.</p>
          </template>
        </div>
        <div v-if="x.read.value" class="card-f">
          <span v-if="x.failed.value" class="ink2"><QRing class="mark" />The last read failed: {{ x.failed.value }}. This is how it was before.</span>
          <span v-else-if="kind === 'keys'">A secret shows once, when its key is made or rotated.</span>
          <span v-else-if="kind === 'members'">A role is for this cluster only.</span>
          <span class="grow" /><QApi v-if="!isPhone" :call="CALLS[kind]" />
        </div>
      </template>
    </section>

    <div v-if="!off" class="b-side">
      <section class="card under" aria-labelledby="ax-what">
        <template v-if="kind === 'members'">
          <div class="card-h"><QIcon name="user" /><h2 id="ax-what" class="t-title">What a role can do</h2></div>
          <dl class="dl ax-dl"><template v-for="r in ROLES" :key="r.name"><dt class="ink">{{ r.name }}</dt><dd class="ink2">{{ roleCan(r.name) }}</dd></template></dl>
          <p class="note ax-last">A cluster keeps at least one admin.</p>
        </template>
        <template v-else-if="kind === 'keys'">
          <div class="card-h"><QIcon name="key" /><h2 id="ax-what" class="t-title">What a key can do</h2></div>
          <dl class="dl ax-dl"><template v-for="s in SCOPES" :key="s.name"><dt class="ink">{{ s.name }}</dt><dd class="ink2">{{ s.can.replace(/^./, (c) => c.toLowerCase()) }}</dd></template></dl>
          <p class="note ax-last">A scoped key reaches only what its grants name: some queues, partitions, KV keys or timers. Your backend mints a token with it for each device or user.</p>
        </template>
        <template v-else>
          <div class="card-h"><QIcon name="dlq" /><h2 id="ax-what" class="t-title">What a block does</h2></div>
          <ul class="rules">
            <li>Every token its key minted for that client is refused, on every node, within about a second.</li>
            <li>The key mints no new token for it, until you unblock it.</li>
            <li>The key’s other clients go on as they are.</li>
          </ul>
        </template>
      </section>
    </div>

    <AccessDetail v-if="picked" :kind="kind" :row="picked" @close="open.close()" @act="asking = $event" />
  </QBoard>

  <AccessAct :ask="asking" :x="x" :where="where" @close="asking = null" @done="done" @secret="(s) => { secret = s; list = 'keys' }" />
</template>

<style>
.ax-card { container: access / inline-size; }
.ax-m { grid-template-columns: minmax(0, 1fr) 120px 110px; }
.ax-k { grid-template-columns: minmax(0, 1fr) minmax(0, 1.4fr) 80px 96px; }
.ax-b { grid-template-columns: minmax(0, 1fr) minmax(0, .8fr) minmax(0, 1.2fr) 96px; }
.line.ax-k .open.soft { color: var(--ink3); font-weight: 400; text-decoration: line-through; }
@container access (max-width: 640px) {
  .ax-k { grid-template-columns: minmax(0, 1fr) minmax(0, 1.2fr) 88px; }
  .ax-k > .ax-made { display: none; }
  .ax-b { grid-template-columns: minmax(0, 1fr) minmax(0, 1fr) 88px; }
  .ax-b > .ax-why { display: none; }
}
/* a new secret: over the list, until it is stored */
.ax-secret { flex: none; margin: 2px var(--pad) 12px; padding: 14px 16px 16px; border-radius: var(--inner); box-shadow: inset 0 0 0 1px var(--ink3); }
.ax-secret .code { margin-top: 10px; }
.ax-secret .t-sec { margin-top: 10px; }
.ax-secret .ax-key { color: var(--ink); font-size: var(--t-sec); user-select: all; }
.ax-done { display: flex; flex-wrap: wrap; justify-content: flex-end; gap: 8px; margin-top: 14px; }
.ax-dl { padding: 4px var(--pad) 16px; row-gap: 12px; }
.ax-last { padding-top: 14px; border-top: 1px solid var(--line); margin: 0 var(--pad); padding-left: 0; padding-right: 0; padding-bottom: 18px; }
</style>
