<script setup>
// Connectors: what streams a database table into a queue, or a queue into a
// table, inside the broker. Each one says whether it runs, what it moves and
// how far behind it is; a row opens it beside the list (?name=), with its
// error and what fixes it, its work, its document (never the password), and
// what you can do to it. With none yet, the page says which kinds there are;
// each is set up from here.
import { computed, ref } from 'vue'
import { factsText } from '@/console/words'
import { useConnectorsPage } from '@/console/useConnectorsPage'
import { KINDS } from '@/console/connectors/connectorDraft'
import { useQueuesStore } from '@/stores/queuesStore'
import { useNamespaceScope } from '@/composables/useNamespaceScope'
import { nsByQueue, touchesNs } from '@/console/namespaces'
import QNsPick from '@/ui/QNsPick.vue'
import PageHead from '@/frame/PageHead.vue'
import { useFrame } from '@/frame/useFrame'
import { isPhone, isStacked } from '@/frame/useLayout'
import QApi from '@/ui/QApi.vue'
import QBoard from '@/ui/QBoard.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QRing from '@/ui/QRing.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QState from '@/ui/QState.vue'
import { whole } from '@/ui/numbers'
import { makeSteady } from '@/ui/steady'
import { useOpen } from '@/ui/useOpen'
import ConnectorAct from './ConnectorAct.vue'
import ConnectorDetail from './ConnectorDetail.vue'
import SetUpConnector from './SetUpConnector.vue'

const frame = useFrame()
const qs = useQueuesStore()
const where = computed(() => frame.cluster.value.name)
const admin = computed(() => frame.can('queueAdmin'))
const c = useConnectorsPage({ allowed: admin })

// What needs you first, then by name; taken once.
const steady = makeSteady()
// The namespace: the console's (useNamespaceScope). A connector is in it when
// its queue is (a sink's queue, a source's queues).
const scope = useNamespaceScope()
const byQueue = computed(() => nsByQueue(qs.queues.value))
const queuesOf = (r) => (r.flows || []).map((f) => (r.kind === 'Sink' ? f.from : f.to)).filter((q) => q && q !== '?')
const rows = computed(() => steady([...c.rows.value].filter((r) => touchesNs(queuesOf(r), byQueue.value, scope.ns.value))
  .sort((a, b) => !!b.tone - !!a.tone || a.name.localeCompare(b.name)), (r) => r.name))
const read = computed(() => c.readAt.value > 0)
const off = computed(() => c.absent.value || c.refused.value)
const failed = computed(() => !read.value && !off.value && !!c.error.value)
const loading = computed(() => admin.value && !read.value && !off.value && !failed.value)
const none = computed(() => read.value && !off.value && !rows.value.length)

// ---- the header ----
const answer = computed(() => {
  if (!admin.value || off.value || failed.value) return false
  if (loading.value) return null
  if (none.value) return { text: 'None yet' }
  const needs = rows.value.filter((r) => r.tone).length
  if (needs) return { text: `${whole(needs)} need${needs === 1 ? 's' : ''} you`, needs: true }
  const text = (c.verdict.value?.text || '').replace(/\.$/, '').replace(';', ',')
  return { text }
})
const count = (kind) => rows.value.filter((r) => r.kind === kind).length
const facts = computed(() => (!admin.value || off.value || failed.value ? [] : [
  { value: loading.value ? null : whole(count('Source')), label: count('Source') === 1 ? 'source' : 'sources' },
  { value: loading.value ? null : whole(count('Sink')), label: count('Sink') === 1 ? 'sink' : 'sinks' },
]))

const moves = (r) => r.flows.map((f) => `${f.from} to ${f.to}`)
const CALL = 'GET /api/v1/connectors'

// ---- the open one, and what you can do ----
const open = useOpen('name', () => rows.value.map((r) => r.name))
const picked = computed(() => open.key.value || '')
const making = ref('')      // the kind being set up
const acting = ref(null)    // { what, raw }
async function made(name) { await c.refresh(); open.show(name) }
async function acted({ what, name, gone }) {
  await c.refresh()
  if (what === 'delete' && gone && !c.raw(name)) open.close()
}
const queues = computed(() => (qs.queues.value || []).map((q) => q?.name).filter(Boolean))
</script>

<template>
  <PageHead icon="connectors" title="Connectors" :answer="answer" :facts="facts" />

  <QBoard shape="list">
    <section class="card b-main cx-card" :aria-labelledby="none ? 'cx-set' : 'cx-title'">
      <template v-if="!admin">
        <div class="card-h"><QIcon name="connectors" /><h2 id="cx-title" class="t-title">Every connector</h2></div>
        <QState title="Only an admin can read the connectors">Each one names a database and its login, so it takes an admin of {{ where }}.</QState>
      </template>

      <template v-else-if="none">
        <div class="card-h"><QIcon name="connectors" /><h2 id="cx-set" class="t-title">Set one up</h2></div>
        <p class="t-body cx-intro">A connector runs inside the broker. It streams a database table into a queue, or a queue into a table, with no other process to run.</p>
        <div class="cx-kinds">
          <article v-for="k in KINDS" :key="k.id" class="cx-kind">
            <div>
              <p class="cx-pic"><QIcon :name="k.kind === 'sink' ? 'queues' : 'entities'" sm /><span class="mono">{{ k.from }}</span><QIcon name="to" sm /><QIcon :name="k.kind === 'sink' ? 'entities' : 'queues'" sm /><span class="mono">{{ k.to }}</span></p>
              <h3 class="t-title">{{ k.title }}</h3>
              <p class="t-sec">{{ k.says }}</p>
              <p class="t-label"><template v-for="(n, i) in k.needs" :key="i"><span v-if="n.mono" class="mono">{{ n.mono }}</span><template v-else>{{ n }}</template></template></p>
            </div>
            <button class="btn second" type="button" :aria-label="`Set one up: ${k.title}`" @click="making = k.id">Set one up</button>
          </article>
        </div>
        <div class="card-f"><span>Nothing starts until you send its form.</span><span class="grow" /><QApi v-if="!isPhone" call="PUT /api/v1/connectors/:name" /></div>
      </template>

      <template v-else>
        <div class="card-h"><QIcon name="connectors" /><h2 id="cx-title" class="t-title">Every connector</h2><span class="grow" /><QNsPick :scope="scope" /><span v-if="factsText(facts)" class="meta">{{ factsText(facts) }}</span></div>
        <QState v-if="c.absent.value" title="This broker has no connectors">It has no <span class="mono">{{ CALL }}</span>. A broker built without the <span class="mono">pg</span> feature has none; the images on ghcr.io have them.</QState>
        <QState v-else-if="c.refused.value" title="The proxy refused the read">Connectors need the admin role on this cluster.</QState>
        <QState v-else-if="failed" title="The connectors could not be read" failed :retry="c.refresh" :busy="c.loading.value">{{ c.error.value }}</QState>
        <div v-else-if="loading" class="list-s" aria-busy="true">
          <p v-if="!isPhone" class="lab cx"><span>Connector</span><span class="cx-m">Moves</span><span>State</span><span class="r">Moved</span><span class="r">Behind</span><span class="r cx-l">Last</span></p>
          <QSkelRows v-if="isPhone" :rows="3" line="small-row" :cols="['52%', { r: 60 }, '60%', { r: 40 }]" :call="CALL" />
          <QSkelRows v-else :rows="4" line="cx" :cols="['62%', { w: '84%', cls: 'cx-m' }, '60%', { r: 40 }, { r: 34 }, { r: 48, cls: 'cx-l' }]" :call="CALL" />
        </div>
        <div v-else class="list-s scroll" :role="isPhone ? undefined : 'table'" aria-label="Connectors" tabindex="-1">
          <template v-if="isPhone">
            <button v-for="r in rows" :key="r.key" class="line small-row cx-s" type="button" :data-key="r.name" :aria-current="open.is(r.name)" aria-haspopup="dialog" @click="open.toggle(r.name)">
              <QMid class="name" :text="r.name" /><span class="state" :class="{ calm: !r.tone }"><QRing :grey="!r.tone" />{{ r.word }}</span>
              <span class="small-sub ink3"><span class="ell">{{ moves(r)[0] }}</span></span><span class="r ink2">{{ r.behind === '–' ? '' : `${r.behind} behind` }}</span>
            </button>
          </template>
          <template v-else>
            <div class="lab cx" role="row">
              <span role="columnheader">Connector</span><span role="columnheader" class="cx-m">Moves</span><span role="columnheader">State</span>
              <span role="columnheader" class="r" title="What a source pushed, or a sink applied, since it started on the node that runs it">Moved</span>
              <span role="columnheader" class="r" title="How far a source trails its database: the WAL its slot still keeps, or the seconds it is behind the binlog">Behind</span>
              <span role="columnheader" class="r cx-l">Last</span>
            </div>
            <div v-for="r in rows" :key="r.key" class="line click cx" role="row" :data-key="r.name" :aria-current="open.is(r.name)" @click="open.toggle(r.name)">
              <span class="two-l" role="rowheader"><button class="open" type="button" :aria-expanded="open.is(r.name)"><QMid :text="r.name" /></button><span class="sub">{{ r.engine }} {{ r.kind.toLowerCase() }}</span></span>
              <span class="two-l cx-m" role="cell" :title="moves(r).join('\n')">
                <template v-if="r.flows[0]">
                  <QMid class="mono ink2" :text="r.flows[0].from" />
                  <span class="sub"><QIcon name="to" sm /><QMid class="mono cx-to" :text="r.flows[0].to" /><span v-if="r.flows.length > 1" class="nowrap">and {{ r.flows.length - 1 }} more</span></span>
                </template>
              </span>
              <span role="cell" :title="r.title || undefined"><span class="state" :class="{ calm: !r.tone }"><QRing :grey="!r.tone" />{{ r.word }}</span></span>
              <span class="r" role="cell" :class="r.moved === '–' ? 'ink3' : 'ink2'" :title="r.movedTitle">{{ r.moved }}</span>
              <span class="r" role="cell" :class="r.behind === '–' ? 'ink3' : 'ink2'">{{ r.behind }}</span>
              <span class="r cx-l" role="cell" :class="r.last ? 'ink2' : 'ink3'">{{ r.last || '–' }}</span>
            </div>
          </template>
        </div>
        <div v-if="read && !off" class="card-f">
          <span v-if="c.error.value" class="ink2"><QRing class="mark" />The last read failed: {{ c.error.value }}</span>
          <span v-else :class="{ ell: !isPhone }" title="Each node runs every connector. A source streams on the node that holds its lease, and the others say Standby. The counts are that node’s, since it started it.">A source runs on one node; the others stand by.</span>
          <span class="grow" /><QApi v-if="!isPhone" :call="CALL" />
        </div>
      </template>
    </section>

    <!-- where the cards stack, after the list: a short loading list would be followed by them, then push them away -->
    <div v-if="!isStacked || !loading" class="b-side three">
      <section v-if="admin && rows.length" class="card under cx-more" aria-labelledby="cx-more">
        <div class="card-h"><QIcon name="plus" /><h2 id="cx-more" class="t-title">Set another one up</h2></div>
        <div class="list-s scroll">
          <button v-for="(k, id, i) in KINDS" :key="id" class="line bare two-rows cx-add" :class="{ first: !i }" type="button" @click="making = id">
            <span class="two-l"><span>{{ k.title }}</span><span class="sub cx-kw">{{ k.from }} to {{ k.to }}</span></span><QIcon name="right" sm class="ink3" />
          </button>
        </div>
      </section>
      <section v-else class="card under" aria-labelledby="cx-ex">
        <div class="card-h"><QIcon name="clock" /><h2 id="cx-ex" class="t-title">Once one runs</h2><span class="grow" /><span class="meta">an example</span></div>
        <p class="lab cx-e"><span>Connector, and what it moves</span><span>State</span><span class="r">Behind</span></p>
        <div v-for="[name, what, bad, behind] in [['orders-src', 'PostgreSQL to orders', false, '2 KB'], ['ledger-sink', 'payments to a table', true, '–'], ['contacts-src', 'MySQL to contacts', false, '1 s']]" :key="name" class="line bare cx-e">
          <span class="two-l"><span class="mono">{{ name }}</span><span class="sub">{{ what }}</span></span>
          <span class="state" :class="{ calm: !bad }"><QRing v-if="bad" />{{ bad ? 'Failing' : 'Streaming' }}</span><span class="r" :class="behind === '–' ? 'ink3' : 'ink2'">{{ behind }}</span>
        </div>
        <p class="lab apart cx-o"><span>A row opens</span></p>
        <ul class="rules">
          <li>Its state, and its error if it has one</li>
          <li>What it moves, and how far behind it is</li>
          <li>Its document as stored, never the password</li>
        </ul>
      </section>
      <section class="card under low" aria-labelledby="cx-s3">
        <div class="card-h"><QIcon name="to" /><h2 id="cx-s3" class="t-title">Mirror to S3</h2></div>
        <p class="note">The broker can also copy chosen queues to an S3 bucket, as JSONL or Parquet, each message once. This is set when the broker starts, with the <span class="mono code-in">QUEEN_S3_*</span> settings, so it can’t be changed here.</p>
      </section>
      <section class="card under low" aria-labelledby="cx-pw">
        <div class="card-h"><QIcon name="key" /><h2 id="cx-pw" class="t-title">Passwords</h2></div>
        <p class="note">The broker keeps each database password sealed with <span class="mono code-in">QUEEN_ENCRYPTION_KEY</span>, and never shows it.</p>
      </section>
    </div>

    <ConnectorDetail
      v-if="admin && picked && read && !off" :name="picked" :detail="c.detail(picked)" :raw="c.raw(picked)"
      @close="open.close()" @act="(what) => { acting = { what, raw: c.raw(picked) } }"
    />
  </QBoard>

  <SetUpConnector :kind="making" :where="where" :taken="c.rows.value.map((r) => r.name)" :queues="queues" @close="making = ''" @made="made" />
  <ConnectorAct :act="acting" :where="where" @close="acting = null" @done="acted" />
</template>

<style>
.cx-card { container: connectors / inline-size; }
.cx { grid-template-columns: minmax(0, 1fr) minmax(0, 1fr) 124px 64px 62px 78px; }
.line.cx { min-height: 52px; }
.two-l .cx-to { font-size: inherit; flex: 0 1 auto; }
@container connectors (max-width: 800px) {
  .cx { grid-template-columns: minmax(0, 1fr) minmax(0, 1fr) 112px 56px 60px; }
  .cx > .cx-l { display: none; }
}
/* the kinds, when there are none: they share the height there is */
.cx-intro { flex: none; max-width: 640px; padding: 2px var(--pad) 20px; color: var(--ink2); }
.cx-kinds { position: relative; flex: 1 1 auto; min-height: 0; display: flex; flex-direction: column; overflow: hidden auto; }
.cx-kind { position: relative; flex: 1 0 auto; display: flex; align-items: center; justify-content: space-between; gap: 24px; padding: 16px var(--pad); border-top: 1px solid transparent; }
.cx-kind::after { content: ''; position: absolute; left: var(--pad); right: var(--pad); height: 1px; background: var(--line); pointer-events: none; top: -1px; }   /* stops at the card's padding (12-02) */
.cx-kind > div { min-width: 0; max-width: 540px; }
.cx-kind h3 { margin-top: 12px; }
.cx-kind .t-sec { margin-top: 4px; }
.cx-kind .t-label { margin-top: 6px; }
.cx-kind .t-label .mono { font-size: inherit; }
.cx-pic { display: flex; align-items: center; gap: 8px; color: var(--ink3); }
.cx-pic .mono { color: var(--ink); }
.cx-e { grid-template-columns: minmax(0, 1fr) 84px 52px; column-gap: 10px; }
.line.cx-e { min-height: 50px; }
.line.cx-e .mono { color: var(--ink); }
.cx-o { margin-top: 6px; }
.cx-add { grid-template-columns: minmax(0, 1fr) 14px; min-height: 52px; }
.two-l .cx-kw { display: block; }
.cx-kw::first-letter { text-transform: uppercase; }
@media (max-width: 719.98px) {
  .cx-kind { flex-direction: column; align-items: stretch; gap: 14px; }
  .cx-s > .state { justify-self: end; }
}
</style>
