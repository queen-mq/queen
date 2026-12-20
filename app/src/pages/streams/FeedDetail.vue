<script setup>
// One stream of the feed: why it needs you, what it reads and where its
// results go, its shards and who runs each, its steps and what each holds
// open, and the facts of its records. All of it comes from what its runner
// keeps in KV; nothing asks the running process.
import { computed } from 'vue'
import { behindCell, committedText, feedWhy, runsOnText, stateSavedText, stepWords } from '@/console/streams/feedStreams'
import { span } from '@/console/words'
import QDetail from '@/ui/QDetail.vue'
import QRing from '@/ui/QRing.vue'
import { plural, short, whole } from '@/ui/numbers'

const props = defineProps({ row: { type: Object, required: true } })
const emit = defineEmits(['close'])
const r = computed(() => props.row)
const queue = (name) => `/queues/${encodeURIComponent(name)}`
// A pattern, like orders.*, is no queue's page.
const plain = (q) => !/[*?]/.test(q)

const why = computed(() => feedWhy(r.value))
const says = computed(() => (why.value ? { needs: !!why.value.tone, text: why.value.text } : { text: r.value.behindMs ? `It is ${span(r.value.behindMs / 1000)} behind.` : 'It keeps up.' }))
const reads = computed(() => r.value.reads)
const sinks = computed(() => (r.value.sink?.kind === 'queues' ? r.value.sink.queues : []))
const steps = computed(() => (r.value.about?.steps || []).map((s) => stepWords(s, r.value.openBy, r.value.heldBy)).filter(Boolean))
const shards = computed(() => (r.value.shardCount > 1 ? r.value.shards.map((s) => {
  const cell = behindCell({ status: s.state, behindMs: s.behindMs })
  return {
    index: s.index, needs: !!cell.tone, behind: cell.text,
    holder: s.holder ? `${s.holder.host ?? s.holder.owner}${s.holder.pid != null ? `, pid ${s.holder.pid}` : ''}` : 'no runner',
    open: s.open,
  }
}) : []))
const facts = computed(() => [
  ['Namespace', r.value.namespace, true],
  ['Runs on', runsOnText(r.value) ?? 'nothing'],
  ['Committed', committedText(r.value)],
  ['State', stateSavedText(r.value)],
  ['Left out', r.value.skipped ? `${plural(r.value.skipped, 'message')} since its last snapshot` : ''],
  ['Started over', r.value.epoch ? plural(r.value.epoch, 'time') : ''],
  ['Client', r.value.client],
  ['Config', r.value.hash, true],
  ['Query id', r.value.queryId, true],
].filter(([, v]) => v))
const first = computed(() => (reads.value?.queues || []).find(plain) || '')
</script>

<template>
  <QDetail icon="streams" :title="r.name" tall @close="emit('close')">
    <div class="d-scroll">
      <div class="d-b">
        <p class="d-say"><QRing :grey="!says.needs" /><span>{{ says.text }}</span></p>
        <p v-if="why?.hint" class="d-why">{{ why.hint }}</p>
        <dl class="dl">
          <dt>Reads</dt>
          <dd v-if="reads">
            <template v-if="reads.queues?.length"><span v-for="q in reads.queues.slice(0, 6)" :key="q" class="d-row mono"><RouterLink v-if="plain(q)" class="in" :to="queue(q)">{{ q }}</RouterLink><template v-else>{{ q }}</template></span><span v-if="reads.queues.length > 6" class="ink3">and {{ whole(reads.queues.length - 6) }} more</span></template>
            <template v-else>the feed of every queue</template>
          </dd>
          <dd v-else class="ink3">{{ r.lastMs == null ? 'not known until its first commit' : 'its runner does not say: it is an older client, or another SDK' }}</dd>
          <template v-if="reads?.where.length"><dt>Where</dt><dd class="mono">{{ reads.where.join(' and ') }}</dd></template>
          <template v-if="reads?.tables.length"><dt>Tables</dt><dd class="mono">{{ reads.tables.join(', ') }}</dd></template>
          <template v-if="r.sink">
            <dt>Writes to</dt>
            <dd><template v-if="sinks.length"><span v-for="q in sinks" :key="q" class="d-row"><RouterLink class="in mono" :to="queue(q)">{{ q }}</RouterLink></span></template><template v-else>{{ r.sink.text }}</template></dd>
          </template>
          <template v-if="r.deadLetters"><dt>Failed go to</dt><dd><RouterLink class="in mono" :to="queue(r.deadLetters)">{{ r.deadLetters }}</RouterLink></dd></template>
          <template v-for="[k, v, code] in facts" :key="k"><dt>{{ k }}</dt><dd :class="{ mono: code }">{{ v }}</dd></template>
        </dl>
      </div>

      <div v-if="shards.length" class="d-blk">
        <p class="lab fd-s"><span>Shards, by {{ r.about?.shards?.by === 'function' ? 'a key' : 'partition' }}<span class="n">{{ whole(shards.length) }}</span></span><span class="r">Open</span><span class="r">Behind</span></p>
        <div v-for="s in shards" :key="s.index" class="line fd-s fd-two">
          <span class="two-l"><span>Shard {{ s.index }}</span><span class="sub" :title="s.holder"><span class="ell">{{ s.holder }}</span></span></span>
          <span class="r ink2">{{ s.open == null ? '–' : short(s.open) }}</span><span class="r" :class="s.needs ? 'ink' : 'ink2'"><QRing v-if="s.needs" class="mark" />{{ s.behind }}</span>
        </div>
      </div>

      <div v-if="steps.length" class="d-blk">
        <p class="lab fd-t"><span>Its steps<span class="n">{{ whole(steps.length) }}</span></span><span class="r">Open</span></p>
        <div v-for="(s, i) in steps" :key="i" class="line fd-t fd-two">
          <span class="two-l">
            <span class="ell"><span v-if="s.name" class="mono fd-n">{{ s.name }}</span> <span :class="s.name ? 'ink3' : ''">{{ s.label }}</span></span>
            <span v-if="s.detail || s.clock" class="sub"><span class="ell" :title="s.detail">{{ [s.detail, s.clock].filter(Boolean).join(', ') }}</span></span>
          </span>
          <span class="r" :class="s.open ? 'ink2' : 'ink3'" :title="s.held ? `and ${whole(s.held)} held` : undefined">{{ s.open == null ? '' : short(s.open) }}</span>
        </div>
      </div>
    </div>
    <template #foot>
      <RouterLink v-if="first" class="btn second" :to="queue(first)">Open its queue</RouterLink>
      <RouterLink class="btn second" :to="{ path: '/state', query: { ns: r.kvNamespace || 'queen-feed' } }">Its keys</RouterLink>
      <RouterLink class="btn second" :to="{ path: '/state', query: { view: 'locks' } }">Its locks</RouterLink>
    </template>
  </QDetail>
</template>

<style>
.fd-s { grid-template-columns: minmax(0, 1fr) 52px 100px; column-gap: 12px; }
.fd-t { grid-template-columns: minmax(0, 1fr) 60px; column-gap: 12px; }
.detail .line.fd-two { min-height: 46px; }
.fd-n { font-size: var(--t-sec); }
</style>
