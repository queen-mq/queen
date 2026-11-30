<script setup>
// What a scoped key reaches, as a form: its grants (one queue, KV namespace
// or timers queue each, and what may be done there), its rate limits and the
// longest token it mints. Its words and every rule are composables/
// scopedKeys.js.
//
// v-model: { rows: [{ id, kind, name, partition, group, key, ops }], keyRps,
// subRps, ttl }. Every field is text (empty: not named), but ttl, a number.
import { computed } from 'vue'
import { GRANT_KINDS, blankRow, ceilingChoices, grantOf, grantProblem, namesSub, rpsProblem, switchKind } from '@/composables/scopedKeys'
import QFormRow from '@/ui/QFormRow.vue'
import QIcon from '@/ui/QIcon.vue'
import QPick from '@/ui/QPick.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'

const form = defineModel({ type: Object, required: true })
const MOST = 64
const kinds = GRANT_KINDS.map((k) => ({ value: k.kind, label: k.name }))
const kindOf = (kind) => GRANT_KINDS.find((k) => k.kind === kind) || GRANT_KINDS[0]
const nameOf = (kind) => ({ queue: 'Queue', kv: 'Namespace', timers: 'Timers queue' })[kind] || 'Name'
const FIELD = { partition: 'Partition', group: 'Consumer group', key: 'Key' }

let next = 1 + Math.max(0, ...form.value.rows.map((r) => Number(r.id) || 0))
const add = () => { if (form.value.rows.length < MOST) form.value.rows.push({ ...blankRow(), id: next++ }) }
const setKind = (i, kind) => { form.value.rows[i] = { ...switchKind(form.value.rows[i], kind), id: form.value.rows[i].id } }
function toggle(i, op, on) {
  const row = form.value.rows[i]
  const rest = row.ops.filter((o) => o !== op)
  row.ops = on ? [...rest, op] : rest
}

// A grant says what is wrong once something is typed in it.
const touched = (row) => !!(row.name || row.partition || row.group || row.key)
const problems = computed(() => form.value.rows.map((r) => (touched(r) ? grantProblem(grantOf(r)) : '')))
// Without {sub} anywhere, every token it mints reaches all of its grants, so one device reads another's data.
const shared = computed(() => form.value.rows.some((r) => r.name) && !namesSub(form.value.rows.map(grantOf)))
const ceilings = computed(() => ceilingChoices(form.value.ttl).map((c) => ({ value: c.s, label: c.name })))
</script>

<template>
  <div class="gr">
    <fieldset v-for="(row, i) in form.rows" :key="row.id" class="gr-one">
      <legend class="vh">Grant {{ i + 1 }}</legend>
      <div class="gr-top">
        <QSeg :model-value="row.kind" :options="kinds" :label="`Grant ${i + 1} reaches`" @update:model-value="(k) => setKind(i, k)" />
        <span class="grow" />
        <button v-if="form.rows.length > 1" class="iconbtn" type="button" :aria-label="`Remove grant ${i + 1}`" title="Remove it" @click="form.rows.splice(i, 1)"><QIcon name="close" /></button>
      </div>
      <div class="form">
        <QFormRow v-slot="{ id }" :label="nameOf(row.kind)" wide>
          <span class="field"><input :id="id" v-model="row.name" class="mono" type="text" maxlength="256" autocomplete="off" autocapitalize="off" spellcheck="false" :placeholder="row.kind === 'kv' ? 'devices' : 'telemetry'" /></span>
        </QFormRow>
        <QFormRow v-for="f in kindOf(row.kind).fields" :key="f" v-slot="{ id }" :label="FIELD[f]">
          <span class="field"><input :id="id" v-model="row[f]" class="mono" type="text" maxlength="256" autocomplete="off" autocapitalize="off" spellcheck="false" placeholder="any" /></span>
        </QFormRow>
      </div>
      <div class="gr-ops" role="group" :aria-label="`What grant ${i + 1} allows`">
        <span class="frow-l">It may</span>
        <label v-for="o in kindOf(row.kind).ops" :key="o.op" class="check"><input type="checkbox" :checked="row.ops.includes(o.op)" @change="toggle(i, o.op, $event.target.checked)" />{{ o.can }}</label>
      </div>
      <p v-if="problems[i]" class="frow-n bad gr-bad" role="alert"><QRing /><span>{{ problems[i] }}</span></p>
    </fieldset>
    <button v-if="form.rows.length < MOST" class="link" type="button" @click="add"><QIcon name="plus" sm />Another grant</button>
    <p class="frow-n">
      A name, a prefix that ends in <span class="mono code-in">*</span>, or <span class="mono code-in">*</span> for any; an empty field is any. <span class="mono code-in">{sub}</span> is the client
      a token is for: with the partition <span class="mono code-in">{sub}</span>, each device reaches its own partition and no other.
    </p>
    <p v-if="shared" class="frow-n gr-shared">No grant names <span class="mono code-in">{sub}</span>, so every token it mints reaches all of them, whoever holds it.</p>
    <div class="form">
      <QFormRow v-slot="{ id, noteId, bad }" label="All its clients together" :error="rpsProblem(form.keyRps)" note="Requests a second, on each node.">
        <span class="field" :class="{ bad }"><input :id="id" v-model="form.keyRps" class="num" type="text" inputmode="numeric" autocomplete="off" placeholder="no limit" :aria-describedby="noteId" /></span>
      </QFormRow>
      <QFormRow v-slot="{ id, noteId, bad }" label="Each client" :error="rpsProblem(form.subRps)" note="Requests a second, on each node.">
        <span class="field" :class="{ bad }"><input :id="id" v-model="form.subRps" class="num" type="text" inputmode="numeric" autocomplete="off" placeholder="no limit" :aria-describedby="noteId" /></span>
      </QFormRow>
      <QFormRow label="The longest token it mints" group><QPick v-model="form.ttl" :options="ceilings" label="The longest token it mints" block /></QFormRow>
    </div>
  </div>
</template>

<style>
.gr { display: grid; gap: 14px; justify-items: start; }
.gr > * { width: 100%; min-width: 0; }
.gr > .link { width: auto; }
.gr-one { min-width: 0; margin: 0; padding: 12px 14px 14px; border: 0; border-radius: var(--inner); box-shadow: inset 0 0 0 1px var(--line); }
.gr-top { display: flex; align-items: center; gap: 10px; margin-bottom: 14px; }
.gr-ops { display: flex; flex-wrap: wrap; align-items: center; gap: 8px 18px; margin-top: 14px; }
.gr-bad { margin-top: 10px; }
.gr-shared { color: var(--ink2); }
</style>
