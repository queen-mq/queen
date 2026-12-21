<script setup>
// Set a connector up: its name, the database and its login, and what it
// moves. The call is shown as it will be sent, but for the password. A name
// in use is refused here: the call would replace that connector. How it goes
// is the connector's own state, once it is made.
import { computed, reactive, ref, shallowRef, watch } from 'vue'
import client from '@/api/client'
import { toast } from '@/console/toasts'
import { KINDS, MODES, TLS, blankDraft, draftOf, saidOf } from '@/console/connectors/connectorDraft'
import QDialog from '@/ui/QDialog.vue'
import QFormRow from '@/ui/QFormRow.vue'
import QIcon from '@/ui/QIcon.vue'
import QPick from '@/ui/QPick.vue'
import QRing from '@/ui/QRing.vue'
import QSuggest from '@/ui/QSuggest.vue'

const props = defineProps({
  kind: { type: String, default: '' },        // one of KINDS; '' is closed
  where: { type: String, default: '' },
  taken: { type: Array, default: () => [] },  // the names in use
  queues: { type: Array, default: () => [] },
})
const emit = defineEmits(['close', 'made'])
const k = shallowRef(KINDS.source)   // what it showed stays while it closes
const form = ref(blankDraft())
const touched = reactive({})
const busy = ref(false)
const bad = ref('')
watch(() => props.kind, (id) => {
  // Nothing of it stays, its password least of all.
  form.value = blankDraft()
  for (const f of Object.keys(touched)) delete touched[f]
  bad.value = ''
  if (id) k.value = KINDS[id]
})
watch(form, () => { bad.value = '' }, { deep: true })

const d = computed(() => draftOf(form.value, k.value.id, props.taken))
const call = computed(() => `PUT ${d.value.path} ${JSON.stringify(d.value.shown)}`)
const error = (field) => (touched[field] ? d.value.errors[field] || '' : '')
const source = computed(() => k.value.kind === 'source')
const names = computed(() => props.queues.map((value) => ({ value })))
const mode = computed(() => MODES.find((m) => m.value === form.value.mode))

async function make() {
  if (!d.value.ok || busy.value) return
  const { name, path, body } = d.value
  busy.value = true
  bad.value = ''
  try {
    await client.put(path, body, { quiet: true })
    toast(`${name} is set up`, 'It starts in a few seconds, and says how it goes.')
    emit('close')
    emit('made', name)
  } catch (e) {
    bad.value = saidOf(e)
  } finally { busy.value = false }
}
</script>

<template>
  <QDialog :open="!!kind" :title="k.title" :where="where" :call="call" confirm-label="Set it up" :busy="busy" :blocked="!d.ok" wide @confirm="make" @cancel="emit('close')">
    <p class="t-sec su-top"><template v-for="(n, i) in k.needs" :key="i"><span v-if="n.mono" class="mono code-in">{{ n.mono }}</span><template v-else>{{ n }}</template></template> <a class="in" :href="k.guide" target="_blank" rel="noopener">The guide</a> has each step.</p>
    <div class="form">
      <QFormRow v-slot="{ id, noteId, bad: wrong }" label="Name" wide :error="error('name')" note="What you call it. It can’t change later.">
        <span class="field" :class="{ bad: wrong }"><input :id="id" v-model="form.name" class="mono" type="text" autocomplete="off" autocapitalize="off" spellcheck="false" :placeholder="k.name" :aria-describedby="noteId" :aria-invalid="wrong" @blur="touched.name = !!form.name || touched.name" /></span>
      </QFormRow>

      <QFormRow v-slot="{ id, noteId, bad: wrong }" label="Host" :error="error('host')" note="Where the broker’s nodes find the database.">
        <span class="field" :class="{ bad: wrong }"><input :id="id" v-model="form.host" class="mono" type="text" autocomplete="off" autocapitalize="off" spellcheck="false" placeholder="db.internal" :aria-describedby="noteId" @blur="touched.host = true" /></span>
      </QFormRow>
      <QFormRow v-slot="{ id, noteId, bad: wrong }" label="Port" :error="error('port')" :note="`${k.port} when it is empty.`">
        <span class="field" :class="{ bad: wrong }"><input :id="id" v-model="form.port" class="num" type="text" inputmode="numeric" autocomplete="off" :placeholder="String(k.port)" :aria-describedby="noteId" @blur="touched.port = true" /></span>
      </QFormRow>
      <QFormRow v-slot="{ id, noteId, bad: wrong }" label="Database" :error="error('database')">
        <span class="field" :class="{ bad: wrong }"><input :id="id" v-model="form.database" class="mono" type="text" autocomplete="off" autocapitalize="off" spellcheck="false" placeholder="shop" :aria-describedby="noteId" @blur="touched.database = true" /></span>
      </QFormRow>
      <QFormRow label="Encrypt the connection" group note="TLS between the broker and the database.">
        <QPick v-model="form.sslMode" :options="TLS" label="Encrypt the connection" block />
      </QFormRow>
      <QFormRow v-slot="{ id, noteId, bad: wrong }" label="Login" :error="error('user')">
        <span class="field" :class="{ bad: wrong }"><input :id="id" v-model="form.user" class="mono" type="text" autocomplete="off" autocapitalize="off" spellcheck="false" placeholder="queen" :aria-describedby="noteId" @blur="touched.user = true" /></span>
      </QFormRow>
      <QFormRow v-slot="{ id, noteId }" label="Password" note="Kept sealed with the broker’s key, and never shown again.">
        <span class="field"><input :id="id" v-model="form.password" type="password" autocomplete="new-password" :aria-describedby="noteId" /></span>
      </QFormRow>

      <template v-if="source">
        <QFormRow v-slot="{ id, noteId, bad: wrong }" label="Namespace" wide :error="error('namespace')" note="Optional. Keeps this source’s pointer and lease in that namespace’s sub-cluster (queen-pg.<ns>). Can’t change later.">
          <span class="field" :class="{ bad: wrong }"><input :id="id" v-model="form.namespace" class="mono" type="text" autocomplete="off" autocapitalize="off" spellcheck="false" placeholder="default" :aria-describedby="noteId" :aria-invalid="wrong" @blur="touched.namespace = !!form.namespace || touched.namespace" /></span>
        </QFormRow>
        <template v-for="(t, i) in form.tables" :key="i">
          <QFormRow v-slot="{ id, noteId, bad: wrong }" :label="i ? `Table ${i + 1}` : 'Table'" :error="error(`table${i}`)">
            <span class="field" :class="{ bad: wrong }"><input :id="id" v-model="t.table" class="mono" type="text" autocomplete="off" autocapitalize="off" spellcheck="false" :placeholder="k.table" :aria-describedby="noteId" @blur="touched[`table${i}`] = true" /></span>
          </QFormRow>
          <div class="su-q">
            <QFormRow v-slot="{ id, noteId, bad: wrong }" :label="i ? `Queue ${i + 1}` : 'Into the queue'" :error="error(`queue${i}`)">
              <QSuggest :id="id" v-model="t.queue" :note-id="noteId" :options="names" :bad="wrong" placeholder="orders" @focusout="touched[`queue${i}`] = true" />
            </QFormRow>
            <button v-if="form.tables.length > 1" class="iconbtn" type="button" :aria-label="`Remove table ${i + 1}`" title="Remove it" @click="form.tables.splice(i, 1)"><QIcon name="close" /></button>
          </div>
        </template>
        <button class="link su-add" type="button" @click="form.tables.push({ table: '', queue: '' })"><QIcon name="plus" sm />Another table</button>
      </template>
      <template v-else>
        <QFormRow v-slot="{ id, noteId, bad: wrong }" label="Queue" :error="error('queue')">
          <QSuggest :id="id" v-model="form.queue" :note-id="noteId" :options="names" :bad="wrong" placeholder="orders" @focusout="touched.queue = true" />
        </QFormRow>
        <QFormRow v-slot="{ id, noteId, bad: wrong }" label="Into the table" :error="error('table')">
          <span class="field" :class="{ bad: wrong }"><input :id="id" v-model="form.table" class="mono" type="text" autocomplete="off" autocapitalize="off" spellcheck="false" :placeholder="k.table" :aria-describedby="noteId" @blur="touched.table = true" /></span>
        </QFormRow>
        <QFormRow label="Each message" group wide :note="`${mode.says} A statement of your own is for the API, with the mode sql.`">
          <QPick v-model="form.mode" :options="MODES" label="What each message does" block />
        </QFormRow>
      </template>
    </div>
    <p v-if="bad" class="dlg-bad" role="alert"><QRing /><span>{{ bad }}</span></p>
  </QDialog>
</template>

<style>
.su-top { margin-bottom: 18px; color: var(--ink2); }
.su-q { display: flex; align-items: flex-start; gap: 6px; min-width: 0; }
.su-q > .frow { flex: 1 1 0; }
.su-q > .iconbtn { margin-top: 27px; }
.su-add { grid-column: 1 / -1; justify-self: start; }
</style>
