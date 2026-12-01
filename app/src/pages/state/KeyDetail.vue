<script setup>
// One key: its facts and its value (JSON, or the text it is), and to who may
// write, edit and delete. A value that is binary, or encrypted by the app, is
// shown only when asked.
import { computed, ref, watch } from 'vue'
import { bytes as sizeOf, inOrAgo, lifetimeOf } from '@/console/state/stateViews'
import { nowMs } from '@/console/useWindow'
import { ago, fullTime } from '@/console/when'
import { span } from '@/console/words'
import { copyText } from '@/ui/copy'
import QDetail from '@/ui/QDetail.vue'
import QJson from '@/ui/QJson.vue'
import QRing from '@/ui/QRing.vue'
import QSkelDetail from '@/ui/QSkelDetail.vue'
import { whole } from '@/ui/numbers'

const props = defineProps({
  row: { type: Object, default: null },        // stateViews.keyRows, as it was last listed
  ns: { type: String, default: '' },
  gone: { type: Boolean, default: false },     // it is not on the page of keys any more
  reading: { type: Boolean, default: false },
  canWrite: { type: Boolean, default: false },
})
const emit = defineEmits(['close', 'act'])
const raw = ref(false)
watch(() => props.row?.key, () => { raw.value = false })
const r = computed(() => props.row)
const expires = computed(() => {
  if (r.value.expired) return 'It has expired, and goes at the next sweep.'
  if (r.value.expiresMs == null) return 'never'
  const life = lifetimeOf(r.value.raw)
  return `${fullTime(r.value.expiresMs)}, ${inOrAgo(r.value.expiresMs, nowMs.value)}${life ? ` (${span(life)} from each write)` : ''}`
})
const copy = () => copyText(r.value.kind === 'json' ? r.value.text : String(r.value.raw.value), 'Copied the value')
</script>

<template>
  <QDetail icon="key" :title="r?.key || 'This key is not listed'" :words="!r" tall :expand="!!r" @close="emit('close')">
    <div class="d-cols">
      <QSkelDetail v-if="!r && reading" value :facts="['50%', '24%', '20%', '54%']" />
      <div v-else-if="!r" class="d-b"><p class="d-say"><span>It is not on this page of keys.</span></p></div>
      <template v-else>
        <div class="d-l">
          <div class="d-b">
            <p v-if="gone" class="d-say"><QRing grey /><span>It is not on this page any more: it was deleted, it expired, or the page is another. This is how it was.</span></p>
            <p v-if="r.flag" class="d-say"><QRing :grey="!r.flag.tone" /><span>{{ r.flag.badge }}. {{ r.flag.long }}</span></p>
            <dl class="dl kd-dl">
              <dt>Key</dt><dd class="mono">{{ r.key }}</dd>
              <dt>In</dt><dd class="mono">{{ ns }}</dd>
              <dt>Size</dt><dd :title="`${whole(r.size)} bytes of JSON`">{{ sizeOf(r.size) }}</dd>
              <dt>Version</dt><dd>{{ whole(r.version) }}</dd>
              <dt>Updated</dt><dd>{{ fullTime(r.updatedMs) }} <span class="ink3">{{ ago(r.updatedMs) }}</span></dd>
              <dt>Expires</dt><dd>{{ expires }}</dd>
            </dl>
          </div>
        </div>
        <div class="d-pay">
          <div class="d-pay-h"><p>Value<span class="n">{{ { json: 'JSON', text: 'text', binary: 'binary or encrypted' }[r.kind] || '' }}</span></p><span class="grow" /><button class="link" type="button" @click="copy">Copy</button></div>
          <p v-if="r.kind === 'binary' && !raw" class="none">It is base64 of something that is not text. <button class="in" type="button" @click="raw = true">Show it anyway</button></p>
          <QJson v-else :text="r.text" label="Value" />
        </div>
      </template>
    </div>
    <template v-if="r" #foot>
      <template v-if="canWrite">
        <button v-if="r.kind !== 'binary'" class="btn second" type="button" aria-haspopup="dialog" :disabled="gone" @click="emit('act', 'edit')">Edit…</button>
        <button class="btn second" type="button" aria-haspopup="dialog" :disabled="gone" @click="emit('act', 'delete')">Delete…</button>
      </template>
      <span v-else>Changing it needs a role that can push or consume.</span>
    </template>
  </QDetail>
</template>

<style>
.d-b > .kd-dl { margin-top: 0; }
.d-b > .d-say + .kd-dl { margin-top: 12px; }
</style>
