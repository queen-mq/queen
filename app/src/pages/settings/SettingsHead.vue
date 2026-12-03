<script setup>
// The header of every tab of Settings, and the question before a save. While
// there are alert lines not saved, it says how many, on any tab, with Discard
// and Save; else it says what the tab says.
import { computed } from 'vue'
import { LINE_META } from '@/composables/settingsDoc'
import { parts } from '@/console/settings/alertLines'
import { sayOf } from '@/console/settings/caught'
import PageHead from '@/frame/PageHead.vue'
import { isPhone } from '@/frame/useLayout'
import QDialog from '@/ui/QDialog.vue'
import QIcon from '@/ui/QIcon.vue'
import QJson from '@/ui/QJson.vue'
import QRing from '@/ui/QRing.vue'
import { plural } from '@/ui/numbers'

const props = defineProps({
  a: { type: Object, required: true },       // useAlertLines(), reactive
  where: { type: String, default: '' },
  answer: { type: [Object, Boolean], default: false },
  facts: { type: Array, default: () => [] },
})
const dirty = computed(() => props.a.count > 0 || props.a.bad > 0)
const says = computed(() => {
  const { count, bad } = props.a
  if (!dirty.value) return props.answer
  if (bad) return { text: bad === 1 ? 'One line can’t be saved as it is' : `${bad} lines can’t be saved as they are`, needs: true, keep: true }
  return { text: `${plural(count, 'change')} not saved`, title: 'In the alert lines', keep: true }
})
const save = computed(() => (props.a.count ? `Save ${plural(props.a.count, 'change')}` : 'Save'))
</script>

<template>
  <PageHead icon="settings" title="Settings" :answer="says" :facts="dirty ? [] : facts">
    <template v-if="dirty || $slots.default" #default="{ short }">
      <template v-if="dirty">
        <button class="btn quiet" type="button" :aria-label="short ? 'Discard' : undefined" :title="short ? 'Discard the changes' : undefined" @click="a.discard()"><QIcon name="close" class="bi" /><span class="bt">Discard</span></button>
        <button class="btn primary" type="button" aria-haspopup="dialog" :disabled="!a.count || a.bad > 0" :aria-label="short ? save : undefined" :title="short ? save : undefined" @click="a.openSave()"><QIcon name="check" class="bi" /><span class="bt">{{ save }}</span></button>
      </template>
      <slot v-else :short="short" />
    </template>
  </PageHead>

  <QDialog :open="a.asking" :title="`${save}?`" :where="where" :call="a.put.call" confirm-label="Save" :busy="a.busy" :blocked="!a.count" @confirm="a.save()" @cancel="a.asking = false">
    <template v-for="g in a.diff" :key="g.scope || '-'">
      <p class="sh-scope"><template v-if="g.scope">For <span class="mono">{{ g.scope }}</span></template><template v-else>For every queue and node</template></p>
      <div class="diff sh-diff">
        <div v-for="row in g.rows" :key="row.key"><span class="k">{{ sayOf(row.key) }}<span v-if="!isPhone && LINE_META[row.key]" class="mono sh-key">{{ row.key }}</span></span><span class="was">{{ row.was }}</span><QIcon name="to" sm /><span class="is">{{ row.now }}</span></div>
      </div>
    </template>
    <p v-for="m in a.moves" :key="m" class="t-sec sh-move"><span v-for="(p, i) in parts(m)" :key="i" :class="{ 'mono ink code-in': p.mono }">{{ p.t }}</span></p>
    <p class="t-sec sh-move">Every page goes by the saved lines within a minute, for everyone on this cluster. The rest of the document stays as it is.</p>
    <details v-if="a.put.long" class="sh-doc"><summary class="link">The whole document</summary><QJson :value="a.body.value" label="The whole document" /></details>
    <p v-if="a.saveError" class="dlg-bad" role="alert"><QRing /><span>{{ a.saveError }}</span></p>
  </QDialog>
</template>

<style>
.dlg-b > p.sh-scope { font-size: var(--t-sec); color: var(--ink2); }
.dlg-b > .diff + p.sh-scope { margin-top: 16px; }
.diff.sh-diff { margin-top: 8px; }
.sh-key { margin-left: 8px; font-size: var(--t-label); color: var(--ink3); }
.dlg-b > p.sh-move { margin-top: 12px; }
.sh-doc { margin-top: 12px; }
.sh-doc summary { cursor: pointer; }
.sh-doc .code { position: relative; margin-top: 8px; max-height: 30vh; overflow: auto; }
</style>
