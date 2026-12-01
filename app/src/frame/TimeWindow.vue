<script setup>
// The time every chart shows: live (the last hour, with its clock), a shorter
// or longer stretch that ends now, or a from and a to. Away from live, one
// press goes back.
import { ref, watch } from 'vue'
import QIcon from '@/ui/QIcon.vue'
import QMenu from '@/ui/QMenu.vue'
import QRing from '@/ui/QRing.vue'
import { useWindow, clock, timeZone } from '@/console/useWindow'
import { atText, rangeOf } from '@/console/windowTime'
import { isTouch } from './useLayout'

defineProps({ short: { type: Boolean, default: false } })
const SHORT = { '1h': 'Live', '15m': '15 min', '6h': '6 h', '24h': '24 h', '7d': '7 days', custom: 'Custom' }
const { win, pick, range, live, presets, nowMs } = useWindow()
const open = ref(false)
const from = ref('')
const to = ref('')
const wrong = ref(null)
// A moving window opens at whole minutes: its 10 s steps are no time anyone typed.
const minute = (ms) => Math.floor(ms / 60_000) * 60_000
watch(open, (o) => {
  if (!o) return
  wrong.value = null
  from.value = atText(win.value.custom ? win.value.from : minute(win.value.from))
  to.value = atText(win.value.custom ? win.value.to : minute(Date.now()))
})
function choose(id, close) { close(); pick(id) }
function apply(close) {
  const r = rangeOf(from.value, to.value)
  if (r.error) { wrong.value = r.error; return }
  close()
  range(r.from, r.to)
}
const tz = timeZone()
</script>

<template>
  <span class="tw">
    <button v-if="win.id !== '1h' && !short" class="back" type="button" title="Back to live (L)" aria-label="Back to live" @click="live()"><QIcon name="close" sm /></button>
    <QMenu v-model:open="open" side="bottom-end" :width="288" label="Time" role="dialog" :gap="10">
      <template #trigger="{ toggle, attrs }">
        <button class="live" :class="{ away: win.id !== '1h' }" type="button" v-bind="attrs" :aria-label="`Time: ${win.long}`" :title="win.custom ? win.long : undefined" @click="toggle">
          <template v-if="short"><span>{{ SHORT[win.id] }}</span></template>
          <template v-else-if="win.id === '1h'"><span>Live</span><span class="v">{{ clock(nowMs, true) }}</span></template>
          <span v-else class="ell w">{{ win.label }}</span>
          <QIcon :name="open ? 'up' : 'down'" sm />
        </button>
      </template>
      <template #default="{ close }">
        <button v-for="p in presets" :key="p.id" class="mi" type="button" :aria-pressed="win.id === p.id" :data-first="win.id === p.id ? '' : null" @click="choose(p.id, close)">
          <span>{{ p.id === '1h' ? 'Live, the last hour' : p.label }}</span>
          <span v-if="p.id === '1h' && !isTouch" class="kbd" style="margin-left: auto">L</span>
          <QIcon v-else-if="win.id === p.id" name="check" sm style="margin-left: auto" />
        </button>
        <span class="sep" aria-hidden="true" />
        <form class="at" novalidate @submit.prevent="apply(close)">
          <label class="field" :class="{ bad: wrong }"><span class="k">From</span><input v-model="from" class="mono" type="text" inputmode="text" spellcheck="false" autocomplete="off" aria-label="From" @input="wrong = null" /></label>
          <label class="field" :class="{ bad: wrong }"><span class="k">To</span><input v-model="to" class="mono" type="text" inputmode="text" spellcheck="false" autocomplete="off" aria-label="To" @input="wrong = null" /></label>
          <p v-if="wrong" class="wrong" role="alert"><QRing /><span>{{ wrong[0] }}. {{ wrong[1] }}</span></p>
          <button class="btn second" type="submit">Show this time</button>
        </form>
        <p class="say">A time alone, like 14:05, is today, in {{ tz }}.<template v-if="!isTouch"> Dragging across a chart zooms to that time.</template> The small lines in lists are always the last hour.</p>
      </template>
    </QMenu>
  </span>
</template>

<style scoped>
.tw { flex: none; display: inline-flex; align-items: center; gap: 2px; min-width: 0; max-width: 62%; }
.live { min-width: 0; height: 32px; display: inline-flex; align-items: center; gap: 8px; padding: 0 8px; border-radius: var(--inner); font-size: var(--t-sec); color: var(--ink2); white-space: nowrap; }
.live:hover, .live[aria-expanded='true'] { background: var(--hover); }
.live:focus-visible, .back:focus-visible { outline: none; box-shadow: inset 0 0 0 2px var(--ink3); }
.live .v { color: var(--ink3); font-variant-numeric: tabular-nums; }
.live > .ico { color: var(--ink3); }
.live .w { font-variant-numeric: tabular-nums; }
/* a time of your own, not now */
.live.away { background: var(--ctl2); color: var(--ink); }
.back { flex: none; display: grid; place-items: center; width: 28px; height: 32px; border-radius: var(--inner); color: var(--ink2); }
.back:hover { background: var(--hover); color: var(--ink); }
.mi[aria-pressed='true'] { background: var(--hover); }
.at { display: grid; gap: 6px; padding: 5px 7px 4px; }
.at .field { gap: 8px; }
.at .k { flex: 0 0 36px; font-size: var(--t-label); }
.at .btn { margin-top: 2px; background: var(--sel); box-shadow: var(--sel-shadow); }
.wrong { display: flex; gap: 8px; padding: 4px 5px; font-size: var(--t-label); line-height: 1.45; color: var(--ink); }
.wrong .ring { margin-top: 3px; }
@media (max-width: 719.98px) { .live { height: 40px; } .tw { max-width: none; } }
</style>
