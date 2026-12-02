<script setup>
// You and the cluster you are on, in one tile. Behind it: your other clusters,
// the theme, help and sign out. `inline` draws all that at once (the phone's
// menu, the rail's panel). A change of cluster reads everything again for the
// new one (stores/identity.js).
import { computed, inject, ref, watch } from 'vue'
import QIcon from '@/ui/QIcon.vue'
import QMenu from '@/ui/QMenu.vue'
import QPick from '@/ui/QPick.vue'
import QSeg from '@/ui/QSeg.vue'
import { THEME_OPTIONS, setTheme, themePick } from '@/console/useLook'
import { isTouch } from './useLayout'
import { useFrame } from './useFrame'
import YouMark from './YouMark.vue'

defineProps({ inline: { type: Boolean, default: false }, side: { type: String, default: 'top-start' } })
const frame = useFrame()
const openHelp = inject('openHelp', null)
const open = ref(false)
const pick = computed({ get: () => themePick.value, set: setTheme })
function help(close) { close?.(); openHelp?.() }

// Who, in full (it may break before its @), then your role and where.
const name = computed(() => frame.user.value.name)
const at = computed(() => (frame.user.value.email || '').replace(/^[^@]*/, ''))
const where = computed(() => {
  const { email, role } = frame.user.value
  const on = frame.cluster.value.name
  if (!email) return `Straight to the broker, on ${on}`
  return role ? `${role} on ${on}` : on
})

// With one cluster there is nothing to change. An operator has them all, so
// their list scrolls by itself, and opens where you are.
const many = computed(() => frame.clusters.value.length > 1)
const cluster = computed({ get: () => frame.cluster.value.id, set: (id) => frame.switchCluster(id) })
const choices = computed(() => frame.clusters.value.map((c) => ({ value: c.id, label: c.label })))
function go(id, close) { close(); cluster.value = id }
const list = ref(null)
watch(list, (el) => {
  const on = el?.querySelector('[aria-selected="true"]')
  if (!on) return
  const row = on.offsetHeight
  el.scrollTop = on.offsetTop - row * Math.floor((el.clientHeight / row - 1) / 2) // a whole row first
}, { flush: 'post' })
</script>

<template>
  <QMenu v-if="!inline" v-model:open="open" :side="side" :width="288" label="You" role="dialog" :gap="8">
    <template #trigger="{ toggle, attrs }">
      <button class="you" type="button" v-bind="attrs" :title="`${name}${at}, on ${frame.cluster.value.name}`" @click="toggle">
        <YouMark />
        <span class="you-w"><b>{{ name }}</b><span>{{ frame.cluster.value.name }}</span></span>
        <QIcon :name="open ? 'down' : 'up'" sm />
      </button>
    </template>
    <template #default="{ close }">
      <p class="say you-say"><span class="ink">{{ name }}<wbr>{{ at }}</span><br>{{ where }}</p>
      <template v-if="many">
        <span class="sep" aria-hidden="true" />
        <p class="say">Cluster</p>
        <div ref="list" class="you-clusters scroll" role="listbox" aria-label="Cluster">
          <button v-for="c in choices" :key="c.value" class="mi" type="button" role="option" :aria-selected="c.value === cluster" @click="go(c.value, close)">
            <span class="ell">{{ c.label }}</span><QIcon v-if="c.value === cluster" name="check" sm />
          </button>
        </div>
        <span class="sep" aria-hidden="true" />
      </template>
      <div class="you-theme"><QSeg v-model="pick" :options="THEME_OPTIONS" label="Theme" /></div>
      <span class="sep" aria-hidden="true" />
      <button v-if="!isTouch" class="mi" type="button" @click="help(close)"><span class="qm" aria-hidden="true">?</span>Help and keys</button>
      <button v-if="frame.canSignOut.value" class="mi" type="button" @click="frame.signOut()"><QIcon name="out" />Sign out</button>
    </template>
  </QMenu>

  <div v-else class="you-in">
    <div class="you-who"><YouMark /><p class="you-say"><span class="ink">{{ name }}<wbr>{{ at }}</span><br>{{ where }}</p></div>
    <QPick v-if="many" v-model="cluster" :options="choices" label="Cluster" prefix="Cluster" side="top-start" block />
    <div class="you-theme"><QSeg v-model="pick" :options="THEME_OPTIONS" label="Theme" /></div>
    <div v-if="!isTouch || frame.canSignOut.value" class="you-acts">
      <button v-if="!isTouch" class="btn quiet" type="button" @click="help()">Help and keys</button>
      <button v-if="frame.canSignOut.value" class="btn quiet" type="button" @click="frame.signOut()"><QIcon name="out" sm />Sign out</button>
    </div>
  </div>
</template>

<style>
/* Its disc is as far from its left edge as from its top; its arrow stands under that of Actions. */
.you { width: 100%; height: 52px; display: flex; align-items: center; gap: 10px; padding: 0 5px 0 11px; border-radius: var(--inner); background: var(--tile); color: var(--ink2); }
.you:hover, .you[aria-expanded='true'] { background: var(--tile-hover); color: var(--ink); }
.you:focus-visible { outline: none; box-shadow: inset 0 0 0 2px var(--ink3); }
.you-w { flex: 1 1 0; min-width: 0; font-size: var(--t-label); line-height: 16px; color: var(--ink3); }
.you-w > * { display: block; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.you-w > b { margin-bottom: 1px; font-size: var(--t-sec); font-weight: 500; line-height: 18px; color: var(--ink2); }
.you:is(:hover, [aria-expanded='true']) .you-w > b { color: var(--ink); }

.you-say { font-size: var(--t-label); line-height: 1.5; color: var(--ink3); overflow-wrap: anywhere; }
.you-say .ink { font-size: var(--t-sec); }
.menu .you-say { padding: 8px 12px 10px; }
/* Half a row shows that there are more. */
.you-clusters { position: relative; max-height: clamp(90px, calc(100dvh - 340px), 306px); overflow: hidden auto; }
.you-clusters .ico { margin-left: auto; }
.you-theme { padding: 0 7px 6px; }
.you-theme .seg { display: flex; }
.you-theme .seg button { flex: 1 1 0; padding: 0 6px; text-align: center; }
.mi .qm { width: 20px; text-align: center; font: 500 var(--t-title)/1 var(--display); color: var(--ink2); }

.you-in { display: grid; grid-template-columns: minmax(0, 1fr); gap: 10px; }
.you-in .you-who { display: flex; align-items: center; gap: 12px; min-width: 0; }
.menu .you-in .you-say { padding: 0; }
.you-in .you-theme { padding: 0; }
.you-acts { display: flex; gap: 4px; margin: -2px 0 0 -12px; }
@media (max-width: 719.98px) { .you-in .you-mark { width: 36px; height: 36px; } }
</style>
