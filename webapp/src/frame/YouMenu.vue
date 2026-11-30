<script setup>
// You: your name, and behind it the theme, help and sign out. `inline` draws
// what is behind it at once (the phone's menu, the rail's panel).
import { computed, inject, ref } from 'vue'
import QIcon from '@/ui/QIcon.vue'
import QMenu from '@/ui/QMenu.vue'
import QSeg from '@/ui/QSeg.vue'
import { THEME_OPTIONS, setTheme, themePick } from '@/console/useLook'
import { isTouch } from './useLayout'
import { useFrame } from './useFrame'

defineProps({ inline: { type: Boolean, default: false } })
const frame = useFrame()
const openHelp = inject('openHelp', null)
const open = ref(false)
const pick = computed({ get: () => themePick.value, set: setTheme })
const role = computed(() => (frame.user.value.role && !frame.standalone.value ? `${frame.user.value.role} on ` : ''))
function help(close) { close?.(); openHelp?.() }
</script>

<template>
  <QMenu v-if="!inline" v-model:open="open" side="top-start" :width="288" label="You" role="dialog" :gap="8">
    <template #trigger="{ toggle, attrs }">
      <button class="srow" type="button" v-bind="attrs" :title="frame.user.value.email || undefined" @click="toggle">
        <span class="ell">{{ frame.user.value.name }}</span><QIcon :name="open ? 'down' : 'up'" sm />
      </button>
    </template>
    <template #default="{ close }">
      <p class="say you-say">
        <template v-if="frame.user.value.email"><span class="ink">{{ frame.user.value.email }}</span><br>{{ role }}<span class="mono">{{ frame.cluster.value.name }}</span></template>
        <template v-else>Straight to the broker, with no sign-in.</template>
      </p>
      <div class="you-theme"><QSeg v-model="pick" :options="THEME_OPTIONS" label="Theme" /></div>
      <span class="sep" aria-hidden="true" />
      <button v-if="!isTouch" class="mi" type="button" @click="help(close)"><span class="qm" aria-hidden="true">?</span>Help and keys</button>
      <button v-if="frame.canSignOut.value" class="mi" type="button" @click="frame.signOut()"><QIcon name="out" />Sign out</button>
    </template>
  </QMenu>

  <div v-else class="you-in">
    <p class="you-say">
      <template v-if="frame.user.value.email"><span class="ink">{{ frame.user.value.email }}</span><br>{{ role }}<span class="mono">{{ frame.cluster.value.name }}</span></template>
      <template v-else>Straight to the broker, with no sign-in.</template>
    </p>
    <div class="you-theme"><QSeg v-model="pick" :options="THEME_OPTIONS" label="Theme" /></div>
    <div v-if="!isTouch || frame.canSignOut.value" class="you-acts">
      <button v-if="!isTouch" class="btn quiet" type="button" @click="help()">Help and keys</button>
      <button v-if="frame.canSignOut.value" class="btn quiet" type="button" @click="frame.signOut()"><QIcon name="out" sm />Sign out</button>
    </div>
  </div>
</template>

<style>
.you-say { font-size: var(--t-label); line-height: 1.5; color: var(--ink3); overflow-wrap: anywhere; }
.you-say .ink { font-size: var(--t-sec); }
.you-say .mono { font-size: inherit; }
.menu .you-say { padding: 8px 12px 10px; }
.you-theme { padding: 0 7px 6px; }
.you-theme .seg { display: flex; }
.you-theme .seg button { flex: 1 1 0; padding: 0 6px; text-align: center; }
.mi .qm { width: 20px; text-align: center; font: 500 var(--t-title)/1 var(--display); color: var(--ink2); }
.you-in .you-theme { padding: 10px 0 0; }
.you-acts { display: flex; gap: 4px; margin: 8px 0 0 -12px; }
</style>
