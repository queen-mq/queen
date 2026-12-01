<script setup>
// The audit log: the proxy keeps one, and nothing reads it back yet.
import QBoard from '@/ui/QBoard.vue'
import QState from '@/ui/QState.vue'
import QTabs from '@/ui/QTabs.vue'
import SettingsHead from './SettingsHead.vue'

defineProps({
  a: { type: Object, required: true },
  tabs: { type: Array, required: true },
  where: { type: String, default: '' },
})
</script>

<template>
  <SettingsHead :a="a" :where="where" />
  <QBoard shape="list">
    <section class="card b-main" aria-label="Audit log">
      <QTabs :tabs="tabs" current="audit" label="Parts of Settings" />
      <QState title="The audit log can’t be read here yet">queen-proxy writes a row for every sign-in, and for every change to API keys, roles, users and tenants. It keeps each row for 90 days, but has no call that lists them.</QState>
    </section>
  </QBoard>
</template>
