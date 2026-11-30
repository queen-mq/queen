<script setup>
// Settings: the alert lines, who may use the cluster, its users and tenants
// (operators only) and the audit log, a tab each (?view=). What was typed on
// Alerts is kept while another tab is open, and the header says so; leaving
// the page with it not saved asks first.
import { computed, reactive, ref, watch } from 'vue'
import { useRoute } from 'vue-router'
import { DEFAULT_VIEW, VIEWS, useAlertLines } from '@/console/useSettingsPage'
import { useFrame } from '@/frame/useFrame'
import { useUnsaved } from '@/ui/leave'
import AccessTab from './AccessTab.vue'
import AlertsTab from './AlertsTab.vue'
import AuditTab from './AuditTab.vue'
import UsersTab from './UsersTab.vue'

const route = useRoute()
const frame = useFrame()
const where = computed(() => frame.cluster.value.name)

// On the way to another page the address is already that page's.
const query = ref(route.query)
watch(() => route.query, (q) => { if (route.path === '/settings') query.value = q })
const view = computed(() => (VIEWS.some((v) => v.id === query.value.view) ? query.value.view : DEFAULT_VIEW))
const tabs = computed(() => VIEWS.map((v) => {
  const q = v.id === DEFAULT_VIEW ? {} : { view: v.id }
  for (const k of ['range', 'from', 'to']) if (typeof query.value[k] === 'string') q[k] = query.value[k]
  return { id: v.id, label: v.label, to: { path: '/settings', query: q }, title: v.cell ? 'Every tenant of the cell, for its operators' : '' }
}))

const alerts = reactive(useAlertLines(where))
useUnsaved(computed(() => alerts.count > 0 || alerts.bad > 0))
</script>

<template>
  <AccessTab v-if="view === 'access'" :a="alerts" :tabs="tabs" :where="where" />
  <UsersTab v-else-if="view === 'users'" :a="alerts" :tabs="tabs" :where="where" />
  <AuditTab v-else-if="view === 'audit'" :a="alerts" :tabs="tabs" :where="where" />
  <AlertsTab v-else :a="alerts" :tabs="tabs" :where="where" />
</template>
