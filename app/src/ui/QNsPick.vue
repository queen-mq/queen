<script setup>
// The namespace picker of a page whose rows belong to queues: every
// namespace, each by name, then the queues with none. The choice holds on the
// other such pages (composables/useNamespaceScope.js). Hidden while the
// queues have at most one namespace.
import { computed, onMounted } from 'vue'
import QPick from './QPick.vue'
import { useQueuesStore } from '@/stores/queuesStore'
import { nsOptions } from '@/console/namespaces'

const props = defineProps({
  scope: { type: Object, required: true },   // useNamespaceScope()
  // where each namespace lives, in a cluster of sub-clusters (console/cluster/catalog.js
  // placesOf): name -> sub-cluster, said quietly beside its name
  places: { type: Map, default: null },
})
const qs = useQueuesStore()
onMounted(() => { qs.fetchQueues({ ttlMs: 60_000 }).catch(() => {}) })
const options = computed(() => nsOptions(qs.queues.value || []).map((o) => {
  const at = props.places?.get(o.words ? (o.value === '-' ? '' : null) : o.value)
  return at == null ? o : { ...o, note: `sub-cluster ${at}` }
}))
</script>

<template>
  <QPick
    v-if="options.length > 2" :model-value="scope.space.value" :options="options" label="Namespace" prefix="Namespace"
    mono :width="260" @update:model-value="scope.pick"
  />
</template>
