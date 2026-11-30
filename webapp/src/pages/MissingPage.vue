<script setup>
// An address that is no page: what it was, and the ways on.
import { useRoute } from 'vue-router'
import PageHead from '@/frame/PageHead.vue'
import QBoard from '@/ui/QBoard.vue'
import QState from '@/ui/QState.vue'

const route = useRoute()
</script>

<template>
  <PageHead icon="needs" title="Not found" />
  <QBoard shape="list">
    <section class="card b-main">
      <QState title="There is no page at this address">
        <span class="mono">{{ route.path }}</span> may have moved, or the link may be cut short.
        <template #act>
          <RouterLink class="btn second" to="/">Go to the Overview</RouterLink>
          <RouterLink class="btn second" to="/queues">Go to Queues</RouterLink>
        </template>
      </QState>
    </section>
  </QBoard>
</template>
