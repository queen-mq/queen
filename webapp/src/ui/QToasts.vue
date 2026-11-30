<script setup>
// After an action, what the broker answered: 6 s, or 12 s when it failed.
import { toasts, dismiss } from '@/console/toasts'
import QIcon from './QIcon.vue'
import QRing from './QRing.vue'
</script>

<template>
  <div class="toasts" aria-live="polite">
    <TransitionGroup name="fade">
      <div v-for="t in toasts" :key="t.id" class="toast" :role="t.tone === 'red' ? 'alert' : 'status'">
        <QRing :grey="!t.tone" />
        <div class="grow">
          <p class="toast-t">{{ t.text }}</p>
          <p v-if="t.sub" class="toast-s">{{ t.sub }}</p>
        </div>
        <button class="iconbtn" type="button" aria-label="Close" @click="dismiss(t.id)"><QIcon name="close" sm /></button>
      </div>
    </TransitionGroup>
  </div>
</template>

<style scoped>
.toasts { position: fixed; right: calc(var(--m) * 2); bottom: calc(var(--m) * 2); z-index: 80; display: grid; gap: 8px; width: min(420px, calc(100vw - 2 * var(--m))); pointer-events: none; }
.toast { display: flex; align-items: flex-start; gap: 10px; padding: 12px 8px 12px 16px; border-radius: var(--radius); background: var(--tip); box-shadow: var(--float); pointer-events: auto; }
.toast > .ring { margin-top: 5px; }
.toast > .iconbtn { width: 28px; height: 28px; margin: -4px 0; }
.toast-t { font-size: var(--t-sec); line-height: 20px; font-weight: 500; overflow-wrap: anywhere; }
.toast-s { margin-top: 2px; font-size: var(--t-sec); line-height: 1.45; color: var(--ink2); overflow-wrap: anywhere; }
@media (max-width: 719.98px) { .toasts { right: var(--m); bottom: calc(64px + env(safe-area-inset-bottom) + var(--m)); } }
</style>
