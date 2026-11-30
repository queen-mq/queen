<script setup>
// Asked before changes that are not saved would be lost (ui/leave.js).
import QDialog from '@/ui/QDialog.vue'
import { leaving } from '@/ui/leave'
</script>

<template>
  <QDialog :open="!!leaving" title="Leave without saving?" confirm-label="Leave" cancel-label="Stay here" @confirm="leaving?.answer(true)" @cancel="leaving?.answer(false)">
    <p>Your changes here are not saved. If you leave, they are lost.</p>
  </QDialog>
</template>
