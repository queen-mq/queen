<script setup>
// One value that is still being read: a flat bar where its words will be, as
// tall as their small letters, so nothing moves when they come (.sk, in
// styles/parts.css).
//
// Every skeleton follows the same rules:
//   it stands where the words will stand, in the same row, card and column;
//   what is already known (titles, labels, buttons) is there from the start;
//   it shows only after a fifth of a second, so a quick answer never flashes;
//   it stays still: no shimmer, no pulse;
//   it is for the first read only: a refresh keeps what is on screen.
defineProps({
  w: { type: [Number, String], default: '60%' },   // px, or any CSS width
  h: { type: Number, default: 10 },
  right: { type: Boolean, default: false },
})
</script>

<template>
  <span class="sk" :class="{ right }" :style="{ width: typeof w === 'number' ? `${w}px` : w, height: `${h}px` }" aria-hidden="true" />
</template>
