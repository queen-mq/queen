<script setup>
// A sentence with links in it: [{ t, to? }, …].
defineProps({ parts: { type: Array, required: true } })
</script>

<template><template v-for="(p, i) in parts" :key="i"><RouterLink v-if="p.to" class="in" :to="p.to" @click.stop>{{ p.t }}</RouterLink><template v-else>{{ p.t }}</template></template></template>
