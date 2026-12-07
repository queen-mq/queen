<script setup>
// The body of a page: its cards, on three columns. Three shapes:
//   charts  a card on two columns and one beside it, at one height for each
//           window size, then three charts that take what is left
//   cell    the same, with two rows of charts under a lower first row
//   list    one card on two columns, whose list scrolls inside it, and a
//           column of cards beside it
// Each fills the window exactly. Below 1180 px the cards stack instead, and
// the page scrolls. With the class one-chart (the Overview, 12-07), a charts
// board has one chart only: under the card beside the main one, which takes
// both rows.
//
// Its children say where they stand: .b-main, .b-side, and the charts. A
// detail (QDetail.vue) stands over the cards marked .under; .low is one that
// a short detail leaves in view.
import { provide, reactive } from 'vue'

defineProps({ shape: { type: String, default: 'list' } })
const board = reactive({ open: false, size: 'tall', wide: false })
provide('board', board)
</script>

<template>
  <div class="board" :class="[shape, { open: board.open, short: board.open && board.size === 'short', wide: board.open && board.wide }]">
    <slot />
  </div>
</template>

<style>
.board { position: relative; display: grid; gap: var(--gap); grid-template-columns: repeat(3, minmax(0, 1fr)); }
.b-side { min-width: 0; min-height: 0; }
.b-side:not(.card) { display: grid; gap: var(--gap); }

@media (min-width: 1180px) {
  /* Every card has its place. One that is only "the next" would be moved out
     of the way of a detail, and the list with it: main, side, then the charts. */
  .board > .b-main { grid-area: 1 / 1 / auto / span 2; }
  .board > .b-side { grid-area: 1 / 3; }
  .board.list:not(:has(> .b-side)) > .b-main { grid-area: 1 / 1 / auto / -1; }
  .board > .chart { grid-row: 2; }
  .board > .chart:nth-child(n + 6) { grid-row: 3; }
  .board > .chart:nth-child(3n) { grid-column: 1; }
  .board > .chart:nth-child(3n + 1) { grid-column: 2; }
  .board > .chart:nth-child(3n + 2) { grid-column: 3; }
  .board.one-chart > .b-main { grid-area: 1 / 1 / 3 / span 2; }
  .board.one-chart > .chart { grid-area: 2 / 3; }

  .board.charts, .board.cell { min-height: calc(100dvh - var(--top)); grid-template-rows: var(--list) minmax(0, 1fr); }
  /* one height for each window size: room for five alerts (four in a short window), and in a narrow one for words that wrap */
  .board.charts { --list: 480px; }
  .board.cell { --list: 284px; grid-template-rows: var(--list) repeat(2, minmax(0, 1fr)); }
  .board.charts > .card, .board.cell > .card { min-height: 0; }
  .board.charts > :is(.b-main, .b-side), .board.cell > :is(.b-main, .b-side) { overflow: hidden; }
  /* The numbers beside the main card are as tall as it: in a short window
     their rows give up some of their room (30 px, down to 24) before the last
     one is cut; room left over goes between the groups, as before. The groups
     give their padding to the card and to the gaps, so no row ever stands on
     another (12-03: with Queues, 12 rows asked 467 px of a 440 px card). */
  .board.charts > .b-side .kv { min-height: 0; justify-content: flex-start; padding-top: 10px; padding-bottom: var(--pad); }
  .board.charts > .b-side .kv .grp { display: contents; }
  .board.charts > .b-side .kv .grp + .grp::before { content: ''; flex: 1 0 12px; }
  .board.charts > .b-side .kv .tr { flex: 0 1 calc(1lh + 10px); min-height: calc(1lh + 4px); padding-block: 0; align-content: center; }

  .board.list { height: calc(100dvh - var(--top)); min-height: 560px; grid-template-rows: minmax(0, 1fr); }
  .board.list > .card { min-height: 0; overflow: hidden; }
  .board.list > .b-side { grid-template-rows: minmax(0, 1fr); }
  .board.list > .b-side.even { grid-template-rows: repeat(2, minmax(0, 1fr)); }
  .board.list > .b-side.two { grid-template-rows: minmax(0, 1fr) auto; }
  .board.list > .b-side.top { grid-template-rows: auto minmax(0, 1fr); }
  .board.list > .b-side.three { grid-template-rows: minmax(0, 1fr) auto auto; }
  .board.list > .b-side.mid { grid-template-rows: auto minmax(0, 1fr) auto; }
  .board.list > .b-side > .card { min-height: 0; }

  /* a detail stands over what was there */
  .board.open > .under, .board.open > .b-side > .under { visibility: hidden; }
  .board.open.short > .under.low { visibility: visible; }
  .board.wide > :not(.detail-slot) { visibility: hidden; }
}
@media (min-width: 1180px) and (max-height: 767px) {
  .board.cell { --list: 250px; }
  .board.cell > .b-side .kv .grp { padding: 4px 0; }
  .board.cell > .b-side .kv .tr { padding: 3px 0; }
  .board.cell .chart .chart-box { min-height: 72px; }
}
@media (min-width: 1180px) and (max-width: 1435px) { .board.charts { --list: 530px; } }
@media (min-width: 1180px) and (max-height: 863px) { .board.charts { --list: 440px; } }
@media (min-width: 1180px) and (max-height: 863px) and (max-width: 1435px) { .board.charts { --list: 460px; } }
@media (min-width: 1180px) and (max-height: 863px) and (max-width: 1375px) { .board.charts { --list: 480px; } }
/* a short window: a chart's line may be 72 px tall (from 96), so its card keeps a card's padding (32) under it and the page still fits (12-07) */
@media (min-width: 1180px) and (max-height: 863px) { .board.charts .chart .chart-box:not(.fixed) { min-height: 72px; flex-basis: 72px; } }
@media (min-width: 1180px) and (max-height: 767px) { .board.charts { --list: clamp(360px, calc(100dvh - 252px), 480px); } }

/* the charts' cards */
.board .chart { display: flex; flex-direction: column; }
.board .chart > .card-b { flex: 1 1 auto; min-height: 0; display: flex; flex-direction: column; }
@media (min-width: 1180px) {
  .board.cell .chart > .card-h { min-height: 42px; padding-top: 10px; padding-bottom: 4px; align-items: baseline; }
  .board.cell .chart > .card-b { padding-bottom: 10px; }
  .board.cell .chart .chart-box { min-height: 84px; margin-top: 8px; }
}

/* stacked: the main card, what is beside it, then the charts */
@media (max-width: 1179.98px) {
  .board { grid-template-columns: repeat(6, minmax(0, 1fr)); }
  .board > .b-main, .board > .b-side { grid-column: 1 / -1; }
  .board > .chart { grid-column: span 2; }
  .board.one-chart > .chart { grid-column: 1 / -1; }
  .board > .chart .chart-box:not(.fixed) { flex: none; height: 220px; }
}
/* two beside each other, as tall as each other, so the line between them is whole; the odd one has its row */
@media (min-width: 780px) and (max-width: 1179.98px) {
  .b-side.pair { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  .b-side.pair > :last-child:nth-child(odd) { grid-column: 1 / -1; }
}
@media (max-width: 999.98px) {
  .board > .chart { grid-column: span 3; }
  .board.charts > .chart:nth-child(5) { grid-column: 1 / -1; }
}
@media (max-width: 719.98px) {
  .board { grid-template-columns: minmax(0, 1fr); }
  .board > .b-main, .board > .b-side, .board > .chart, .board.charts > .chart:nth-child(5) { grid-column: auto; }
  .board > .chart .chart-box:not(.fixed) { height: 190px; }
}
</style>
