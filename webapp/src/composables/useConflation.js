// Conflation — the console's rules for a last-value consumer group, in one
// place (PLAN_CONFLATION §5.4).
//
// `conflation` is a boolean the broker stores on the consumer group FOR A QUEUE
// (queen.consumer_groups_metadata), surfaced on /api/v1/consumer-groups since
// §2.6. A conflating group is delivered exactly one message per partition — the
// newest — so the numbers the console has always rendered stop meaning what
// their labels say:
//
//   * pending / offset_lag / totalLag  = LOG depth: positions still to retire.
//   * partitionsWithLag                = WORK depth: partitions whose handler
//                                        still has to run — the figure an
//                                        operator sizes consumers against.
//
// A conflating group at 4 000 000 pending across 12 partitions behind is
// healthy; the same two numbers on a non-conflating group are an incident. Every
// surface that renders one of them has to say which of the two it is, and three
// copies of that rule is three chances to disagree — hence this module.
//
// Pure functions, no imports: the views consume them and `app/test` exercises
// them directly under `node --test`.

/**
 * True only for an explicit server-side `true`.
 *
 * A missing field is NOT a yes: an older broker (or a group listing that never
 * carried the field) must read as "not conflating", so nothing is relabelled on
 * a guess.
 */
export function isConflating(group) {
  return group?.conflation === true
}
