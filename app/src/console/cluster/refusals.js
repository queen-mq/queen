// What the cluster's routes refuse, as plain sentences
// (PLAN_GROUPS_AND_MOVES_API.md): a move's start, a cancel, an undo, a piece
// of advice, a retire, a placement. A refusal is `{code, error}` and its own
// fields (`needs`, `estimatedPauseMs`, …); a code this file does not know
// says what the broker said, as every other refusal does.
// Pure: test/refusals.test.js.

import { describeApiError, refusalCode } from '../../api/errors.js'
import { wait } from '../../ui/numbers.js'
import { capital, namesText, num, scName, subClusterOf } from './catalog.js'

const isObj = (v) => !!v && typeof v === 'object' && !Array.isArray(v)
const list = (v) => (Array.isArray(v) ? v.filter((x) => typeof x === 'string') : [])
/** "a", "a and b", "a, b and c": every one, since each must be named. */
const all = (xs) => (xs.length <= 1 ? xs[0] || '' : `${xs.slice(0, -1).join(', ')} and ${xs[xs.length - 1]}`)

/**
 * The sentence for a refusal. `ctx` says what was asked, so the sentence can
 * name it: { names: ['billing'], from, to, sc } (sc: the sub-cluster to retire).
 */
export function refusalText(err, ctx = {}) {
  const code = refusalCode(err)
  const b = isObj(err?.body) ? err.body : {}
  const names = list(ctx.names)
  const what = names.length ? namesText(names) : 'it'
  const to = num(ctx.to)
  switch (code) {
    case 'move_running': {
      const at = subClusterOf(b)
      return `${at != null ? `${scName(at, true)} already runs a move` : 'One of the two sub-clusters already runs a move'}${typeof b.move === 'string' ? ` (${b.move})` : ''}: one at a time in a sub-cluster. Wait for it to end, or call it off.`
    }
    case 'splits_a_route': {
      const needs = list(b.needs)
      return needs.length
        ? `A route would be split: ${all(needs)} must move with ${what}. Move ${needs.length === 1 ? 'it' : 'them'} together.`
        : `A route would be split: something that must move with ${what} stays behind.`
    }
    case 'no_room': return `${to != null ? scName(to, true) : 'That sub-cluster'} has no room for ${what}.`
    case 'pause_too_long': {
      const est = num(b.estimatedPauseMs); const limit = num(b.limitMs)
      if (est == null) return `The pause would be longer than a move may pause a namespace. Nothing was paused.`
      return `The pause would be about ${wait(est)}${limit != null ? `, over the ${wait(limit)} a move may pause a namespace` : ', too long'}. Nothing was paused.`
    }
    case 'clock_skew': {
      const skew = num(b.skewMs)
      return `The clocks of the two leaders differ${skew != null ? ` by ${wait(skew)}` : ''}, more than the cluster allows. Try again once they agree.`
    }
    case 'version_too_old': {
      const at = subClusterOf(b)
      return `${at != null ? scName(at, true) : 'One of the two sub-clusters'} must be upgraded first: it does not read the version a move needs.`
    }
    case 'sub_cluster_not_active': return `${to != null ? scName(to, true) : 'That sub-cluster'} is not active: it is joining, or retired.`
    case 'same_sub_cluster': return `${what === 'it' ? 'It' : what} already ${names.length > 1 ? 'live' : 'lives'} in ${to != null ? scName(to) : 'that sub-cluster'}.`
    case 'unknown_namespace': return names.length ? `There is no namespace called ${what}.` : 'There is no such namespace.'
    case 'unknown_sub_cluster': return to != null ? `There is no ${scName(to)}.` : 'There is no such sub-cluster.'
    case 'move_given_away': return `It is past the point of return: ${to != null ? scName(to) : 'the other sub-cluster'} owns ${what} now. Once it is done, it can be undone while the old copy is kept.`
    case 'move_not_kept': return 'The old copy is no longer kept, so it cannot be undone. A new move can take it back.'
    case 'advice_not_waiting': return 'This advice no longer waits: it was started or dismissed, or its reason went away.'
    case 'not_empty': {
      const owns = list(b.namespaces)
      const held = (Array.isArray(b.holdsHistoryFor) ? b.holdsHistoryFor : []).map((h) => (isObj(h) ? h.namespace : h)).filter((x) => typeof x === 'string')
      const parts = [owns.length ? `it still owns ${all(owns.map((n) => n || 'the default namespace'))}` : '', held.length ? `it still holds old messages of ${all(held.map((n) => n || 'the default namespace'))}` : '']
        .filter(Boolean)
      return parts.length ? `${capital(parts.join(', and '))}. Move ${owns.length ? 'them' : 'those'} out first.` : 'It still owns something. Move it out first.'
    }
    case 'holds_catalog': return 'One of its nodes holds the catalog. Make another node a catalog member first.'
    case 'is_home': return 'A tenant’s home is there: its default namespace lives in it, and a home does not move.'
    case 'alias_elsewhere': return 'That KV namespace holds data in a sub-cluster that does not own this namespace.'
    case 'no_catalog': return 'This cluster has no catalog.'
    default: return describeApiError(err)
  }
}
