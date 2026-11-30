// The Overview's counts of what runs inside the broker (console/overviewPanels.js).

import { test } from 'node:test'
import assert from 'node:assert/strict'

import { insideBroker } from '../src/console/overviewPanels.js'

test('inside the broker: streams by kind and state, connectors, what needs you, what could not be read', () => {
  const r = insideBroker({
    feedRows: [{ name: 'flowmon', status: 'running', needs: '' }, { name: 'old', status: 'stopped', needs: '' }, { name: 'tf', status: 'down', needs: 'amber' }],
    queueStreams: [{ name: 'rollup', needs: '' }, { name: 'late', needs: 'amber' }],
    connectorRows: [{ name: 'pms-in', word: 'Streaming', tone: '' }, { name: 'bi-out', word: 'Failing', tone: 'red' }, { name: 'legacy', word: 'Off', tone: '' }],
  })
  assert.deepEqual(r.streams, { total: 5, feed: 3, queue: 2, running: 1, stopped: 1, needs: ['tf', 'late'] })
  assert.deepEqual(r.connectors, { total: 3, off: 1, needs: ['bi-out'] })
  // a part that could not be read says nothing rather than zero
  assert.deepEqual(insideBroker({ feedRows: [] }), { streams: { total: 0, feed: 0, queue: 0, running: 0, stopped: 0, needs: [] }, connectors: null })
  assert.deepEqual(insideBroker(), { streams: null, connectors: null })
})
