// Setting a connector up and changing one (src/console/connectors/
// connectorDraft.js): what is sent, that a password is never shown, and what
// each change says before it is made.
import { test } from 'node:test'
import assert from 'node:assert/strict'

import { blankDraft, changeOf, draftOf, KINDS, saidOf, storedDoc } from '../src/console/connectors/connectorDraft.js'
import { ApiError } from '../src/api/errors.js'

const filled = (o = {}) => ({
  ...blankDraft(), name: 'orders-src', host: ' db.example.com ', database: 'shop', user: 'queen', password: 'made-up-for-the-test',
  tables: [{ table: 'public.orders', queue: 'orders' }], queue: 'orders', table: 'public.orders_copy', ...o,
})

test('an empty form says everything that is missing', () => {
  const source = draftOf(blankDraft(), 'source')
  assert.equal(source.ok, false)
  assert.deepEqual(Object.keys(source.errors).sort(), ['database', 'host', 'name', 'queue0', 'table0', 'user'])
  assert.equal(source.path, '/api/v1/connectors/:name')
  assert.deepEqual(Object.keys(draftOf(blankDraft(), 'sink').errors).sort(), ['database', 'host', 'name', 'queue', 'table', 'user'])
})

test('what is sent for each kind', () => {
  const source = draftOf(filled(), 'source')
  assert.equal(source.ok, true)
  assert.deepEqual(source.body, {
    kind: 'source',
    connection: { host: 'db.example.com', port: 5432, database: 'shop', user: 'queen', password: 'made-up-for-the-test', sslMode: 'prefer' },
    source: { tables: [{ table: 'public.orders', queue: 'orders' }] },
  })
  assert.equal(source.path, '/api/v1/connectors/orders-src')
  const sink = draftOf(filled({ mode: 'cdc', port: ' 6543 ' }), 'sink')
  assert.equal(sink.body.connection.port, 6543)
  assert.deepEqual(sink.body.sink, { queue: 'orders', table: 'public.orders_copy', mode: 'cdc' })
  assert.equal('source' in sink.body, false)
  const mysql = draftOf(filled({ tables: [{ table: 'orders', queue: 'orders' }] }), 'mysql')
  assert.deepEqual([mysql.body.kind, mysql.body.engine, mysql.body.connection.port], ['source', 'mysql', 3306])
  for (const [id, k] of Object.entries(KINDS)) assert.equal(k.id, id)
})

test('the password is sent, and never shown', () => {
  for (const id of Object.keys(KINDS)) {
    const d = draftOf(filled(), id)
    assert.equal(d.body.connection.password, 'made-up-for-the-test')
    assert.equal(JSON.stringify(d.shown).includes('made-up-for-the-test'), false)
    assert.equal(d.shown.connection.password, '••••••')
    assert.deepEqual({ ...d.shown, connection: null }, { ...d.body, connection: null })
  }
  // With none, none is sent: an empty one would be a password.
  const none = draftOf(filled({ password: '' }), 'source')
  assert.equal('password' in none.body.connection, false)
  assert.equal('password' in none.shown.connection, false)
})

test('a name that is taken would replace that connector, so it is refused', () => {
  assert.match(draftOf(filled(), 'source', ['orders-src']).errors.name, /would replace it/)
  assert.equal(draftOf(filled(), 'source', ['orders-src-2']).ok, true)
  for (const bad of ['Orders', '-orders', 'a b', 'x'.repeat(49), 'a/b', 'ordini.it']) assert.ok(draftOf(filled({ name: bad }), 'source').errors.name, bad)
  for (const good of ['a', '9', 'orders_src-2', 'x'.repeat(48)]) assert.equal(draftOf(filled({ name: good }), 'source').errors.name, undefined, good)
})

test('a port and a list of tables are checked', () => {
  for (const port of ['0', '65536', 'x', '1.5', '-1']) assert.ok(draftOf(filled({ port }), 'source').errors.port, port)
  const d = draftOf(filled({ tables: [{ table: 'a', queue: 'q' }, { table: ' a ', queue: 'q' }, { table: '', queue: '' }] }), 'source')
  assert.deepEqual(Object.keys(d.errors).sort(), ['queue2', 'table1', 'table2'])
  assert.match(d.errors.table1, /already/)
})

// ---- changes ----
const stored = { name: 'orders-src', kind: 'source', enabled: true, connection: { host: 'db.example.com' }, source: { tables: [] }, status: { running: true }, state: { lsn: '0/1' } }

test('turning one on or off sends back what is stored, without how it runs', () => {
  assert.deepEqual(storedDoc(stored), { kind: 'source', enabled: true, connection: { host: 'db.example.com' }, source: { tables: [] } })
  assert.equal(storedDoc(null), null)
  const off = changeOf(stored, 'off')
  assert.deepEqual([off.method, off.path, off.body.enabled, off.typed], ['PUT', '/api/v1/connectors/orders-src', false, ''])
  assert.equal('status' in off.body || 'state' in off.body || 'name' in off.body, false)
  assert.equal(changeOf(stored, 'on').body.enabled, true)
  assert.deepEqual(stored.status, { running: true }, 'the one on the page is as it was')
})

test('each kind says what turning it off costs', () => {
  assert.match(changeOf(stored, 'off').why, /WAL/)
  assert.match(changeOf({ ...stored, engine: 'mysql' }, 'off').why, /binlog/)
  assert.match(changeOf({ ...stored, kind: 'sink' }, 'off').why, /wait in its queue/)
})

test('what cannot be undone asks for the name', () => {
  for (const what of ['copy', 'delete']) {
    const c = changeOf(stored, what)
    assert.deepEqual([c.danger, c.typed, c.body], [true, 'orders-src', null], what)
  }
  assert.deepEqual([changeOf(stored, 'copy').method, changeOf(stored, 'copy').path], ['POST', '/api/v1/connectors/orders-src/resync'])
})

test('a PostgreSQL source asks about its slot when it is deleted; nothing else has one', () => {
  const drop = changeOf(stored, 'delete')
  assert.deepEqual([drop.slot, drop.path], [true, '/api/v1/connectors/orders-src'])
  assert.match(drop.why, /drops its replication slot/)
  const keep = changeOf(stored, 'delete', { dropSlot: false })
  assert.equal(keep.path, '/api/v1/connectors/orders-src?dropSlot=false')
  assert.match(keep.why, /keeps its WAL/)
  for (const other of [{ ...stored, engine: 'mysql' }, { ...stored, kind: 'sink' }]) {
    const c = changeOf(other, 'delete', { dropSlot: false })
    assert.deepEqual([c.slot, c.path, c.why], [false, '/api/v1/connectors/orders-src', ''])
  }
})

test('a refusal is said in the broker’s own words, when it has some', () => {
  const refused = (body) => new ApiError('Bad Request', { status: 400, body })
  assert.equal(saidOf(refused({ error: 'invalid', detail: 'table "orders" has no key' })), 'Table "orders" has no key')
  assert.ok(saidOf(refused({ error: 'invalid', detail: '  ' })).length > 0)
  assert.ok(saidOf(new Error('no network')).includes('no network'))
})

test('source setup accepts and validates an optional namespace', () => {
  const bare = draftOf(filled(), 'source')
  assert.equal('namespace' in bare.body, false)

  const scoped = draftOf(filled({ namespace: ' billing ' }), 'source')
  assert.equal(scoped.ok, true)
  assert.equal(scoped.body.namespace, 'billing')
  assert.equal(scoped.shown.namespace, 'billing')

  for (const bad of ['Billing', '-a', 'a b', 'queen-pg', 'queen-x', 'a'.repeat(53)]) {
    const r = draftOf(filled({ namespace: bad }), 'source')
    assert.equal(r.ok, false, bad)
    assert.ok(r.errors.namespace, bad)
  }

  // Sinks inherit their queue's namespace and omit the source namespace field.
  const sink = draftOf(filled({ namespace: 'billing' }), 'sink')
  assert.equal(sink.ok, true)
  assert.equal('namespace' in sink.body, false)
})
