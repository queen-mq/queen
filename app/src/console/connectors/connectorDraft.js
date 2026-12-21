// Setting a connector up, and changing one: what is sent, and what is wrong
// with it first. The broker checks it all again (server/src/handlers/
// connectors.rs). Pure: test/connector-draft.test.js.
//
//   PUT    /api/v1/connectors/:name                 create or replace
//   POST   /api/v1/connectors/:name/resync          copy a source's tables again
//   DELETE /api/v1/connectors/:name[?dropSlot=…]    a PostgreSQL source: its slot too, or not

import { describeApiError } from '../../api/errors.js'

/** What the broker says of a change it refused: its own sentence (`detail`), when it has one. */
export function saidOf(e) {
  const detail = typeof e?.body?.detail === 'string' ? e.body.detail.trim() : ''
  return detail ? `${detail.charAt(0).toUpperCase()}${detail.slice(1)}` : describeApiError(e)
}

/** The three kinds the console sets up. */
export const KINDS = {
  source: {
    id: 'source', kind: 'source', engine: 'postgres', from: 'PostgreSQL', to: 'queue', title: 'A table into a queue',
    says: 'Every committed row change becomes a message, in commit order, in a partition named after the row’s key.',
    needs: ['Needs PostgreSQL 17 or later, ', { mono: 'wal_level=logical' }, ' and a key on every table.'],
    guide: 'https://queenmq.com/integrations/postgres/', port: 5432, name: 'orders-src', table: 'public.orders',
  },
  sink: {
    id: 'sink', kind: 'sink', engine: 'postgres', from: 'queue', to: 'PostgreSQL', title: 'A queue into a table',
    says: 'Each message becomes a row. If the database refuses a row, the broker tries a few times, then dead-letters it with its error.',
    needs: ['Needs PostgreSQL 17 or later and, for upserts, one partition for each row key.'],
    guide: 'https://queenmq.com/integrations/postgres/', port: 5432, name: 'orders-copy', table: 'public.orders_copy',
  },
  mysql: {
    id: 'mysql', kind: 'source', engine: 'mysql', from: 'MySQL', to: 'queue', title: 'A MySQL table into a queue',
    says: 'The broker reads the binlog the way a replica does, so a large table needs no lock and no pause in writes.',
    needs: ['Needs MySQL 8.0 or later (not MariaDB) and a row binlog with GTIDs.'],
    guide: 'https://queenmq.com/integrations/mysql/', port: 3306, name: 'shop-src', table: 'orders',
  },
}

export const TLS = [
  { value: 'prefer', label: 'If the database has it', note: 'prefer' },
  { value: 'require', label: 'Always', note: 'require' },
  { value: 'verify-full', label: 'Always, and check its certificate', note: 'verify-full' },
  { value: 'disable', label: 'Never', note: 'disable' },
]
export const MODES = [
  { value: 'append', label: 'Append', says: 'Each message is inserted as a new row.' },
  { value: 'upsert', label: 'Upsert', says: 'Each message is inserted, or updates the row with its key, with the columns it names.' },
  { value: 'cdc', label: 'Changes', says: 'Each message is a change that a source sent, applied: an insert, an update or a delete.' },
]

export const blankDraft = () => ({
  name: '', namespace: '', host: '', port: '', database: '', user: '', password: '', sslMode: 'prefer',
  tables: [{ table: '', queue: '' }], queue: '', table: '', mode: 'upsert',
})

const NAME = /^[a-z0-9][a-z0-9_-]{0,47}$/
const NAMESPACE = /^[a-z0-9][a-z0-9._-]{0,51}$/
const trim = (v) => String(v ?? '').trim()

/**
 * A form as it is now: { errors, body, shown, path, ok }. `errors` is by
 * field (a table's are `table0`, `queue0`…), `body` what is sent, and `shown`
 * the same with the password hidden.
 * @param {object} form  blankDraft()'s fields
 * @param {'source'|'sink'|'mysql'} id  one of KINDS
 * @param {string[]} taken  the names in use: a PUT there would replace that one
 */
export function draftOf(form, id, taken = []) {
  const kind = KINDS[id]
  const errors = {}
  const name = trim(form.name)
  if (!name) errors.name = 'Give it a name.'
  else if (!NAME.test(name)) errors.name = 'Lowercase letters, digits, _ and -, starting with a letter or a digit, 48 at most.'
  else if (taken.includes(name)) errors.name = `There is already a connector called ${name}: this would replace it.`
  for (const [k, what] of [['host', 'the database’s host'], ['database', 'the database'], ['user', 'the login']]) if (!trim(form[k])) errors[k] = `Say ${what}.`
  const port = trim(form.port) ? Number(trim(form.port)) : kind.port
  if (!Number.isInteger(port) || port < 1 || port > 65535) errors.port = 'A port is from 1 to 65535.'

  const namespace = kind.kind === 'source' ? trim(form.namespace) : ''
  if (namespace && (!NAMESPACE.test(namespace) || namespace.startsWith('queen-'))) {
    errors.namespace = 'Lowercase letters, digits, ., _ and -, 52 at most, not starting with queen-.'
  }

  const tables = (form.tables || []).map((t) => ({ table: trim(t.table), queue: trim(t.queue) }))
  if (kind.kind === 'source') {
    tables.forEach((t, i) => {
      if (!t.table) errors[`table${i}`] = 'Say which table.'
      else if (tables.findIndex((x) => x.table === t.table) < i) errors[`table${i}`] = 'It is already in the list.'
      if (!t.queue) errors[`queue${i}`] = 'Say which queue.'
    })
  } else {
    if (!trim(form.queue)) errors.queue = 'Say which queue.'
    if (!trim(form.table)) errors.table = 'Say which table.'
  }

  const connection = {
    host: trim(form.host), port, database: trim(form.database), user: trim(form.user),
    ...(form.password ? { password: form.password } : {}),
    sslMode: form.sslMode,
  }
  const body = {
    kind: kind.kind,
    ...(kind.engine === 'mysql' ? { engine: 'mysql' } : {}),
    ...(namespace ? { namespace } : {}),
    connection,
    ...(kind.kind === 'source' ? { source: { tables } } : { sink: { queue: trim(form.queue), table: trim(form.table), mode: form.mode } }),
  }
  return {
    errors, body, name,
    shown: { ...body, connection: { ...connection, ...(form.password ? { password: '••••••' } : {}) } },
    path: `/api/v1/connectors/${name ? encodeURIComponent(name) : ':name'}`,
    ok: !Object.keys(errors).length,
  }
}

/** A stored document without what is not part of it: its name, and how it runs. */
export function storedDoc(raw) {
  if (!raw) return null
  const { name: _name, status: _status, state: _state, ...doc } = raw
  return doc
}

/**
 * What a change to one connector is: { title, says, why, method, path, body,
 * label, danger, typed, slot }. `slot`: there is a replication slot to drop,
 * or to leave.
 * @param {object} raw the connector as the broker answered it
 * @param {'on'|'off'|'copy'|'delete'} what
 * @param {{ dropSlot?: boolean }} o
 */
export function changeOf(raw, what, { dropSlot = true } = {}) {
  const name = raw.name
  const path = `/api/v1/connectors/${encodeURIComponent(name)}`
  const source = raw.kind !== 'sink'
  const pg = source && raw.engine !== 'mysql'
  if (what === 'on' || what === 'off') {
    const why = what === 'on'
      ? (source ? 'It goes on from where it stopped.' : 'It writes what waits in its queue, then what comes.')
      : pg ? 'Its slot keeps the database’s WAL while it is off, which can fill that disk. It goes on from its place when it is on again.'
        : source ? 'MySQL keeps its binlog only for a time, 30 days by default. Off for longer, it has to copy its tables again.'
          : 'Messages wait in its queue while it is off, for as long as the queue keeps them.'
    return {
      title: what === 'on' ? 'Turn it on?' : 'Turn it off?', says: what === 'on' ? 'starts again, on one of the nodes.' : 'stops on every node.', why,
      method: 'PUT', path, body: { ...storedDoc(raw), enabled: what === 'on' }, label: what === 'on' ? 'Turn it on' : 'Turn it off', danger: false, typed: '', slot: false,
    }
  }
  if (what === 'copy') {
    return {
      title: 'Copy its tables again?', says: 'forgets its place and copies every row of its tables again, so their consumers get each row once more.',
      why: pg ? 'Its slot is made again: a change that comes between the two, and is gone by the copy, is not sent.' : 'A change that its binlog no longer has, and is gone by the copy, is not sent.',
      method: 'POST', path: `${path}/resync`, body: null, label: 'Copy again', danger: true, typed: name, slot: false,
    }
  }
  return {
    title: 'Delete this connector?',
    says: source ? 'stops, and its place is forgotten. The messages it sent stay in their queues.' : 'stops. The rows it wrote stay in the table, and its consumer group in the queue.',
    why: !pg ? '' : dropSlot ? 'It first drops its replication slot, and the publication it made, so it needs the database to answer.' : 'Its slot stays on the database, and keeps its WAL until someone drops it there.',
    method: 'DELETE', path: pg && !dropSlot ? `${path}?dropSlot=false` : path, body: null, label: 'Delete it', danger: true, typed: name, slot: pg,
  }
}
