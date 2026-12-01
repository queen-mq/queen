import { test } from 'node:test'
import assert from 'node:assert/strict'

import {
  NO_ACCESS, ROLES, ROLE_ORDER, SCOPES, filterUsers, inScopeOrder, roleLabel, userGroups,
  userHasRole, userMatches,
} from '../src/composables/accessGroups.js'

test('a role reads as a plural noun on its row', () => {
  assert.deepEqual(['admin', 'producer', 'consumer', 'viewer'].map(roleLabel), ['Admins', 'Producers', 'Consumers', 'Viewers'])
  assert.equal(roleLabel(''), '')
})

// Shape as proxy/src/operator.rs list_users answers it.
const tenants = [
  { id: 't2', slug: 'globex', name: 'Globex Corp' },
  { id: 't1', slug: 'acme', name: 'acme' },
]
const users = [
  { id: 'a', email: 'ada@acme.io', name: 'Ada', tenant_id: 't1', tenant_slug: 'acme',
    roles: [{ cluster_id: 'c1', cluster_slug: 'acme-prod', role: 'admin' }, { cluster_id: 'c2', cluster_slug: 'acme-dev', role: 'viewer' }] },
  { id: 'b', email: 'bob@acme.io', name: 'Bob', tenant_id: 't1', tenant_slug: 'acme',
    roles: [{ cluster_id: 'c1', cluster_slug: 'acme-prod', role: 'viewer' }] },
  { id: 'c', email: 'cy@globex.io', name: '', tenant_id: 't2', tenant_slug: 'globex', roles: [] },
]

test('users: search matches name, email or tenant, case-blind', () => {
  assert.ok(userMatches(users[0], 'ADA'))
  assert.ok(userMatches(users[2], 'globex'))
  assert.ok(userMatches(users[1], '  '))
  assert.ok(!userMatches(users[1], 'globex'))
})

test('users: tenants by slug and roles held, with counts; no-access only when someone has none', () => {
  const g = userGroups(users, tenants)
  assert.equal(g.all, 3)
  assert.deepEqual(g.tenants, [
    { slug: 'acme', name: '', count: 2 }, // name equal to the slug is not repeated
    { slug: 'globex', name: 'Globex Corp', count: 1 },
  ])
  // Ada holds admin and viewer: she counts under both.
  assert.deepEqual(g.roles.map(r => [r.role, r.count]), [['admin', 1], ['viewer', 2], [NO_ACCESS, 1]])
  assert.equal(g.roles.at(-1).name, 'No access')
  assert.ok(!userGroups(users.slice(0, 2), tenants).roles.some(r => r.role === NO_ACCESS))
})

test('users: rows stay while the search narrows; counts follow it; a pick stays at 0', () => {
  const g = userGroups(users, tenants, { search: 'bob' })
  assert.equal(g.all, 1)
  assert.deepEqual(g.tenants.map(t => [t.slug, t.count]), [['acme', 1], ['globex', 0]])
  assert.deepEqual(g.roles.map(r => [r.role, r.count]), [['admin', 0], ['viewer', 1], [NO_ACCESS, 0]])
  const gone = userGroups(users.slice(0, 2), tenants, { tenant: 'initech', role: NO_ACCESS })
  assert.deepEqual(gone.tenants.find(t => t.slug === 'initech'), { slug: 'initech', name: '', count: 0 })
  assert.deepEqual(gone.roles.at(-1), { role: NO_ACCESS, name: 'No access', count: 0 })
  assert.deepEqual(userGroups(undefined, undefined), { all: 0, tenants: [], roles: [] })
})

test('users: the filter combines search, tenant and role', () => {
  assert.ok(userHasRole(users[0], 'viewer'))
  assert.ok(userHasRole(users[2], NO_ACCESS))
  assert.deepEqual(filterUsers(users, { role: 'viewer' }).map(u => u.id), ['a', 'b'])
  assert.deepEqual(filterUsers(users, { tenant: 'globex' }).map(u => u.id), ['c'])
  assert.deepEqual(filterUsers(users, { role: NO_ACCESS }).map(u => u.id), ['c'])
  assert.deepEqual(filterUsers(users, { tenant: 'acme', role: 'admin', search: 'ada' }).map(u => u.id), ['a'])
  assert.equal(filterUsers(users).length, 3)
})

test('roles and scopes: the proxy\'s lists, each with one short line of what it allows', () => {
  assert.deepEqual(ROLE_ORDER, ['admin', 'producer', 'consumer', 'viewer'])
  assert.ok(ROLES.every(r => r.can && !r.can.includes('\n')))
  assert.deepEqual(SCOPES.map(s => s.name).sort(), ['admin', 'consume', 'produce', 'read'])
  assert.deepEqual(inScopeOrder(['admin', 'read', 'produce']), ['read', 'produce', 'admin'])
  assert.deepEqual(inScopeOrder(['later', 'consume']), ['consume', 'later'])
  assert.deepEqual(inScopeOrder(null), [])
})
