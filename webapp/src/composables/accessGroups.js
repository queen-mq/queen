// The sub sidebars of the Access pages (Members, API keys, Users): the groups
// each list falls into, with counts, and the filter a pick applies. Plain
// functions over the payloads the pages already read — proxy/src/console.rs
// list_members ({ user_id, email, role, granted_at }) and list_keys ({ id,
// name, scopes, created_at, last_used_at, revoked_at }), proxy/src/operator.rs
// list_users ({ cell, tenants, clusters, users[].roles[] }) — so the counts
// in the column and the rows on the page come from one rule. Pure:
// test/access-groups.test.js.

const list = value => (Array.isArray(value) ? value : [])

// proxy/src/console.rs VALID_ROLES, most privileged first, with what each
// may do (the proxy's RouteClass table, mirrored by stores/identity.js
// CAPABILITIES). A role the proxy adds later still shows, after these, by
// name.
export const ROLES = Object.freeze([
  { name: 'admin', can: 'Everything, including members and API keys' },
  { name: 'producer', can: 'Push messages, and read' },
  { name: 'consumer', can: 'Pop and acknowledge messages, and read' },
  { name: 'viewer', can: 'Read only' },
])
export const ROLE_ORDER = ROLES.map(r => r.name)

// proxy/src/console.rs VALID_SCOPES, in the order a key's scopes are listed.
export const SCOPES = Object.freeze([
  { name: 'read', can: 'List queues, read messages and stats' },
  { name: 'produce', can: 'Push messages' },
  { name: 'consume', can: 'Pop and acknowledge messages' },
  { name: 'admin', can: 'Configure and delete queues' },
])

/** A key's scopes in that one order, whatever order it was created with. */
export function inScopeOrder(scopes) {
  const rank = s => {
    const i = SCOPES.findIndex(x => x.name === s)
    return i < 0 ? SCOPES.length : i
  }
  return [...list(scopes)].sort((a, b) => rank(a) - rank(b) || String(a).localeCompare(String(b)))
}

const roleRank = role => {
  const i = ROLE_ORDER.indexOf(role)
  return i < 0 ? ROLE_ORDER.length : i
}
const byRole = (a, b) => roleRank(a) - roleRank(b) || String(a).localeCompare(String(b))

/** A role as a row says it: "admin" -> "Admins". */
export const roleLabel = role => (role ? `${role[0].toUpperCase()}${role.slice(1)}s` : '')

// ---------------------------------------------------------------------------
// Members: one role per member on the acting cluster.
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// API keys: list_keys answers revoked_at and nothing about expiry, so a key
// is active or revoked — there is no "expired" to show.
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Users (operator, whole cell): one tenant per user; roles are per cluster,
// so a user holds none, one or several.
// ---------------------------------------------------------------------------

/** The pick for users who hold no role on any cluster of the cell. */
export const NO_ACCESS = 'none'

const grantsOf = user => list(user?.roles)

/** The page's search: name, email or tenant, case-blind. */
export function userMatches(user, search = '') {
  const query = String(search || '').trim().toLowerCase()
  if (!query) return true
  return [user?.name, user?.email, user?.tenant_slug].some(v => String(v || '').toLowerCase().includes(query))
}

/** Does the user hold this role on at least one cluster (or none at all, for NO_ACCESS)? */
export function userHasRole(user, role) {
  const grants = grantsOf(user)
  return role === NO_ACCESS ? grants.length === 0 : grants.some(g => g?.role === role)
}

export function filterUsers(users, { search = '', tenant = '', role = '' } = {}) {
  return list(users).filter(u =>
    userMatches(u, search) &&
    (!tenant || u?.tenant_slug === tenant) &&
    (!role || userHasRole(u, role)))
}

/** The column's rows: tenants (by slug) and roles held on the cell. The rows
 * come from the whole list, so they stay put while the search narrows; the
 * counts follow the search. One pick at a time, so each count is what a
 * click on that row shows. */
export function userGroups(users, tenants, { search = '', tenant = '', role = '' } = {}) {
  const rows = list(users)
  const matching = rows.filter(u => userMatches(u, search))

  const names = new Map()
  for (const t of list(tenants)) if (t?.slug) names.set(t.slug, t.name || '')
  for (const u of rows) if (u?.tenant_slug && !names.has(u.tenant_slug)) names.set(u.tenant_slug, '')
  if (tenant && !names.has(tenant)) names.set(tenant, '')
  const tenantRows = [...names.keys()].sort((a, b) => a.localeCompare(b)).map(slug => ({
    slug,
    name: names.get(slug) && names.get(slug) !== slug ? names.get(slug) : '',
    count: matching.filter(u => u?.tenant_slug === slug).length,
  }))

  const held = new Set()
  for (const u of rows) for (const g of grantsOf(u)) if (g?.role) held.add(g.role)
  if (role && role !== NO_ACCESS) held.add(role)
  const roleRows = [...held].sort(byRole).map(r => ({
    role: r, name: r, count: matching.filter(u => userHasRole(u, r)).length,
  }))
  if (role === NO_ACCESS || rows.some(u => !grantsOf(u).length)) {
    roleRows.push({ role: NO_ACCESS, name: 'No access', count: matching.filter(u => userHasRole(u, NO_ACCESS)).length })
  }

  return { all: matching.length, tenants: tenantRows, roles: roleRows }
}
