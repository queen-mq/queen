// Formatting helpers shared by the range-picker views (Analytics, System,
// Consumers). They were copied byte-for-byte into each view before; a second
// copy of a formatter is a second place for the same number to be rendered
// differently.
//
// Numeric / duration / relative-time formatting lives in useApi.js — import
// from there rather than adding a competing variant here.

/** The browser/webview timezone used for every human-readable timestamp. */
export function runtimeTimeZone() {
  return Intl.DateTimeFormat().resolvedOptions().timeZone || 'local time'
}

const asValidDate = (value) => {
  if (!value) return null
  const date = value instanceof Date ? value : new Date(value)
  return Number.isNaN(date.getTime()) ? null : date
}

const zoned = (value, locales, options, defaults) => {
  const date = asValidDate(value)
  if (!date) return value ? String(value) : '–'

  const { timeZone = runtimeTimeZone(), ...overrides } = options
  const formatted = new Intl.DateTimeFormat(locales, {
    ...defaults,
    ...overrides,
    ...(timeZone === 'local time' ? {} : { timeZone }),
  }).format(date)
  return formatted
}

/** Full timestamp rendered in the browser's local timezone. */
export function formatTimestamp(value, locales = 'en-US', options = {}) {
  return zoned(value, locales, options, {
    year: 'numeric', month: 'short', day: 'numeric',
    hour: '2-digit', minute: '2-digit', second: '2-digit',
  })
}
