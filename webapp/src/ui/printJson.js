// JSON as the console prints it, in parts: `{ t }` is text, `{ t, k: true }` a
// key. Two spaces a level; a list of plain values stays on one line, while it
// fits. Pure: test/print-json.test.js.

const plain = (v) => v === null || typeof v !== 'object'
const LINE = 100 // a list of plain values longer than this takes a line each

/**
 * @param {any} value  any JSON value (undefined prints nothing)
 * @param {number} max past this many characters it is one plain part
 * @returns {{ t: string, k?: boolean }[]}
 */
export function printJson(value, max = Infinity) {
  if (value === undefined) return [{ t: '' }]
  const out = []
  let text = ''
  const say = (s) => { text += s }
  const key = (s) => { if (text) out.push({ t: text }); text = ''; out.push({ t: s, k: true }) }

  function walk(v, pad) {
    if (plain(v)) return say(JSON.stringify(v) ?? 'null')
    const next = `${pad}  `
    if (Array.isArray(v)) {
      if (!v.length) return say('[]')
      if (v.every(plain)) {
        const row = `[${v.map((x) => JSON.stringify(x) ?? 'null').join(', ')}]`
        if (row.length <= LINE) return say(row)
      }
      say('[\n')
      v.forEach((x, i) => { say(next); walk(x, next); say(i < v.length - 1 ? ',\n' : '\n') })
      return say(`${pad}]`)
    }
    const entries = Object.entries(v)
    if (!entries.length) return say('{}')
    say('{\n')
    entries.forEach(([k, x], i) => {
      say(next)
      key(JSON.stringify(k))
      say(': ')
      walk(x, next)
      say(i < entries.length - 1 ? ',\n' : '\n')
    })
    say(`${pad}}`)
  }
  walk(value, '')
  if (text) out.push({ t: text })
  const size = out.reduce((n, p) => n + p.t.length, 0)
  return size > max ? [{ t: out.map((p) => p.t).join('') }] : out
}

/** The same, as one text: what Copy copies. */
export const jsonText = (value) => printJson(value).map((p) => p.t).join('')
