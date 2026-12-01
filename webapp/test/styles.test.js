// Two rules of the styles that nothing else checks: a page styles only what is
// its own, and every box that scrolls up and down has a position.
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { readdirSync, readFileSync } from 'node:fs'
import { join, relative } from 'node:path'
import { fileURLToPath } from 'node:url'

const src = fileURLToPath(new URL('../src', import.meta.url))
const files = readdirSync(src, { recursive: true, withFileTypes: true })
  .filter((e) => e.isFile() && /\.(vue|css)$/.test(e.name)).map((e) => join(e.parentPath, e.name))
const inFolder = (f, ...folders) => folders.includes(relative(src, f).split('/')[0])

/** A file's styles without their comments; `scoped: false` leaves the scoped ones out. */
function styles(file, { scoped = true } = {}) {
  const text = readFileSync(file, 'utf8')
  const css = file.endsWith('.css') ? text
    : [...text.matchAll(/<style([^>]*)>([\s\S]*?)<\/style>/g)].filter((m) => scoped || !/\bscoped\b/.test(m[1])).map((m) => m[2]).join('\n')
  return css.replace(/\/\*[\s\S]*?\*\//g, '')
}
/** Its rules: a selector, and what is between its braces. */
const rules = (css) => [...css.matchAll(/([^{};]+)\{([^{}]*)\}/g)].map((m) => ({ selector: m[1].trim().replace(/\s+/g, ' '), body: m[2] }))
/** What is between the commas, but not between those inside brackets. */
function split(list) {
  const out = ['']
  let depth = 0
  for (const c of list) {
    depth += c === '(' ? 1 : c === ')' ? -1 : 0
    if (c === ',' && !depth) out.push('')
    else out[out.length - 1] += c
  }
  return out.map((s) => s.trim())
}
/** Its selectors, each on its own; the steps of an animation are none. */
const selectors = (css) => rules(css).filter((r) => !/^(from|to|[\d.]+%)/.test(r.selector)).flatMap((r) => split(r.selector))
const classes = (selector) => [...selector.matchAll(/\.([A-Za-z][\w-]*)/g)].map((m) => m[1])

// ---- a page styles only what is its own ----
// The browser fetches every page's code, with its styles, once the first page
// is up. So a page's style that fits what is shared changes the other pages a
// moment after they open.
/** The selectors that are made of shared classes only, or of none. */
const borrowed = (css, shared) => selectors(css).filter((s) => classes(s).every((c) => shared.has(c)))

test('a style of a page or of the frame has a class of its own', () => {
  const shared = new Set(files.filter((f) => inFolder(f, 'styles', 'ui')).flatMap((f) => selectors(styles(f)).flatMap(classes)))
  assert.ok(shared.has('line') && shared.has('btn') && shared.has('menu'), 'the shared classes are read')
  const bad = files.filter((f) => inFolder(f, 'pages', 'frame'))
    .flatMap((f) => borrowed(styles(f, { scoped: false }), shared).map((s) => `${relative(src, f)}: ${s}`))
  assert.deepEqual(bad, [])
})

test('the check finds a style that fits what is shared', () => {
  const shared = new Set(['line', 'sub', 'ell', 'fig'])
  assert.deepEqual(borrowed('.line .sub .ell { color: red } @media print { .fig > span { margin: 0 } } h1 { margin: 0 }', shared), ['.line .sub .ell', '.fig > span', 'h1'])
  assert.deepEqual(borrowed('.al-c .sub .ell, .line:is(.al, .fig:not(:nth-child(2), .sub)) { color: red } @keyframes x { from { top: 0 } 50% { top: 1px } }', shared), [])
})

// ---- a box that scrolls has a position ----
// Without one, a label only screen readers get (.vh) is placed against what is
// around the box: that becomes taller than it looks, and bringing a field into
// view moves it. On a phone it moved a dialog's buttons off the screen.
/** The rules whose box scrolls up and down, and has no position. */
function loose(css) {
  return rules(css).filter(({ body }) => {
    const both = /(?:^|[;\s])overflow:\s*([\w-]+)(?:\s+([\w-]+))?/.exec(body)
    const y = /overflow-y:\s*([\w-]+)/.exec(body)?.[1] ?? both?.[2] ?? both?.[1]
    return (y === 'auto' || y === 'scroll') && !/(?:^|[;\s])position:\s*(relative|absolute|fixed|sticky)/.test(body)
  }).map((r) => r.selector)
}

test('every box that scrolls up and down has a position', () => {
  assert.deepEqual(files.flatMap((f) => loose(styles(f)).map((s) => `${relative(src, f)}: ${s}`)), [])
})

test('the check finds a box that scrolls without one', () => {
  assert.deepEqual(loose('.a { overflow: hidden auto; } .b { overflow: auto; } .c { overflow-y: auto }'), ['.a', '.b', '.c'])
  assert.deepEqual(loose('@media (max-width: 1px) { .a { overflow: auto; } }'), ['.a'])
  assert.deepEqual(loose('.a { position: relative; overflow: auto; } .b { overflow: hidden; } .c { overflow: auto hidden; } .d { overflow-x: auto; }'), [])
})
