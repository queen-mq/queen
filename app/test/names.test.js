// Every name a file uses is declared in it, imported, or the browser's own.
// Nothing else checks it: the build keeps a name nobody declared, the other
// tests open no page, and the page breaks when it gets there.
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { readdirSync, readFileSync } from 'node:fs'
import { join, relative } from 'node:path'
import { fileURLToPath } from 'node:url'
import { babelParse, compileScript, extractIdentifiers, parse, walkIdentifiers } from 'vue/compiler-sfc'

const src = fileURLToPath(new URL('../src', import.meta.url))
const files = readdirSync(src, { recursive: true, withFileTypes: true })
  .filter((e) => e.isFile() && /\.(vue|js)$/.test(e.name)).map((e) => join(e.parentPath, e.name))

const BROWSER = [
  'window', 'document', 'location', 'history', 'navigator', 'localStorage', 'sessionStorage', 'matchMedia', 'getComputedStyle',
  'requestAnimationFrame', 'cancelAnimationFrame', 'requestIdleCallback', 'innerWidth', 'innerHeight', 'CSS',
  'ResizeObserver', 'MutationObserver', 'IntersectionObserver', 'Node', 'Element', 'HTMLElement', 'KeyboardEvent',
]
const GLOBAL = new Set([...Object.getOwnPropertyNames(globalThis), ...BROWSER, 'undefined', 'arguments'])
for (const node of ['process', 'Buffer', 'global', 'require', 'module', '__dirname', 'setImmediate']) GLOBAL.delete(node)

/** What a module declares at its top: imports, variables, functions, classes. */
function declared(program) {
  const names = new Set()
  for (const s of program.body) {
    if (s.type === 'ImportDeclaration') for (const x of s.specifiers) names.add(x.local.name)
    const d = /^Export(Named|Default)Declaration$/.test(s.type) ? s.declaration : s
    if (d?.type === 'VariableDeclaration') for (const v of d.declarations) for (const id of extractIdentifiers(v.id)) names.add(id.name)
    if (/^(Function|Class)Declaration$/.test(d?.type) && d.id) names.add(d.id.name)
  }
  return names
}

/** The names `code` uses that nothing declares. */
function unknown(code) {
  const program = babelParse(code, { sourceType: 'module' }).program
  const known = declared(program)
  const out = new Set()
  for (const s of program.body) {
    if (s.type === 'ImportDeclaration') continue
    walkIdentifiers(s, (id) => { if (!known.has(id.name) && !GLOBAL.has(id.name)) out.add(id.name) })
  }
  return out
}

/** A component's script with its template in it: a name the template does not find reads `_ctx.name`. */
function compiled(source, filename) {
  const { descriptor, errors } = parse(source, { filename })
  assert.deepEqual(errors, [], filename)
  return compileScript(descriptor, { id: filename, inlineTemplate: true }).content
}

function undeclared(file) {
  const source = readFileSync(file, 'utf8')
  if (file.endsWith('.js')) return [...unknown(source)]
  const code = compiled(source, file)
  const inTemplate = [...code.matchAll(/_ctx\.([A-Za-z_][\w$]*)/g)].map((m) => `${m[1]} (template)`)
  return [...new Set([...unknown(code), ...inTemplate])].filter((n) => n !== '_ctx')
}

test('every name a file uses is declared, imported, or the browser’s', () => {
  assert.ok(files.length > 200, `${files.length} files`)
  const bad = files.flatMap((f) => undeclared(f).map((name) => `${relative(src, f)}: ${name}`))
  assert.deepEqual(bad, [])
})

test('the check finds a name nothing declares, in a script and in a template', () => {
  assert.deepEqual([...unknown('const list = ALL.filter((o) => o.on)')], ['ALL'])
  assert.deepEqual([...unknown('import { a } from "b"\nexport function f(x) { const y = x + a; return () => [y, z] }')], ['z'])
  assert.deepEqual([...unknown('const { a, b: c } = window.x; for (const k of [a, c]) console.log(k)')], [])
  const page = (script, template) => compiled(`<script setup>\n${script}\n</script>\n<template>${template}</template>`, 'Page.vue')
  assert.match(page('const there = 1', '<p>{{ there }} {{ missing }}</p>'), /_ctx\.missing/)
  assert.doesNotMatch(page('const there = 1', '<p v-for="x in [there]" :key="x">{{ x }}</p>'), /_ctx\.\w/)
})
