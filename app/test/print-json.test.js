// JSON as the console shows and copies it (src/ui/printJson.js).
import { test } from 'node:test'
import assert from 'node:assert/strict'

import { jsonText, printJson } from '../src/ui/printJson.js'

test('what is copied is the same JSON, whatever is in it', () => {
  for (const v of [
    null, true, 0, -1.5, 'text', '', [], {}, [[]], [{}], { a: {} }, { a: [] },
    { id: 'A-1', lines: [{ sku: 'tea', n: 2 }, { sku: 'cup', n: 1 }], tags: ['new', 'gift'], note: null },
    { 'a "quoted" key': 'line\nbreak', 'ключ': '日本', '': 1 },
    Array.from({ length: 60 }, (_, i) => i),
  ]) assert.deepEqual(JSON.parse(jsonText(v)), v)
})

test('a list of plain values stays on one line while it fits', () => {
  assert.equal(jsonText({ tags: ['new', 'gift'], n: [] }), '{\n  "tags": ["new", "gift"],\n  "n": []\n}')
  assert.equal(jsonText([1, null, 'a']), '[1, null, "a"]')
  const long = Array.from({ length: 40 }, (_, i) => i + 100)
  assert.equal(jsonText(long).split('\n').length, 42)
  assert.equal(jsonText([{ a: 1 }]), '[\n  {\n    "a": 1\n  }\n]')
})

test('the keys are parts of their own, and the parts make the whole text', () => {
  const parts = printJson({ a: 1, b: { c: 'x' } })
  assert.deepEqual(parts.filter((p) => p.k).map((p) => p.t), ['"a"', '"b"', '"c"'])
  assert.equal(parts.map((p) => p.t).join(''), jsonText({ a: 1, b: { c: 'x' } }))
  // A value that reads like a key is not one.
  assert.deepEqual(printJson('"a"').filter((p) => p.k), [])
})

test('a very long one is one plain part, with the same text', () => {
  const v = { rows: Array.from({ length: 50 }, (_, i) => ({ i })) }
  const parts = printJson(v, 100)
  assert.equal(parts.length, 1)
  assert.equal(parts[0].t, jsonText(v))
})

test('what JSON has no way to say', () => {
  assert.equal(jsonText(undefined), '')
  assert.equal(jsonText([undefined]), '[null]')
  assert.equal(jsonText({ a: undefined }), '{\n  "a": null\n}')
})
