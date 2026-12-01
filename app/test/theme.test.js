// The themes: the script in index.html picks the one useLook.js picks, every
// theme has every colour, every grey is a grey, words can be read on what is
// under them, and the boot frame has the console's colours.
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { readdirSync, readFileSync } from 'node:fs'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import vm from 'node:vm'

import { BAR, pickOf, themeOf, THEME_OPTIONS } from '../src/console/useLook.js'

const root = fileURLToPath(new URL('..', import.meta.url))
const read = (path) => readFileSync(join(root, path), 'utf8')
const html = read('index.html')
const tokens = read('src/styles/tokens.css')

// ---- the script before the first paint ----
const script = /<script>([\s\S]*?)<\/script>/.exec(html)[1]
/** What index.html's script leaves on the page. */
function boot({ look = null, before = null, light = false, path = '/', blocked = false } = {}) {
  const bar = {}
  const el = { dataset: {}, style: {} }
  vm.runInNewContext(script, {
    localStorage: {
      getItem(key) {
        if (blocked) throw new Error('storage is blocked')
        return key === 'queen-console-look' ? look : key === 'queen-theme' ? before : null
      },
    },
    window: { location: { pathname: path }, matchMedia: () => ({ matches: light }) },
    document: { documentElement: el, querySelector: () => ({ setAttribute: (k, v) => { bar[k] = v } }) },
  })
  return { theme: el.dataset.theme, scheme: el.style.colorScheme, bar: bar.content, boot: el.dataset.boot }
}

test('index.html picks the theme useLook.js picks, whatever is saved', () => {
  const looks = [null, 'not json', 'null', '{}', '{"theme":"dark"}', '{"theme":"soft"}', '{"theme":"light"}', '{"theme":"system"}', '{"theme":"blue"}', '{"theme":"light","lines":true}']
  for (const look of looks) {
    for (const before of [null, 'light', 'dark']) {
      for (const light of [true, false]) {
        let saved = {}
        try { saved = JSON.parse(look || '{}') || {} } catch { /* as if nothing was saved */ }
        const want = themeOf(pickOf(saved, before), light)
        const got = boot({ look, before, light })
        const what = `${look}, ${before}, the system says ${light ? 'light' : 'dark'}`
        assert.equal(got.theme, want, what)
        assert.equal(got.scheme, want === 'light' ? 'light' : 'dark', what)
        assert.equal(got.bar, BAR[want], what)
      }
    }
  }
  assert.equal(boot({ blocked: true }).theme, 'soft', 'a private window that blocks storage')
})

test('the first visit is soft, unless the console before was told to be light', () => {
  assert.equal(pickOf({}, null), 'soft')
  assert.equal(pickOf(null, 'dark'), 'soft')
  assert.equal(pickOf({}, 'light'), 'light')
  assert.equal(pickOf({ theme: 'dark' }, 'light'), 'dark', 'what was picked here wins')
  assert.deepEqual(THEME_OPTIONS.map((o) => o.value), ['dark', 'soft', 'light', 'system'])
})

test('the boot frame has the shape of the page that is coming, under a prefix too', () => {
  for (const path of ['/', '/queues/orders', '/streams', '/workload', '/console/workload', '/workload/']) assert.equal(boot({ path }).boot, 'board', path)
  for (const path of ['/cluster', '/console/cluster']) assert.equal(boot({ path }).boot, 'cell', path)
  for (const path of ['/queues', '/state', '/settings', '/connectors', '/entities']) assert.equal(boot({ path }).boot, 'list', path)
})

/** Every rule that sets --list, in order: the page's shape, the window it is for, its value. */
function listHeights(text) {
  const out = []
  const open = []
  let since = ''
  const css = [...text.matchAll(/<style[^>]*>([\s\S]*?)<\/style>/g)].map((m) => m[1]).join('\n').replace(/\/\*[\s\S]*?\*\//g, '')
  for (const c of css) {
    if (c === '{') {
      open.push(since.trim())
      since = ''
    } else if (c === '}') {
      const selector = open.pop()
      const value = /--list:\s*([^;]+)/.exec(since)?.[1].trim()
      const when = open.map((o) => o.replace('@media ', '').replace(/\(min-width: 1180px\)( and )?/, '')).join(' ')
      if (value) out.push([/cell/.test(selector) ? 'cell' : 'board', when, value])
      since = ''
    } else since += c
  }
  return out
}

test('the first row of the boot frame is as tall as the page\'s in every window, so no line moves', () => {
  const page = listHeights(read('src/ui/QBoard.vue'))
  const booted = listHeights(html)
  assert.equal(page.length, 8, 'the page has a height for each shape and window')
  for (const shape of ['board', 'cell']) assert.deepEqual(booted.filter((r) => r[0] === shape), page.filter((r) => r[0] === shape), shape)
})

const side = read('src/frame/FrameSide.vue')
const fixed = Number(/--side-fixed: (\d+)px/.exec(side)[1])

test('the tiles of the boot frame are as tall as the sidebar\'s, wide and narrow, so none moves', () => {
  const heights = (text, of) => [...text.matchAll(of)].map((m) => m[1].replace('var(--side-fixed)', `${fixed}px`))
  const real = heights(side, /--tile-h: (clamp\([^;]+\));/g)
  assert.equal(real.length, 3, 'the wide sidebar, the same in whole pixels, and the narrow one')
  assert.deepEqual(heights(html, /\.boot-tiles b \{ height: (clamp\([^;]+\));/g), real)
})

test('the sidebar hides its system tiles a row at a time, each only where it no longer fits', () => {
  const tile = Number(/--tile-h: clamp\((\d+)px, calc\(\(100dvh - var\(--side-fixed\)\) \/ 8\)/.exec(side)[1])
  const stats = read('src/frame/SystemTiles.vue')
  const row = tile + Number(/height: calc\(var\(--tile-h, 58px\) \+ (\d+)px\)/.exec(stats)[1]) + Number(/\.stats \{[^}]*\bgap: (\d+)px/.exec(stats)[1])
  // The last height where 8 rows of the smallest tiles do not fit, then one row less each time.
  const last = fixed + 8 * tile - 1
  const steps = [...side.matchAll(/@media \(max-height: (\d+)px\) \{ \.side-sys/g)].map((m) => Number(m[1]))
  assert.deepEqual(steps, [last, last - row, last - 2 * row])
})

// ---- the colours ----
function block(selector) {
  const from = tokens.indexOf(`${selector} {`)
  assert.ok(from >= 0, selector)
  const text = tokens.slice(from, tokens.indexOf('\n}', from))
  return Object.fromEntries([...text.matchAll(/(--[\w-]+):\s*([^;]+);/g)].map((m) => [m[1], m[2].trim()]))
}
const themes = { dark: block(':root'), soft: block(":root[data-theme='soft']"), light: block(":root[data-theme='light']") }

test('every theme has every colour', () => {
  assert.deepEqual(Object.keys(themes.soft).sort(), Object.keys(themes.light).sort())
  const colours = Object.entries(themes.dark).filter(([, v]) => /#|rgba?\(/.test(v)).map(([k]) => k)
  for (const k of colours) assert.ok(themes.soft[k], `soft has no ${k}`)
  for (const k of Object.keys(themes.soft)) assert.ok(k in themes.dark, `dark has no ${k}`)
})

test('every grey is R = G = B: only red and yellow are colours', () => {
  const coloured = new Set(['--red', '--yellow'])
  const grey = (text, where) => {
    for (const [c] of text.matchAll(/#[0-9a-f]{6}\b/gi)) assert.ok(c.slice(1, 3) === c.slice(3, 5) && c.slice(3, 5) === c.slice(5, 7), `${where}: ${c}`)
    for (const [c, r, g, b] of text.matchAll(/rgba?\(\s*(\d+)[\s,]+(\d+)[\s,]+(\d+)/g)) assert.ok(r === g && g === b, `${where}: ${c})`)
  }
  for (const [theme, all] of Object.entries(themes)) for (const [k, v] of Object.entries(all)) if (!coloured.has(k)) grey(v, `${theme} ${k}`)
  grey(html, 'index.html')
})

function files(dir) {
  return readdirSync(join(root, dir), { withFileTypes: true }).flatMap((e) => (e.isDirectory() ? files(join(dir, e.name)) : /\.(vue|css)$/.test(e.name) ? [join(dir, e.name)] : []))
}
test('a colour is written in tokens.css and nowhere else, and nothing glows, blurs or fades into another', () => {
  for (const f of files('src')) {
    const css = f.endsWith('.css') ? read(f) : [...read(f).matchAll(/<style[^>]*>([\s\S]*?)<\/style>/g)].map((m) => m[1]).join('\n')
    const bare = css.replace(/\/\*[\s\S]*?\*\//g, '')
    if (!f.endsWith('tokens.css')) assert.equal(/#[0-9a-f]{3,8}\b(?![^{]*\{)|rgba?\(|hsla?\(/i.exec(bare)?.[0], undefined, f)
    assert.equal(/gradient\(|blur\(/.exec(bare)?.[0], undefined, f)
  }
})

const lum = (hex) => {
  const [r, g, b] = [1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16) / 255).map((v) => (v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4))
  return 0.2126 * r + 0.7152 * g + 0.0722 * b
}
const contrast = (a, b) => {
  const [x, y] = [lum(a), lum(b)].sort((m, n) => n - m)
  return (x + 0.05) / (y + 0.05)
}

/** A see-through colour, on what is under it. */
const on = (rgba, hex) => {
  const [c, , , a] = rgba.match(/[\d.]+/g).map(Number)
  const v = Math.round(parseInt(hex.slice(1, 3), 16) * (1 - a) + c * a).toString(16).padStart(2, '0')
  return `#${v}${v}${v}`
}

test('words can be read on everything they stand on (4.5:1), and marks can be seen (3:1)', () => {
  for (const [theme, t] of Object.entries(themes)) {
    const reads = (ink, on) => assert.ok(contrast(t[ink], t[on]) >= 4.5, `${theme}: ${ink} on ${on} is ${contrast(t[ink], t[on]).toFixed(2)}:1`)
    for (const ink of ['--ink', '--ink2', '--ink3']) for (const on of ['--bg', '--side', '--card', '--tile', '--tile-hover', '--ctl', '--ctl2', '--tip']) reads(ink, on)
    // On what is picked, labels take the second ink (parts.css).
    for (const ink of ['--ink', '--ink2']) for (const on of ['--tile-on', '--row-on', '--sel']) reads(ink, on)
    // A row the pointer is on, wherever it is.
    for (const under of ['--bg', '--side', '--card']) {
      const row = on(t['--hover'], t[under])
      for (const ink of ['--ink', '--ink2', '--ink3']) assert.ok(contrast(t[ink], row) >= 4.5, `${theme}: ${ink} on a hovered row on ${under} is ${contrast(t[ink], row).toFixed(2)}:1`)
    }
    for (const mark of ['--red', '--series2']) for (const on of ['--bg', '--side', '--card']) assert.ok(contrast(t[mark], t[on]) >= 3, `${theme}: ${mark} on ${on} is ${contrast(t[mark], t[on]).toFixed(2)}:1`)
  }
})

test('the boot frame has the word the app shows: its drawing is a copy of the file the brand script writes', () => {
  const drawing = (svg) => [/viewBox="([^"]+)"/.exec(svg)?.[1], ...[...svg.matchAll(/ d="([^"]+)"/g)].map((m) => m[1])]
  const word = drawing(read('src/assets/queenmq-wordmark.svg'))
  assert.ok(word[0] && word.length > 1, 'the file has a drawing')
  const copies = [...html.matchAll(/<div class="boot-word">(<svg[\s\S]*?<\/svg>)/g)].map((m) => drawing(m[1]))
  assert.ok(copies.length > 0, 'the boot frame has the word')
  for (const copy of copies) assert.deepEqual(copy, word)
})

test('the boot frame and the page have the same colours, and the address bar of a phone has its bar\'s', () => {
  const rule = (selector) => {
    const m = html.match(new RegExp(`${selector.replace(/[[\]]/g, '\\$&')} \\{ background: (#\\w+); ([^}]+)\\}`))
    assert.ok(m, selector)
    return { '--bg': m[1], ...Object.fromEntries([...m[2].matchAll(/(--b-[\w-]+):\s*([^;]+);/g)].map((x) => [x[1], x[2].trim()])) }
  }
  const soft = rule('html')
  const booted = { soft, dark: { ...soft, ...rule("html[data-theme='dark']") }, light: { ...soft, ...rule("html[data-theme='light']") } }
  for (const [theme, b] of Object.entries(booted)) {
    const t = themes[theme]
    assert.equal(b['--bg'], t['--bg'], theme)
    assert.equal(b['--b-side'], t['--side'], theme)
    assert.equal(b['--b-tile'], t['--tile'], theme)
    assert.equal(b['--b-ink'], t['--ink'], theme)
    assert.equal(b['--b-rule'], t['--rule'], theme)
    assert.equal(BAR[theme], t['--side'], theme)
  }
  assert.match(html, /<html[^>]*data-theme="soft"/)
  assert.match(html, new RegExp(`name="theme-color" content="${BAR.soft}"`))
})
