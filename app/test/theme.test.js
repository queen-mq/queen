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
function boot({ look = null, before = null, light = false, path = '/', search = '', blocked = false } = {}) {
  const bar = {}
  const el = { dataset: {}, style: {} }
  vm.runInNewContext(script, {
    localStorage: {
      getItem(key) {
        if (blocked) throw new Error('storage is blocked')
        return key === 'queen-console-look' ? look : key === 'queen-theme' ? before : null
      },
    },
    window: { location: { pathname: path, search }, matchMedia: () => ({ matches: light }) },
    document: { documentElement: el, querySelector: () => ({ setAttribute: (k, v) => { bar[k] = v } }) },
  })
  return { theme: el.dataset.theme, scheme: el.style.colorScheme, bar: bar.content, boot: el.dataset.boot, head: el.dataset.bar }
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

test('the boot frame has the page\'s own bar where the page has one (sections.js `bar`), so the cards do not move', () => {
  const sections = /export const SECTIONS = \[([\s\S]*?)\n\]/.exec(read('src/frame/sections.js'))[1]
  const ids = [...sections.matchAll(/\{ id: '(\w+)'([^}]*)\}/g)].map((m) => [m[1], /\bbar: true\b/.test(m[2])])
  assert.ok(ids.some(([, bar]) => bar) && ids.some(([, bar]) => !bar), 'some pages have one, some not')
  for (const [id, bar] of ids) {
    const path = id === 'overview' ? '/' : `/${id}`
    for (const at of [path, `/console${path}`.replace(/\/$/, '')]) assert.equal(boot({ path: at }).head, bar ? 'card' : undefined, at)
  }
  // a thing's own page: an entity's over its card, a queue's over the whole page (its tabs change every card)
  assert.equal(boot({ path: '/entities', search: '?name=order-9' }).head, 'card')
  assert.equal(boot({ path: '/queues/orders' }).head, 'wide')
  assert.equal(boot({ path: '/console/queues/orders' }).head, 'wide')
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

const pages = /export const SECTIONS = \[([\s\S]*?)\n\]/.exec(read('src/frame/sections.js'))[1].match(/\bid: /g).length
const rows = { wide: 1 + Math.ceil((pages - 1) / 2), rail: pages }   // the first page has a row of its own
const around = {
  wide: 2 * Number(/\.side-pages, \.rail-end \{ padding: (\d+)px;/.exec(side)[1]),
  rail: 2 * Number(/\.rail \.side-pages, \.rail \.rail-end \{ padding: (\d+)px;/.exec(side)[1]),
}

// Trial 12-02: with one column (src/frame/useLayout.js) there is no block of
// pages and no two-width sidebar; the boot frame draws the one-column frame,
// and the test after these two holds it to that frame instead.
const oneColumn = /export const oneColumn = true\b/.test(read('src/frame/useLayout.js'))
const twoWidths = { skip: oneColumn && 'the one-column frame has no block of pages: see the one-column test below' }

test('the boot frame\'s block of pages is as tall as the sidebar\'s, wide and narrow, so nothing moves', twoWidths, () => {
  const heights = (text, of) => [...text.matchAll(of)].map((m) => m[1].replace('var(--side-fixed)', `${fixed}px`))
  const real = heights(side, /--tile-h: (clamp\([^;]+\));/g)
  assert.equal(real.length, 3, 'the wide sidebar, the same in whole pixels, and the narrow one')
  assert.deepEqual(heights(html, /--row: (clamp\([^;]+\));/g), real)
  const blocks = [...html.matchAll(/\.boot-nav \{[^}]*height: calc\((\d+) \* var\(--row\) \+ (\d+)px\)/g)].map((m) => [Number(m[1]), Number(m[2])])
  assert.deepEqual(blocks, [[rows.wide, around.wide], [rows.rail, around.rail]], 'its rows, and the block\'s padding')
})

test('what is not a row of pages is counted once: everything in the sidebar adds up to it', twoWidths, () => {
  const numbers = read('src/frame/SystemNumbers.vue')
  const px = (text, of) => Number(of.exec(text)[1])
  const head = px(tokens, /--head: (\d+)px/)
  const acts = 2 * px(side, /\.side-acts \{[^}]*margin: (\d+)px 0/) + px(read('src/frame/ActionsMenu.vue'), /\.acts \{[^}]*height: (\d+)px/)
  const system = 2 * px(numbers, /\.stats \{[^}]*padding: (\d+)px/) + 3 * px(numbers, /\.stat \{[^}]*height: (\d+)px/)
  const you = px(side, /\.side-you \{[^}]*margin-top: (\d+)px/) + px(read('src/frame/YouMenu.vue'), /\.you \{[^}]*height: (\d+)px/)
  const end = px(side, /width: 192px; padding: 0 10px (\d+)px/)
  assert.equal(fixed, head + around.wide + acts + system + you + end)

  // In a low window the pages shrink instead, by what the rest needs: with no numbers, and on the rail with Actions and Menu.
  const room = [...html.matchAll(/max-height: calc\(100dvh - (\d+)px\)/g)].map((m) => Number(m[1]))
  const least = px(side, /\.rail \{ --tile-h: clamp\((\d+)px/)
  const gap = px(side, /\.rail-sys \{[^}]*margin-top: (\d+)px/) + px(side, /\.rail-end \{ flex: none; display: grid; margin-top: (\d+)px/)
  assert.deepEqual(room, [head + acts + (you - px(side, /\.side-you \{[^}]*margin-top: (\d+)px/)) + end, head + gap + around.rail + 2 * least + px(side, /width: 88px; padding: 0 8px (\d+)px/)])
  // Its rows share what is left of the window, up to their full height.
  const rest = px(side, /\.rail \{ --tile-h: clamp\(\d+px, calc\(\(100dvh - (\d+)px\)/)
  assert.equal(rest, head + gap + 2 * around.rail + px(side, /width: 88px; padding: 0 8px (\d+)px/))
})

test('with one column, the boot frame is the frame: its top bar, word, column and page bar, so nothing moves', { skip: !oneColumn && 'the two-width sidebar: see the two tests above' }, () => {
  const px = (text, of, what) => {
    const m = of.exec(text)
    assert.ok(m, what)
    return Number(m[1])
  }
  const frame = read('src/frame/AppFrame.vue')
  const top = read('src/frame/TopBar.vue')
  const column = read('src/frame/FrameSide.vue')
  const phone = read('src/frame/FramePhone.vue')
  const tb = px(frame, /--tb: (\d+)px/, 'the top bar\'s height')
  const line = px(frame, /\.frame\.rail \.page \{ padding-top: calc\(var\(--tb\) \+ (\d+)px\)/, 'the page starts under the top bar and its line')
  const pad = px(tokens, /--pad: (\d+)px/, 'a card\'s padding')
  const head = px(tokens, /--head: (\d+)px/, 'the page bar\'s height')
  const width = px(column, /\.rail \{\s*--tile-h: \d+px;[\s\S]*?width: (\d+)px/, 'the column\'s width')
  assert.equal(px(column, /\.rail \{[\s\S]*?top: calc\(var\(--tb, \d+px\) \+ (\d+)px\)/, 'the column starts under the top bar'), line)
  assert.match(top, /\.tb-home \{[^}]*padding: 0 \d+px 0 var\(--pad\)/, 'the word is a card\'s padding from the edge')
  // and the right end mirrors it (12-10): a card's padding, less the user button's own padding on that side
  const youRight = px(top, /\.tb \.you \{[^}]*padding: 0 (\d+)px/, 'the user button\'s right padding')
  const barRight = px(top, /\.tb-r \{[^}]*padding-right: calc\(var\(--pad\) - (\d+)px\)/, 'the bar\'s right padding')
  assert.ok(barRight >= youRight && barRight - youRight <= 4, 'the chevron is as far from the right edge as the word from the left')

  // the boot frame, on a computer
  assert.equal(px(html, /\.boot-top \{[^}]*height: (\d+)px/, 'the boot top bar'), tb)
  assert.equal(px(html, /\.boot-top \{[^}]*padding-left: (\d+)px/, 'the boot word\'s place'), pad)
  assert.equal(px(html, /\.boot-word svg \{ display: block; width: (\d+)px/, 'the boot word'), px(top, /\.tb-word svg \{ display: block; width: (\d+)px/, 'the word'))
  assert.equal(px(html, /\.boot-side \{[^}]*top: (\d+)px/, 'the boot column\'s top'), tb + line)
  assert.equal(px(html, /\.boot-side \{[^}]*width: (\d+)px/, 'the boot column\'s width'), width)
  assert.equal(px(html, /\.boot-page \{[^}]*margin-left: (\d+)px/, 'the boot page\'s left'), width)
  assert.equal(px(html, /\.boot-page \{[^}]*padding-top: (\d+)px/, 'the boot page\'s top'), tb + line)
  // a page's own bar only where it has one (12-03): none over the cards of the others
  assert.match(html, /\.boot-page \{[^}]*grid-template: minmax\(0, 1fr\) \//, 'no bar row on a page without one')
  // its row and the room above it (12-07, --head-top: its words a card's padding under the top bar)
  assert.equal(px(html, /html\[data-bar\] \.boot-page \{[^}]*grid-template-rows: (\d+)px/, 'the boot page bar'), head + px(tokens, /--head-top: (\d+)px/, 'the room above a page\'s own bar'))
  // and on a phone: the word as wide as its bar's
  const phoneWord = [...html.matchAll(/\.boot-word svg \{[^}]*width: (\d+)px/g)].map((m) => Number(m[1]))[1]
  assert.equal(phoneWord, px(phone, /\.pbar-w :deep\(svg\) \{ display: block; width: (\d+)px/, 'the phone\'s word'))
})

const stat = Number(/\.stat \{[^}]*height: (\d+)px/.exec(read('src/frame/SystemNumbers.vue'))[1])

test('the sidebar hides its system numbers a row at a time, each only where it no longer fits', () => {
  const [, tile, of] = /--tile-h: clamp\((\d+)px, calc\(\(100dvh - var\(--side-fixed\)\) \/ (\d+)\)/.exec(side).map(Number)
  assert.equal(of, rows.wide)
  const row = stat
  // The last height where its rows of pages, as low as they go, do not fit, then one row of numbers less each time.
  const last = fixed + of * tile - 1
  const steps = [...side.matchAll(/@media \(max-height: (\d+)px\) \{ \.side-sys/g)].map((m) => Number(m[1]))
  assert.deepEqual(steps, [last, last - row, last - 2 * row])
})

test('the rail shows only whole numbers: each one more from the height it fits in', () => {
  const block = 2 * Number(/\.rail-sys :deep\(\.stats\) \{[^}]*padding: (\d+)px 0/.exec(side)[1])
  const steps = [...side.matchAll(/@container \(max-height: (\d+)px\) \{ \.rail-sys :deep\((\.stats|\.stat:nth-child\(n \+ (\d+)\))\)/g)]
    .map((m) => [Number(m[1]), m[3] ? Number(m[3]) : 1])
  assert.deepEqual(steps, [1, 2, 3, 4, 5, 6].map((n) => [block + n * stat - 1, n]))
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

test('every grey is R = G = B: only yellow is a colour', () => {
  const coloured = new Set(['--yellow'])
  const grey = (text, where) => {
    for (const [c] of text.matchAll(/#[0-9a-f]{6}\b/gi)) assert.ok(c.slice(1, 3) === c.slice(3, 5) && c.slice(3, 5) === c.slice(5, 7), `${where}: ${c}`)
    for (const [c, r, g, b] of text.matchAll(/rgba?\(\s*(\d+)[\s,]+(\d+)[\s,]+(\d+)/g)) assert.ok(r === g && g === b, `${where}: ${c})`)
  }
  for (const [theme, all] of Object.entries(themes)) for (const [k, v] of Object.entries(all)) if (!coloured.has(k)) grey(v, `${theme} ${k}`)
  // the boot frame's one colour (12-10): the duck's bill, each look's own --yellow, and no other
  const yellows = new Set(Object.values(themes).map((t) => t['--yellow']?.toLowerCase()).filter(Boolean))
  grey(html.replace(/#[0-9a-f]{6}\b/gi, (c) => (yellows.has(c.toLowerCase()) ? '#000000' : c)), 'index.html')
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
    // The frame's words (the top bar, the column, a phone's bars) on its greys and on a
    // tile the pointer is on, and never fainter than the page's: the site's inks (12-03)
    // ... and on the square under each page's icon in the column (trial 12-07)
    for (const ink of ['--bar-ink2', '--bar-ink3']) for (const on of ['--side', '--tile', '--tile-hover', '--square']) reads(ink, on)
    for (const [bar, page] of [['--bar-ink2', '--ink2'], ['--bar-ink3', '--ink3']]) assert.ok(contrast(t[bar], t['--side']) >= contrast(t[page], t['--side']), `${theme}: ${bar} is fainter than ${page}`)
    // On what is picked, labels take the second ink (parts.css).
    for (const ink of ['--ink', '--ink2']) for (const on of ['--tile-on', '--row-on', '--sel']) reads(ink, on)
    // A row the pointer is on, wherever it is.
    for (const under of ['--bg', '--side', '--card']) {
      const row = on(t['--hover'], t[under])
      for (const ink of ['--ink', '--ink2', '--ink3']) assert.ok(contrast(t[ink], row) >= 4.5, `${theme}: ${ink} on a hovered row on ${under} is ${contrast(t[ink], row).toFixed(2)}:1`)
    }
    // The page's own labels and second line stand on it alone, and on a row the pointer is on.
    for (const on_ of [t['--bg'], on(t['--hover'], t['--bg'])]) assert.ok(contrast(t['--page-ink3'], on_) >= 4.5, `${theme}: --page-ink3 on ${on_} is ${contrast(t['--page-ink3'], on_).toFixed(2)}:1`)
    assert.ok(contrast(t['--page-series2'], t['--bg']) >= 3, `${theme}: --page-series2 is ${contrast(t['--page-series2'], t['--bg']).toFixed(2)}:1`)
    // yellow is a mark too (a ring, a dot, the bar of the page you are on)
    for (const mark of ['--yellow', '--series2']) for (const on of ['--bg', '--side', '--card']) assert.ok(contrast(t[mark], t[on]) >= 3, `${theme}: ${mark} on ${on} is ${contrast(t[mark], t[on]).toFixed(2)}:1`)
  }
})

test('what has a tone of its own on the page keeps its labels: the page\'s are too faint there', () => {
  const kept = /\.page :is\(([^)]+)\) \{ --ink3: var\(--label\); \}/.exec(read('src/frame/AppFrame.vue'))[1].split(', ').flatMap((s) => s.slice(1).split('.'))
  // These are never on the page: they open over it (a Teleport to the body), or are the frame's own.
  const over = /^(dlg|menu|toast|search|ch-find|ch$|rt-list|tile|stats?|acts|you|rail|side|side-pages|pmenu|pbar|ptabs|boot|mi|wp-i|find)/
  // On a picked row or choice, labels take the second ink (parts.css).
  const missing = files('src').flatMap((f) => {
    const css = (f.endsWith('.css') ? read(f) : [...read(f).matchAll(/<style[^>]*>([\s\S]*?)<\/style>/g)].map((m) => m[1]).join('\n')).replace(/\/\*[\s\S]*?\*\//g, '')
    return [...css.matchAll(/([^{};]+)\{([^{}]*background: ?var\(--(?:ctl2?|tip)\)[^{}]*)\}/g)]
      .map((m) => [...m[1].matchAll(/\.([A-Za-z][\w-]*)/g)].map((c) => c[1]))
      .filter((c) => c.length && !c.some((x) => kept.includes(x)) && !c.some((x) => over.test(x)))
      .map((c) => `${f}: .${c.join('.')}`)
  })
  assert.deepEqual(missing, [])
  assert.ok(kept.includes('field') && kept.includes('tip'), 'the list is read')
})

test('the boot frame has the duck and the word the bars show: its drawing is a copy of the file the brand script writes', () => {
  const drawing = (svg) => [/viewBox="([^"]+)"/.exec(svg)?.[1], ...[...svg.matchAll(/ d="([^"]+)"/g)].map((m) => m[1])]
  const word = drawing(read('src/assets/queenmq-lockup.svg'))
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
