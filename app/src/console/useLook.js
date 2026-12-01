// The theme (dark, soft, light, or the system's), remembered in this browser.
//
// The same rule runs twice more, and the three must agree:
//   index.html          before the first paint, so no frame is the wrong colour
//   proxy/src/oauth.rs  the sign-in page (SIGN_IN_THEME), which reads the same
//                       key, so signing out of a light console lands on a
//                       light page
// test/theme.test.js runs index.html's copy against this one.
import { computed, ref, watch } from 'vue'

const KEY = 'queen-console-look'
const THEMES = ['dark', 'soft', 'light', 'system']

/**
 * What a browser picked: its saved look, else light when the console before
 * 2026-10-31 was told to be light (its `queen-theme`), else soft.
 */
export function pickOf(look, before) {
  return THEMES.includes(look?.theme) ? look.theme : (before === 'light' ? 'light' : 'soft')
}
/** The theme drawn: the pick, or what the system asks for (dark unless it says light). */
export function themeOf(pick, systemLight) {
  return pick === 'system' ? (systemLight ? 'light' : 'dark') : pick
}

// The address bar of a phone takes the tone of the console's own bar.
export const BAR = { dark: '#1f1f1f', soft: '#2b2b2b', light: '#ececec' }

function readLook() {
  try { return JSON.parse(localStorage.getItem(KEY) || '{}') || {} } catch { return {} }
}
function readBefore() {
  try { return localStorage.getItem('queen-theme') } catch { return null }
}

export const themePick = ref(pickOf(readLook(), readBefore()))

const media = typeof matchMedia === 'function' ? matchMedia('(prefers-color-scheme: light)') : null
const systemLight = ref(media?.matches === true)
media?.addEventListener?.('change', (e) => { systemLight.value = e.matches })

export const theme = computed(() => themeOf(themePick.value, systemLight.value))

export function setTheme(pick) {
  if (!THEMES.includes(pick)) return
  themePick.value = pick
  // Only the theme changes: whatever else the saved look holds stays.
  try { localStorage.setItem(KEY, JSON.stringify({ ...readLook(), theme: pick })) } catch { /* a private window: kept until it closes */ }
}

export const THEME_OPTIONS = [
  { value: 'dark', label: 'Dark', icon: 'moon' },
  { value: 'soft', label: 'Soft', icon: 'soft' },
  { value: 'light', label: 'Light', icon: 'sun' },
  { value: 'system', label: 'System', icon: 'system' },
]

if (typeof document !== 'undefined') {
  watch(theme, (t) => {
    const root = document.documentElement
    root.dataset.theme = t
    root.style.colorScheme = t === 'light' ? 'light' : 'dark'
    document.querySelector?.('meta[name="theme-color"]')?.setAttribute('content', BAR[t])
  }, { immediate: true, flush: 'sync' })
}

// Another tab picked a theme: follow it.
if (typeof window !== 'undefined') {
  window.addEventListener?.('storage', (e) => {
    if (e.key === KEY || e.key === null) themePick.value = pickOf(readLook(), readBefore())
  })
}
