import { createApp } from 'vue'

import './styles/fonts.css'
import './styles/tokens.css'
import './styles/base.css'
import './styles/parts.css'
import './styles/forms.css'
// The theme index.html painted becomes the one the app can change.
import './console/useLook'
import App from './App.vue'
import router, { loadPages } from './router'
import { ensureIdentity } from './stores/identity'
import { notifyError } from './stores/ui'

// The frame index.html painted, kept to show while the app starts.
const root = document.getElementById('app')
const app = createApp(App, { boot: root.innerHTML })

// What neither the HTTP client nor a page caught. A part that fails to draw
// must not look as if nothing happened.
app.config.errorHandler = (err, _instance, info) => {
  console.error('[vue]', info, err)
  notifyError(err?.message || String(err), 'Something on this page failed')
}
window.addEventListener('unhandledrejection', (event) => {
  const reason = event.reason
  // A request that was called off (a page left, another cluster) is no failure.
  if (reason?.name === 'AbortError' || reason?.name === 'CanceledError' || reason?.code === 'ERR_CANCELED') return
  console.error('[unhandled]', reason)
  notifyError(reason?.message || String(reason), 'Something failed')
})

// Ask who this is before the first page is picked; the router waits for the
// same answer.
ensureIdentity().catch(() => { /* App.vue says so */ })

app.use(router)
app.mount(root)

// Once the first page is up, fetch the others' code, so going to one is
// instant and needs no loading state of its own.
router.isReady().then(() => {
  const later = window.requestIdleCallback || ((f) => setTimeout(f, 1500))
  later(() => loadPages())
})
