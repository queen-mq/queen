// Copy, and say so. Over plain http the clipboard API is not there (a broker
// on a private address, no TLS), so the old way stands in for it.
import { toast } from '@/console/toasts'

export async function copyText(text, what = 'Copied') {
  let ok = false
  try {
    if (navigator.clipboard && window.isSecureContext) { await navigator.clipboard.writeText(text); ok = true }
  } catch { /* the old way */ }
  if (!ok) {
    const area = document.createElement('textarea')
    area.value = text
    area.setAttribute('readonly', '')
    area.style.cssText = 'position:fixed;inset:0 auto auto 0;opacity:0'
    // inside an open dialog, or the page behind it could not take the focus
    ;(document.querySelector('dialog[open]') || document.body).appendChild(area)
    const back = document.activeElement
    area.select()
    try { ok = document.execCommand('copy') } catch { ok = false }
    area.remove()
    back?.focus?.({ preventScroll: true })
  }
  if (ok) toast(what)
  else toast('Could not copy', 'This browser does not let the page write to the clipboard.', 'red')
  return ok
}
