// Toasts report the outcome of an action. Load errors render in their view.
import { h, icon } from '../lib/h.js'

export function toast(message, kind = 'info', ms = kind === 'error' ? 9000 : 4500) {
  const host = document.getElementById('toasts')
  const el = h('div.toast.float', { class: kind, role: kind === 'error' ? 'alert' : 'status' },
    icon(kind === 'error' ? 'alert' : 'check'), h('span.grow', message),
    h('button.btn.icon', { title: 'Dismiss', onClick: () => el.remove() }, icon('x')))
  host.append(el)
  setTimeout(() => el.remove(), ms)
}
