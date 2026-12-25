// Modal dialog: one at a time, Esc or the close button dismisses it.
import { h, icon } from '../lib/h.js'

/** Open a titled dialog with `body` nodes; returns the element and its `close`. */
export function dialog(title, ...body) {
  /** @type {HTMLDialogElement | null} */ (document.querySelector('dialog.modal'))?.close()
  const el = h('dialog.modal#dialog', { onClose: () => el.remove() },
    h('header.dhead', h('strong', title), h('span.grow'),
      h('button.btn.icon#dismiss', { title: 'Close', onClick: () => el.close() }, icon('x'))),
    h('div.dbody', body))
  el.addEventListener('pointerdown', e => { if (e.target === el) el.close() })
  document.body.append(el)
  el.showModal()
  return { el, close: () => el.close() }
}
