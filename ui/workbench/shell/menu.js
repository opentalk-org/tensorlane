// Anchored menu. Items: {label, run(event), check?, keep?, hint?, title?, danger?}; `keep` leaves it open.
// A string item other than '-' is a section heading.
import { h, icon } from '../lib/h.js'

let current = null, owner = null   // the open menu and the button it belongs to
export function closeMenu() { current?.remove(); current = null }

export function menu(anchor, items) {
  const again = current && owner === anchor
  closeMenu()
  if (again) return   // a second press on the button closes its menu
  owner = anchor
  const el = h('div.menu.float', { role: 'menu' }, items.map(item => item === '-' ? h('hr') : typeof item === 'string' ? h('div.menu-head', item) : h('button', {
    title: item.title, class: item.danger ? 'danger' : null,
    role: item.check == null ? 'menuitem' : 'menuitemcheckbox', 'aria-checked': item.check == null ? null : String(item.check),
    onClick: e => {
      item.run(e)
      if (item.keep) { item.check = !item.check; closeMenu(); menu(anchor, items) } else closeMenu()
    },
  }, item.check != null && h('span.check', item.check ? icon('check') : null), h('span.grow', item.label), item.hint && h('span.faint', item.hint))))
  document.body.append(el)
  const r = anchor.getBoundingClientRect()
  const w = el.offsetWidth, ht = el.offsetHeight
  el.style.left = Math.max(8, Math.min(innerWidth - w - 8, r.right - w)) + 'px'
  el.style.top = (r.bottom + 4 + ht > innerHeight ? Math.max(8, r.top - ht - 4) : r.bottom + 4) + 'px'
  el.style.maxHeight = innerHeight - 16 + 'px'
  el.style.overflow = 'auto'
  current = el
  el.querySelector('button')?.focus()
}
addEventListener('pointerdown', e => { if (current && !current.contains(e.target) && !owner.contains(e.target)) closeMenu() }, true)
addEventListener('keydown', e => { if (e.key === 'Escape') closeMenu() })
