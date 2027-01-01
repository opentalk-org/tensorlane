// Menus: `menu` under its button, `contextMenu` at the pointer. One is open at a time.
// Items: {label, run(event), icon?, check?, keep?, hint?, title?, danger?, disabled?}; `keep` leaves it open and
// `icon` is a name (lib/h.js) or an element.
// A string item other than '-' is a section heading.
import { h, icon, mount } from '../lib/h.js'
import { exclusive } from './popover.js'

let current = null, owner = null   // the open menu and the button it belongs to, if any
let back = null                    // names the element that gets the focus back
export function closeMenu() { current?.remove(); current = owner = back = null }
const closeOthers = exclusive(closeMenu)

/** Close the menu and return the focus, unless something else has taken it. */
function dismiss() {
  const to = current?.contains(document.activeElement) ? back() : null
  closeMenu()
  to?.focus()
}

/** The highlight is the focus: the pointer moves it, and so do the arrows, Home and End. */
function menuKey(e) {
  if (e.ctrlKey || e.metaKey || e.altKey) return
  e.stopPropagation()   // the page's own single-key shortcuts wait
  const all = [...current.querySelectorAll('button:enabled')], at = all.indexOf(document.activeElement)
  const to = { ArrowDown: (at + 1) % all.length, ArrowUp: (at <= 0 ? all.length : at) - 1, Home: 0, End: all.length - 1 }[e.key]
  if (to != null) all[to]?.focus()
  else if (e.key === 'Escape') dismiss()
  else if (e.key === 'Tab') return dismiss()   // the browser moves on from the returned focus
  else return
  e.preventDefault()
}

/** Show `items`. `place(width, height)` answers the wanted corner. */
function open(items, place) {
  closeOthers()
  const icons = items.some(item => item.icon)   // the labels line up
  const el = h('div.menu.float', {
    role: 'menu', onKeydown: menuKey, onContextmenu: e => e.preventDefault(),
    // A press beside the items keeps the focus; one on the menu's own scrollbar scrolls.
    onMousedown: e => { if (e.target !== el || (e.offsetX < el.clientWidth && e.offsetY < el.clientHeight)) e.preventDefault() },
    onPointermove: e => /** @type {HTMLElement | null} */ (e.target.closest('button:enabled'))?.focus(),
  }, items.map(item => item === '-' ? h('hr') : typeof item === 'string' ? h('div.menu-head', item) : h('button', {
    title: item.title, class: item.danger ? 'danger' : null, disabled: item.disabled,
    role: item.check == null ? 'menuitem' : 'menuitemcheckbox', 'aria-checked': item.check == null ? null : String(item.check),
    onClick: e => {
      item.run(e)
      if (current !== el) return   // it closed this menu or opened another
      if (!item.keep) return dismiss()
      if (item.check == null) return
      item.check = !item.check
      e.currentTarget.setAttribute('aria-checked', String(item.check))
      mount(e.currentTarget.querySelector('.check'), item.check ? icon('check') : null)
    },
  }, item.check != null && h('span.check', item.check ? icon('check') : null),
  icons && h('span.menu-icon', typeof item.icon === 'string' ? icon(item.icon) : item.icon), h('span.grow', item.label), item.hint && h('span.faint', item.hint))))
  document.body.append(el)
  const w = el.offsetWidth, ht = el.offsetHeight, [x, y] = place(w, ht)
  el.style.left = Math.max(8, Math.min(innerWidth - w - 8, x)) + 'px'
  el.style.top = Math.max(8, Math.min(innerHeight - ht - 8, y)) + 'px'
  current = el
  el.querySelector('button:enabled')?.focus()
}

export function menu(anchor, items) {
  const again = current && owner === anchor
  closeMenu()
  if (again) return   // a second press on the button closes its menu
  owner = anchor
  back = () => anchor
  const r = anchor.getBoundingClientRect()
  open(items, (w, ht) => [r.right - w, r.bottom + 4 + ht > innerHeight ? r.top - ht - 4 : r.bottom + 4])
}

/**
 * Show `items` at a point, to its left or above it where there is no room.
 * `returnFocusTo` is asked on closing, since the page may have drawn the element again.
 * @param {number} x @param {number} y @param {any[]} items @param {() => HTMLElement | null} [returnFocusTo]
 */
export function contextMenu(x, y, items, returnFocusTo = () => null) {
  closeMenu()
  back = returnFocusTo
  open(items, (w, ht) => [x + w + 8 > innerWidth ? x - w : x, y + ht + 8 > innerHeight ? y - ht : y])
}

/** Close on a press elsewhere. A main-button press on the menu's own button is left to its click, which closes it. */
function outside(e) {
  const toggles = e.type === 'pointerdown' && e.button === 0 && owner?.contains(e.target)
  if (current && !current.contains(e.target) && !toggles) closeMenu()
}
addEventListener('pointerdown', outside, true)
addEventListener('contextmenu', outside, true)
addEventListener('keydown', e => {
  if (!current || e.key !== 'Escape') return
  e.preventDefault()
  dismiss()
})
addEventListener('blur', closeMenu)
addEventListener('resize', closeMenu)
