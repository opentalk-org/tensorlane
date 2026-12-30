// A filterable popover list under an anchor, in the project picker's style:
// type to filter, ↑↓ to move, Enter to choose, Esc or a click outside to close.
import { h, mount } from '../lib/h.js'
import { exclusive } from './popover.js'

let popover = null
export function closePicker() { popover?.remove(); popover = null }
const closeOthers = exclusive(closePicker)

/**
 * Open a picker under `anchor`. `items` are shown by `row(item, active)`
 * (a DOM node) and matched against `text(item)`; `choose(item)` runs on pick.
 * `active` is the initially highlighted item; `foot` a short line below,
 * `extra` an optional node beside it (such as a link).
 */
export function picker(anchor, { items, text, row, choose, active = null, placeholder, foot = null, extra = null }) {
  if (popover) return closePicker()
  closeOthers()
  const filter = h('input.field.proj-filter', { placeholder, 'aria-label': placeholder, spellcheck: false })
  const list = h('div.proj-list', { role: 'listbox' })
  popover = h('div.float.proj-pop', filter, list, (foot || extra) && h('div.proj-foot-row', h('div.proj-foot.faint', foot), extra))
  document.body.append(popover)
  const r = anchor.getBoundingClientRect()
  popover.style.left = Math.max(8, Math.min(innerWidth - popover.offsetWidth - 8, r.left)) + 'px'
  popover.style.top = r.bottom + 4 + 'px'
  filter.focus()

  let shown = [], at = Math.max(0, items.indexOf(active))
  const pick = item => {
    if (list.children[shown.indexOf(item)]?.classList.contains('blocked')) return
    closePicker()
    choose(item)
  }
  const render = () => {
    const q = filter.value.trim().toLowerCase()
    shown = items.filter(i => text(i).toLowerCase().includes(q))
    at = Math.min(at, Math.max(0, shown.length - 1))
    mount(list, shown.length
      ? shown.map((item, i) => {
        const el = row(item, i === at)
        el.classList.add('proj-row')
        el.classList.toggle('active', i === at)
        el.setAttribute('role', 'option')
        el.onmouseenter = () => {
          if (el.classList.contains('blocked') || i === at) return
          list.children[at]?.classList.remove('active')
          at = i
          el.classList.add('active')
        }
        el.onclick = () => pick(item)
        return el
      })
      : h('div.proj-none.faint', 'No match'))
    list.querySelector('.active')?.scrollIntoView({ block: 'nearest' })
  }
  filter.addEventListener('input', () => { at = 0; render() })
  filter.addEventListener('keydown', e => {
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
      e.preventDefault()
      at = (at + (e.key === 'ArrowDown' ? 1 : -1) + shown.length) % Math.max(1, shown.length)
      render()
    } else if (e.key === 'Enter' && shown[at]) pick(shown[at])
    else if (e.key === 'Escape') { closePicker(); anchor.focus() }
  })
  render()
}

addEventListener('pointerdown', e => {
  if (popover && !popover.contains(e.target) && !e.target.closest?.('[aria-haspopup]')) closePicker()
}, true)
