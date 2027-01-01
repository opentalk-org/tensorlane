// What a Run Plan is of: the project's presets, files and tables, above its file list. The rows are the Run
// launcher's (shell/runpop.js); a click plans another one in place.
import { h, icon, mount } from '../../lib/h.js'
import { count } from '../../lib/format.js'
import { sections, targetIcon } from '../../shell/runpop.js'
import { isTable } from '../../shell/runtarget.js'

/** The picker, made once so that its filter keeps the keyboard. `pick(target)` is called for another target. */
export function targetPicker(pick) {
  let data = null, current = null, listed = null, opened = null   // opened: the user's own choice for Tables
  const filter = h('input.run-filter', { name: 'plan-filter', placeholder: 'Filter presets, files, tables…', 'aria-label': 'Filter presets, files, tables', spellcheck: 'false', autocomplete: 'off',
    onInput: () => draw(), onKeydown: e => {
      if (e.key === 'Escape' && filter.value) { e.stopPropagation(); filter.value = ''; draw() }
      else if (e.key === 'Enter' && filter.value && !e.shiftKey && !e.isComposing) list.querySelector('.plan-target')?.click()
      else if (e.key === 'ArrowDown') { e.preventDefault(); /** @type {HTMLElement | null} */ (list.querySelector('.plan-target'))?.focus() }
    } })
  const list = h('div.plan-targets', { onKeydown: e => {
    const all = /** @type {HTMLElement[]} */ ([...list.querySelectorAll('button:enabled')]), at = all.indexOf(e.target)
    if (e.key !== 'ArrowDown' && e.key !== 'ArrowUp' || at < 0) return
    e.preventDefault();
    (all[at + (e.key === 'ArrowDown' ? 1 : -1)] ?? filter).focus()
  } })

  const row = ({ target, name, meta, size }) => h('button.chg-item.plan-target', { title: target, 'aria-current': target === current ? 'true' : null, dataset: { target },
    onClick: () => { if (target !== current) pick(target) } },
  targetIcon(target, data, listed.kinds), h('span.name', name), h('span.grow'), target === current ? icon('check', 'plan-tick') : [h('span.plan-meta', meta), size && h('span.plan-size', size)])

  function draw() {
    const held = list.contains(document.activeElement) ? /** @type {HTMLElement} */ (document.activeElement).dataset.target ?? '' : null
    const q = filter.value.trim().toLowerCase()
    const groups = listed.groups.map(({ title, options }) => {
      const found = options.filter(o => o.target.toLowerCase().includes(q))
      if (!found.length) return null
      if (title !== 'Tables') return [h('div.chg-sec', title), found.map(row)]
      // There may be many: closed until one of them is meant, so what changed stays in view.
      const open = Boolean(q) || (opened ?? isTable(current))
      return [h('button.chg-sec.plan-more', { 'aria-expanded': String(open), dataset: { target: '' }, disabled: Boolean(q), onClick: () => { opened = !open; draw() } },
        icon(open ? 'down' : 'chevron', 'small'), title, h('span.chg-count', count(found.length))), open && found.map(row)]
    })
    mount(list, groups.some(Boolean) ? groups : h('div.chg-none', 'No match'))
    if (held != null) /** @type {HTMLElement | null} */ (list.querySelector(`[data-target="${CSS.escape(held)}"]`))?.focus({ preventScroll: true })
  }

  const el = h('div.plan-pick', h('div.run-find', icon('search'), filter), list)
  return { el, update(next, target) {
    // A live run answers with new marks for the same program, whose files stay the same.
    const other = next.files !== data?.files, moved = target !== current
    if (!other && !moved) return
    data = next
    if (other) listed = sections(next)
    if (moved && isTable(target)) opened = true
    current = target
    draw()
    if (moved) list.querySelector('[aria-current]')?.scrollIntoView({ block: 'nearest' })
  } }
}
