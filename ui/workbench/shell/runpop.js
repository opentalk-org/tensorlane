// The launcher: what to run and how, in one popover under the Run capsule or History's buttons. A click or Enter on a
// row opens its Run Plan (views/changes/plan.js), where it starts. `runItems` are the same for the Explorer and the
// Lineage cards.
import { h, icon, mount } from '../lib/h.js'
import { state, set, on } from '../lib/store.js'
import { compact } from '../lib/format.js'
import { fileIcon } from '../lib/fileicons.js'
import { tableSymbol } from '../lib/symbols.js'
import { model } from '../graph/model.js'
import { atHead, watched } from '../launch.js'
import { openRunPlan } from '../views/changes/plan.js'
import { exclusive } from './popover.js'
import { canRun, RUN_KEYS, runHead, stopContinuous, tryBlocker } from './runactions.js'
import { defaultTarget, isPreset, isTable, targetName, targets } from './runtarget.js'

/** The menu items that run `target`: none for what cannot run, and only its plan at an earlier version, which asks for a new branch. */
export function runItems(target, label = targetName(target)) {
  const data = state.data, all = canRun() ? Object.values(targets(data)).flat() : []
  if (!all.includes(target)) return []
  // The page may show another branch by the time an item is pressed.
  const here = act => () => { if (canRun() && state.branch === data.branch) act() }
  const blocked = tryBlocker(target, data)
  return [
    { label: `Plan & Run ${label}`, icon: 'diff', title: 'See what it computes and why, then run it', run: here(() => openRunPlan(target)) },
    ...atHead(data) ? [
      { label: `Run ${label} now`, icon: 'play', title: `Run ${target} on ${data.branch} without looking at its plan`, run: here(() => runHead(target)) },
      ...isTable(target) ? [{ label: 'Try 50 rows', icon: 'flask', title: blocked ?? `Recompute the first rows into try/${data.branch}`, disabled: Boolean(blocked), run: here(() => openRunPlan(target, { mode: 'try' })) }] : [],
      { label: 'Watch', icon: 'refresh', title: watched() ? `Already watching ${watched().target}` : `Run on ${data.branch} whenever its inputs or code change`, disabled: Boolean(watched()), run: here(() => openRunPlan(target, { mode: 'watch' })) }] : []]
}

/** Each table's kind, for the icons of many targets: the model is laid out once. */
const kindsOf = (data, cards = model(data).cards) => new Map(cards.filter(c => c.type === 'table').map(c => [c.key, c.kind]))
/** What stands for `target` in the launcher, the capsule and a Run Plan. */
export const targetIcon = (target, data, kinds = isTable(target) ? kindsOf(data) : null) =>
  isPreset(target) ? icon('layers') : isTable(target) ? tableSymbol(kinds.get(target)) : fileIcon(target)

/** @type {{ el: HTMLElement, anchor: HTMLElement, redraw: () => void } | null} */
let open = null
const closeOthers = exclusive(() => closeRunPop())
export function closeRunPop(refocus = false) {
  if (!open) return
  const { el, anchor } = open
  open = null
  el.remove()
  anchor.setAttribute('aria-expanded', 'false')
  if (refocus) anchor.focus()
}

/** The capsule's button, in Pipeline, where the capsule is. An active run has its progress there instead. */
function capsule() {
  if (state.view !== 'run') set({ view: 'run' })
  return /** @type {HTMLElement | undefined} */ ([...document.querySelectorAll('#tabsbar :is(.run-pick, .run-progress)')].find(e => e.getClientRects().length))
}

/**
 * Open the launcher under `anchor`, else under the capsule, or close it when it is open there.
 * @param {{ anchor?: HTMLElement, target?: string | null, mode?: 'run' | 'watch' }} [options]
 */
export function openRunPop({ anchor = capsule(), target = defaultTarget(state.data), mode = 'run' } = {}) {
  const again = open?.anchor === anchor
  closeRunPop()
  closeOthers()
  if (again || !anchor || !target || !canRun()) return
  const { el, redraw } = content(state.data, target, atHead(state.data) ? mode : 'run')
  document.body.append(el)
  open = { el, anchor, redraw }
  redraw()
  anchor.setAttribute('aria-expanded', 'true')
  // The capsule is at the right edge, so the launcher grows to the left of it.
  const cap = anchor.closest('.run-cap'), r = (cap ?? anchor).getBoundingClientRect()
  el.style.left = Math.max(8, Math.min(innerWidth - el.offsetWidth - 8, cap ? r.right - el.offsetWidth : r.left)) + 'px'
  el.style.top = Math.max(8, Math.min(innerHeight - el.offsetHeight - 8, r.bottom + 6)) + 'px'
  el.querySelector('input').focus()
}

export const MODES = [['run', 'Run', 'Run once'], ['try', 'Try', 'Recompute the first rows into a branch of their own'], ['watch', 'Watch', 'Run whenever inputs or code change']]

/**
 * The rows, by section: what each one runs, what it is called and what is said beside it, for a stored table also its `size`.
 * @returns {{ kinds: Map<string, string>, groups: Array<{ title: string, options: Array<{ target: string, name: string, meta: string, size?: string | null }> }> }}
 */
export function sections(data) {
  const { presets, files, tables } = targets(data), inside = new Map()
  for (const name of tables) inside.set(name.split(':')[0], (inside.get(name.split(':')[0]) ?? 0) + 1)
  const { cards } = model(data), stored = new Map(cards.filter(c => c.type === 'table').map(c => [c.key, c.rows]))
  const sized = rows => rows == null ? null : `${compact(rows)} ${rows === 1 ? 'row' : 'rows'}`
  return { kinds: kindsOf(data, cards), groups: [
    { title: 'Presets', options: presets.map(target => ({ target, name: target, meta: 'tl.toml' })) },
    { title: 'Files', options: files.map(target => ({ target, name: target, meta: `${inside.get(target) ?? 0} ${inside.get(target) === 1 ? 'table' : 'tables'}` })) },
    { title: 'Tables', options: tables.map(target => ({ target, name: targetName(target), meta: target.split(':')[0], size: sized(stored.get(target)) })) }] }
}

function content(data, current, mode) {
  const head = atHead(data), { groups: all, kinds } = sections(data)
  // `wish` is the row the user was at. A mode that cannot run it lights another one until the next mode can.
  let wish = current, lit = current, shown = /** @type {Array<{ target: string, el: HTMLElement }>} */ ([])
  const blocked = target => mode === 'try' ? tryBlocker(target, data) : mode === 'watch' && watched() ? 'Already watching' : null

  const filter = h('input.run-filter', { name: 'filter', placeholder: 'Filter presets, files, tables…', 'aria-label': 'Filter presets, files, tables', spellcheck: 'false', autocomplete: 'off',
    role: 'combobox', 'aria-expanded': 'true', 'aria-controls': 'run-list', 'aria-autocomplete': 'list', onInput: () => drawList() })
  const list = h('div.run-list#run-list', { role: 'listbox', 'aria-label': 'What to run' })

  function start(target, how = mode) {
    if (!target || !canRun()) return
    closeRunPop(true)
    openRunPlan(target, { mode: how })
  }

  const plan = h('button.run-plan', { title: 'See what would recompute and why', onClick: () => start(lit, 'run') }, icon('diff'), 'Plan')
  /** Move the highlight. */
  function light(target) {
    lit = target
    for (const row of shown) row.el.classList.toggle('on', row.target === lit)
    const at = shown.find(row => row.target === lit)
    for (const row of shown) row.el.setAttribute('aria-selected', String(row === at))
    if (at) filter.setAttribute('aria-activedescendant', at.el.id)
    else filter.removeAttribute('aria-activedescendant')
    plan.disabled = !lit
    return at?.el
  }
  function drawList() {
    const q = filter.value.trim().toLowerCase()
    shown = []
    const groups = all.map(({ title, options }) => {
      const found = options.filter(o => o.target.toLowerCase().includes(q))
      return found.length > 0 && h('div', { role: 'group', 'aria-label': title }, h('div.run-head', { 'aria-hidden': 'true' }, title), found.map(option => row(option)))
    })
    mount(list, groups, shown.length === 0 && h('div.run-none', 'No match'))
    const free = shown.filter(row => !blocked(row.target))
    light(free.some(row => row.target === wish) ? wish : free[0]?.target ?? null)?.scrollIntoView({ block: 'nearest' })
  }
  function row({ target, name, meta, size = null }) {
    const why = blocked(target)
    const el = h('div.run-opt', { id: `run-opt-${shown.length}`, role: 'option', 'aria-disabled': why ? 'true' : null, 'data-target': target,
      title: why && mode === 'watch' ? `Already watching ${watched().target}` : target,
      onClick: () => { if (!why) start(target) }, onPointermove: () => { if (!why && lit !== target) light(wish = target) } },
    targetIcon(target, data, kinds), h('span.run-opt-name', name), target === current && icon('check', 'run-tick'), h('span.run-opt-meta', why && mode === 'try' ? why : meta), size && h('span.run-opt-size', size), icon('play', 'run-glyph'))
    shown.push({ target, el })
    return el
  }

  const foot = h('div.run-foot')
  function drawFoot() {
    const going = mode === 'watch' && watched()
    const row2 = going && [h('i.dot.running'), h('span.run-watching', { title: `${going.target}, debounce ${going.debounce_ms} ms` }, `Watching ${targetName(going.target)}`),
        h('button.run-start.stop', { onClick: () => { closeRunPop(true); stopContinuous() } }, icon('stop'), 'Stop')]
    mount(foot,
      h('div.run-foot-row', h('div.run-seg', { role: 'group', 'aria-label': 'How to run' }, MODES.filter(([id]) => head || id === 'run').map(([id, label, title]) =>
        h('button', { 'aria-pressed': String(mode === id), disabled: id === 'try' && !data.head, title: id === 'try' && !data.head ? 'Try needs a first run' : title,
          // The keyboard stays on the switch; after a click it is in the filter, where the arrows move through the rows.
          onClick: e => { mode = id; redraw(); (e.detail ? filter : foot.querySelector('.run-seg [aria-pressed=true]')).focus() } }, label))),
      h('span.grow'),
      plan),
      row2 && h('div.run-foot-row', row2))
  }
  const redraw = () => { drawList(); drawFoot() }

  function key(e) {
    if (e.key === 'Escape') { e.preventDefault(); e.stopPropagation(); return closeRunPop(true) }
    if (!e.ctrlKey && !e.metaKey && !e.altKey) e.stopPropagation()   // the page's own single-key shortcuts wait
    const input = e.target.tagName === 'INPUT'
    if (e.key === 'Enter' && input) { e.preventDefault(); if (!e.repeat && !e.isComposing && lit) start(lit) }
    else if (e.target === filter && (e.key === 'ArrowDown' || e.key === 'ArrowUp')) {
      e.preventDefault()
      const free = shown.filter(row => !blocked(row.target)), at = free.findIndex(row => row.target === lit)
      const next = free[(at + (e.key === 'ArrowDown' ? 1 : -1) + free.length) % free.length]
      if (next) light(wish = next.target)?.scrollIntoView({ block: 'nearest' })
    }
  }
  const el = h('div.run-pop.float', { role: 'dialog', 'aria-label': 'Run', onKeydown: key,
    // A press beside the fields leaves the focus in the filter, so the keys keep working.
    onMousedown: e => { if (!e.target.closest('input, label, button')) e.preventDefault() } },
  h('div.run-find', icon('search'), filter, h('kbd', { title: 'Plans the shown target from anywhere, then runs it' }, RUN_KEYS)), list, foot)
  return { el, redraw }
}

// A press on the launcher's own button is left to its click, which closes it.
addEventListener('pointerdown', e => {
  const at = /** @type {Node} */ (e.target)
  if (open && !open.el.contains(at) && !(e.button === 0 && open.anchor.contains(at))) closeRunPop()
}, true)
addEventListener('keydown', e => { if (open && e.key === 'Escape') { e.preventDefault(); closeRunPop(true) } })
addEventListener('blur', () => closeRunPop())
addEventListener('resize', () => closeRunPop())
on(['branch', 'commit', 'view', 'tab'], () => closeRunPop())
on(['data'], () => { if (open && (!canRun() || !open.anchor.isConnected)) closeRunPop() })
on(['continuous'], () => open?.redraw())
