// The one run picker: a compact commit graph under its button. The run header
// opens the picked run and offers each row's Changes; Compare picks its
// revisions here. Type to filter, ↑↓ to move, Enter to choose, Esc to close.
import { h, icon, mount } from '../../lib/h.js'
import { state, set } from '../../lib/store.js'
import { short, ago } from '../../lib/format.js'
import { rows, status, subscribe, openRun, shownRow } from './commits.js'
import { load } from '../../host.js'
import { commitChanges } from '../changes/page.js'
import { lanesSvg, statusOf } from './graph.js'
import { exclusive } from '../../shell/popover.js'

let open = null   // the open picker: {anchor, close}
const closeOthers = exclusive(() => open?.close())

/**
 * @param {HTMLElement} anchor
 * @param {{ branches?: boolean, pick?: (run: any) => void, items?: () => any[], current?: string | null }} [options]
 *   `items` are the offered revisions, `current` the marked one.
 */
export function switcher(anchor, { pick = openRun, items = rows, current = shownRow(state.data), branches = false } = {}) {
  // A second press on its button closes the picker; a render may have replaced the button since.
  const ours = el => el === anchor || Boolean(anchor.id && el?.id === anchor.id)
  if (open) {
    const again = ours(open.anchor)
    open.close()
    if (again) return
  }
  closeOthers()
  const input = h('input.search', { placeholder: 'Find a run…', spellcheck: 'false' })
  const list = h('div.rs-list', { role: 'listbox' }), names = h('div.rs-branches')
  let shown = [], at = Math.max(0, items().findIndex(c => c.commit === current))
  const r = anchor.getBoundingClientRect()
  const pop = h('div.run-switch.float', { style: { top: r.bottom + 4 + 'px' } },
    h('div.tphead', input), branches && names, list,
    h('button.rs-all', { onClick: () => { close(); set({ view: 'history' }) } }, 'Open full history'))
  const query = () => input.value.trim().toLowerCase()
  const matches = c => !query() || [c.title, c.git_sha, c.branch, c.commit].some(x => x?.toLowerCase().includes(query()))
  function render() {
    const q = query()
    shown = items().filter(matches).slice(0, 60)
    at = Math.min(at, Math.max(0, shown.length - 1))
    const all = (state.data?.branches || []).map(b => typeof b === 'string' ? { name: b } : b).filter(b => !q || b.name.toLowerCase().includes(q))
    if (branches) mount(names, all.map(b => h('button.rs-item.rs-branch', { class: b.name === state.branch ? 'current' : '', title: `Go to the latest run of ${b.name}`,
      onClick: () => { close(); if (b.name !== state.branch || state.commit) { set({ branch: b.name, commit: null, ...(b.name !== state.branch ? { data: null, sel: {} } : {}) }); load() } } },
    icon('branch'), h('span.rs-title', b.name), b.updated_at && h('span.faint', ago(b.updated_at)))))
    if (status().failed) return mount(list, h('div.empty.err', status().failed.message))
    mount(list, shown.length ? shown.map((c, i) => h('div.rs-item', { role: 'option', 'aria-selected': String(i === at),
      class: [c.commit === current && 'current', i === at && 'on'].filter(Boolean).join(' '), title: c.git_sha ? 'Commit ' + short(c.git_sha) : null, onClick: () => choose(c) },
      !c.lanes ? h('span.rs-lane') : q ? h('i.dot.' + statusOf(c)) : lanesSvg(c.lanes, statusOf(c), 30),
      h('span.rs-title', c.title), c.heads?.map(b => h('span.ref-pill', b)),
      c.created_at && h('span.faint', ago(c.created_at)),
      pick === openRun && !c.active && h('button.lens-link.rs-chg', { title: c.local ? 'Local changes against the head' : 'Files this run changed and what it recomputed',
        onClick: e => { e.stopPropagation(); close(); commitChanges(c) } }, 'Changes'))) : h('div.empty', 'No match'))
    list.querySelector('.on')?.scrollIntoView({ block: 'nearest' })
  }
  const choose = c => { close(); pick(c) }
  // Runs and Local changes can arrive while the list is open; the marked row stays marked.
  const off = subscribe(() => {
    const on = shown[at]?.commit
    at = Math.max(0, items().filter(matches).findIndex(c => c.commit === on))
    render()
  })
  open = { anchor, close }
  function close() { open = null; off(); pop.remove(); removeEventListener('pointerdown', outside, true) }
  const outside = e => { if (!pop.contains(e.target) && !ours(e.target.closest?.('button'))) close() }
  input.addEventListener('input', () => { at = 0; render() })
  input.addEventListener('keydown', e => {
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
      e.preventDefault()
      at = Math.min(shown.length - 1, Math.max(0, at + (e.key === 'ArrowDown' ? 1 : -1)))
      render()
    } else if (e.key === 'Enter' && shown[at]) choose(shown[at])
    else if (e.key === 'Escape') { close(); anchor.focus() }
  })
  addEventListener('pointerdown', outside, true)
  document.body.append(pop)
  pop.style.left = Math.max(8, Math.min(innerWidth - pop.offsetWidth - 8, r.left)) + 'px'
  render()
  input.focus()
}
