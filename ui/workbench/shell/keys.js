// Global shortcuts and the frame's shared actions (`data-action` buttons).
// View-specific keys live in their views.
import { rows, openRun, shownRow } from '../views/runs/commits.js'
import { state, set, go, layout, toggleSide } from '../lib/store.js'
import { palette } from './palette.js'

const actions = {
  palette: () => palette(),
}
const VIEW_KEYS = { 1: 'run', 2: 'history', 4: 'fleet', 5: 'storage' }
const typing = e => e.target.closest?.('input, textarea, select, [contenteditable]')

export function keys() {
  document.addEventListener('click', e => {
    const el = /** @type {HTMLElement | null} */ (/** @type {Element | null} */ (e.target)?.closest?.('[data-action]'))
    if (el && actions[el.dataset.action]) actions[el.dataset.action](el)
  })
  addEventListener('keydown', e => {
    const mod = e.metaKey || e.ctrlKey
    if (!mod && !e.altKey && !typing(e)) {
      if (VIEW_KEYS[e.key]) return set({ view: VIEW_KEYS[e.key] })
      if (e.key === '6') return go.tab('apps')
      if (e.key === '3') { e.preventDefault(); return go.sql() }   // the editor takes the focus, not the 3
      if (e.key === 'j' || e.key === 'k') return step(e.key === 'j' ? 1 : -1)
      return
    }
    if (!mod) return
    const k = e.key.toLowerCase()
    if (k === 'k' || (k === 'p' && e.shiftKey)) palette()
    else if (k === 'b') toggleSide()
    else if (k === 'j') layout({ bottomOpen: !state.layout.bottomOpen })
    else return
    e.preventDefault()
  })
}

/** j / k: the next older or newer run in the project's history. */
function step(dir) {
  const all = rows()
  const shown = shownRow(state.data), at = all.findIndex(c => c.commit === shown)
  const next = all[Math.min(all.length - 1, Math.max(0, at + dir))]
  if (next && next.commit !== shown) openRun(next)
}
