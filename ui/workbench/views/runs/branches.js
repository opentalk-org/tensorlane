// Branches: every data branch head compared with the selected branch. The
// owner counts commits ahead and behind over a bounded walk; the actions call
// the owner operations behind `tl branch -d`, `tl reset` and
// `tl branch NAME --fast-forward REF`, which recheck everything.
import { h, icon, mount } from '../../lib/h.js'
import { state, set, on } from '../../lib/store.js'
import { db, load } from '../../host.js'
import { short, ago, when } from '../../lib/format.js'
import { toast } from '../../shell/toast.js'
import { rows, subscribe } from './commits.js'
import { finished } from './graph.js'

/** How many commits the owner walks before it stops counting. */
const WALK = 1000
let listing = null, loaded = null, failed = null
const listeners = new Set()
const emit = () => listeners.forEach(fn => fn())

export function subscribeBranches(fn) { listeners.add(fn); return () => listeners.delete(fn) }
/** The selected branch's entry once the list for it has loaded. */
export const branchInfo = name => listing?.selected === state.branch ? listing.branches.find(b => b.name === name) : undefined

/** Reload when the selected branch or any head moves. */
async function refresh() {
  const d = state.data
  if (!d) return
  const key = state.branch + '|' + (d.branches || []).map(b => typeof b === 'string' ? b : b.name + '@' + b.commit).join(',')
  if (key === loaded) return
  loaded = key
  const selected = state.branch
  try { listing = { selected, branches: await db(selected).branches({ compare: selected }) }; failed = null } catch (e) { failed = e; loaded = null }
  emit()
}
on(['data'], refresh)

/**
 * Apply one change: `delete`, `reset` to an earlier version or `fastForward`
 * to a later one. A moved selected branch shows its new head.
 * @param {string} name @param {'delete' | 'reset' | 'fastForward'} change @param {string} [to]
 */
export async function changeBranch(name, change, to) {
  try {
    const commit = await db().branch(name)[change](to)
    toast(change === 'delete' ? `Deleted ${name}` : `${name} now at ${short(commit)}`)
    loaded = null
    if (name === state.branch && state.commit) set({ commit: null })
    else load()
  } catch (e) { toast(e.message, 'error') }
}

/** A row's action: an icon, named by its tooltip. */
export const rowAction = (name, label, detail, run, cls = '') => h('button.btn.ghost.icon.hist-act', { class: cls, title: `${label}\n${detail}`, 'aria-label': label,
  onClick: e => { e.stopPropagation(); run(e.currentTarget) } }, icon(name))

/** Replace `button` with an inline question; Cancel restores it. */
export function confirmInline(button, question, label, action) {
  const stop = fn => e => { e.stopPropagation(); fn() }
  const form = h('span.lens-form.confirm', { onClick: e => e.stopPropagation() }, question,
    h('button.btn.danger.small', { onClick: stop(action) }, label),
    h('button.btn.ghost.small', { onClick: stop(() => form.replaceWith(button)) }, 'Cancel'))
  button.replaceWith(form)
}

const count = n => n == null ? `${WALK}+` : String(n)

function relation(b) {
  if (b.name === listing.selected) return null
  if (b.unrelated) return h('span.faint', 'unrelated')
  return h('span', { title: `${count(b.ahead)} commits only on ${b.name}, ${count(b.behind)} only on ${listing.selected}` },
    `↑ ${count(b.ahead)}  ↓ ${count(b.behind)}`)
}

function actions(b, selectedHead) {
  const selected = listing.selected
  if (b.name === selected) return []
  const out = [rowAction('chevron', `Switch to ${b.name}`, 'Show its latest run',
    () => { set({ branch: b.name, commit: null, data: null, sel: {} }); load() })]
  // A fast-forward applies when one head is a strict descendant of the other
  // and the new head is a complete run (the owner refuses edit commits).
  if (b.ahead > 0 && b.behind === 0 && finished(b.head.status))
    out.push(rowAction('union', `Fast-forward ${selected} to ${b.name}`, `Move ${selected} forward to ${short(b.head.commit)}`,
      () => changeBranch(selected, 'fastForward', b.head.commit)))
  if (b.ahead === 0 && b.behind > 0 && finished(selectedHead?.status))
    out.push(rowAction('union', `Fast-forward ${b.name} to ${selected}`, `Move ${b.name} forward to ${short(selectedHead.commit)}`,
      () => changeBranch(b.name, 'fastForward', selectedHead.commit)))
  if (!b.protected)
    out.push(rowAction('trash', `Delete ${b.name}`, 'Deletes the branch name. Git is unchanged',
      button => confirmInline(button, `Delete ${b.name}?`, 'Delete', () => changeBranch(b.name, 'delete')), 'danger'))
  return out
}

/** The column grid both History tables share: name, status, rows, date, git, actions. */
export const columns = () => h('colgroup', ['name', 'status', 'rows', 'date', 'git', 'acts'].map(c => h('col.col-' + c)))

export function branchList() {
  const el = h('section.hist-branches')
  function paint() {
    if (failed) return mount(el, h('div.empty.err', 'Branches failed to load: ' + failed.message))
    if (!listing || listing.selected !== state.branch) return mount(el)
    const selectedHead = listing.branches.find(b => b.name === listing.selected)?.head
    // A head reads the same here as in the run list below.
    const titles = new Map(rows().map(c => [c.commit, c.title]))
    mount(el, h('table.hist.branches', columns(),
      h('thead', h('tr', h('th', 'Branch'), h('th', { colSpan: 2 }, `vs ${listing.selected}`), h('th', 'Updated'), h('th'), h('th.acts', 'Actions'))),
      h('tbody', listing.branches.map(b => h('tr',
        h('td.desc', h('span.ref-pill', { class: b.name === listing.selected ? 'current' : '' }, icon('branch'), b.name),
          b.protected && h('span.hist-lock', { title: 'Protected: never deleted or reset' }, icon('lock')),
          h('span.faint', { title: 'commit ' + b.head.commit }, titles.get(b.head.commit) || b.head.run_message || 'Run ' + short(b.head.run_id))),
        h('td', { colSpan: 2 }, relation(b)),
        h('td.when', { title: when(b.head.created_at) }, ago(b.head.created_at)),
        h('td'), h('td.acts', actions(b, selectedHead)))))))
  }
  const offs = [subscribeBranches(paint), subscribe(paint), on(['branch'], paint)]
  paint()
  refresh()
  return { el, close: () => offs.forEach(f => f()) }
}
