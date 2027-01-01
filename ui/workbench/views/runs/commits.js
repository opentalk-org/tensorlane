// Run history across every data branch, shared by the History page and the
// run switcher. Pages of 16 per branch; older pages continue from the oldest
// parent. Listeners re-render when the set of commits changes.
import { state, set, on } from '../../lib/store.js'
import { db, load, live, LOCAL, ownRun, revisionOf } from '../../host.js'
import { model } from '../../graph/model.js'
import { short } from '../../lib/format.js'
import { lanes, newestFirst } from './lanes.js'

const PAGE = 16
let commits = new Map(), cursors = new Map(), loaded = null, failed = null, busy = false
const listeners = new Set()
const emit = () => listeners.forEach(fn => fn())

export function subscribe(fn) { listeners.add(fn); return () => listeners.delete(fn) }
export const status = () => ({ failed, more: [...cursors.values()].some(Boolean), busy })

async function page(branch, from, limit = PAGE) {
  const rows = await db(branch).log({ at: from, limit })
  for (const c of rows) if (!commits.has(c.commit)) commits.set(c.commit, c)
  const last = rows.at(-1)
  cursors.set(branch, rows.length >= limit && last?.parent ? last.parent : null)
}

/** Reload when the branches or the head move; otherwise keep what is loaded. */
export async function refresh(list = state.data?.branches) {
  if (!list) return
  const branches = list.map(b => typeof b === 'string' ? b : b.name)
  const key = list.map(b => typeof b === 'string' ? b : b.name + '@' + b.commit).join(',')
  if (key === loaded) return
  loaded = key
  commits = new Map(); cursors = new Map(); failed = null; busy = true
  emit()
  try { await Promise.all(branches.map(b => page(b))) } catch (e) { failed = e; loaded = null }
  busy = false
  emit()
}
/** Load older runs, `limit` of each branch. */
export async function more(limit = PAGE) {
  if (busy) return
  busy = true
  failed = null
  emit()
  try { await Promise.all([...cursors].filter(([, c]) => c).map(([b, c]) => page(b, c, limit))) } catch (e) { failed = e }
  busy = false
  emit()
}

/** The row of the active run: it has no commit until it finishes. */
export const ACTIVE = 'active'
/** The row the workspace shows. */
export const shownRow = d => d?.mode === 'live' ? ACTIVE : revisionOf(d)

/**
 * Newest first, with lanes, branch-head pills and a readable title per run.
 * Local changes, while the checkout differs from the head, come first as a
 * revision that has not run: no git commit, rows or leases. An active run
 * comes next.
 */
export function rows() {
  const d = state.data
  const local = state.local && d
    ? [{ commit: LOCAL, local: true, branch: d.branch, parent: state.local.head, status: 'local', run_message: 'Local changes' }] : []
  // It goes on from the head of its own branch; one that has none yet began at the shown one.
  const branch = state.run?.branch ?? d?.branch, own = (d?.branches || []).find(b => typeof b !== 'string' && b.name === branch)
  const run = live(state.run) && d ? [{ commit: ACTIVE, active: true, branch, parent: typeof own === 'object' && own?.commit || d.head, status: 'running',
    run_id: state.run.progress.run, run_message: state.run.run_message || 'Run ' + short(state.run.progress.run) }] : []
  const all = [...local, ...run, ...newestFirst([...commits.values()])]
  const graph = lanes(all.map(c => ({ id: c.commit, parents: c.parent && commits.has(c.parent) ? [c.parent] : [] })))
  const heads = new Map()
  for (const b of d?.branches || []) if (typeof b !== 'string') heads.set(b.commit, [...(heads.get(b.commit) || []), b.name])
  const names = d ? targetNames(d) : new Map()
  return all.map((c, i) => ({ ...c, lanes: graph[i], heads: heads.get(c.commit) || [], title: c.run_message || titleOf(c, names) }))
}

function targetNames(d) {
  const names = new Map()
  for (const c of model(d).cards) {
    if (c.op?.id) names.set(c.op.id, c.title)
    if (c.row?.node) names.set(c.row.node, c.title)
  }
  return names
}
function titleOf(c, names) {
  const found = [...new Set((c.targets || []).map(t => names.get(t) || names.get(t.split('.')[0])).filter(Boolean))]
  if (!found.length) return 'Run ' + short(c.run_id)
  return found.length > 2 ? `${found.slice(0, 2).join(', ')} +${found.length - 2}` : found.join(', ')
}

on(['data'], () => refresh())
// Local changes come and go with the checkout, an active run with its progress.
on(['local'], emit)
let active = null
on(['run'], () => {
  const id = live(state.run) ? state.run.progress.run : null
  if (id !== active) { active = id; emit() }
})

/**
 * Show a row in the workspace, with its branch. The active run, and the head
 * while nothing runs, follow the branch; any other commit is pinned. `again`
 * plans a commit's code instead of showing what it stored. `pin` keeps to
 * exactly that commit, also when the head moves on.
 */
export function openRun(c, again = false, pin = false) {
  // A try, or a run into a branch of its own, is followed from the page that started it.
  if (c.active && ownRun()) c = { ...c, branch: state.branch }
  const hit = (state.data?.branches || []).find(b => typeof b !== 'string' && b.name === c.branch)
  const head = typeof hit === 'object' ? hit?.commit : undefined
  const running = c.branch === state.branch && live(state.run)
  const follows = !pin && (c.active || c.commit === head && !again && !running)
  const commit = follows ? null : c.commit // Local changes: LOCAL
  // A commit change reloads by itself; anything else must ask.
  const reload = commit === state.commit && (c.branch !== state.branch || again !== state.again || c.active)
  set({ view: 'run', branch: c.branch, commit, again, sel: c.branch !== state.branch ? {} : state.sel })
  if (reload) load()
}
