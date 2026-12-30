// The comparison on screen for `tl ui state`, and picking what `tl ui show
// --changes` names in it.
import { nameOf } from './model.js'
import { isCached, isComputed, isListed, moved } from './impact.js'

/** A side by run title and commit; A can be the time before the first run. */
const side = commit => { const n = nameOf(commit); return [n.title, commit].filter(Boolean).join(', ') }

/** `loading`: another reading is on its way, and `view` is what it replaces. */
export function describeChanges(view, sel, asList, full, loading) {
  if (!view) return { loading }
  const ops = (view.ops || []).filter(op => view.target ? isComputed(op) : moved(op) && isListed(op)), tables = (view.tables || []).filter(t => t.changed)
  const picked = sel?.kind === 'all' ? { files: 'all' } : sel && { [sel.kind === 'op' ? 'operation' : sel.kind]: sel.kind === 'op' ? view.ops?.find(o => o.id === sel.id)?.name : sel.id }
  const op = o => full ? { operation: o.name, status: o.status, because: o.reasons, reads: o.run?.rows_in, wrote: o.run?.rows_out } : `${o.name}: ${o.status}`
  const table = t => full ? { table: t.name, status: t.status, rows: t.rows, columns: t.columns.filter(c => c.status !== 'same') } : t.name
  const plan = view.target && { run_plan: view.target, ...(view.error ? { error: String(view.error.message ?? view.error) } : {}), ...(view.summary?.refused ? { refused: view.summary.refused } : {}),
    cached: (view.ops || []).filter(isCached).length }
  return { ...plan, before: side(view.a), after: side(view.b), view: sel?.kind === 'all' ? 'full diff' : asList ? 'list' : 'graph', selected: picked,
    files: view.files.map(f => `${f.path} +${f.added ?? 0} -${f.removed ?? 0}`), operations: ops.map(op), tables: tables.map(table), loading: loading || !view.ops }
}

/** The list item of a resolved `tl ui show` target. */
export function itemOf(at, view) {
  const op = view?.ops?.find(o => o.id === at.node)
  if (at.kind === 'operation' && op) return { kind: 'op', id: op.id }
  if (at.kind === 'table' && view?.tables?.some(t => t.name === at.table)) return { kind: 'table', id: at.table }
  throw Error(`${at.table ?? at.name} is in neither of these runs`)
}
