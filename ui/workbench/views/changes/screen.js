// The comparison on screen for `tl ui state`, and picking what `tl ui show
// --changes` names in it.
import { target } from '../../screen/target.js'
import { state } from '../../lib/store.js'
import { someOf } from '../../lib/format.js'
import { nameOf } from './model.js'
import { downstream, isListed, isReused, isWorked, moved, urgent } from './impact.js'

/** A side by run title and commit; A can be the time before the first run. */
const side = commit => { const n = nameOf(commit); return [n.title, commit].filter(Boolean).join(', ') }

/** `loading`: another reading is on its way, and `view` is what it replaces. */
export function describeChanges(view, sel, asList, full, loading) {
  if (!view) return { loading }
  const all = view.ops || [], ops = view.target ? urgent(downstream(all.filter(isWorked), all)) : all.filter(op => moved(op) && isListed(op)), tables = (view.tables || []).filter(t => t.changed)
  const picked = sel?.kind === 'all' ? { files: 'all' } : sel && { [sel.kind === 'op' ? 'operation' : sel.kind]: sel.kind === 'op' ? view.ops?.find(o => o.id === sel.id)?.name : sel.id }
  const op = o => full ? { operation: o.name, status: o.live?.status ?? o.status, because: o.reasons, reads: o.run?.rows_in, wrote: o.run?.rows_out, calls: o.live?.calls ?? undefined, rows: o.live?.rows ?? undefined }
    : [`${o.name}: ${o.live?.status ?? o.status}`, o.live?.calls != null && `${o.live.calls} calls`, o.live?.rows != null && `${o.live.rows} rows`].filter(Boolean).join(', ')
  const table = t => full ? { table: t.name, status: t.status, rows: t.rows, columns: t.columns.filter(c => c.status !== 'same') } : t.name
  const plan = view.target && { run_plan: view.target, mode: state.changes?.mode ?? 'run', ...(view.error ? { error: String(view.error.message ?? view.error) } : {}), ...(view.summary?.refused ? { refused: view.summary.refused } : {}),
    cached: (view.ops || []).filter(isReused).length }
  return { ...plan, before: side(view.a), after: side(view.b), view: sel?.kind === 'all' ? 'full diff' : asList ? 'list' : 'graph', selected: picked,
    files: view.files.map(f => `${f.path} +${f.added ?? 0} -${f.removed ?? 0}`), operations: ops.map(op), tables: tables.map(table), loading: loading || !view.ops }
}

/**
 * The list item that `tl ui show` asks for: the full diff, what `name` names on either side, or null for the overview.
 * @param {{ target?: string, all_files?: boolean }} ask
 */
export function itemFor({ target: name, all_files }, view) {
  if (all_files) {
    if (!view.files.length) throw Error('no changed files to diff')
    return { kind: 'all' }
  }
  if (!name) return null
  const { files, ops, tables } = view
  const at = target(name, { where: 'either of these runs', cards: [], files: files.flatMap(f => [f.path, f.old_path]).filter(Boolean),
    tables: tables.map(t => ({ name: t.name, schema: t.columns })), nodes: ops.map(o => ({ id: o.id, name: o.node.name, tables: o.node.tables })) })
  if (at.kind === 'table') return { kind: 'table', id: at.table }
  if (at.kind === 'operation') return { kind: 'op', id: at.node }
  const file = files.find(f => f.path === at.path) ?? files.find(f => f.old_path === at.path)
  if (!file) throw Error(`${at.path} is not among the changed files${files.length ? `: ${someOf(files.map(f => f.path))}` : ', there are none'}`)
  return { kind: 'file', id: file.path, ...(at.from != null ? { line: at.from } : {}) }
}
