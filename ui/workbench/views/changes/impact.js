// What recomputed between A and B, and what each table gained or lost,
// joined from the owner's answers (model.js). Pure: no DOM, no requests.
//   - B ran from A (A is B's parent): B's run records say what ran.
//   - B is Local changes: the plan says what would run, and why.
//   - Any other pair: op_hash changes (`tl diff`) say what differs.
import { tableName } from '../../lib/format.js'
import { byUrgency, nodeIds, reasonText } from '../../modes.js'

const PLANNED = { recompute: 'recomputes', partial: 'new rows only', new: 'first run', reuse: 'reused' }

// Lineage IDs hash the inputs' lineage, so one code change renames every
// operation downstream. Across revisions an operation keeps its identity
// through its Keep name, else the tables it writes, else its name and file.
const identity = n => n.keep || (n.tables?.length ? n.kind + ':' + n.tables.join(',') : `${n.path}:${n.name}`)
/** A readable name: anonymous SQL and inputs are named by the tables they write. */
export const opName = n => n.kind === 'Compute' || !n.tables?.length ? n.name : n.tables.map(tableName).join(', ')

/**
 * Why an operation with unchanged code ran in B. Its lineage ID moves when an
 * input's lineage does, and `tl diff` lists every output that differs; with
 * neither, no input changed. A cut-off diff cannot tell.
 */
function ranBecause(node, old, { data }, options) {
  const differs = new Set([...(data?.operations || []), ...(data?.outputs || [])].map(x => x.node))
  if (old.id !== node.id || (node.inputs || []).some(e => differs.has(e.id))) return ['an input changed']
  if (!data || data.truncated) return []
  return ['code and inputs unchanged', ...(options?.cache ? ['the run used --cache rules'] : [])]
}

/** One entry per operation of either side: `{id, node, name, status, reasons, run, code, fresh}`; a `fresh` one is not in A.
    `inPlan` is set where the plan names the operation. */
export function operations({ before, after, list, run, ran, plan }) {
  const was = new Map(before.nodes.map(n => [identity(n), n])), now = new Map(after.nodes.map(n => [identity(n), n]))
  // Renaming what an operation writes keeps its lineage ID: it is the same
  // operation, not one removed and one added.
  const gone = new Map([...was].filter(([key]) => !now.has(key)).map(([key, n]) => [n.id, key]))
  for (const [key, node] of now) {
    const from = was.has(key) ? undefined : gone.get(node.id)
    if (from !== undefined) { was.set(key, was.get(from)); was.delete(from) }
  }
  const hashes = new Map((list.data?.operations || []).map(o => [o.node, o]))
  const planned = plan && new Map(plan.nodes.map(n => [n.id, n]))
  // Run records name operations by the tables of their own version.
  const byNode = (records, { tables }) => {
    const idOf = nodeIds(tables)
    return records && new Map([...records.ops].map(([label, record]) => [idOf(label), record]))
  }
  const did = byNode(run, after), didBefore = byNode(ran, before)
  const out = []
  for (const key of new Set([...now.keys(), ...was.keys()])) {
    const node = now.get(key) || was.get(key), old = was.get(key)
    const id = node.id
    const op = { id, node, name: opName(node), removed: !now.has(key), fresh: !old, reasons: [], code: false,
      sites: { old: old ? sitesIn(old) : [], new: now.has(key) ? sitesIn(node) : [] } }
    // op_hash moves with the operation's own code and arguments, not its inputs.
    op.code = Boolean(old && now.has(key) && old.op_hash !== node.op_hash)
    // Where the change began. A loop's hash moves with its inputs, and the planner also calls code
    // changed downstream of a change, so with a changed input neither alone counts.
    const reasons = planned?.get(id)?.plan?.reasons || [], fed = reasons.includes('UpstreamChanged')
    op.edited = op.code ? !(fed && node.kind === 'Loop') : !fed && reasons.some(r => r === 'OpCodeChanged' || r === 'ArgsOrSqlChanged')
    const differs = hashes.has(id) || (old && hashes.has(old.id))
    if (planned) {
      const p = planned.get(id)
      op.inPlan = Boolean(p?.plan)
      op.status = p?.status ? PLANNED[p.status] || p.status : 'reused'
      op.reasons = (p?.plan?.reasons || []).map(reasonText)
      op.code ||= (p?.plan?.reasons || []).some(r => r === 'OpCodeChanged' || r === 'ArgsOrSqlChanged')
    } else if (run) {
      const r = did.get(id)
      op.run = r || null
      op.ran = didBefore?.get(old?.id) || null
      op.status = op.removed ? 'removed' : !r ? old ? 'reused' : 'added' : r.failed || r.errors ? 'failed'
        : r.rows_cached && !r.rows_out ? 'reused' : old ? 'recomputed' : 'computed'
      if (op.code) op.reasons.push('code changed')
      else if (r && old && !op.removed) op.reasons.push(...ranBecause(node, old, list, run.options))
    } else {
      op.status = op.removed ? 'removed' : !old ? 'added' : op.code ? 'changed' : differs ? 'recomputed' : 'same'
      if (op.code) op.reasons.push('code changed')
      else if (op.status === 'recomputed') op.reasons.push('an input changed')
    }
    if (op.fresh && !op.reasons.length) op.reasons.push('new operation')
    out.push(op)
  }
  const rank = { failed: 0, recomputed: 1, recomputes: 1, computed: 1, 'new rows only': 2, 'first run': 2, added: 2, changed: 3, removed: 4 }
  return out.sort((a, b) => (rank[a.status] ?? 9) - (rank[b.status] ?? 9) || a.name.localeCompare(b.name))
}
/** Whether an operation's entry is a change worth listing. */
export const moved = op => !['reused', 'same'].includes(op.status)

/** What a Run Plan reuses, and what it computes. An operation outside the plan is neither. */
export const isCached = op => op.inPlan && op.status === 'reused'
export const isComputed = op => op.inPlan && op.status !== 'reused'
/** The same while a run is under way, which knows better than the plan and may reach operations outside it. */
export const isReused = op => op.live?.status ? op.live.status === 'reuse' : isCached(op)
export const isWorked = op => op.live?.status ? op.live.status !== 'reuse' : isComputed(op)
/** `items` with what the active run is at first; without one they keep their order. */
export const urgent = items => [...items].sort((a, b) => byUrgency(a.live?.status, b.live?.status))

/** Whether a moved `op` is listed: input data that only appeared or went is told by its table; an edit or a failure is not. */
export const isListed = op => op.node.kind !== 'Input' || op.status === 'failed' || (op.edited && op.node.tables?.length > 0)

/** Whether the change begins at `op`: its own code, a new operation, or any cause but an input. */
export const begins = op => moved(op) && (op.edited || !op.reasons.includes('an input changed'))

/** How far each of `ops` is from where its data begins. */
function depths(ops) {
  const byId = new Map(ops.map(op => [op.id, op])), depth = new Map()
  const reach = id => {
    if (depth.has(id)) return depth.get(id)
    depth.set(id, 0)   // a loop's feedback edge adds nothing
    const above = (byId.get(id)?.node.inputs || []).map(e => byId.has(e.id) ? reach(e.id) + 1 : 0)
    depth.set(id, Math.max(0, ...above))
    return depth.get(id)
  }
  return reach
}
/** `items` as the change reaches them: failures, then where it begins, then downstream by distance. */
export function inOrder(items, ops) {
  const reach = depths(ops)
  const rank = op => op.status === 'failed' ? 0 : begins(op) ? 1 : 2
  return [...items].sort((a, b) => rank(a) - rank(b) || reach(a.id) - reach(b.id) || a.name.localeCompare(b.name))
}

/** `items` as a run reaches them: what others read comes before them. */
export function downstream(items, ops) {
  const reach = depths(ops)
  return [...items].sort((a, b) => reach(a.id) - reach(b.id) || a.name.localeCompare(b.name))
}

/** The shortest way to `op` from each place upstream where the change begins: lists of operations, `op` left out. */
export function routes(op, ops) {
  const byId = new Map(ops.map(o => [o.id, o])), via = new Map([[op.id, null]]), found = [], queue = [op]
  for (const at of queue) for (const e of at.node.inputs || []) {
    const up = byId.get(e.id)
    if (!up || via.has(up.id) || !moved(up)) continue
    via.set(up.id, at)
    if (!begins(up)) { queue.push(up); continue }
    const way = []
    for (let step = up; step !== op; step = via.get(step.id)) way.push(step)
    found.push(way)
  }
  return found
}

/**
 * One entry per stored table of either side: rows on each side, schema
 * changes (columns added, removed or retyped), changed blocks and stored
 * bytes from `tl diff`'s output and metric changes, and its producers.
 */
export function tables({ before, after, list, local, plan }) {
  const planned = plan && new Map(plan.nodes.map(n => [n.id, n.status]))
  const was = new Map(before.tables.filter(t => !t.temp).map(t => [t.name, t]))
  const now = new Map(after.tables.filter(t => !t.temp).map(t => [t.name, t]))
  const outputs = list.data?.outputs || [], metrics = new Map((list.data?.metrics || []).map(m => [m.node, m]))
  const out = []
  for (const name of new Set([...now.keys(), ...was.keys()])) {
    const a = was.get(name), b = now.get(name), t = b || a
    // Each side names its producers by its own lineage IDs.
    const of = x => x ? [...new Set([x.row.node, ...Object.values(x.producers || {}).map(p => p.node)])] : []
    const sides = [of(a), of(b)], producers = of(t)
    const columns = schema(a?.schema || [], b?.schema || [])
    const blocks = { added: 0, removed: 0, changed: 0 }
    for (const o of outputs) if (sides[0].includes(o.node) || sides[1].includes(o.node)) for (const k in blocks) blocks[k] += o.blocks[k]
    const sum = side => {
      const values = sides[side].map(id => metrics.get(id)?.bytes?.[side]).filter(v => v != null)
      return values.length ? values.reduce((x, y) => x + y, 0) : null
    }
    const entry = { name, title: tableName(name), table: t, producers, columns,
      // Local changes have not run: a table the plan recomputes has no rows yet.
      status: planned && b && of(b).some(id => ['recompute', 'partial', 'new'].includes(planned.get(id))) ? 'recomputes'
        : !a ? 'added' : !b ? 'removed' : 'same',
      rows: [a?.rows ?? null, local ? null : b?.rows ?? null], blocks, bytes: [sum(0), sum(1)] }
    entry.changed = entry.status !== 'same' || columns.some(c => c.status !== 'same') ||
      blocks.added + blocks.removed + blocks.changed > 0 || (!local && entry.rows[0] !== entry.rows[1])
    out.push(entry)
  }
  return out.sort((x, y) => (y.changed - x.changed) || x.name.localeCompare(y.name))
}

/** Columns by name: added, removed, retyped (`from` → `to`) or the same. */
export function schema(a, b) {
  const old = new Map(a.map(f => [f.name, f])), out = []
  for (const f of b) {
    const was = old.get(f.name)
    out.push({ name: f.name, type: f.displayType, from: was?.displayType,
      status: !was ? 'added' : was.displayType !== f.displayType ? 'retyped' : 'same' })
  }
  for (const f of a) if (!b.some(x => x.name === f.name)) out.push({ name: f.name, type: f.displayType, status: 'removed' })
  return out
}

/** Where an operation is written: its .tlane binding and, for Python or Rust, the function (1-based lines). */
export function sitesIn(node) {
  const out = []
  if (node.path && node.range) out.push({ path: node.path, line: node.range.start.line + 1 })
  if (node.source?.file) out.push({ path: node.source.file, line: node.source.line })
  return out
}

/** The summary line's numbers. */
export function totals(files) {
  const sum = k => files.reduce((n, f) => n + (f[k] || 0), 0)
  return { files: files.length, added: sum('added'), removed: sum('removed') }
}
