// A call over a union spread drawn as the one call that was written. The
// compiler runs `describe(clips.audio)` once for each writer of `clips` and
// unites the results; that union names its calls, the views that cast their
// inputs and the inputs as written (`spread`, tl-lsp src/graph/node.rs). Here
// the union takes the operation's place under its own ID, so its tables stay
// as they are, and the calls and views that nothing else reads leave the graph.
import { worst } from '../modes.js'

/** What the union shows of its operation; where it is written, its tables and its outputs are its own. */
const OPERATION = ['kind', 'name', 'shape', 'runtime', 'scope', 'invocation', 'output', 'order', 'definition', 'source', 'actor', 'query', 'keys']
const cache = new WeakMap()

/** `data` with every spread call as one node, plus `folded`: the ID of each call that left → the node that stands for it. */
export function foldSpreads(data) {
  if (!data?.nodes?.some(n => n.spread?.calls?.length)) return data
  if (!cache.has(data)) cache.set(data, fold(data))
  return cache.get(data)
}

function fold(data) {
  const byId = new Map(data.nodes.map(n => [n.id, n])), merged = new Map(), owner = new Map(), physical = new Set()
  for (const u of data.nodes) {
    // A writer that is spread twice has one call, which runs once.
    const calls = [...new Set(u.spread?.calls)].map(id => byId.get(id)).filter(Boolean)
    if (!calls.length) continue
    merged.set(u.id, merge(u, calls))
    for (const c of calls) if (!owner.has(c.id)) owner.set(c.id, u.id)
    for (const id of [...calls.map(c => c.id), ...u.spread.views ?? []]) physical.add(id)
  }
  // An input of a written call that is itself a folded call is what stands for that one.
  for (const [id, n] of merged) merged.set(id, { ...n, inputs: n.inputs.map(e => owner.has(e.id) ? { ...e, id: owner.get(e.id) } : e) })
  const nodes = data.nodes.map(n => merged.get(n.id) ?? n), shown = new Map(nodes.map(n => [n.id, n]))
  // A call or view stays when a table or anything that stays reads it.
  const kept = new Set(nodes.filter(n => !physical.has(n.id)).map(n => n.id))
  for (const t of data.tables ?? []) for (const r of [t.row, ...Object.values(t.producers ?? {})]) if (r) kept.add(r.node)
  for (const id of kept) for (const e of shown.get(id)?.inputs ?? []) kept.add(e.id)
  const folded = new Map([...owner].filter(([id]) => !kept.has(id)))
  // Reads of a loop binding's previous iteration (loops.js) are listed apart, also those of a written call.
  const previous = new Map()
  const feedback = p => previous.set([p.id, p.port, p.slot, p.reader].join('\u0000'), p)
  for (const p of data.previous ?? []) if (kept.has(p.reader) && !merged.has(p.reader)) feedback(p)
  for (const n of merged.values()) if (kept.has(n.id)) for (const e of n.inputs) if (e.previous) feedback({ id: e.id, port: e.port, slot: e.slot, reader: n.id })
  return { ...data, folded, previous: [...previous.values()],
    nodes: nodes.filter(n => kept.has(n.id)).map(n => merged.has(n.id) ? { ...n, inputs: n.inputs.filter(e => !e.previous) } : n) }
}

/** The union `u` as the one operation that its `calls` are copies of, in the state of all of them. */
function merge(u, calls) {
  // No table names a call, so whether it is stored is for the union alone to say.
  const all = [u, ...calls.map(c => c.status === 'unstored' ? { ...c, status: null } : c)]
  const status = worst(all.map(n => n.status)) ?? u.status, plans = all.filter(n => n.plan)
  const leading = plans.find(n => n.status === status) ?? plans[0]
  // The union seals the rows of its calls once more: its own count stands in only where no call has one.
  const running = calls.filter(n => n.live), active = running.length ? running : [u].filter(n => n.live)
  const total = key => active.reduce((sum, n) => sum + (n.live[key] ?? 0), 0)
  const live = active.length ? { calls: total('calls'), rows: total('rows'), active: true } : u.live
  return { ...u, ...Object.fromEntries(OPERATION.map(key => [key, calls[0][key]])),
    inputs: u.spread.inputs ?? [], spreadCount: u.spread.calls.length, spreadCalls: u.spread.calls, status, live, rows: live?.rows ?? u.rows,
    plan: leading ? { ...leading.plan, reasons: [...new Set(plans.flatMap(n => n.plan.reasons ?? []))], pending: plans.some(n => n.plan.pending) } : u.plan }
}
