// A loop drawn as its body. The editor graph gives each loop node a `body`
// (tl-lsp src/graph/loops.rs): its bindings as tables, its operations as
// nodes, reads of a binding's previous iteration marked `previous`, and the
// module tables each returned binding is (`exports`). For the lineage graph
// the loop becomes a box: its body's cards replace the loop's op card, and a
// returned binding's card is also the module table it is exported as, so
// `rl.ckpts` is the inner `ckpts` card rather than a second card wired to it.
// Code, hovers and menus read the same expanded program. The Explorer, Run and
// Data keep the loop as one operation (they read `state.data` itself).
import { tableName } from '../lib/format.js'
import { foldSpreads } from './spreads.js'

const cache = new WeakMap()

/**
 * `data` with every loop body inlined, plus `previous`: `{id, port, slot, reader}` feedback reads. Then each call over a
 * union spread is one node (spreads.js).
 */
export function expand(data) {
  if (!data?.nodes?.some(n => n.body)) return foldSpreads(data)
  if (!cache.has(data)) cache.set(data, inline(data))
  return foldSpreads(cache.get(data))
}

function inline(data) {
  // Each output port of a loop resolves to the body binding it returns.
  const exports = new Map(), bodyTables = [], bodyNodes = [], previous = []
  // A returned binding is the table it is returned as (`rl.ckpts`, and its
  // alias `ckpts`): that table keeps its name, the card key every view
  // shares, and takes the binding's declaration and the loop's box, also when
  // its rows are those of a table outside (`let copy = base`). `outer` keeps its own: the
  // `let (…) = loop(…)` it is unpacked by.
  const returned = new Map(), taken = new Set(data.nodes.map(n => n.id))
  for (const loop of data.nodes) {
    if (!loop.body) continue
    const body = distinct(loop, taken)
    const loops = [{ key: 'loop:' + loop.id, kind: 'loop', label: label(loop), node: loop }]
    for (const t of body.tables) {
      exports.set(loop.id + '\u0000' + t.port, t)
      const binding = { binding: t.local, loop: loop.id, range: t.range, declaredIn: t.file, exports: t.exports, loops }
      for (const name of t.exports) returned.set(name, binding)
      if (!t.exports.length) bodyTables.push({ name: t.name, schema: t.schema, row: t.row, producers: t.columns,
        file: t.file, temp: t.temp, stored: false, fields: t.fields, ...binding })
    }
    for (const n of body.nodes) {
      const inputs = []
      for (const e of n.inputs) {
        if (e.previous) previous.push({ id: e.id, port: e.port, slot: e.slot, reader: n.id })
        else inputs.push(e)
      }
      bodyNodes.push({ ...n, inputs, line: n.range?.start.line, expansion: chainIn(loop, n), loops })
    }
  }
  const nodes = new Map([...data.nodes, ...bodyNodes].map(n => [n.id, n]))
  // A reference to a loop's port becomes one to the returned binding's
  // producer. A loop that reads another loop resolves again.
  const ref = r => {
    for (let t; (t = exports.get(r.node + '\u0000' + (r.port ?? ''))); ) {
      if (r.column == null) r = t.row
      else {
        const field = nodes.get(r.node)?.ports?.[r.port ?? '']?.[r.column]?.name
        const to = t.columns[field]
        if (!to) break
        r = to
      }
    }
    return r
  }
  const input = e => {
    const r = ref({ node: e.id, port: e.port || null, column: e.ordinal ?? null })
    if (r.node === e.id) return e
    const column = r.column == null ? null : nodes.get(r.node)?.ports?.[r.port ?? '']?.[r.column]?.name ?? e.column
    return { ...e, id: r.node, port: r.port ?? '', column, ordinal: r.column ?? null }
  }
  const remap = t => ({ ...t, row: ref(t.row),
    producers: Object.fromEntries(Object.entries(t.producers || {}).map(([k, r]) => [k, ref(r)])) })
  // Module tables first: a merged card's key is the one the unexpanded model picks.
  const tables = [...data.tables, ...bodyTables].map(t => remap({ ...t, ...(returned.has(t.name) ? { outer: { file: t.file, range: t.range }, ...returned.get(t.name) } : {}) }))
    // A loop's own name (`rl`, several bindings returned) is the box, no table.
    .filter(t => !nodes.get(t.row.node)?.body)
  return { ...data, tables, previous,
    nodes: [...data.nodes, ...bodyNodes].filter(n => !n.body).map(n => ({ ...n, inputs: n.inputs.map(input),
      ...(n.spread ? { spread: { ...n.spread, inputs: n.spread.inputs?.map(e => e.previous ? e : input(e)) } } : {}) })) }
}

/**
 * The `fn` calls that made `n` of the body of `loop`: those around the loop, then those in its body. Equal operations
 * have one ID and so one chain, which may be of a call outside: only one that a binding of the body makes is in it.
 */
function chainIn({ expansion: around = [], body }, n) {
  const call = n.expansion?.[around.length]?.call
  return call && body.tables.some(t => callMakes(call, t)) ? n.expansion : around
}
/** Whether the statement of `call` declares the table `t`. */
export const callMakes = ({ file, range }, t) => file === (t.declaredIn ?? t.file) && t.range != null
  && range.start.line <= t.range.start.line && t.range.start.line <= range.end.line
/** The `fn` calls that made `n`, outermost first; for an operation of a loop's body those in the body, not around the loop. */
export const callsOf = n => n.expansion?.slice(n.loops?.[0].node.expansion?.length ?? 0) ?? []

/** The body of `loop`. Equal operations have one ID: one that is also outside, or in another loop, gets an ID of its own here. */
function distinct({ id, body }, taken) {
  const equal = new Set(body.nodes.map(n => n.id).filter(x => taken.has(x)))
  for (const n of body.nodes) taken.add(n.id)
  if (!equal.size) return body
  const own = x => equal.has(x) ? `${id}/${x}` : x, made = r => ({ ...r, node: own(r.node) }), read = e => ({ ...e, id: own(e.id) })
  return { tables: body.tables.map(t => ({ ...t, row: made(t.row), columns: Object.fromEntries(Object.entries(t.columns || {}).map(([k, r]) => [k, made(r)])) })),
    nodes: body.nodes.map(n => ({ ...n, id: own(n.id), inputs: n.inputs.map(read), ...(n.spread ? { spread: { calls: n.spread.calls?.map(own), views: n.spread.views?.map(own), inputs: n.spread.inputs?.map(read) } } : {}) })) }
}

/** The box label: `loop rl, until <cond>, max 4`. */
function label(loop) {
  const t = loop.body.tables[0]
  const name = t ? tableName(t.name.slice(0, -(t.local.length + 1))) : ''
  return ['loop ' + name, loop.body.until && 'until ' + loop.body.until, loop.max_iters != null && 'max ' + loop.max_iters]
    .filter(Boolean).join(', ')
}

/**
 * The route of a previous-iteration wire: out of the binding's card, down
 * below both cards and back into the reader. ELK does not place it, since a
 * back edge would reverse the body's layers.
 */
export function prevRoute(from, to, low) {
  return [from, { x: from.x + 14, y: from.y }, { x: from.x + 14, y: low }, { x: to.x - 14, y: low },
    { x: to.x - 14, y: to.y }, to]
}
