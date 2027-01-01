// Inline fn expansion. The compiler records, for every node and table a
// `fn` call creates, its `expansion` chain: one {function, call, body} frame
// per call level, outermost first (tensorlane/graph). A call line gets a
// twisty; opening it lists the function's real body under the call with each
// statement's badge for *this* call, for the shown revision. A nested call in the
// body opens the same way one level deeper.
import { h, icon } from '../../lib/h.js'
import { semantic, captures, line as paint } from '../../lib/highlight.js'
import { worst, describe } from '../../modes.js'
import { ensureFile } from '../../program.js'
import { columnCard } from './text.js'
import { expand } from '../../graph/loops.js'
import { model } from '../../graph/model.js'

const FUNCTION = 12   // LSP SymbolKind.Function

/** A call frame's identity: its function and where the call is written. */
const frameKey = f => `${f.function}@${f.call.file}:${f.call.range.start.line}:${f.call.range.start.character}`
/** The chain prefix that names one opened call, from the outermost frame. */
const chainKey = frames => frames.map(frameKey).join('>')

/**
 * `data` with everything that calls of `fn`s in its code made: also the operations that calls in the body of a loop made,
 * and each table of a call that has no operation of its own there (it extends or picks from another), as if it were one.
 */
export function called(data) {
  const flat = expand(data), shown = new Map(flat.nodes.map(n => [n.id, n]))
  // The calls of a union spread are the one that is written; a loop stays one operation.
  const nodes = data.nodes.filter(n => n.body || shown.has(n.id)).map(n => shown.get(n.id) ?? n)
  // A loop that a `fn` runs is one statement of that `fn`, so what is in its body is no line of it.
  for (const n of flat.nodes) if (n.expansion?.length && n.loops && !n.loops[0].node.expansion?.length) nodes.push(n)
  const chains = new Map(flat.nodes.map(n => [n.id, chainKey(n.expansion ?? [])]))
  for (const card of model(flat).cards) for (const t of card.same ?? []) if (t.expansion?.length && card.rowNode) {
    const own = chainKey(t.expansion)
    if (![t.row, ...Object.values(t.producers ?? {})].some(r => chains.get(r.node) === own))
      nodes.push({ id: 'table:' + t.name, name: card.title, status: card.status, rows: card.rows, expansion: t.expansion, card, key: t.name })
  }
  return { ...data, nodes }
}

/** Nodes whose expansion chain starts with `prefix` and goes at least one level deeper. */
function members(data, prefix) {
  const want = chainKey(prefix)
  return data.nodes.filter(n => n.expansion?.length > prefix.length &&
    chainKey(n.expansion.slice(0, prefix.length)) === want)
}

/**
 * The calls written on each line of `path` at the top level: line → frame.
 * The call site of an outermost frame is in the file that contains it.
 */
export function callsIn(data, path) {
  const out = new Map()
  for (const n of data.nodes) {
    const f = n.expansion?.[0]
    if (f?.call.file === path && !out.has(f.call.range.start.line)) out.set(f.call.range.start.line, f)
  }
  return out
}

/** Highlighting of every file that the body of a call in `path` may come from (async Tree-sitter colors). */
export async function bodyColors(data, path) {
  const called = data.nodes.filter(n => n.expansion?.[0]?.call.file === path)
  const files = new Set(called.flatMap(n => n.expansion.map(f => f.body.file)))
  const colors = new Map()
  await Promise.all([...files].map(async file => {
    const f = await ensureFile(data, file)
    if (!f) return
    colors.set(file, { lines: f.text.split('\n'), primary: semantic(f.semantic ?? [], data.legend),
      secondary: await captures(f.text).catch(() => new Map()), symbols: f.symbols || [] })
  }))
  return colors
}

/**
 * The opened body of the call `prefix` (a frame chain): the definition's lines
 * between its `fn` header and closing brace, each with the statuses of the
 * nodes this call created there. `ctx` = {data, colors, cards, open, toggle, eol}.
 */
export function expansion(prefix, ctx) {
  const depth = prefix.length - 1, frame = prefix[depth]
  const inner = members(ctx.data, prefix.slice(0, depth)).filter(n => frameKey(n.expansion[depth]) === frameKey(frame))
  const file = inner[0]?.expansion[depth].body.file
  const colors = file && ctx.colors.get(file)
  if (!colors) return h('div.xp', h('div.xp-head', 'No body recorded for this call.'))
  const def = defined(colors.symbols, frame.function, inner.map(n => n.expansion[depth].body.range.start.line))
  const rows = []
  for (let i = def.start + 1; i < def.end; i++) {
    const here = inner.filter(n => n.expansion[depth].body.range.start.line === i)
    // Nodes made by a nested call on this line: one more level to open.
    const nested = here.filter(n => n.expansion.length > depth + 1)
    const direct = here.filter(n => n.expansion.length === depth + 1)
    const deeper = nested[0] && [...prefix, nested[0].expansion[depth + 1]]
    const opened = deeper && ctx.open.has(chainKey(deeper))
    const status = here.length ? worst(here.map(n => n.status)) || 'idle' : null
    // Each line names its own source, so hover and go-to-definition ask about it (hover.js).
    rows.push(h('div.ln.xln', { class: here.length ? 'anchor' : '', dataset: { line: i, path: file } },
      h('span.gut', deeper && twisty(opened, () => ctx.toggle(chainKey(deeper))),
        h('span.no', i + 1), status && h('i.dot.' + status, { title: here.map(n => `${n.name}: ${describe(n, n.rows)}`).join('\n') })),
      h('span.tx', paint(colors.lines[i] ?? '', colors.primary.get(i), colors.secondary.get(i))),
      direct.length > 0 && ctx.eol(anchored(direct, ctx.cards), true)))
    if (opened) rows.push(expansion(deeper, ctx))
  }
  return h('div.xp', { style: `--xp-depth: ${depth}` },
    h('div.xp-head', icon('chevron', 'small'), h('span.xp-fn', frame.function), h('span.faint', ` ${file}:${def.start + 1}`)),
    rows)
}

/** The definition's line span: its document symbol, else the recorded statement lines. */
function defined(symbols, name, lines) {
  const s = symbols.find(x => x.kind === FUNCTION && x.name === name)
  if (s) return { start: s.range.start.line, end: s.range.end.line }
  return { start: Math.min(...lines) - 1, end: Math.max(...lines) + 1 }
}

/**
 * The (card, node) pairs eol badges take. A row producer shows its table's
 * badge, anything else its own (text.js `columnCard`).
 */
function anchored(nodes, cards) {
  return nodes.map(n => {
    const table = cards.find(c => c.type === 'table' && c.op?.id === n.id)
    return n.card ? { node: n.card.rowNode, card: n.card, key: n.key } : { node: n, card: table ?? columnCard(n, cards) }
  })
}

/** The gutter control that opens or closes a call's body. */
export function twisty(open, onToggle) {
  return h('button.xp-toggle', { title: open ? 'Collapse call' : 'Expand call: show what it runs',
    'aria-expanded': String(open), onClick: e => { e.stopPropagation(); onToggle() } }, icon('chevron', 'chev'))
}

export { chainKey }
