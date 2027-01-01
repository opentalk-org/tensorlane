// Positions inside one rendered source line (`.tx`). LSP characters are
// UTF-16 offsets, the same unit as JavaScript strings. Inlay hints live in
// the DOM as `.inlay` ghosts and never count toward an offset.
import { tableName } from '../../lib/format.js'

/**
 * Text nodes of a line that hold source text, in order.
 * @param {Node} tx
 * @returns {Generator<Text>}
 */
function* sourceText(tx) {
  const walk = document.createTreeWalker(tx, NodeFilter.SHOW_TEXT, {
    acceptNode: n => n.parentElement?.closest('.inlay') ? NodeFilter.FILTER_REJECT : NodeFilter.FILTER_ACCEPT,
  })
  for (let n = walk.nextNode(); n; n = walk.nextNode()) yield /** @type {Text} */ (n)
}

/** The LSP character at a DOM caret, or null when the caret is not in source text. */
export function characterAt(tx, node, offset) {
  let count = 0
  for (const n of sourceText(tx)) {
    if (n === node) return count + offset
    count += n.length
  }
  return null
}

/**
 * Locate a character as (text node, offset); the end of the line if past it.
 * @param {Node} tx
 * @param {number} character
 * @returns {[Text, number] | null}
 */
function locate(tx, character) {
  let count = 0, /** @type {Text | null} */ last = null
  for (const n of sourceText(tx)) {
    if (character <= count + n.length) return [n, character - count]
    count += n.length
    last = n
  }
  return last ? [last, last.length] : null
}

/** Insert `el` before `character` (a ghost such as an inlay hint). */
export function insertAt(tx, character, el) {
  const at = locate(tx, character)
  if (!at) return tx.append(el)
  const [node, offset] = at
  const rest = node.splitText(offset)
  rest.parentNode.insertBefore(el, rest)
}

/** A DOM Range over [start, end) characters of the line. */
export function rangeOf(tx, start, end) {
  const a = locate(tx, start), b = locate(tx, end)
  if (!a || !b) return null
  const range = document.createRange()
  range.setStart(...a)
  range.setEnd(...b)
  return range
}

/** The caret under a pointer: [text node, offset] or null. */
export function caretAt(x, y) {
  const p = document.caretPositionFromPoint?.(x, y)
  if (p) return [p.offsetNode, p.offset]
  const r = document.caretRangeFromPoint?.(x, y)
  return r ? [r.startContainer, r.startOffset] : null
}

/** What stands for an operation that makes columns, not rows: named `table.column`, with that table's key. */
export function columnCard(n, cards) {
  const owner = cards.find(c => c.type === 'table' && c.columns.some(x => x.producer === n.id))
  const made = owner?.columns.filter(x => x.producer === n.id) ?? []
  return { type: 'op', key: owner?.key ?? n.id, op: n, column: made[0]?.name, rows: owner ? null : n.rows,
    title: owner ? `${owner.title}.${made[0].name}${made.length > 1 ? ` +${made.length - 1}` : ''}` : n.name }
}

/**
 * What each line binds, as `{card, node, key, name}` by line. In .tlane every table is on the line that declares it,
 * under its own `key`, and `name` where an equal one gives the card its title; an operation only where no table
 * is: beside one it is a step inside of it. What a loop returns is on two lines: its binding's, and the `let (…) = loop(…)` it is unpacked by. In Python or Rust each operation is on its
 * definition, once for every table or column that it makes. `data` has its loops expanded.
 */
export function anchorsOf(data, path, built) {
  /** @type {Map<number, Array<{ card: any, node: any, key?: string, name?: string }> & { line: number }>} */
  const anchors = new Map()
  const add = (line, anchor) => {
    if (line == null) return
    if (!anchors.has(line)) anchors.set(line, Object.assign([], { line }))
    anchors.get(line).push(anchor)
  }
  if (!path.endsWith('.tlane')) {
    const here = n => n?.source?.file === path ? n.source.line - 1 : null, own = new Set()
    for (const c of built.cards) if (c.op) { own.add(c.op.id); add(here(c.op), { card: c, node: c.op }) }
    for (const n of new Map(data.nodes.map(n => [n.id, n])).values()) if (!own.has(n.id)) add(here(n), { card: columnCard(n, built.cards), node: n })
    return anchors
  }
  // Several tables of one line are in the order that they are written in.
  const column = t => (t.outer ?? t).range?.start.character ?? 0
  const tables = built.cards.filter(c => c.type === 'table' && c.rowNode).flatMap(c => c.same.map(t => ({ c, t }))).sort((a, b) => column(a.t) - column(b.t))
  const bind = (line, card, node, key, own) => {
    if (!anchors.get(line)?.some(a => a.key === key)) add(line, { card, node, key, ...(own === card.title ? {} : { name: own }) })
  }
  for (const { c, t } of tables)
    if ((t.declaredIn ?? t.file ?? c.file) === path) bind(t.range?.start.line ?? c.op?.line, c, c.rowNode, t.name, t.binding ?? tableName(t.name))
  for (const { c, t } of tables)
    if (t.outer?.file === path) bind(t.outer.range?.start.line, c, t.loops[0].node, t.name, tableName(t.name))
  for (const c of built.cards) if (c.type === 'op') {
    const line = c.op.path === path ? c.op.line : null
    if (!anchors.get(line)?.some(a => a.card.type === 'table')) add(line, { card: c, node: c.op })
  }
  return anchors
}
