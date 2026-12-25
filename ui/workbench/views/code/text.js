// Positions inside one rendered source line (`.tx`). LSP characters are
// UTF-16 offsets, the same unit as JavaScript strings. Inlay hints live in
// the DOM as `.inlay` ghosts and never count toward an offset.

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

/**
 * Bindings by line: in .tlane the cards whose op or column is defined there;
 * in Python or Rust the cards an operation defined there produces.
 */
export function anchorsOf(data, path, built) {
  const anchors = new Map()
  // `extend` and `pick` keep their base's row op: its line is the base's, and theirs is where they are declared.
  const declared = c => c.table?.file === path ? c.table.range?.start.line : undefined
  const lines = new Set(built.cards.map(declared))
  const lineOf = (c, n) => n === c.op && declared(c) != null && lines.has(n.line) ? declared(c) : n.line
  for (const c of built.cards) for (const n of [c.op, ...c.columns.map(col => col.op && data.nodes.find(x => x.id === col.producer))]) {
    const at = n?.path === path ? lineOf(c, n) : n?.source?.file === path ? n.source.line - 1 : null
    if (at == null) continue
    if (!anchors.has(at)) anchors.set(at, Object.assign([], { line: at }))
    if (!anchors.get(at).some(a => a.card === c && a.node === n)) anchors.get(at).push({ card: c, node: n })
  }
  return anchors
}
