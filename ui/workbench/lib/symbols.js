// One glyph per kind of symbol, as editor symbol icons: the shape says what
// the symbol is (table, operation, function, type, actor). A table carries a
// small badge for how it is produced (data, Python, SQL, loop, union, scalar),
// so kinds differ by shape as well as by colour. Drawn inline, no assets.
import { h, s } from './h.js'

const PRODUCED = { input: 'inline or external data', python: 'computed by an operation', sql: 'a SQL view',
  loop: 'a loop', union: 'a union of tables', scalar: 'a scalar' }

const svg = (...children) => s('svg', { class: 'sg', viewBox: '0 0 16 16', 'aria-hidden': 'true' }, ...children)
// Presentation attributes on the elements themselves: the glyph draws right
// even before or without the stylesheet (an SVG path otherwise fills black).
const LINE = { fill: 'none', stroke: 'currentColor', 'stroke-width': 1.3, 'stroke-linecap': 'round', 'stroke-linejoin': 'round' }
const BADGE = { ...LINE, 'stroke-width': 1.5 }
const FILL = { fill: 'currentColor', 'fill-opacity': 0.28, stroke: 'none' }
const DOT = { fill: 'currentColor', stroke: 'none' }
const p = (d, attrs) => s('path', { d, ...attrs })

// The table body, cut away at the bottom right where the badge sits.
const TABLE = 'M1.5 3.5a1 1 0 0 1 1-1h10a1 1 0 0 1 1 1V8M1.5 3.5V12.5a1 1 0 0 0 1 1H8M1.5 6h12M5.5 6v7.5'
const HEADER = 'M2.5 2.5h10a1 1 0 0 1 1 1V6h-12V3.5a1 1 0 0 1 1-1z'
// Badges drawn in the bottom-right 7x7 corner.
const BADGES = {
  input: 'M12.5 9v5M10.3 12l2.2 2.2 2.2-2.2',                       // arrives: a down arrow
  python: 'M10.5 9.3l4 2.7-4 2.7z',                                  // computed: a run mark
  sql: 'M10 9.5h5l-2 2.3v2.7l-1 .5v-3.2z',                           // filtered: a funnel
  loop: 'M14.6 11a2.2 2.2 0 1 1-.7-1.6M14.6 9v2h-2',                 // fed back: a cycle
  union: 'M10.3 9.5v2.3a2.2 2.2 0 0 0 4.4 0V9.5',                    // merged: a cup
  scalar: 'M12.5 12m-1.6 0a1.6 1.6 0 1 0 3.2 0a1.6 1.6 0 1 0-3.2 0',  // one value: a dot
}

/** The glyph of a table produced by `kind` (graph/model.js `kindOf`). */
export function tableSymbol(kind) {
  const k = BADGES[kind] ? kind : 'input'
  return h('span.glyph.' + k, { title: `Table: ${PRODUCED[k]}` },
    svg(p(HEADER, FILL), p(TABLE, LINE), p(BADGES[k], BADGE)))
}

// Rows in and out of a call, drawn small beside the `f`.
const DIGIT = { ...LINE, 'stroke-width': 1.2 }
const DIGITS = { 1: 'M11 2.1L12.6 .9V6.4', N: 'M10.8 6.4V.9l3.8 5.5V.9', M: 'M10.4 6.4V.9l2.4 3.2L15.2 .9v5.5' }
/** `['1', 'N']` of the compiler's invocation summary "1 → N, per row"; null for any other. */
export const rowsOf = invocation => /^([1NM]) → ([1NM])(?=,|$)/.exec(invocation || '')?.slice(1) ?? null

const MARKS = {
  // An operation: `f` with the rows of one call, in above and out below; `f()` when they are not known.
  op: rows => rows
    ? svg(p('M7.6 1.8c-1.6 0-2.2.9-2.4 2.4L4.1 12.8c-.2 1.3-.8 1.8-2 1.8M2.4 6.4h5', LINE), p(DIGITS[rows[0]], DIGIT), p(DIGITS[rows[1]], { ...DIGIT, transform: 'translate(0 8.6)' }))
    : svg(p('M9.5 2.5c-1.6 0-2.2.9-2.4 2.4L6 13.5c-.2 1.3-.8 1.8-2 1.8M4.5 6.5h5', LINE),
      p('M11.5 7.5c-1 1.6-1 4.4 0 6M14 7.5c1 1.6 1 4.4 0 6', LINE)),
  // The other operations, by the badge their tables carry: an arrival, a filter, a cycle, a cup.
  input: () => svg(p('M8 2.5v8M4.7 7.4L8 10.7l3.3-3.3M3 13.5h10', LINE)),
  sql: () => svg(p('M2.5 3h11L9.5 8.2v3.6l-3 1.7V8.2z', LINE)),
  loop: () => svg(p('M13.2 9.4A5.3 5.3 0 1 1 12 4.4M12.6 1.8v3h-3', LINE)),
  union: () => svg(p('M3.5 3v5a4.5 4.5 0 0 0 9 0V3', LINE)),
  // A `.tlane` function: a small graph in a frame.
  function: () => svg(p('M4 2h8a2 2 0 0 1 2 2v8a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2z', LINE),
    s('circle', { cx: 5.6, cy: 5.6, r: 1.4, ...DOT }), s('circle', { cx: 10.4, cy: 10.4, r: 1.4, ...DOT }),
    p('M6.6 6.6l2.8 2.8', LINE)),
  // A record type: a struct outline with fields.
  type: () => svg(p('M2.5 2.5h11v11h-11z', LINE), p('M5 6h6M5 8.5h6M5 11h3.5', LINE)),
  // A stateful actor: a figure with state.
  actor: () => svg(s('circle', { cx: 8, cy: 5, r: 2.6, ...LINE }), p('M3 14c.6-3 2.6-4.5 5-4.5s4.4 1.5 5 4.5', LINE)),
}
const TITLES = { op: 'Operation', input: 'Input data', sql: 'SQL', loop: 'Loop', union: 'Union', function: 'Function', type: 'Type', actor: 'Actor' }

/** The glyph of an operation by its kind (graph/model.js `kindOf`), a `.tlane` function, a type or an actor. `node` is the operation itself, whose call an `f` tells. */
export function symbol(what, node) {
  if (node?.actor) what = 'actor'
  const k = MARKS[what] ? what : 'op'
  return h('span.glyph.sym-' + k, { title: node?.invocation ? `${TITLES[k]}: ${node.invocation}` : TITLES[k] }, MARKS[k](rowsOf(node?.invocation)))
}
