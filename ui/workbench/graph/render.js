// Draw cards and boxes (DOM) and wires (SVG) of a placed model. Pure drawing:
// scene.js decides what is drawn and marks what is selected, in focus or found.
import { tableSymbol, symbol } from '../lib/symbols.js'
import { describe, describeCard, LABEL } from '../modes.js'
import { state as store, go } from '../lib/store.js'
import { h, s, icon } from '../lib/h.js'
import { compact } from '../lib/format.js'
import { G, visibleColumns, cardHeight, sockets, lines, fnLines, trunkKey, wireKey } from './layout.js'
import { fnSocket } from './model.js'
import { expand, prevRoute } from './loops.js'
import { depExtras } from '../views/deps/imports.js'

/** Type family drives socket and wire color, as in node editors. */
export function family(type) {
  const t = String(type || '').replace(/\?$/, '')
  if (/^(list|array|tensor)/.test(t)) return 'list'
  if (/^(int|uint|float|i\d|u\d|f\d|decimal)/i.test(t)) return 'num'
  if (/^(str|utf8|string)/i.test(t)) return 'str'
  if (/^(bool)/i.test(t)) return 'bool'
  if (/^(bytes|binary|blob)/i.test(t)) return 'bytes'
  if (/^(date|time|timestamp)/i.test(t)) return 'time'
  return t ? 'obj' : 'row'
}

function opLine(card, index) {
  const n = card.op
  if (!n) return null
  const shape = n.invocation || (n.kind === 'Loop' ? `${n.steps ?? '?'} steps` : n.kind === 'Sql' ? 'SQL query' : n.shape)
  const name = card.type === 'op' ? (n.kind === 'Loop' ? 'loop' : n.kind === 'Sql' ? 'sql' : 'op') : n.kind === 'Sql' ? 'sql' : n.name
  return h('div.opline', { dataset: { fn: n.id, summary: summary(n, card, shape, index) } }, fnName(n, name), shape && h('span.shape', shape))
}

/**
 * What every card of a program looks up, built once: its operations by id and the first table that each fills.
 * Loop bodies are inlined for this graph only (loops.js).
 */
const indices = new WeakMap()
function indexOf(program) {
  if (!program) return { nodes: new Map(), filled: new Map() }
  if (!indices.has(program)) {
    const data = expand(program), filled = new Map()
    for (const t of data.tables || []) for (const r of [t.row, ...Object.values(t.producers || {})]) if (!filled.has(r.node)) filled.set(r.node, t)
    indices.set(program, { nodes: new Map((data.nodes || []).map(n => [n.id, n])), filled })
  }
  return indices.get(program)
}

/**
 * A card. `run` runs its table, for one that can run; the keyboard has it in the card's menu. A `far` card is too
 * small to read its columns: it has only what theme/graph.css .far shows of the header. `same`: unchanged beside changes.
 */
export function cardEl(card, { far = false, program = store.data, mark, same = false, run = null }) {
  const rows = card.rows ?? card.op?.rows
  const index = indexOf(program)
  const title = card.type === 'table' ? describeCard(card, index.nodes) : describe(card.op || card, card.rows)
  const words = card.title.split(/(?<=_)/)
  const el = h('div.card', {
    class: [card.type, card.kind, card.temp && 'temp', card.status === 'evicted' && 'evicted', mark && 'mark-' + mark.kind, same && 'same'].filter(Boolean).join(' '),
    dataset: { card: card.id }, style: { width: G.width + 'px', height: cardHeight(card, false) + 'px' }, tabindex: -1,
  },
  h('div.hd', { title: [card.key, ...card.aliases?.length ? ['also ' + card.aliases.join(', ')] : []].join('\n') },
    !far && (card.type === 'table' ? tableSymbol(card.kind) : symbol(card.kind, card.op)),
    run && h('button.card-run', { title: `Run ${card.key}`, 'aria-label': `Run ${card.title}`, tabindex: -1, onClick: e => { e.stopPropagation(); run() } }, icon('play')),
    // Zoomed out, a name wraps at its underscores, as large as its longest word allows (theme/graph.css .far).
    h('span.name', { style: `--word: ${words.reduce((most, word) => Math.max(most, word.length), 0)}` }, words.flatMap((part, i) => i ? [h('wbr'), part] : [part])),
    !far && [
      card.aliases?.length ? h('span.alias', '+' + card.aliases.length) : null,
      card.table?.exports?.length ? h('span.alias.export', { title: 'Returned by the loop as '
        + card.table.exports.map(k => k.split(':').at(-1)).join(', ') }, 'out') : null,
      h('span.grow'),
      rows != null && h('span.rows', `${compact(rows)} ${rows === 1 ? 'row' : 'rows'}`)],
    // A long name keeps its room: the state shrinks to its dot (word in the tooltip).
    // `mark`: how the card changed (Changes), null when it did not; it replaces the run's state.
    mark !== undefined ? mark && h('span.mark', { title: mark.title }, mark.word) : state(card.status, title, card.title.length + (rows != null ? String(compact(rows)).length + 5 : 0) > 13)))
  if (!far) body(el, card, index)
  return el
}

/** What a card has below its header, and the sockets on its edge. */
function body(el, card, index) {
  const cols = visibleColumns(card)
  el.append(...[card.opLine && opLine(card, index), ...lines(card, false).map(l => l.section ? section(index.nodes.get(l.section), card, index) : h('div.col', {
    class: l.column.key ? 'key' : null,
    dataset: { column: l.column.name },
    title: `${l.column.name}: ${l.column.type}${l.column.key ? ', key' : ''}`,
  },
  l.column.key && icon('key', 'keyi'),
  h('span.cname', l.column.name),
  h('span.ctype', l.column.type)))].filter(Boolean))
  // Sockets sit on the card edge; colors follow the column's type family.
  // Only sockets a wire uses are drawn in full; the rest appear on hover.
  const at = sockets(card, false)
  const wired = (side, key) => card.wired?.[side].has(key) ? '.wired' : ''
  for (const side of ['in', 'out']) {
    el.append(h('i.sock.row.' + side + wired(side, ''), { style: { top: G.header / 2 - 4 + 'px' } }))
    for (const c of cols) el.append(h('i.sock.' + side + '.t-' + family(c.type) + wired(side, c.name),
      { style: { top: at.get(c.name) - 4 + 'px' } }))
  }
  // Hover shows what reads what inside the card: a function line lights the
  // columns it reads; a column lights the functions reading it.
  let reads = null
  el.addEventListener('mouseover', e => {
    reads ??= readsOf(card, index)
    const fn = e.target.closest('.sec')?.dataset.fn, col = e.target.closest('.col')?.dataset.column
    for (const c of el.querySelectorAll('.col')) c.classList.toggle('reads', Boolean(fn && reads.get(fn)?.has(c.dataset.column)))
    for (const x of el.querySelectorAll('.sec')) x.classList.toggle('reads', Boolean(col && reads.get(x.dataset.fn)?.has(col)))
  })
  el.addEventListener('mouseleave', () => { for (const x of el.querySelectorAll('.reads')) x.classList.remove('reads') })
  // A producer's line takes the wires of its inputs from other cards.
  for (const id of fnLines(card, false)) el.append(h('i.sock.in.fn' + wired('in', fnSocket(id)),
    { style: { top: at.get(fnSocket(id)) - 4 + 'px' } }))
}

/**
 * A producer's section row inside a card: its name with the arguments it
 * reads, as the code writes them (`compute_snr(audio)`; a column of this card
 * by name, another table's as `table.column`), then its state.
 */
/** The call, its shape and its state: the last lines of a function's hover (hover.js). */
function summary(n, card, shape, index) {
  // The `row` slot aligns a per-row call with its table; it is no argument.
  const args = [...new Set(n.inputs.filter(e => e.slot !== 'row').map(e => argument(e, card, index)).filter(Boolean))]
  const call = n.kind === 'Sql' ? null : n.kind === 'Loop' ? 'loop' : `${n.name}(${args.join(', ')})`
  return [call, shape, n.status && `${LABEL[n.status] ?? n.status}: ${describe(n, n.rows)}`].filter(Boolean).join('\n')
}

function section(n, card, index) {
  if (!n || n.kind === 'Input') return h('div.sec', h('span.fn.plain', 'stored input'))
  const shape = n.invocation || (n.kind === 'Sql' ? 'SQL query' : n.shape)
  // Arguments and state show in the hover (hover.js); hovering also lights
  // the columns read (`readsOf`). The state is a dot here.
  return h('div.sec', { dataset: { fn: n.id, summary: summary(n, card, shape, index) } },
    fnName(n, n.kind === 'Sql' ? 'sql' : n.name), h('span.grow'), n.status && h('i.dot.' + n.status))
}

/** The word for a state ("reused", "recompute", …), colored by it. */
function state(status, title, compact = false) {
  if (!status) return null
  return h('span.st.' + status, { title: compact ? `${LABEL[status] ?? status}: ${title}` : title },
    h('i.dot.' + status), !compact && (LABEL[status] ?? status))
}

/** An orthogonal route through `pts` with rounded corners. */
function routePath(pts, r = 7) {
  let d = `M${pts[0].x},${pts[0].y}`
  for (let i = 1; i < pts.length - 1; i++) {
    const p = pts[i], a = pts[i - 1], b = pts[i + 1]
    const k = Math.min(r, Math.hypot(p.x - a.x, p.y - a.y) / 2, Math.hypot(b.x - p.x, b.y - p.y) / 2)
    const ux = Math.sign(p.x - a.x), uy = Math.sign(p.y - a.y), vx = Math.sign(b.x - p.x), vy = Math.sign(b.y - p.y)
    d += ` L${p.x - ux * k},${p.y - uy * k} Q${p.x},${p.y} ${p.x + vx * k},${p.y + vy * k}`
  }
  const z = pts.at(-1)
  return d + ` L${z.x},${z.y}`
}
/** Smooth horizontal spline between two sockets, like node editors. */
const bend = (a, b) => Math.max(40, Math.abs(b.x - a.x) * .45)
function path(a, b) {
  const dx = bend(a, b)
  return `M${a.x},${a.y} C${a.x + dx},${a.y} ${b.x - dx},${b.y} ${b.x},${b.y}`
}

/**
 * What is drawn between the cards: every wire by itself, except that the columns of one card that one line reads
 * leave as their own short wires and join into one trunk with a count, so they never cross. Their group
 * has several `ends` and can also be drawn `split` into its wires, which hovering or selecting a card does whose lineage has both its cards.
 * Bundles come last, over the other wires.
 */
export function wireGroups(model) {
  const cards = new Map(model.cards.map(c => [c.id, c])), heights = new Map(model.cards.map(c => [c.id, sockets(c, false)]))
  const height = end => (end.column == null ? null : heights.get(end.card).get(end.column)) ?? G.header / 2
  const groups = new Map(), lanes = new Map()   // previous-iteration wires per loop box
  for (const w of model.wires) {
    const a = cards.get(w.from.card), b = cards.get(w.to.card)
    if (!a || !b) continue
    const prev = w.kind === 'prev', key = wireKey(w)
    const id = !prev && w.from.column != null && w.to.column != null ? 'trunk:' + trunkKey(w) : key
    if (!groups.has(id)) {
      const loop = prev ? b.scopes.findLast(sc => sc.kind === 'loop')?.key : null, lane = lanes.get(loop) ?? 0
      if (prev) lanes.set(loop, lane + 1)
      groups.set(id, { id, from: a.id, to: b.id, prev, loop, lane, ends: [] })
    }
    const type = w.from.column != null ? a.columns.find(c => c.name === w.from.column)?.type : null
    groups.get(id).ends.push({ key, kind: w.kind, column: w.from.column, cls: `wire ${w.kind} t-${family(type)}`, from: height(w.from), to: height(w.to) })
  }
  const bundled = g => Number(g.ends.length > 1)
  return [...groups.values()].sort((a, b) => bundled(a) - bundled(b))
}

/**
 * Where a group runs between its cards `a` and `b` as they are now: the ends of its wires with their `routes`, and
 * its trunk's. `routes` is null once a card moved: a route (layout.js `place`) holds while both sit where the layout
 * put them. `box` is the loop's, for a previous-iteration wire.
 */
export function trace(group, a, b, routes, box) {
  const ends = group.ends.map(e => ({ p0: { x: a.x + G.width, y: a.y + e.from }, p1: { x: b.x, y: b.y + e.to }, route: routes?.get(e.key) }))
  if (group.prev && !ends[0].route) {
    // Along the bottom of the reader's loop box, one lane per wire, below both
    // cards: as routed (layered/channels.js), else beside the cards as they are.
    const below = Math.max(a.y + a.h, b.y + b.h) + 8
    ends[0].route = prevRoute(ends[0].p0, ends[0].p1, Math.max(below, box ? box.y + box.h - 6 - 5 * group.lane : below + 6 * group.lane))
  }
  return { ends, trunk: ends.length > 1 ? routes?.get(group.id) : undefined }
}

/** The rectangle that holds a traced group, bundled or split, with its labels. */
export function traceBox({ ends, trunk }) {
  let x0 = Infinity, y0 = Infinity, x1 = -Infinity, y1 = -Infinity
  const take = (x, y) => { x0 = Math.min(x0, x); y0 = Math.min(y0, y); x1 = Math.max(x1, x); y1 = Math.max(y1, y) }
  for (const { p0, p1, route } of ends) {
    take(p0.x, p0.y)
    take(p1.x, p1.y)
    if (route) for (const p of route) take(p.x, p.y)
    else { take(p0.x + bend(p0, p1), p0.y); take(p1.x - bend(p0, p1), p1.y) }
  }
  for (const p of trunk ?? []) take(p.x, p.y)
  const pad = 24
  return { x: x0 - pad, y: y0 - pad, w: x1 - x0 + 2 * pad, h: y1 - y0 + 2 * pad }
}

/** A traced group's drawing: one path, or a `g` of its parts. */
export function wireEl(group, { ends, trunk: route }, split) {
  const lines = () => ends.map(({ p0, p1, route }, i) => s('path', { class: group.ends[i].cls, d: route ? routePath(route) : path(p0, p1) }))
  if (group.prev) {
    const pts = ends[0].route
    return s('g', {}, lines(), s('text', { class: 'prev-label', x: (pts[2].x + pts[3].x) / 2, y: pts[2].y - 5, 'text-anchor': 'middle' }, 'prev'))
  }
  if (ends.length === 1) return lines()[0]
  return s('g', {}, split ? lines() : trunk(group, ends, route))
}

/**
 * One bundle drawn as a comb: each column runs straight right into a vertical
 * spine beside the source card, and one trunk, its count at the middle,
 * leaves the spine at its route's start (the layout puts it at the height
 * nearest the trunk's next hop), else at the height nearest the target.
 */
function trunk(group, ends, route) {
  const p1 = ends[0].p1, starts = ends.map(e => e.p0)
  const spine = route ? route[0].x : Math.max(...starts.map(p => p.x)) + 8
  const ys = starts.map(p => p.y), top = Math.min(...ys), bottom = Math.max(...ys)
  const join = route ? route[0] : { x: spine, y: Math.min(bottom, Math.max(top, p1.y)) }
  // The count sits on the trunk's first run, at its join's own height, so
  // trunks from one card keep their counts apart; on its longest if that is short.
  const mid = !route ? { x: (join.x + p1.x) / 2, y: (join.y + p1.y) / 2 }
    : route[1].x - route[0].x >= 28 ? { x: (route[0].x + route[1].x) / 2, y: route[0].y } : longest(route)
  const cls = 'wire trunk ' + group.ends[0].kind
  return [
    ...starts.map((p, i) => s('path', { class: group.ends[i].cls, d: `M${p.x},${p.y}H${spine}` })),
    s('path', { class: cls, d: `M${spine},${Math.min(top, join.y)}V${Math.max(bottom, join.y)}` }),
    s('path', { class: cls, d: route ? routePath(route) : path(join, p1) }),
    s('g', { class: 'badge', transform: `translate(${mid.x},${mid.y})` },
      s('title', {}, group.ends.map(e => e.column).join(', ')),
      s('rect', { x: -10, y: -8, width: 20, height: 16, rx: 8 }), s('text', { 'text-anchor': 'middle', y: 3.5 }, String(ends.length))),
  ]
}

/** The middle of the longest segment of a route. */
function longest(pts) {
  let best = 0, at = pts[0]
  for (let i = 1; i < pts.length; i++) {
    const a = pts[i - 1], b = pts[i], len = Math.abs(b.x - a.x) + Math.abs(b.y - a.y)
    if (len > best) { best = len; at = { x: (a.x + b.x) / 2, y: (a.y + b.y) / 2 } }
  }
  return at
}

const GLYPH = { file: 'file', fn: 'method', loop: 'refresh', dep: 'link' }
/** The box of a scope (file, fn call, loop, dependency). `states`: a loop's box says how far the loop is. */
export const frameEl = (box, states) => h('div.frame.' + box.kind, { title: box.at ? `${box.at.file}:${box.at.range.start.line + 1}` : box.label },
  h('span.label', icon(GLYPH[box.kind] || 'file'), box.label, box.kind === 'dep' && depExtras(box), box.kind === 'loop' && states && loopState(box.node)))

/** A loop box carries its loop's state: its body's operations have none of their own. */
function loopState(n) {
  const st = n?.status
  return st && h('span.st.' + st, { title: describe(n, n.rows) }, h('i.dot.' + st), LABEL[st] ?? st)
}

/**
 * An operation's name; when its definition is known (loaded with the
 * program, so no request) a click opens it instead of selecting the card.
 */
function fnName(n, label) {
  const at = n.source
  if (!at?.file) return h('span.fn', label)
  return h('span.fn.link', {
    onClick: e => { e.stopPropagation(); go.source(at.file, at.line - 1) } }, label)
}

/** How an input reads in a call: a column of this card by name, else `table.column`. */
function argument(e, card, { filled }) {
  // An op's outputs are addressed by port and position (`ordinal`); a
  // table's own columns are the outputs filling them, whatever their field names.
  const own = card.columns.find(c => c.producer === e.id && (e.ordinal != null
    ? (c.port || '') === (e.port || '') && c.ordinal === e.ordinal : c.name === e.column))
  if (own) return own.name
  const t = filled.get(e.id)
  const table = t && (t.binding ?? t.name.split(':').at(-1))
  if (!table) return null   // a constant or an internal step: its value is in the code
  return e.column ? `${table}.${e.column}` : table
}

/** For each section's function, the names of this card's columns it reads. */
function readsOf(card, { nodes }) {
  const out = new Map()
  for (const l of lines(card, true)) {
    const n = l.section && nodes.get(l.section)
    if (!n) continue
    out.set(n.id, new Set(n.inputs.filter(e => e.slot !== 'row').map(e => card.columns.find(c => c.producer === e.id && (e.ordinal != null
      ? (c.port || '') === (e.port || '') && c.ordinal === e.ordinal : c.name === e.column))?.name).filter(Boolean)))
  }
  return out
}
