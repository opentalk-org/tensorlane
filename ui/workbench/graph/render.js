// Draw cards (DOM) and wires (SVG) for a placed model. Pure drawing: the
// view owns interaction and passes positions, focus and expansion in.
import { tableSymbol, symbol } from '../lib/symbols.js'
import { describe, describeCard, LABEL } from '../modes.js'
import { state as store, go } from '../lib/store.js'
import { h, s, icon } from '../lib/h.js'
import { compact } from '../lib/format.js'
import { G, visibleColumns, cardHeight, socket, lines, fnLine, fnLines, trunkKey, wireKey } from './layout.js'
import { fnSocket } from './model.js'
import { expand, prevRoute } from './loops.js'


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

function opLine(card) {
  const n = card.op
  if (!n) return null
  const shape = n.invocation || (n.kind === 'Loop' ? `${n.steps ?? '?'} steps` : n.kind === 'Sql' ? 'SQL query' : n.shape)
  const name = card.type === 'op' ? (n.kind === 'Loop' ? 'loop' : n.kind === 'Sql' ? 'sql' : 'op') : n.kind === 'Sql' ? 'sql' : n.name
  return h('div.opline', { dataset: { fn: n.id, summary: summary(n, card, shape) } }, fnName(n, name), shape && h('span.shape', shape))
}

export function cardEl(card, { expanded, selected, column, program = store.data, mark }) {
  const cols = visibleColumns(card, expanded)
  const rows = card.rows ?? card.op?.rows
  // Loop bodies are inlined for this graph only (loops.js).
  const data = expand(program)
  const nodes = new Map((data?.nodes || []).map(n => [n.id, n]))
  const title = card.type === 'table' ? describeCard(card, data?.nodes || []) : describe(card.op || card, card.rows)
  const el = h('div.card', {
    class: [card.type, card.kind, card.temp && 'temp', card.status === 'evicted' && 'evicted', mark && 'mark-' + mark.kind, selected && 'selected'].filter(Boolean).join(' '),
    dataset: { card: card.id }, style: { width: G.width + 'px', height: cardHeight(card, expanded) + 'px' }, tabindex: -1,
  },
  h('div.hd', { title: [card.key, ...card.aliases?.length ? ['also ' + card.aliases.join(', ')] : []].join('\n') },
    card.type === 'table' ? tableSymbol(card.kind) : symbol(card.kind, card.op),
    // Zoomed out, a name wraps at its underscores (theme/graph.css .far).
    h('span.name', card.title.split(/(?<=_)/).flatMap((part, i) => i ? [h('wbr'), part] : [part])),
    card.aliases?.length ? h('span.alias', '+' + card.aliases.length) : null,
    card.table?.exports?.length ? h('span.alias.export', { title: 'Returned by the loop as '
      + card.table.exports.map(k => k.split(':').at(-1)).join(', ') }, 'out') : null,
    h('span.grow'),
    rows != null && h('span.rows', `${compact(rows)} ${rows === 1 ? 'row' : 'rows'}`),
    // A long name keeps its room: the state shrinks to its dot (word in the tooltip).
    // `mark`: how the card changed (Changes), null when it did not; it replaces the run's state.
    mark !== undefined ? mark && h('span.mark', { title: mark.title }, mark.word) : state(card.status, title, card.title.length + (rows != null ? String(compact(rows)).length + 5 : 0) > 13)),
  card.opLine && opLine(card),
  lines(card, expanded).map(l => l.section ? section(nodes.get(l.section), card) : h('div.col', {
    class: [column === l.column.name && selected && 'selected', l.column.key && 'key'].filter(Boolean).join(' '),
    dataset: { column: l.column.name },
    title: `${l.column.name}: ${l.column.type}${l.column.key ? ', key' : ''}`,
  },
  l.column.key && icon('key', 'keyi'),
  h('span.cname', l.column.name),
  h('span.ctype', l.column.type))),
)
  // Sockets sit on the card edge; colors follow the column's type family.
  // Only sockets a wire uses are drawn in full; the rest appear on hover.
  const wired = (side, key) => card.wired?.[side].has(key) ? '.wired' : ''
  for (const side of ['in', 'out']) {
    el.append(h('i.sock.row.' + side + wired(side, ''), { style: { top: G.header / 2 - 4 + 'px' } }))
    for (const c of cols) el.append(h('i.sock.' + side + '.t-' + family(c.type) + wired(side, c.name),
      { style: { top: socket(card, c.name, side, expanded).y - 4 + 'px' } }))
  }
  // Hover shows what reads what inside the card: a function line lights the
  // columns it reads; a column lights the functions reading it.
  const reads = readsOf(card)
  el.addEventListener('mouseover', e => {
    const fn = e.target.closest('.sec')?.dataset.fn, col = e.target.closest('.col')?.dataset.column
    for (const c of el.querySelectorAll('.col')) c.classList.toggle('reads', Boolean(fn && reads.get(fn)?.has(c.dataset.column)))
    for (const x of el.querySelectorAll('.sec')) x.classList.toggle('reads', Boolean(col && reads.get(x.dataset.fn)?.has(col)))
  })
  el.addEventListener('mouseleave', () => { for (const x of el.querySelectorAll('.reads')) x.classList.remove('reads') })
  // A producer's line takes the wires of its inputs from other cards.
  for (const id of fnLines(card, expanded)) el.append(h('i.sock.in.fn' + wired('in', fnSocket(id)),
    { style: { top: fnLine(card, id, expanded) - 4 + 'px' } }))
  return el
}

/**
 * A producer's section row inside a card: its name with the arguments it
 * reads, as the code writes them (`compute_snr(audio)`; a column of this card
 * by name, another table's as `table.column`), then its state.
 */
/** The call, its shape and its state: the last lines of a function's hover (hover.js). */
function summary(n, card, shape) {
  // The `row` slot aligns a per-row call with its table; it is no argument.
  const args = [...new Set(n.inputs.filter(e => e.slot !== 'row').map(e => argument(e, card)).filter(Boolean))]
  const call = n.kind === 'Sql' ? null : n.kind === 'Loop' ? 'loop' : `${n.name}(${args.join(', ')})`
  return [call, shape, n.status && `${LABEL[n.status] ?? n.status}: ${describe(n, n.rows)}`].filter(Boolean).join('\n')
}

function section(n, card) {
  if (!n || n.kind === 'Input') return h('div.sec', h('span.fn.plain', 'stored input'))
  const shape = n.invocation || (n.kind === 'Sql' ? 'SQL query' : n.shape)
  // Arguments and state show in the hover (hover.js); hovering also lights
  // the columns read (`readsOf`). The state is a dot here.
  return h('div.sec', { dataset: { fn: n.id, summary: summary(n, card, shape) } },
    fnName(n, n.kind === 'Sql' ? 'sql' : n.name), h('span.grow'), n.status && h('i.dot.' + n.status))
}

/** The word for a state ("reused", "recompute", …), colored by it. */
function state(status, title, compact = false) {
  if (!status) return null
  return h('span.st.' + status, { title: compact ? `${LABEL[status] ?? status}: ${title}` : title },
    h('i.dot.' + status), !compact && (LABEL[status] ?? status))
}

/** Smooth horizontal spline between two sockets, like node editors. */
/** An orthogonal route through `pts` with rounded corners. */
export function routePath(pts, r = 7) {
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
export function path(a, b) {
  const dx = Math.max(40, Math.abs(b.x - a.x) * .45)
  return `M${a.x},${a.y} C${a.x + dx},${a.y} ${b.x - dx},${b.y} ${b.x},${b.y}`
}

/**
 * Wires for the current focus. Without focus, parallel column wires between
 * the same two cards bundle into one labelled wire; with focus, every column
 * wire touching the focused cards is drawn individually.
 */
export function wireEls(model, at, { focus, expanded, routes, moved, boxes = [] }) {
  const byId = new Map(model.cards.map(c => [c.id, c]))
  const lanes = new Map()   // previous-iteration wires per loop box
  // Every column read is its own wire, from the column to the line reading it.
  const out = [], trunks = trunkGroups(model.wires)
  // A route (layout.js `place`) holds while a card sits where the layout put it, at the size it was routed at.
  const placed = c => !moved?.has(c.id) && cardHeight(c, expanded.has(c.id)) === cardHeight(c, false)
  for (const w of model.wires) {
    const touched = focus && (focus.has(w.from.card) || focus.has(w.to.card))
    const a = byId.get(w.from.card), b = byId.get(w.to.card)
    const pa = at(a), pb = at(b)
    if (!pa || !pb) continue
    const sa = socket(a, w.from.column, 'out', expanded.has(a.id)), sb = socket(b, w.to.column, 'in', expanded.has(b.id))
    const p0 = { x: pa.x + sa.x, y: pa.y + sa.y }, p1 = { x: pb.x + sb.x, y: pb.y + sb.y }
    const type = w.from.column != null ? a.columns.find(c => c.name === w.from.column)?.type : null
    const cls = ['wire', w.kind, 't-' + family(type), touched && 'hot'].filter(Boolean).join(' ')
    if (w.kind === 'prev') {
      // Along the bottom of the reader's loop box, one lane per wire, below both
      // cards: as routed (layered/channels.js), else beside the cards as they are.
      const loop = b.scopes.findLast(sc => sc.kind === 'loop')?.key, box = boxes.find(x => x.key === loop)
      const lane = lanes.get(loop) ?? 0
      lanes.set(loop, lane + 1)
      const below = Math.max(pa.y + cardHeight(a, expanded.has(a.id)), pb.y + cardHeight(b, expanded.has(b.id))) + 8
      const low = Math.max(below, box ? box.y + box.height - 6 - 5 * lane : below + 6 * lane)
      const pts = placed(a) && placed(b) && routes?.get(wireKey(w)) || prevRoute(p0, p1, low), dataset = { from: w.from.card, to: w.to.card }
      out.push(s('path', { class: cls, d: routePath(pts), dataset }),
        s('text', { class: 'prev-label', x: (pts[2].x + pts[3].x) / 2, y: pts[2].y - 5, 'text-anchor': 'middle', dataset }, 'prev'))
      continue
    }
    // Columns of one card read by one line leave as their own short wires and
    // join into one trunk with a count (`trunks` below), so they never cross.
    // Hovering or selecting either card splits the bundle into its wires.
    const group = !touched && w.from.column != null && w.to.column != null && trunks.get(trunkKey(w))
    if (group?.size > 1) { group.ends.push({ p0, p1, cls, w }); continue }
    const key = w.from.card + '|' + (w.from.column ?? '') + '|' + w.to.card + '|' + (w.to.column ?? '')
    const route = placed(a) && placed(b) && routes?.get(key)
    out.push(s('path', { class: cls, d: route ? routePath(route) : path(p0, p1), dataset: { from: w.from.card, to: w.to.card } }))
  }
  for (const [key, { ends }] of trunks) {
    if (ends.length < 2) continue
    const { from, to } = ends[0].w
    out.push(...trunk(ends, placed(byId.get(from.card)) && placed(byId.get(to.card)) && routes?.get('trunk:' + key)))
  }
  return out
}

/** Wires grouped by (source card, target card, target line); `size` is the count. */
function trunkGroups(wires) {
  const groups = new Map()
  for (const w of wires) {
    if (w.kind === 'prev' || w.from.column == null || w.to.column == null) continue
    const g = groups.get(trunkKey(w)) ?? { size: 0, ends: [] }
    g.size++
    groups.set(trunkKey(w), g)
  }
  return groups
}

/**
 * One bundle drawn as a comb: each column runs straight right into a vertical
 * spine beside the source card, and one trunk, its count at the middle,
 * leaves the spine at its route's start (the layout puts it at the height
 * nearest the trunk's next hop), else at the height nearest the target.
 */
function trunk(ends, route) {
  const p1 = ends[0].p1, starts = ends.map(e => e.p0)
  const spine = route ? route[0].x : Math.max(...starts.map(p => p.x)) + 8
  const ys = starts.map(p => p.y), top = Math.min(...ys), bottom = Math.max(...ys)
  const join = route ? route[0] : { x: spine, y: Math.min(bottom, Math.max(top, p1.y)) }
  const hot = ends.some(e => e.cls.includes('hot'))
  const dataset = { from: ends[0].w.from.card, to: ends[0].w.to.card }
  // The count sits on the trunk's first run, at its join's own height, so
  // trunks from one card keep their counts apart; on its longest if that is short.
  const mid = !route ? { x: (join.x + p1.x) / 2, y: (join.y + p1.y) / 2 }
    : route[1].x - route[0].x >= 28 ? { x: (route[0].x + route[1].x) / 2, y: route[0].y } : longest(route)
  const cls = ['wire', 'trunk', ends[0].w.kind, hot && 'hot'].filter(Boolean).join(' ')
  return [
    ...ends.map(e => s('path', { class: e.cls, d: `M${e.p0.x},${e.p0.y}H${spine}`, dataset })),
    s('path', { class: cls, d: `M${spine},${Math.min(top, join.y)}V${Math.max(bottom, join.y)}`, dataset }),
    s('path', { class: cls, d: route ? routePath(route) : path(join, p1), dataset }),
    s('g', { class: 'badge', transform: `translate(${mid.x},${mid.y})`, dataset },
      s('title', {}, ends.map(e => e.w.from.column).join(', ')),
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

export function groupEl(g) {
  return h('div.group', { style: { left: g.x + 'px', top: g.y + 'px', width: g.width + 'px', height: g.height + 'px' } },
    h('span.label', icon('file'), g.file))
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
function argument(e, card) {
  // An op's outputs are addressed by port and position (`ordinal`); a
  // table's own columns are the outputs filling them, whatever their field names.
  const own = card.columns.find(c => c.producer === e.id && (e.ordinal != null
    ? (c.port || '') === (e.port || '') && c.ordinal === e.ordinal : c.name === e.column))
  if (own) return own.name
  const t = (expand(store.data)?.tables || []).find(t => t.row.node === e.id || Object.values(t.producers || {}).some(r => r.node === e.id))
  const table = t && (t.binding ?? t.name.split(':').at(-1))
  if (!table) return null   // a constant or an internal step: its value is in the code
  return e.column ? `${table}.${e.column}` : table
}

/** For each section's function, the names of this card's columns it reads. */
function readsOf(card) {
  const nodes = new Map((expand(store.data)?.nodes || []).map(n => [n.id, n]))
  const out = new Map()
  for (const l of lines(card, true)) {
    const n = l.section && nodes.get(l.section)
    if (!n) continue
    out.set(n.id, new Set(n.inputs.filter(e => e.slot !== 'row').map(e => card.columns.find(c => c.producer === e.id && (e.ordinal != null
      ? (c.port || '') === (e.port || '') && c.ordinal === e.ordinal : c.name === e.column))?.name).filter(Boolean)))
  }
  return out
}
