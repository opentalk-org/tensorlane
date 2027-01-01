// Card geometry and placement. Cards have fixed sockets: the header carries
// the row (whole table) socket, each column row its own socket. The layered
// layout (layered/place.js) places cards and boxes and routes every wire off
// the main thread; a dragged card's wires fall back to splines until the
// next layout. ELK stays for the dependency map only.
import { worker as startWorker } from '../lib/platform.js'
import { fnSocket } from './model.js'

export const G = { width: 244, header: 34, opline: 22, section: 22, row: 21, pad: 8 }

/** Columns a card shows: always all of them (a fold hides what a reader needs). */
export const visibleColumns = (card, _expanded = false) => card.columns

/**
 * The card body top to bottom: a section row where the producer changes
 * (only on cards filled by several producers; the op line already names the
 * row producer), then its columns. `{section: nodeId}` or `{column}`.
 */
export function lines(card, expanded) {
  const cols = visibleColumns(card, expanded)
  const multi = new Set(cols.map(c => c.producer)).size > 1
  const out = []
  let last = card.opLine ? card.row?.node ?? card.op?.id : undefined
  for (const c of cols) {
    if (multi && c.producer !== last) { out.push({ section: c.producer }); last = c.producer }
    out.push({ column: c })
  }
  return out
}
const lineHeight = l => l.section ? G.section : G.row

/**
 * The height of every socket of a card but the header's: its columns by name,
 * its producers' lines (op line or section) by `fnSocket`.
 * @returns {Map<string, number>}
 */
export function sockets(card, expanded) {
  const out = new Map(), put = (key, y) => { if (!out.has(key)) out.set(key, y) }
  if (card.opLine && card.op) put(fnSocket(card.op.id), G.header + G.opline / 2)
  let y = G.header + (card.opLine ? G.opline : 0)
  for (const l of lines(card, expanded)) {
    l.section ? put(fnSocket(l.section), y + G.section / 2) : put(l.column.name, y + G.row / 2 + 2)
    y += lineHeight(l)
  }
  return out
}

/** Producers with an input socket on their line: the op line's, then each section's. What makes the rows has a
 * section only where it is not the card's own operation: an input, or what an `extend` inherits. Its inputs are not here. */
export const fnLines = (card, expanded) => [
  ...card.opLine && card.op ? [card.op.id] : [],
  ...lines(card, expanded).filter(l => l.section && l.section !== card.row?.node).map(l => l.section)]

export function cardHeight(card, expanded) {
  const body = lines(card, expanded)
  return G.header + (card.opLine ? G.opline : 0) + body.reduce((a, l) => a + lineHeight(l), 0)
    + (body.length || card.opLine ? G.pad : 0)
}
/** Socket position relative to the card origin. `column` null is the header socket. */
export function socket(card, column, side, expanded) {
  // A column the card does not show ends at the header.
  return { x: side === 'in' ? 0 : G.width, y: (column == null ? null : sockets(card, expanded).get(column)) ?? G.header / 2 }
}

// Exported for the dependency map (views/deps/page.js), which shares the worker.
let worker, serial = 0
const pending = new Map()
export function elk(graph) {
  worker ??= Object.assign(startWorker('workbench/graph/layout.worker.js'), {
    onmessage: ({ data }) => {
      const p = pending.get(data.id)
      pending.delete(data.id)
      data.error ? p.reject(Error(data.error)) : p.resolve(data.graph)
    },
    onerror: e => {
      worker.terminate()
      worker = null   // the next layout starts another
      for (const p of pending.values()) p.reject(Error(e.message || 'Layout worker failed'))
      pending.clear()
    },
  })
  const id = ++serial
  return new Promise((resolve, reject) => { pending.set(id, { resolve, reject }); worker.postMessage({ id, graph }) })
}

/** A previous-iteration wire can have the ends of another one: both of its cards may be a collapsed `fn` (collapse.js). */
export const wireKey = w => w.from.card + '|' + (w.from.column ?? '') + '|' + w.to.card + '|' + (w.to.column ?? '') + (w.kind === 'prev' ? '|prev' : '')
/** Column wires from one card into one line of another bundle into a trunk. */
export const trunkKey = w => w.from.card + '|' + w.to.card + '|' + w.to.column

let placer, placed = 0
const waiting = new Map()
/**
 * Place cards and boxes and route every wire (layered/place.js, in
 * place.worker.js). `seed` holds each card's top in the last layout, so a
 * small change to the graph moves little. Returns card positions, boxes (each its
 * scope with depth and rectangle) and routes, all in root coordinates. Route
 * keys are `wireKey` for each wire and `'trunk:' + trunkKey` for each trunk's
 * leg from its comb.
 */
export async function place(cards, links, seed = new Map()) {
  const input = layoutInput(cards, links, seed)
  placer ??= Object.assign(startWorker('workbench/graph/place.worker.js', { type: 'module' }), {
    onmessage: ({ data }) => {
      const p = waiting.get(data.id)
      waiting.delete(data.id)
      data.error ? p.reject(Error(data.error)) : p.resolve(data.out)
    },
    onerror: e => {
      placer.terminate()
      placer = null   // the next layout starts another
      for (const p of waiting.values()) p.reject(Error(e.message || 'Layout worker failed'))
      waiting.clear()
    },
  })
  const id = ++placed
  const out = await new Promise((resolve, reject) => { waiting.set(id, { resolve, reject }); placer.postMessage({ id, input }) })
  return placedGraph(cards, out)
}

/** The worker's input: plain card sizes, scopes and socket heights. */
export function layoutInput(cards, links, seed = new Map()) {
  // A lone file is no box; every fn call, loop and dependency is.
  const skip = new Set(cards.map(c => c.scopes[0].key)).size > 1 ? 0 : 1
  const index = new Map(cards.map((c, i) => [c.id, i]))
  // Source order: files as the model lists them, then lines.
  const fileRank = new Map()
  for (const c of cards) if (!fileRank.has(c.file)) fileRank.set(c.file, fileRank.size)
  const line = c => c.members ? line(c.members[0]) : c.op?.line ?? c.rowNode?.line ?? c.table?.range?.start.line ?? 0
  const wires = [], prev = []
  for (const w of links) {
    const a = cards[index.get(w.from.card)], b = cards[index.get(w.to.card)]
    if (!a || !b) continue
    // A loop's previous-iteration wire runs back below its cards, one lane each.
    if (w.kind === 'prev') {
      prev.push({ key: wireKey(w), from: index.get(a.id), to: index.get(b.id),
        fy: socket(a, w.from.column, 'out', false).y, ty: socket(b, w.to.column, 'in', false).y })
      continue
    }
    wires.push({ key: wireKey(w), from: index.get(a.id), to: index.get(b.id),
      fy: socket(a, w.from.column, 'out', false).y, ty: socket(b, w.to.column, 'in', false).y,
      trunk: w.from.column != null && w.to.column != null ? trunkKey(w) : null })
  }
  return {
    cards: cards.map((c, i) => ({ id: c.id, h: cardHeight(c, false), order: fileRank.get(c.file) * 1e7 + line(c) * 1e3 + i,
      scopes: c.scopes.slice(skip).map(s => ({ key: s.key, kind: s.kind })) })),
    wires, prev, seed: [...seed],
  }
}

/** The worker's answer in the view's terms: positions and routes by id, boxes with their scopes. */
export function placedGraph(cards, out) {
  const scopes = new Map(cards.flatMap(c => c.scopes.map(s => [s.key, s])))
  return {
    pos: new Map(cards.map((c, i) => [c.id, out.pos[i]])),
    boxes: out.boxes.map(b => ({ ...scopes.get(b.key), ...b })),
    routes: new Map(out.routes), width: out.width, height: out.height,
  }
}
