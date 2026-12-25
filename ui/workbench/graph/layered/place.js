// The lineage graph's layered layout, start to end. Pure; it runs in
// place.worker.js.
//
// 1. build.js: links (a trunk is one), scopes, components; layers by network
//    simplex over all cards at once, so a card's x is its depth in the
//    pipeline whatever box holds it.
// 2. units.js: a lane per layer a long link crosses.
// 3. order.js: crossing minimisation, boxes kept as rectangles.
// 4. coords.js: heights by network simplex, sockets aligned.
// 5. channels.js: x of each layer and track of each jog; loop feedback wires.
// A link against the layering (a broken cycle) is routed around cards and
// frames by route.js, as every wire was before. Unconnected components are
// laid out alone and packed into rows in source order, toward a screen's
// aspect ratio.
import { build, components } from './build.js'
import { expand } from './units.js'
import { order } from './order.js'
import { vertical } from './coords.js'
import { channels, W } from './channels.js'
import { route, simplify } from '../route.js'
import { nudge } from '../nudge.js'

const MARGIN = 40
/** Width over height the packed components aim for: a wide screen's. */
const ASPECT = 1.6
/** Layouts of recent components by shape, so an unchanged component keeps its exact layout. */
const cache = new Map(), CACHED = 64

/**
 * @param {{cards: {id: string, h: number, order: number, scopes: {key: string, kind: string}[]}[],
 *   wires: {key: string, from: number, to: number, fy: number, ty: number, trunk: string | null}[],
 *   prev: {key: string, from: number, to: number, fy: number, ty: number}[], seed: [string, number][]}} input
 * @returns {{pos: {x: number, y: number}[], boxes: {key: string, depth: number, x: number, y: number, width: number, height: number}[],
 *   routes: [string, {x: number, y: number}[]][], width: number, height: number, crossings: number}}
 */
export function layout(input) {
  const { list } = components(input.cards, [...input.wires, ...input.prev])
  // Each component alone, its cards, wires and feedback wires renumbered.
  const parts = list.map(found => {
    const members = [...found].sort((a, b) => a - b)
    const at = new Map(members.map((c, i) => [c, i]))
    const sub = items => items.filter(w => at.has(w.from)).map(w => ({ ...w, from: at.get(w.from), to: at.get(w.to) }))
    return { members, out: cached({ cards: members.map(c => input.cards[c]), wires: sub(input.wires), prev: sub(input.prev), seed: input.seed }) }
  })
  // Rows: as wide as the area at the target aspect ratio needs, at least the widest part.
  const area = parts.reduce((t, p) => t + p.out.width * p.out.height, 0)
  const rowWidth = Math.max(...parts.map(p => p.out.width), Math.sqrt(area * ASPECT))
  const pos = new Array(input.cards.length), boxes = [], routes = []
  let x = 0, y = 0, row = 0, width = 0, crossings = 0
  for (const { members, out } of parts) {
    if (x > 0 && x + out.width > rowWidth) { x = 0; y += row; row = 0 }
    const move = p => ({ ...p, x: p.x + x, y: p.y + y })
    members.forEach((c, i) => { pos[c] = move(out.pos[i]) })
    boxes.push(...out.boxes.map(move))
    routes.push(...out.routes.map(([k, pts]) => [k, pts.map(move)]))
    x += out.width; row = Math.max(row, out.height); width = Math.max(width, x); crossings += out.crossings
  }
  return { pos, boxes, routes, width, height: y + row, crossings }
}

/**
 * A component's layout, from the cache when its shape (cards, sizes, scopes,
 * source order and sockets, not the seed) was laid out recently. Source
 * order counts only as rank, so lines moving elsewhere change nothing.
 */
function cached(input) {
  const rank = input.cards.map((c, i) => [c.order, i]).sort((a, b) => a[0] - b[0]).map(([, i]) => i)
  const key = JSON.stringify([input.cards.map(c => [c.id, c.h, c.scopes]), rank, input.wires, input.prev])
  let out = cache.get(key)
  if (out) cache.delete(key)
  else out = single(input)
  cache.set(key, out)
  if (cache.size > CACHED) cache.delete(cache.keys().next().value)
  return out
}

/** One connected component: a margin on every side. */
function single(input) {
  const g = build(input)
  const x = expand(g)
  const previous = new Map(input.seed), seed = new Map()
  input.cards.forEach((c, i) => { if (previous.has(c.id)) seed.set(i, previous.get(c.id)) })
  const { kids, crossings } = order(g, x, seed)
  const { y, top, bottom } = vertical(g, x, kids, seed)
  const { X, routes: linkRoutes, prev, joins, spineX, offsets } = channels(g, x, y, bottom)

  const pos = input.cards.map((_, i) => ({ x: X[g.layer[i]], y: y[i] }))
  const boxes = g.scopes.filter(s => s.visible).map(s => ({ key: s.key, depth: s.depth,
    x: X[s.lo] - offsets.before[s.id], y: top[s.id], width: X[s.hi] + W - X[s.lo] + offsets.before[s.id] + offsets.after[s.id],
    height: bottom[s.id] - top[s.id] }))
  // Shift so everything starts at the margin.
  const x0 = Math.min(...pos.map(p => p.x), ...boxes.map(b => b.x)), y0 = Math.min(...pos.map(p => p.y), ...boxes.map(b => b.y))
  const dx = MARGIN - x0, dy = MARGIN - y0
  for (const p of [...pos, ...boxes]) { p.x += dx; p.y += dy }
  for (const r of [...linkRoutes, ...prev]) if (r) for (const p of r) { p.x += dx; p.y += dy }
  joins.forEach((v, k) => joins.set(k, v + dy))

  const back = backRoutes(g, x, input, pos, boxes)
  const out = g.prev.map((p, i) => [p.key, prev[i]])
  g.links.forEach((l, k) => {
    const pts = linkRoutes[k] ?? back.get(k)
    if (!pts) return
    if (!l.trunk) { out.push([l.key, pts]); return }
    out.push([l.key, pts])
    // A column of a trunk alone (hovered) runs into its trunk's own spine and on along the trunk.
    const sx = (spineX.get(k) ?? pts[0].x - dx) + dx
    for (const i of l.members) {
      const w = input.wires[i], p0 = { x: pos[w.from].x + W, y: pos[w.from].y + w.fy }
      out.push([w.key, simplify([p0, { x: sx, y: p0.y }, { x: sx, y: pts[0].y }, ...pts.slice(1)])])
    }
  })
  const width = Math.max(...pos.map(p => p.x + W), ...boxes.map(b => b.x + b.width)) + MARGIN
  const height = Math.max(...input.cards.map((c, i) => pos[i].y + c.h), ...boxes.map(b => b.y + b.height)) + MARGIN
  return { pos, boxes, routes: out, width, height, crossings }
}

/** Routes of links against the layering, around cards and frames (route.js, nudge.js). */
function backRoutes(g, x, input, pos, boxes) {
  const out = new Map()
  if (!x.back.length) return out
  const cards = input.cards.map((c, i) => ({ ...pos[i], w: W, h: c.h }))
  const nets = x.back.map(k => {
    const l = g.links[k], b = { x: pos[l.to].x, y: pos[l.to].y + l.ty }
    const join = l.trunk && Math.min(pos[l.from].y + l.bottom, Math.max(pos[l.from].y + l.top, b.y))
    const a = l.trunk ? { x: pos[l.from].x + W + 8, y: join } : { x: pos[l.from].x + W, y: pos[l.from].y + l.fy }
    return { a, b, ca: l.from, cb: l.to }
  })
  const rects = boxes.map(b => ({ x: b.x, y: b.y, w: b.width, h: b.height }))
  const input2 = { cards, boxes: rects, nets }
  const routes = nudge(route(input2), input2)
  x.back.forEach((k, i) => routes[i] && out.set(k, routes[i]))
  return out
}

