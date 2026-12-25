// Vertical coordinates of the layered layout. Pure.
//
// One network simplex (simplex.js) over the units' tops and each box's top
// and bottom. Constraints: units and boxes keep the order of their layer
// (order.js) with a gap; a box holds its children with its paddings, so it
// is a rectangle no other unit enters. The objective is dot's coordinate
// assignment on port heights: for each segment, the weighted distance between
// the socket it leaves and the socket it enters (an auxiliary node below
// both), so a consumer's input lines up with its producer's output and long
// links run straight (lane segments weigh most). A light pull on each box's
// height keeps boxes tight, and a light pull holds each card near its top in
// the previous layout (`seed`, relative to one shared anchor). Deterministic:
// the same order and seed give the same result.
import { simplex } from './simplex.js'
import { PAD } from './build.js'

/** Least gaps between neighbours in a layer. */
const GAP = { card: 24, lane: 10, mixed: 14, box: 24 }
/** Segment weights: card to card, card to lane, lane to lane (as dot). */
const WEIGHT = [1, 2, 8]
/** Pull toward a card's previous top, against a segment's weight of at least 1. */
const PULL = 0.25
/** Pivot cap: past it the result is feasible but less straight. */
const LIMIT = 4000

/**
 * @returns {{y: Float64Array, top: Float64Array, bottom: Float64Array}} unit tops, and each scope's top and bottom
 */
export function vertical(g, x, kids, seed = new Map()) {
  const { scopes } = g, { units, segs } = x
  const U = units.length, S = scopes.length
  // Variables: units, then each scope's top and bottom, then one per segment.
  const T = s => U + 2 * s, B = s => U + 2 * s + 1
  const edges = new Map()
  const add = (u, v, len, w = 0) => {
    const k = u * 1e6 + v, e = edges.get(k)
    if (e) { e.len = Math.max(e.len, len); e.w += w } else edges.set(k, { u, v, len, w })
  }
  const isLane = c => c >= 0 && units[c].card < 0
  const topVar = c => c >= 0 ? c : T(-c - 1)
  const botVar = c => c >= 0 ? c : B(-c - 1)
  const height = c => c >= 0 ? units[c].h : 0
  const gap = (a, b) => {
    if (a < 0 || b < 0) return isLane(a) || isLane(b) ? GAP.mixed : GAP.box
    const la = isLane(a), lb = isLane(b)
    return la && lb ? GAP.lane : la || lb ? GAP.mixed : GAP.card
  }
  for (const layer of kids) for (const [s, ch] of layer) {
    for (let i = 1; i < ch.length; i++) add(botVar(ch[i - 1]), topVar(ch[i]), height(ch[i - 1]) + gap(ch[i - 1], ch[i]))
    if (s === 0) continue
    const box = scopes[s], top = box.visible ? PAD.top : 0, bottom = box.visible || box.lanes ? PAD.bottom + box.lanes * PAD.lane : 0
    for (const c of ch) { add(T(s), topVar(c), top); add(botVar(c), B(s), height(c) + bottom) }
  }
  for (const s of scopes) if (s.id) add(T(s.id), B(s.id), 0, s.visible ? 0.5 : 0.1)
  let n = U + 2 * S
  for (const sg of segs) {
    const lanes = Number(isLane(sg.a)) + Number(isLane(sg.b)), w = WEIGHT[lanes], aux = n++
    add(aux, sg.a, -sg.ya, w); add(aux, sg.b, -sg.yb, w)
  }
  if (seed.size) {
    const anchor = n++
    units.forEach((u, i) => {
      if (u.card < 0 || !seed.has(u.card)) return
      const aux = n++
      add(aux, i, 0, PULL); add(aux, anchor, -seed.get(u.card), PULL)
    })
  }
  const e = { u: [], v: [], len: [], w: [] }
  for (const { u, v, len, w } of edges.values()) { e.u.push(u); e.v.push(v); e.len.push(len); e.w.push(w) }
  const r = simplex(n, e, LIMIT)
  // Components each start at 0 in simplex; they share layer 0, so one solve holds them all.
  const y = r.slice(0, U), top = new Float64Array(S), bottom = new Float64Array(S)
  for (let s = 1; s < S; s++) { top[s] = r[T(s)]; bottom[s] = r[B(s)] }
  return { y, top, bottom }
}

/**
 * Each scope's frame offset beyond its first and last layer: its padding
 * (at least `least(scope)`, [before, after]) plus nested boxes that start or end there.
 */
export function frameOffsets(scopes, least) {
  const before = new Float64Array(scopes.length), after = new Float64Array(scopes.length)
  const visit = s => {
    let b = 0, a = 0
    for (const c of scopes[s].children ?? []) {
      visit(c)
      if (scopes[c].lo === scopes[s].lo) b = Math.max(b, before[c])
      if (scopes[c].hi === scopes[s].hi) a = Math.max(a, after[c])
    }
    const [lb, la] = scopes[s].visible ? least(scopes[s]) : [0, 0]
    const pad = scopes[s].visible ? PAD.side : 0
    before[s] = Math.max(b + pad, lb); after[s] = Math.max(a + pad, la)
  }
  visit(0)
  return { before, after }
}
