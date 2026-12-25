// Orthogonal wire routing around cards and box frames: a simplified
// libavoid. Pure and DOM-free; the layered layout (layered/place.js)
// uses it for links against the layering.
//
// The search space is a sparse orthogonal visibility graph. Its lines follow
// the edges of the cards (inflated by a margin), lines just inside and just
// outside each box frame, and each wire end's horizontal escape. Each line
// runs until a card blocks it. Nodes sit where the lines cross. Box frames
// never block lines. Each wire decides which frames it may cross (`allowed`).
// A wire crosses only the boxes that hold exactly one of its two cards. To
// any other wire a frame is a wall. A crossing is always perpendicular, since
// no line lies on a frame.

/** Card margin across (left and right) and along (top and bottom) the wire flow. */
const MX = 14, MY = 8
/** Box lines sit this far inside and outside each frame. */
const BM = 10
/** One bend costs as much as this many pixels of length. */
const BEND = 40

const R = 0, D = 1, L = 2, U = 3   // travel directions: +x, +y, -x, -y
const DX = [1, 0, -1, 0], DY = [0, 1, 0, -1]
const key = v => Math.round(v * 100) / 100

/**
 * Route `nets` around `cards`. Each net leaves `a` going right and enters
 * `b` going right, like a socket wire. `ca` and `cb` are the indices of its
 * cards, which it may touch. Returns one point list per net, or null where no
 * route exists.
 * @param {{cards: {x:number,y:number,w:number,h:number}[], boxes: {x:number,y:number,w:number,h:number}[],
 *   nets: {a:{x:number,y:number}, b:{x:number,y:number}, ca:number, cb:number}[]}} input
 * @returns {({x:number,y:number}[] | null)[]}
 */
export function route({ cards, boxes, nets }) {
  const blocks = cards.map(c => ({ x0: c.x - MX, x1: c.x + c.w + MX, y0: c.y - MY, y1: c.y + c.h + MY }))
  const graph = visibility(blocks, boxes, nets)
  // Boxes holding each card. A net may cross a frame only if exactly one of its cards is inside.
  const inside = cards.map(c => boxes.flatMap((b, i) =>
    c.x >= b.x && c.y >= b.y && c.x + c.w <= b.x + b.w && c.y + c.h <= b.y + b.h ? [i] : []))
  const search = searcher(graph)
  return nets.map(n => {
    const allowed = new Set(inside[n.ca])
    for (const i of inside[n.cb]) allowed.has(i) ? allowed.delete(i) : allowed.add(i)
    return search(graph.at(n.a), graph.at(n.b), allowed)
  })
}

/** Free intervals of the line `c` (an x for vertical lines), between the blocks that straddle it. */
function free(blocks, c, vertical, skip = -1) {
  const cuts = []
  blocks.forEach((b, i) => {
    if (i === skip) return
    if (vertical ? b.x0 < c && c < b.x1 : b.y0 < c && c < b.y1) cuts.push(vertical ? [b.y0, b.y1] : [b.x0, b.x1])
  })
  cuts.sort((p, q) => p[0] - q[0])
  const out = []
  let at = -Infinity
  for (const [lo, hi] of cuts) {
    if (lo > at) out.push([at, lo])
    at = Math.max(at, hi)
  }
  out.push([at, Infinity])
  return out
}

/** The visibility graph: node coordinates, four neighbours per node, and the frames each step crosses. */
function visibility(blocks, boxes, nets) {
  // Outer bound: lines stop a little beyond everything, so the graph stays finite.
  const all = [...blocks, ...boxes.map(b => ({ x0: b.x - BM, x1: b.x + b.w + BM, y0: b.y - BM, y1: b.y + b.h + BM }))]
  const bound = { x0: Math.min(...all.map(b => b.x0)) - 30, x1: Math.max(...all.map(b => b.x1)) + 30,
    y0: Math.min(...all.map(b => b.y0)) - 30, y1: Math.max(...all.map(b => b.y1)) + 30 }
  const h = new Map(), v = new Map()   // line coordinate → intervals
  const add = (lines, c, lo, hi) => {
    const k = key(c)
    if (!lines.has(k)) lines.set(k, [])
    lines.get(k).push([lo, hi])
  }
  // Each free stretch of a line that overlaps [lo, hi]: a line runs on until a card blocks it.
  const lineOver = (c, vertical, lo, hi) => {
    const [b0, b1] = vertical ? [bound.y0, bound.y1] : [bound.x0, bound.x1]
    for (const [p, q] of free(blocks, c, vertical)) if (p <= hi && q >= lo) add(vertical ? v : h, c, Math.max(p, b0), Math.min(q, b1))
  }
  for (const b of blocks) {
    lineOver(b.y0, false, b.x0, b.x1); lineOver(b.y1, false, b.x0, b.x1)
    lineOver(b.x0, true, b.y0, b.y1); lineOver(b.x1, true, b.y0, b.y1)
  }
  for (const b of boxes) {
    const x0 = b.x - BM, x1 = b.x + b.w + BM, y0 = b.y - BM, y1 = b.y + b.h + BM
    for (const y of [b.y - BM, b.y + BM, b.y + b.h - BM, b.y + b.h + BM]) lineOver(y, false, x0, x1)
    for (const x of [b.x - BM, b.x + BM, b.x + b.w - BM, b.x + b.w + BM]) lineOver(x, true, y0, y1)
  }
  // Wire ends escape horizontally: out of the source to the right, into the
  // target from the left. The end's own card does not block its escape.
  const ends = []
  for (const n of nets) for (const [p, card, out] of [[n.a, n.ca, true], [n.b, n.cb, false]]) {
    const span = free(blocks, p.y, false, card).find(([lo, hi]) => lo <= p.x && p.x <= hi)
    if (!span) continue
    add(h, p.y, out ? p.x : Math.max(span[0], bound.x0), out ? Math.min(span[1], bound.x1) : p.x)
    ends.push(p)
  }
  const merge = lines => [...lines].map(([c, list]) => {
    list.sort((p, q) => p[0] - q[0])
    const out = []
    for (const [lo, hi] of list) {
      const last = out.at(-1)
      if (last && lo <= last[1]) last[1] = Math.max(last[1], hi)
      else out.push([lo, hi])
    }
    return out.map(([lo, hi]) => ({ c, lo, hi, at: [] }))
  }).flat()
  const hs = merge(h), vs = merge(v).sort((p, q) => p.c - q.c)

  // Nodes: every crossing of a horizontal and a vertical stretch, and every wire end.
  const xs = [], ys = [], ids = new Map()
  const node = (x, y) => {
    const k = key(x) + ',' + key(y)
    let id = ids.get(k)
    if (id == null) { id = xs.length; ids.set(k, id); xs.push(x); ys.push(y) }
    return id
  }
  const firstAt = x => { let lo = 0, hi = vs.length; while (lo < hi) { const m = (lo + hi) >> 1; vs[m].c < x ? lo = m + 1 : hi = m } return lo }
  for (const s of hs) {
    for (let i = firstAt(s.lo); i < vs.length && vs[i].c <= s.hi; i++) {
      const t = vs[i]
      if (t.lo <= s.c && s.c <= t.hi) { const id = node(t.c, s.c); s.at.push(id); t.at.push(id) }
    }
  }
  const hByY = new Map()
  for (const s of hs) { const k = key(s.c); if (!hByY.has(k)) hByY.set(k, []); hByY.get(k).push(s) }
  for (const p of ends) {
    const s = hByY.get(key(p.y))?.find(s => s.lo <= p.x && p.x <= s.hi)
    if (s) s.at.push(node(p.x, p.y))
  }
  // Link consecutive nodes along each stretch.
  const next = new Int32Array(xs.length * 4).fill(-1)
  const link = (list, coord, fwd, back) => {
    const sorted = [...new Set(list)].sort((p, q) => coord[p] - coord[q])
    for (let i = 1; i < sorted.length; i++) { next[sorted[i - 1] * 4 + fwd] = sorted[i]; next[sorted[i] * 4 + back] = sorted[i - 1] }
  }
  for (const s of hs) link(s.at, xs, R, L)
  for (const s of vs) link(s.at, ys, D, U)
  // The frames each step crosses: a frame side strictly between the step's ends.
  const crosses = new Map()   // node * 4 + direction → box indices
  for (let n = 0; n < xs.length; n++) for (const d of [R, D]) {
    const m = next[n * 4 + d]
    if (m < 0) continue
    const hit = []
    boxes.forEach((b, i) => {
      const cut = d === R
        ? b.y < ys[n] && ys[n] < b.y + b.h && [b.x, b.x + b.w].some(x => xs[n] < x && x < xs[m])
        : b.x < xs[n] && xs[n] < b.x + b.w && [b.y, b.y + b.h].some(y => ys[n] < y && y < ys[m])
      if (cut) hit.push(i)
    })
    if (hit.length) { crosses.set(n * 4 + d, hit); crosses.set(m * 4 + d + 2, hit) }
  }
  return { xs, ys, next, crosses, at: p => ids.get(key(p.x) + ',' + key(p.y)) }
}

/**
 * A* over (node, direction of arrival) states: cost is length plus BEND per
 * turn. A wire starts moving right and must arrive moving right; it never
 * reverses on the spot.
 */
function searcher({ xs, ys, next, crosses }) {
  const states = xs.length * 4
  const cost = new Float64Array(states), from = new Int32Array(states), seen = new Int32Array(states)
  let stamp = 0
  return (start, goal, allowed) => {
    if (start == null || goal == null) return null
    stamp++
    const gx = xs[goal], gy = ys[goal]
    // Admissible estimate: distance, plus the turns still needed to arrive moving right.
    const estimate = (n, d) => {
      const dx = gx - xs[n], dy = gy - ys[n]
      let turns
      if (d === R) turns = dy === 0 && dx >= 0 ? 0 : 2
      else if (d === L) turns = 2
      else turns = dx > 0 && (dy === 0 || (dy > 0) === (d === D)) ? 1 : 2
      return Math.abs(dx) + Math.abs(dy) + BEND * turns
    }
    const heap = new Heap()
    const s0 = start * 4 + R
    cost[s0] = 0; from[s0] = -1; seen[s0] = stamp
    heap.push(s0, estimate(start, R))
    while (heap.size) {
      const s = heap.pop(), n = s >> 2, d = s & 3
      if (n === goal && d === R) return path(s)
      const g = cost[s]
      for (let e = 0; e < 4; e++) {
        if (e === (d + 2) % 4) continue
        const m = next[n * 4 + e]
        if (m < 0) continue
        const hit = crosses.get(n * 4 + e)
        if (hit && !hit.every(i => allowed.has(i))) continue
        const t = m * 4 + e
        const c = g + Math.abs(xs[m] - xs[n]) + Math.abs(ys[m] - ys[n]) + (e === d ? 0 : BEND)
        if (seen[t] === stamp && cost[t] <= c) continue
        seen[t] = stamp; cost[t] = c; from[t] = s
        heap.push(t, c + estimate(m, e))
      }
    }
    return null
  }
  function path(s) {
    const pts = []
    for (; s >= 0; s = from[s]) pts.push({ x: xs[s >> 2], y: ys[s >> 2] })
    return simplify(pts.reverse())
  }
}

/** Drop repeated and collinear points. */
export function simplify(pts) {
  const out = []
  for (const p of pts) {
    const a = out.at(-2), b = out.at(-1)
    if (b && b.x === p.x && b.y === p.y) continue
    if (a && ((a.x === b.x && b.x === p.x) || (a.y === b.y && b.y === p.y))) out[out.length - 1] = p
    else out.push(p)
  }
  return out
}

/** A binary min-heap of integer items keyed by a number. */
class Heap {
  constructor() { this.items = []; this.keys = []; this.size = 0 }
  push(item, k) {
    let i = this.size++
    const { items, keys } = this
    while (i > 0) {
      const p = (i - 1) >> 1
      if (keys[p] <= k) break
      items[i] = items[p]; keys[i] = keys[p]; i = p
    }
    items[i] = item; keys[i] = k
  }
  pop() {
    const { items, keys } = this
    const top = items[0], last = items[--this.size], k = keys[this.size]
    let i = 0
    for (;;) {
      let c = 2 * i + 1
      if (c >= this.size) break
      if (c + 1 < this.size && keys[c + 1] < keys[c]) c++
      if (keys[c] >= k) break
      items[i] = items[c]; keys[i] = keys[c]; i = c
    }
    items[i] = last; keys[i] = k
    return top
  }
}
