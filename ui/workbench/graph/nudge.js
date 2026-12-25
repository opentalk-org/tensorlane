// Spread routed wires that share a channel, as libavoid's nudging does.
// route.js puts every wire on a few shared lines. Here each run of
// overlapping, collinear segments is fanned out across the free space beside
// its line. Pure; runs in place.worker.js after route.js.
import { simplify } from './route.js'

/** Gap between neighbouring wires, and the least clearance kept to cards and frames. */
const GAP = 6, CARD = 6, FRAME = 8
/** Beside a card's out side the clearance is route.js's card margin: a trunk's comb lives there (render.js `trunk`). */
const COMB = 14

/**
 * Nudge `routes` (point lists from route.js, null where unrouted) in place:
 * vertical segments first, then horizontal ones. The first and last segment
 * of a wire are pinned to its sockets. Wires that share an end, a fan-out
 * from one column or a fan-in to one input, share a slot and stay together.
 */
export function nudge(routes, { cards, boxes, nets }) {
  const lines = routes.map(r => r && r.map(p => ({ ...p })))
  for (const vertical of [true, false]) spread(lines, vertical, cards, boxes, nets)
  return lines.map(r => r && simplify(r))
}

function spread(lines, vertical, cards, boxes, nets) {
  const [across, along] = vertical ? ['x', 'y'] : ['y', 'x']
  const groups = new Map()   // line coordinate → segments
  lines.forEach((pts, wire) => {
    if (!pts) return
    for (let i = 0; i + 1 < pts.length; i++) {
      const p = pts[i], q = pts[i + 1]
      if (p[across] !== q[across] || p[along] === q[along]) continue
      const seg = { wire, i, p, q, lo: Math.min(p[along], q[along]), hi: Math.max(p[along], q[along]),
        pinned: i === 0 || i + 2 === pts.length, rank: rank(pts, i, across, along) }
      const k = Math.round(p[across] * 100)
      if (!groups.has(k)) groups.set(k, [])
      groups.get(k).push(seg)
    }
  })
  for (const segs of groups.values()) {
    segs.sort((s, t) => s.lo - t.lo)
    // Runs of segments that overlap or touch along the line: touching ones
    // continue on one row of sockets, where they would otherwise coincide.
    let run = [], hi = -Infinity
    for (const s of segs) {
      if (run.length && s.lo > hi + 0.5) { place(run, across, along, cards, boxes, nets); run = []; hi = -Infinity }
      run.push(s); hi = Math.max(hi, s.hi)
    }
    place(run, across, along, cards, boxes, nets)
  }
}

/**
 * The order of a segment across its channel that avoids needless crossings.
 * Take a vertical segment entered from the left and left to the right. When
 * it runs down, the one that starts higher goes further right. When it runs
 * up, the one that starts lower does. Mirroring covers the other cases. A U
 * turn keeps longer spans on the outside. Horizontal segments are the same,
 * transposed.
 */
function rank(pts, i, across, along) {
  const p = pts[i], q = pts[i + 1], before = pts[i - 1], after = pts[i + 2]
  const c = p[across]
  const fromLow = before ? before[across] < c : true, toHigh = after ? after[across] > c : true
  const forward = q[along] > p[along]
  if (fromLow === toHigh) return (forward ? -p[along] : p[along]) * (fromLow ? 1 : -1)
  const span = Math.abs(q[along] - p[along])
  return toHigh ? -span : span   // opens towards high: the longer span sits lower
}

/** Fan out one run of overlapping segments within the free room beside its line. */
function place(run, across, along, cards, boxes, nets) {
  if (run.length < 2) return
  // A segment joins a slot only if it shares an end with every segment there.
  // Sharing is not transitive: a fan-out and a fan-in that meet one wire
  // must not end up on one line.
  const ends = s => { const n = nets[s.wire]; return ['a' + n.a.x + ',' + n.a.y, 'b' + n.b.x + ',' + n.b.y] }
  const shares = (s, t) => { const [a, b] = ends(s), [c, d] = ends(t); return a === c || b === d }
  const slots = []
  for (const s of [...run].sort((s, t) => s.rank - t.rank)) {
    const slot = slots.find(slot => slot.segs.every(t => shares(s, t)))
    if (slot) { slot.segs.push(s); slot.rank += s.rank; slot.pinned ||= s.pinned }
    else slots.push({ segs: [s], rank: s.rank, pinned: s.pinned })
  }
  const order = slots.sort((a, b) => a.rank / a.segs.length - b.rank / b.segs.length)
  if (order.length < 2) return
  const c = run[0].p[across]
  const lo = Math.min(...run.map(s => s.lo)), hi = Math.max(...run.map(s => s.hi))
  const [low, high] = room(c, lo, hi, across, along, cards, boxes)
  // A pinned slot (a socket's own segment) stays on the line; the rest fan
  // out around it, or around the middle when nothing is pinned.
  const pin = order.findIndex(s => s.pinned)
  const centre = pin >= 0 ? pin : (order.length - 1) / 2
  const below = centre, above = order.length - 1 - centre
  let gap = GAP
  if (pin >= 0) gap = Math.min(gap, below ? low / below : Infinity, above ? high / above : Infinity)
  else gap = Math.min(gap, (low + high) / (order.length - 1))
  let shift = 0
  if (pin < 0) shift = Math.min(Math.max(0, -low + below * gap), high - above * gap)
  order.forEach((slot, k) => {
    if (pin >= 0 && slot.pinned) return
    const v = c + shift + (k - centre) * gap
    for (const s of slot.segs) { s.p[across] = v; s.q[across] = v }
  })
}

/**
 * Free room below and above line `c` over the span [lo, hi]: the distance to
 * the nearest card side or frame side facing it, less the clearance.
 */
function room(c, lo, hi, across, along, cards, boxes) {
  let low = Infinity, high = Infinity
  const size = across === 'x' ? 'w' : 'h', length = across === 'x' ? 'h' : 'w'
  for (const r of cards) {
    if (r[along] > hi || r[along] + r[length] < lo) continue
    const a = r[across], b = r[across] + r[size]
    if (b <= c) low = Math.min(low, c - b - (across === 'x' ? COMB : CARD))
    else if (a >= c) high = Math.min(high, a - c - CARD)
  }
  for (const r of boxes) {
    if (r[along] > hi || r[along] + r[length] < lo) continue
    for (const side of [r[across], r[across] + r[size]]) {
      if (side < c) low = Math.min(low, c - side - FRAME)
      else if (side > c) high = Math.min(high, side - c - FRAME)
    }
  }
  return [Math.max(0, low), Math.max(0, high)]
}
