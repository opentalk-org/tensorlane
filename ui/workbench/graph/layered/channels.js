// Channel routing for the layered layout. Pure.
//
// With layers and heights fixed, a wire only turns in the channel between
// two layers: right from its socket (or lane), along a vertical track, and
// right into the next layer at the height of its next unit. Pieces leaving
// one socket, one trunk's comb or one lane form one net on one track
// (tracks.js orders and packs them). A loop's feedback wire leaves its
// binding to the right, runs back along its own lane in the loop box's
// bottom padding and rises into its reader from the left, on tracks of the
// channels beside both. A channel is as wide as its tracks plus the frames
// that end and start there, so tracks never run inside a frame's padding or
// beside a card.
import { simplify } from '../route.js'
import { assign, spines, PITCH, SPINE } from './tracks.js'
import { PAD } from './build.js'
import { frameOffsets } from './coords.js'

/** Card width, least channel width. */
export const W = 244
const MIN = 72
/** Room beside the cards: a trunk's comb sits 8 px right of its card. */
const LEFT = 20, RIGHT = 20, FRAME = 12
/** A feedback lane's distance from its loop box's bottom, and from the next lane. */
const LANE = { bottom: 6, step: PAD.lane }

/**
 * @returns {{X: Float64Array, routes: ({x: number, y: number}[] | null)[], prev: {x: number, y: number}[][],
 *   joins: Map<number, number>, spineX: Map<number, number>, offsets: ReturnType<typeof frameOffsets>}}
 *   layer lefts, a route per link and per feedback wire, trunk joins, hovered spines and frame offsets
 */
export function channels(g, x, y, bottom) {
  const { links, scopes, layer } = g, { units, segs, paths, layers } = x
  // A trunk leaves its comb at the height nearest its next hop that no other
  // trunk of its card leaves at (else one would run along the other), else
  // at the nearest of its own columns that is free. Hovered, each column runs
  // to its trunk's own spine and the trunk leaves at its join: a join on
  // another trunk's column whose spine lies further right would run along
  // that column, which reads as if the column fed this trunk. Spines are
  // ordered to avoid that (tracks.js `spines`); where they cannot be, the
  // join moves off every other column, midway between its own or just past them.
  // Joins of one card keep the order of their next hops where they can, so
  // its trunks leave without crossing each other.
  const joins = new Map(), taken = new Map(), ends = new Map(), byCard = new Map()
  links.forEach((l, k) => {
    if (!l.trunk || !paths[k]) return
    const next = paths[k][1], ny = next === l.to ? y[l.to] + l.ty : y[next]
    if (!byCard.has(l.from)) byCard.set(l.from, [])
    byCard.get(l.from).push({ k, ny })
  })
  for (const [from, list] of byCard) {
    const used = [], free = v => used.every(u => Math.abs(u - v) >= SPINE)
    let last = -Infinity
    for (const { k, ny } of list.sort((p, q) => p.ny - q.ny || p.k - q.k)) {
      const l = links[k], ys = l.members.map(i => y[from] + g.wires[i].fy).sort((p, q) => p - q)
      const want = Math.min(ys.at(-1), Math.max(ys[0], ny)), dist = (p, q) => Math.abs(p - want) - Math.abs(q - want)
      const own = [want, ...[...ys].sort(dist)]
      const j = own.find(v => free(v) && v >= last + SPINE) ?? own.find(free) ?? want
      used.push(j); last = Math.max(last, j)
      const near = [...ys, ...ys.slice(1).map((v, i) => (v + ys[i]) / 2), ys[0] - SPINE, ys.at(-1) + SPINE].sort(dist)
      joins.set(k, j); ends.set(k, { want, near, free: v => free(v) || v === j })
    }
    taken.set(from, used)
  }
  for (const k of spines(g, x, y, joins).along) {
    const l = links[k], { want, near, free } = ends.get(k)
    const others = links.flatMap((o, i) => o !== l && o.trunk && o.from === l.from && joins.has(i) ? o.members.map(m => y[o.from] + g.wires[m].fy) : [])
    const j = [want, ...near].find(v => free(v) && others.every(u => Math.abs(u - v) >= 1))
    if (j == null) continue
    const used = taken.get(l.from)
    used[used.indexOf(joins.get(k))] = j
    joins.set(k, j)
  }
  const { spine, combs } = spines(g, x, y, joins)
  const byGap = Array.from({ length: layers }, () => new Map())
  const net = (L, key) => {
    let n = byGap[L].get(key)
    if (!n) byGap[L].set(key, n = { key, lefts: [], rights: [] })
    return n
  }
  for (const s of segs) {
    const fromCard = units[s.a].card >= 0
    const a = fromCard && joins.has(s.link) ? joins.get(s.link) : y[s.a] + s.ya, b = y[s.b] + s.yb
    if (Math.abs(a - b) < 0.5) continue
    const n = net(units[s.a].layer, fromCard ? s.net : 'lane:' + s.a)
    if (!n.lefts.includes(a)) n.lefts.push(a)
    n.rights.push(b)
  }
  // Feedback lanes: per loop box, the widest wire lowest (then the one from
  // higher up), so lanes nest.
  const lanes = new Map()
  for (const [i, p] of g.prev.entries()) {
    if (!lanes.has(p.loop)) lanes.set(p.loop, [])
    lanes.get(p.loop).push(i)
  }
  const laneY = new Float64Array(g.prev.length)
  for (const [s, list] of lanes) {
    const span = i => layer[g.prev[i].from] - layer[g.prev[i].to]
    const from = i => y[g.prev[i].from] + g.prev[i].fy
    list.sort((a, b) => span(b) - span(a) || from(a) - from(b) || a - b).forEach((i, k) => { laneY[i] = bottom[s] - LANE.bottom - LANE.step * k })
  }
  // Its verticals sit just beside its cards, past the combs on the binding's
  // side, before the reader; the loop box's padding holds them. A lower lane
  // takes the outer vertical, so the wires nest.
  const order = g.prev.map((_, i) => i).sort((a, b) => laneY[a] - laneY[b] || a - b)
  const outAt = new Float64Array(g.prev.length), inAt = new Float64Array(g.prev.length)
  const outs = new Int32Array(layers), ins = new Int32Array(layers)
  // Wires from one socket share one vertical (the outermost they need), as a fan-out does.
  const socketOf = i => g.prev[i].from + '|' + g.prev[i].fy, shared = new Map()
  for (const i of [...order].reverse()) {
    const k = socketOf(i)
    if (!shared.has(k)) shared.set(k, i)
  }
  for (const i of order) {
    const first = shared.get(socketOf(i))
    if (first === i) outAt[i] = outs[layer[g.prev[i].from]]++
    inAt[i] = ins[layer[g.prev[i].to]]++
  }
  for (const i of order) outAt[i] = outAt[shared.get(socketOf(i))]
  const combZone = L => 8 + SPINE * Math.max(0, combs[L] - 1)
  const zoneR = L => outs[L] ? combZone(L) + SPINE + PITCH * (outs[L] - 1) : 0
  const zoneL = L => ins[L] ? 14 + PITCH * (ins[L] - 1) : 0
  const offsets = frameOffsets(scopes, s => s.lanes ? [zoneL(s.lo) + FRAME, zoneR(s.hi) + FRAME] : [0, 0])
  const tracks = byGap.map(gap => assign([...gap.values()]))
  // Layer lefts: each channel fits its tracks between the frames that close and open there.
  const after = new Float64Array(layers), before = new Float64Array(layers)
  for (const s of scopes) if (s.visible) {
    after[s.hi] = Math.max(after[s.hi], offsets.after[s.id])
    before[s.lo] = Math.max(before[s.lo], offsets.before[s.id])
  }
  const X = new Float64Array(layers + 1), xs = byGap.map(() => new Map())
  X[0] = before[0]
  for (let L = 0; L < layers; L++) {
    const needL = Math.max(LEFT + SPINE * Math.max(0, combs[L] - 1), zoneR(L) + FRAME, after[L] ? after[L] + FRAME : 0)
    const needR = L + 1 < layers ? Math.max(RIGHT, zoneL(L + 1) + FRAME, before[L + 1] ? before[L + 1] + FRAME : 0) : RIGHT
    const t = tracks[L].count, used = Math.max(0, t - 1) * PITCH
    const width = L + 1 < layers ? Math.max(MIN, needL + used + needR) : 0
    X[L + 1] = X[L] + W + width
    const start = X[L] + W + needL + (width - needL - needR - used) / 2
    for (const [k, i] of tracks[L].of) xs[L].set(k, start + i * PITCH)
  }
  // Routes: right out of the socket (or the comb's join), a jog on the net's
  // track in each channel the height changes, right into the target socket.
  const routes = links.map((l, k) => {
    const path = paths[k]
    if (!path) return null
    const head = joins.has(k) ? { x: X[layer[l.from]] + W + 8, y: joins.get(k) } : { x: X[layer[l.from]] + W, y: y[l.from] + l.fy }
    const pts = [head]
    for (let i = 1; i < path.length; i++) {
      const a = path[i - 1], b = path[i], L = units[a].layer, ya = pts.at(-1).y, yb = b === l.to ? y[b] + l.ty : y[b]
      if (Math.abs(ya - yb) >= 0.5) {
        const tx = xs[L].get(i === 1 ? x.nets[k] : 'lane:' + a)
        pts.push({ x: tx, y: ya }, { x: tx, y: yb })
      }
      pts.push({ x: X[units[b].layer], y: yb })
      if (b !== l.to) pts.push({ x: X[units[b].layer] + W, y: yb })
    }
    return simplify(pts)
  })
  const prev = g.prev.map((p, i) => {
    const Ls = layer[p.from], Lr = layer[p.to], a = y[p.from] + p.fy, b = y[p.to] + p.ty
    const sx = X[Ls] + W + combZone(Ls) + SPINE + PITCH * outAt[i], rx = X[Lr] - 14 - PITCH * inAt[i]
    return [{ x: X[Ls] + W, y: a }, { x: sx, y: a }, { x: sx, y: laneY[i] }, { x: rx, y: laneY[i] }, { x: rx, y: b }, { x: X[Lr], y: b }]
  })
  const spineX = new Map([...spine].map(([k, off]) => [k, X[layer[links[k].from]] + W + off]))
  return { X, routes, prev, joins, spineX, offsets }
}
