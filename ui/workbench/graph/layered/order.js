// Crossing minimisation for the layered layout: the order of units in each
// layer. Pure.
//
// Each layer holds a tree: a scope lists its units and the child scopes that
// span the layer (an empty box still holds its place). A box is a rectangle
// across all its layers, so siblings keep one relative order in every layer
// they share (`rank`); units may sit between them. Sweeps sort by the
// barycenter of port positions (a wire's end is its socket, not its card's
// middle), estimated by stacking each layer from the top. Crossings count
// segment pairs whose ends swap, plus a penalty for a segment that passes a
// box holding neither end, or a loop's feedback lanes. The best order seen is
// kept, then sifting polishes it. Several deterministic starts run; the
// first that crosses least wins.
import { PAD } from './build.js'

const GAP = { card: 24, lane: 12 }
const PASS = 3

/**
 * @param {ReturnType<typeof import('./build.js').build>} g
 * @param {ReturnType<typeof import('./units.js').expand>} x
 * @param {Map<number, number>} seed each card's top in the previous layout
 * @returns {{kids: Map<number, number[]>[], rank: Float64Array, crossings: number}} per layer, the children of
 *   each scope: a unit id, or -(scope id + 1)
 */
export function order(g, x, seed = new Map()) {
  const { cards, links } = g, { units, segs, layers } = x
  const byLayer = Array.from({ length: layers }, () => [])
  units.forEach((u, i) => byLayer[u.layer].push(i))
  const inSegs = units.map(() => []), outSegs = units.map(() => [])
  segs.forEach((s, i) => { outSegs[s.a].push(i); inSegs[s.b].push(i) })
  const gapSegs = Array.from({ length: layers }, () => [])
  segs.forEach((s, i) => gapSegs[units[s.a].layer].push(i))
  // Boxes spanning both sides of each gap, for the pass penalty; loop boxes
  // with feedback lanes along their bottom (channels.js) beside each gap.
  const spanning = Array.from({ length: layers }, (_, L) => g.scopes.filter(s => s.visible && s.lo <= L && s.hi >= L + 1).map(s => s.id))
  const loops = Array.from({ length: layers }, (_, L) => g.scopes.filter(s => s.lanes && s.lo <= L + 1 && s.hi >= L).map(s => s.id))
  const within = (u, box) => { for (let s = units[u].scope; s > 0; s = g.scopes[s].parent) if (s === box) return true; return false }
  const prep = { byLayer, inSegs, outSegs, gapSegs, spanning, loops, within }
  // Starts: the previous layout (by height, a lane at its socket's) with top
  // and middle alignment, then source order, its reverse and seeded shuffles,
  // alternating the two. The first that crosses least wins: deterministic,
  // and the previous layout holds unless another start crosses less.
  const keyed = (cardKey, lane) => units.map(u => u.card >= 0 ? cardKey[u.card] : cardKey[links[u.link].from] + lane(links[u.link]) + u.layer / 1000)
  const source = cards.map(c => c.order)
  const size = units.length + segs.length, count = size > 1500 ? 2 : size > 600 ? 4 : 8
  const starts = []
  if (seed.size) {
    const previous = keyed(cards.map((c, i) => seed.get(i) ?? 1e9 + c.order), l => l.fy)
    starts.push([previous, false], [previous, true])
  }
  for (let k = 0; k < count; k++) {
    const random = shuffle(k)
    starts.push([keyed(k === 0 ? source : k === 1 ? source.map(v => -v) : cards.map(() => random()), () => 0.5), k % 2 === 1])
  }
  let best = null
  for (let k = 0; k < starts.length && best?.crossings !== 0; k++) {
    const r = trial(g, x, prep, ...starts[k])
    if (!best || r.crossings < best.crossings) best = r
  }
  return best
}

/** A deterministic pseudo-random sequence in [0, 1) (mulberry32). */
function shuffle(seed) {
  let a = seed * 0x9e3779b9 >>> 0
  return () => {
    a = a + 0x6d2b79f5 >>> 0
    let t = Math.imul(a ^ a >>> 15, 1 | a)
    t = t + Math.imul(t ^ t >>> 7, 61 | t) ^ t
    return ((t ^ t >>> 14) >>> 0) / 4294967296
  }
}

/** One crossing minimisation from the first order `first` (a key per unit); `middle` aligns cards by their middles. */
function trial(g, x, { byLayer, inSegs, outSegs, gapSegs, spanning, loops, within }, first, middle, sweeps = 12) {
  const { scopes } = g, { units, segs, layers } = x
  const rank = new Float64Array(scopes.length)
  for (const s of scopes) rank[s.id] = Infinity
  units.forEach((u, i) => { for (let s = u.scope; s >= 0; s = scopes[s].parent) rank[s] = Math.min(rank[s], first[i]) })
  scopes[0].children.forEach((s, i) => { rank[s] = i })   // components: source order, fixed

  const kids = byLayer.map((list, L) => {
    const m = new Map([[0, []]])
    const holder = s => {
      if (!m.has(s)) { m.set(s, []); holder(scopes[s].parent).push(-(s + 1)) }
      return m.get(s)
    }
    for (const s of scopes) if (s.id && s.lo <= L && L <= s.hi) holder(s.id)
    for (const i of [...list].sort((a, b) => first[a] - first[b])) holder(units[i].scope).push(i)
    for (const ch of m.values()) ch.sort((a, b) => key0(a) - key0(b))
    return m
  })
  function key0(c) { return c >= 0 ? first[c] : rank[-c - 1] }

  // Estimated tops of units, and each scope's extent per layer.
  const pos = new Float64Array(units.length)
  const ext = Array.from({ length: layers }, () => new Map())
  const stack = L => {
    let y = 0
    const walk = s => {
      const box = scopes[s], top = y
      if (box.visible) y += PAD.top
      for (const c of kids[L].get(s)) {
        if (c >= 0) { pos[c] = y; y += units[c].h + (units[c].card >= 0 ? GAP.card : GAP.lane) }
        else walk(-c - 1)
      }
      if (box.visible) y += PAD.bottom + GAP.card
      ext[L].set(s, [top, y])
    }
    walk(0)
  }
  for (let L = 0; L < layers; L++) stack(L)

  const cost = L => {
    const list = gapSegs[L]
    if (!list || !list.length) return 0
    const pairs = list.map(i => [pos[segs[i].a] + segs[i].ya, pos[segs[i].b] + segs[i].yb, i])
    pairs.sort((p, q) => p[0] - q[0] || p[1] - q[1])
    let c = inversions(pairs.map(p => p[1]))
    // A link into or out of a loop box from below crosses each of its feedback lanes.
    for (const s of loops[L]) {
      for (const [p, q, i] of pairs) {
        const ia = within(segs[i].a, s), ib = within(segs[i].b, s)
        if (ia === ib) continue
        const bottom = ext[ia ? L : L + 1].get(s)[1]
        if ((ia ? q : p) > bottom) c += scopes[s].lanes
      }
    }
    for (const s of spanning[L]) {
      const [a0, a1] = ext[L].get(s), [b0, b1] = ext[L + 1].get(s)
      for (const [p, q] of pairs) {
        const ra = p < a0 ? -1 : p > a1 ? 1 : 0, rb = q < b0 ? -1 : q > b1 ? 1 : 0
        if (ra * rb < 0) c += PASS
      }
    }
    return c
  }
  const total = () => { let c = 0; for (let L = 0; L + 1 < layers; L++) c += cost(L); return c }

  // Reorder layer L by barycenters toward the fixed layer L + dir.
  const sweepLayer = (L, dir) => {
    const bary = new Map()
    for (const i of byLayer[L]) {
      const list = dir < 0 ? inSegs[i] : outSegs[i]
      if (!list.length) continue
      let sum = 0
      for (const k of list) {
        const s = segs[k]
        sum += dir < 0 ? pos[s.a] + s.ya - s.yb : pos[s.b] + s.yb - s.ya
      }
      // Where its top would put its sockets level with their neighbours, or its middle.
      bary.set(i, sum / list.length + (middle ? units[i].h / 2 : 0))
    }
    const sortScope = s => {
      const ch = kids[L].get(s)
      let sum = 0, n = 0
      const keyed = ch.map((c, idx) => {
        let k, cnt
        if (c >= 0) { cnt = bary.has(c) ? 1 : 0; k = cnt ? bary.get(c) : pos[c] + (middle ? units[c].h / 2 : 0) }
        else {
          const [sub, subN] = sortScope(-c - 1)
          cnt = subN
          if (subN) k = sub / subN
          else { const [top, bottom] = ext[L].get(-c - 1); k = middle ? (top + bottom) / 2 : top }
          if (subN) { sum += sub; n += subN }
        }
        if (c >= 0 && cnt) { sum += k; n++ }
        return { c, k, idx }
      })
      keyed.sort((p, q) => p.k - q.k || p.idx - q.idx)
      const slots = keyed.filter(e => e.c < 0)
      const boxes = slots.map(e => e.c).sort((p, q) => rank[-p - 1] - rank[-q - 1])
      slots.forEach((e, i) => { e.c = boxes[i] })
      kids[L].set(s, keyed.map(e => e.c))
      return [sum, n]
    }
    sortScope(0)
    stack(L)
  }
  // Sibling boxes take one order everywhere: by their mean middle over the layers they span.
  const rerank = () => {
    for (const s of scopes) {
      if (!s.children?.length || s.id === 0) continue
      const mid = c => { let t = 0, n = 0; for (let L = scopes[c].lo; L <= scopes[c].hi; L++) { const [a, b] = ext[L].get(c); t += (a + b) / 2; n++ } return t / n }
      const sorted = s.children.map(c => [c, mid(c)]).sort((p, q) => p[1] - q[1] || rank[p[0]] - rank[q[0]])
      sorted.forEach(([c], i) => { rank[c] = i })
    }
    for (let L = 0; L < layers; L++) {
      for (const ch of kids[L].values()) {
        const slots = [], boxes = []
        ch.forEach((c, i) => { if (c < 0) { slots.push(i); boxes.push(c) } })
        boxes.sort((p, q) => rank[-p - 1] - rank[-q - 1])
        slots.forEach((i, k) => { ch[i] = boxes[k] })
      }
      stack(L)
    }
  }

  const snapshot = () => ({ kids: kids.map(m => new Map([...m].map(([k, v]) => [k, [...v]]))), rank: rank.slice() })
  const restore = snap => {
    snap.kids.forEach((m, L) => { kids[L] = new Map([...m].map(([k, v]) => [k, [...v]])) })
    rank.set(snap.rank)
    for (let L = 0; L < layers; L++) stack(L)
  }
  let best = total(), saved = snapshot(), stale = 0
  for (let k = 0; k < sweeps && best > 0 && stale < 4; k++) {
    if (k % 2 === 0) for (let L = 1; L < layers; L++) sweepLayer(L, -1)
    else for (let L = layers - 2; L >= 0; L--) sweepLayer(L, 1)
    rerank()
    const c = total()
    if (c < best) { best = c; saved = snapshot(); stale = 0 } else stale++
  }
  restore(saved)
  sift(kids, layers, stack, cost)
  return { kids, rank, crossings: total() }
}

/**
 * Sifting: each child of a scope in turn moves to the slot of its list where
 * the layer's two gaps cross least, until nothing improves. A box never
 * passes a sibling box: their order holds in every layer (`rank`).
 */
function sift(kids, layers, stack, cost) {
  for (let pass = 0, better = true; better && pass < 4; pass++) {
    better = false
    for (let L = 0; L < layers; L++) {
      const local = () => (L > 0 ? cost(L - 1) : 0) + cost(L)
      let bestCost = local()
      for (const ch of kids[L].values()) {
        for (const c of [...ch]) {
          const from = ch.indexOf(c)
          // A box stays between its neighbouring boxes.
          let lo = 0, hi = ch.length - 1
          if (c < 0) {
            for (let i = from - 1; i >= 0; i--) if (ch[i] < 0) { lo = i + 1; break }
            for (let i = from + 1; i < ch.length; i++) if (ch[i] < 0) { hi = i - 1; break }
          }
          if (lo === hi) continue   // it has no other slot
          let best = from
          ch.splice(from, 1)
          for (let p = lo; p <= hi; p++) {
            if (p === from) continue
            ch.splice(p, 0, c); stack(L)
            const v = local()
            if (v < bestCost) { bestCost = v; best = p }
            ch.splice(p, 1)
          }
          ch.splice(best, 0, c); stack(L)
          if (best !== from) better = true
        }
      }
    }
  }
}

let near = new Float64Array(64), far = new Float64Array(64)
/** Pairs i < j with q[i] > q[j], by merge sort between two buffers that every call shares. */
function inversions(q) {
  const n = q.length
  if (near.length < n) { near = new Float64Array(2 * n); far = new Float64Array(2 * n) }
  let from = near, to = far, count = 0
  for (let i = 0; i < n; i++) from[i] = q[i]
  for (let width = 1; width < n; width *= 2) {
    for (let start = 0; start < n; start += 2 * width) {
      const middle = Math.min(start + width, n), end = Math.min(start + 2 * width, n)
      let i = start, j = middle
      for (let k = start; k < end; k++) {
        if (j < end && (i >= middle || from[j] < from[i])) { count += middle - i; to[k] = from[j++] } else to[k] = from[i++]
      }
    }
    [from, to] = [to, from]
  }
  return count
}
