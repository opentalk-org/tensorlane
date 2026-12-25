// Tracks of the channels between layers (channels.js). Pure.
//
// Each channel orders its nets by the crossings and overlaps each pair would
// make in either order (a jog going down should sit right of one starting
// above it), then packs nets that cannot interfere onto shared tracks.

/** Track pitch, and the step between the spines of one card's trunks. */
export const PITCH = 8, SPINE = 6
const OVERLAP = 5
/** A trunk leaving along another trunk's column reads as fed by it: worse than any crossing. */
const ALONG = 100

/**
 * The spine of each trunk's columns when drawn one by one (hovered), as an
 * offset from its card's right side. Drawn as bundles, the trunks of a card
 * share one comb 8 px out and leave it at distinct joins; one by one, each
 * trunk's columns take a spine of their own, so no two columns of different
 * trunks run along one line. Spines are ordered so the fewest columns and
 * joins cross another trunk's spine, and above all no trunk leaves along
 * another's column (`ALONG`). Returns the offsets, the most spines in each
 * layer, and the trunks that still leave along another's column.
 */
export function spines(g, x, y, joins) {
  const byCard = new Map()
  for (const k of joins.keys()) {
    const l = g.links[k], c = { k, lo: Math.min(y[l.from] + l.top, joins.get(k)), hi: Math.max(y[l.from] + l.bottom, joins.get(k)),
      stubs: l.members.map(i => g.wires[i].fy + y[l.from]), join: joins.get(k) }
    if (!byCard.has(l.from)) byCard.set(l.from, [])
    byCard.get(l.from).push(c)
  }
  // `a` left of `b`: b's columns run through a's spine where a's span covers
  // them; a's trunk runs on through b's spine, and along b's column at its height.
  const inside = (v, c) => c.lo < v && v < c.hi
  const along = (a, b) => b.stubs.some(v => Math.abs(v - a.join) < 1)
  const cost = (a, b) => b.stubs.filter(v => inside(v, a)).length + (inside(a.join, b) ? 1 : 0) + (along(a, b) ? ALONG : 0)
  const spine = new Map(), combs = new Int32Array(x.layers), stuck = []
  for (const [card, list] of byCard) {
    const order = []
    for (const c of list.sort((p, q) => p.hi - p.lo - (q.hi - q.lo) || p.k - q.k)) {
      let best = 0, bestCost = Infinity
      for (let p = 0; p <= order.length; p++) {
        const c0 = order.slice(0, p).reduce((t, o) => t + cost(o, c), 0) + order.slice(p).reduce((t, o) => t + cost(c, o), 0)
        if (c0 < bestCost) { bestCost = c0; best = p }
      }
      order.splice(best, 0, c)
    }
    for (let again = true; again;) {
      again = false
      for (let i = 0; i + 1 < order.length; i++) {
        if (cost(order[i + 1], order[i]) < cost(order[i], order[i + 1])) { [order[i], order[i + 1]] = [order[i + 1], order[i]]; again = true }
      }
    }
    order.forEach((c, i) => spine.set(c.k, 8 + SPINE * i))
    order.forEach((a, i) => { if (order.slice(i + 1).some(b => along(a, b))) stuck.push(a.k) })
    combs[x.units[card].layer] = Math.max(combs[x.units[card].layer], order.length)
  }
  return { spine, combs, along: stuck }
}

/**
 * Order a channel's nets left to right, then pack them onto tracks: a net
 * takes the first track right of every earlier net it interferes with.
 * A net's horizontals reach its track from the channel's left side (`lefts`:
 * its socket, comb join or lane; a feedback wire's lane, which turns back
 * left) or leave it for the right side (`rights`: the next sockets or lanes).
 * @param {{key: string, lefts: number[], rights: number[], lo?: number, hi?: number, at?: number}[]} nets
 * @returns {{of: Map<string, number>, count: number}}
 */
export function assign(nets) {
  for (const n of nets) { const all = [...n.lefts, ...n.rights]; n.lo = Math.min(...all); n.hi = Math.max(...all); n.at = Math.min(...n.lefts, Infinity) }
  const memo = new Map()
  const cost = (i, j) => {
    const k = i.key + '\u0000' + j.key
    if (!memo.has(k)) memo.set(k, pairCost(i, j))
    return memo.get(k)
  }
  const order = nets.length <= EXACT ? exact(nets, cost) : sifted(nets, cost)
  const of = new Map()
  let count = 0
  order.forEach((n, i) => {
    let t = 0
    for (let j = 0; j < i; j++) {
      const m = order[j]
      const clash = n.lo < m.hi + PITCH && m.lo < n.hi + PITCH || cost(m, n) !== cost(n, m)
      if (clash) t = Math.max(t, of.get(m.key) + 1)
    }
    of.set(n.key, t)
    count = Math.max(count, t + 1)
  })
  return { of, count }
}

/** Channels with at most this many nets are ordered exactly (2^n subsets). */
const EXACT = 10

/**
 * The order with the least total pair cost: dynamic programming over the
 * set of nets placed so far, each next net paying against all of them.
 * Ties keep the input order.
 */
function exact(nets, cost) {
  const n = nets.length, full = (1 << n) - 1
  const best = new Float64Array(full + 1).fill(Infinity), from = new Int8Array(full + 1).fill(-1)
  best[0] = 0
  for (let mask = 0; mask < full; mask++) {
    if (best[mask] === Infinity) continue
    for (let j = 0; j < n; j++) {
      if (mask & 1 << j) continue
      let c = best[mask]
      for (let i = 0; i < n; i++) if (mask & 1 << i) c += cost(nets[i], nets[j])
      const next = mask | 1 << j
      if (c < best[next]) { best[next] = c; from[next] = j }
    }
  }
  const order = []
  for (let mask = full; mask; mask &= ~(1 << from[mask])) order.unshift(nets[from[mask]])
  return order
}

/** For larger channels: insert each net where it adds least, then sift each to its best slot until nothing improves. */
function sifted(nets, cost) {
  const order = []
  const at = (n, list, p) => list.slice(0, p).reduce((t, m) => t + cost(m, n), 0) + list.slice(p).reduce((t, m) => t + cost(n, m), 0)
  const place = (n, list) => {
    let best = 0, bestCost = Infinity
    for (let p = 0; p <= list.length; p++) { const c = at(n, list, p); if (c < bestCost) { bestCost = c; best = p } }
    list.splice(best, 0, n)
    return bestCost
  }
  for (const n of [...nets].sort((a, b) => a.at - b.at || a.lo - b.lo || a.hi - b.hi)) place(n, order)
  for (let again = true, pass = 0; again && pass < 10; pass++) {
    again = false
    for (const n of [...order]) {
      const i = order.indexOf(n), before = at(n, order.filter(m => m !== n), i)
      order.splice(i, 1)
      if (place(n, order) < before) again = true
    }
  }
  return order
}

/** Crossings and overlaps of net `a` on a track left of net `b`, in a channel from x 0 to 3. */
function pairCost(a, b) {
  const parts = (n, x) => [
    ...n.lefts.map(y => ({ h: y, x0: 0, x1: x })), { v: x, y0: n.lo, y1: n.hi },
    ...n.rights.map(y => ({ h: y, x0: x, x1: 3, end: true }))]
  const pa = parts(a, 1), pb = parts(b, 2)
  let c = 0
  for (const p of pa) for (const q of pb) {
    if (p.h != null && q.v != null) c += cross(p, q)
    else if (p.v != null && q.h != null) c += cross(q, p)
    else if (p.h != null && q.h != null && Math.abs(p.h - q.h) < 0.5 && !(p.end && q.end)
      && Math.min(p.x1, q.x1) > Math.max(p.x0, q.x0)) c += OVERLAP
  }
  return c
}
const cross = (h, v) => h.x0 < v.v && v.v < h.x1 && v.y0 + 0.5 < h.h && h.h < v.y1 - 0.5 ? 1 : 0
