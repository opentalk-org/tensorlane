// Units of the layered layout: every card, plus lanes for long links, so a
// long link reserves its own room through each layer it crosses and never
// runs through a card. Links that leave one socket (a fan-out) share one
// lane per layer and branch off where each target sits, as a tree: one lane
// instead of one per reader. Segments join consecutive units. Pure.

/**
 * @param {ReturnType<typeof import('./build.js').build>} g
 * @returns {{units: {card: number, link: number, layer: number, h: number, scope: number}[],
 *   segs: {a: number, b: number, ya: number, yb: number, net: string, link?: number}[], paths: (number[] | null)[],
 *   back: number[], layers: number, nets: (string | null)[]}} a link's path lists its units (none against
 *   the layering); `nets` names each link's net or bus
 */
export function expand(g) {
  const { cards, links, scopes, chain, layer } = g
  // A scope spans the layers of every card inside it.
  for (const s of scopes) { s.lo = Infinity; s.hi = -Infinity }
  chain.forEach((ch, i) => { for (const s of ch) { scopes[s].lo = Math.min(scopes[s].lo, layer[i]); scopes[s].hi = Math.max(scopes[s].hi, layer[i]) } })
  const units = cards.map((c, i) => ({ card: i, link: -1, layer: layer[i], h: c.h, scope: chain[i].at(-1) }))
  const segs = [], paths = links.map(() => null), back = []
  // Links that leave one socket (or one trunk's comb) form a net. Long links
  // (two layers or more) of one card form one bus instead: a single lane
  // chain, entered from each socket in the first channel, that each leaves
  // where its target sits, so a card's long wires cross others once, not
  // once each.
  const nets = new Map(), netOf = links.map(() => null)
  links.forEach((l, k) => {
    // A link against the layering (a cycle the layering broke) has no lane: place.js routes it around.
    if (layer[l.to] <= layer[l.from]) { back.push(k); return }
    netOf[k] = layer[l.to] - layer[l.from] >= 2 ? 'bus:' + l.from : l.net
    if (!nets.has(netOf[k])) nets.set(netOf[k], [])
    nets.get(netOf[k]).push(k)
  })
  for (const [net, members] of nets) {
    const first = links[members[0]], from = first.from, la = layer[from]
    const far = Math.max(...members.map(k => layer[links[k].to]))
    // Lanes from the layer after the source to the one before the farthest target.
    const lane = new Map()
    for (let L = la + 1; L < far; L++) {
      const ahead = members.filter(k => layer[links[k].to] > L).map(k => chain[links[k].to])
      lane.set(L, units.length)
      units.push({ card: -1, link: members[0], layer: L, h: 0, scope: laneScope(scopes, chain[from], prefix(ahead), L) })
    }
    const at = L => L === la ? from : lane.get(L)
    // Out of the card: one segment per socket (`link` names the trunk whose join it leaves at).
    const sockets = new Map()
    for (const k of members) if (!sockets.has(links[k].net)) sockets.set(links[k].net, k)
    for (const [, k] of sockets) {
      const l = links[k], b = far === la + 1 ? l.to : at(la + 1)
      if (b === l.to) continue
      segs.push({ a: from, b, ya: l.fy, yb: 0, net, link: k })
    }
    for (let L = la + 1; L + 1 < far; L++) segs.push({ a: at(L), b: at(L + 1), ya: 0, yb: 0, net })
    for (const k of members) {
      const l = links[k], lb = layer[l.to]
      segs.push({ a: at(lb - 1), b: l.to, ya: lb - 1 === la ? l.fy : 0, yb: l.ty, net, link: lb - 1 === la ? k : undefined })
      paths[k] = [...Array(lb - la).keys()].map(i => at(la + i)).concat(l.to)
    }
  }
  const layers = Math.max(0, ...units.map(u => u.layer)) + 1
  return { units, segs, paths, back, layers, nets: netOf }
}

/** The scopes all of several chains share, outermost first. */
function prefix(list) {
  const out = []
  for (let i = 0; list.every(ch => i < ch.length && ch[i] === list[0][i]); i++) out.push(list[0][i])
  return out
}

/**
 * The scope of a lane in layer L: the deepest box around the source that
 * spans L, else the deepest box around the targets still ahead, else the
 * innermost box around both. The link then leaves the source's boxes and
 * enters the target's at most once each.
 */
function laneScope(scopes, a, b, L) {
  let common = 0
  while (common < a.length && common < b.length && a[common] === b[common]) common++
  const deepest = ch => {
    let s = -1
    for (let i = common; i < ch.length; i++) if (scopes[ch[i]].lo <= L && L <= scopes[ch[i]].hi) s = ch[i]; else break
    return s
  }
  const sa = deepest(a)
  if (sa >= 0) return sa
  const sb = deepest(b)
  return sb >= 0 ? sb : a[common - 1]
}
