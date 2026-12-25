// The layout graph: links, scopes, components and layers. Pure.
//
// A link is what the default view draws as one wire: a lone wire, or a trunk
// (column wires from one card into one line of another, layout.js `trunkKey`)
// whose comb joins its columns beside the source card. Scopes nest as the
// boxes do (file, fn call, loop), under one invisible scope per connected
// component, so components stack in source order and never interleave.
import { simplex } from './simplex.js'

/** Box paddings: the label sits in the top one. A component scope has none. */
export const PAD = { top: 40, side: 20, bottom: 20, lane: 5 }

/**
 * @param {{cards: {id: string, h: number, order: number, scopes: {key: string, kind: string}[]}[],
 *   wires: {key: string, from: number, to: number, fy: number, ty: number, trunk: string | null}[],
 *   prev: {key: string, from: number, to: number, fy: number, ty: number}[]}} input
 *   `prev`: loop feedback wires, which take no part in layering or order;
 *   each runs back along a lane in the bottom padding of its reader's loop box
 */
export function build({ cards, wires, prev = [] }) {
  const links = linksOf(wires)
  const comps = components(cards, links)
  const scopes = [{ id: 0, key: null, parent: -1, kind: 'root', depth: -1, visible: false }]
  const byKey = new Map()
  const chain = cards.map((c, i) => {
    const out = [0]
    // A scope is its path: one fn call's box may appear under two files.
    let path = 'comp:' + comps.of[i]
    for (const sc of [{ key: null, kind: 'comp' }, ...c.scopes]) {
      if (sc.key) path += '\u0000' + sc.key
      const k = path
      let id = byKey.get(k)
      if (id == null) {
        const parent = scopes[out.at(-1)], visible = sc.kind !== 'comp'
        id = scopes.length
        scopes.push({ id, key: visible ? sc.key : null, parent: parent.id, kind: sc.kind, visible,
          depth: parent.depth + (visible ? 1 : 0), lanes: 0, order: c.order, children: [] })
        parent.children?.push(id)
        byKey.set(k, id)
      }
      out.push(id)
    }
    return out
  })
  scopes[0].children = [...new Set(chain.map(ch => ch[1]))].sort((a, b) => scopes[a].order - scopes[b].order)
  // A feedback wire's lane lies in its reader's innermost loop box (else its component).
  const feedback = prev.map(p => {
    const loop = chain[p.to].findLast(id => scopes[id].kind === 'loop') ?? chain[p.to][1]
    scopes[loop].lanes++
    return { ...p, loop }
  })
  const layer = layering(cards, links, comps)
  return { cards, wires, links, prev: feedback, scopes, chain, layer, comps }
}

/** One link per lone wire and per trunk of two or more column wires. */
function linksOf(wires) {
  const groups = new Map()
  wires.forEach((w, i) => {
    const k = w.trunk ?? '\u0000' + i
    if (!groups.has(k)) groups.set(k, [])
    groups.get(k).push(i)
  })
  const links = []
  for (const [k, members] of groups) {
    const ws = members.map(i => wires[i]), w = ws[0]
    if (ws.length < 2) {
      links.push({ key: w.key, from: w.from, to: w.to, fy: w.fy, ty: w.ty, members, trunk: null, net: w.from + '|' + w.fy })
      continue
    }
    // A trunk leaves its comb at the height nearest its next hop (channels.js),
    // so for ordering and alignment it stands at its columns' middle.
    const ys = ws.map(x => x.fy).sort((a, b) => a - b)
    links.push({ key: 'trunk:' + k, from: w.from, to: w.to, fy: (ys[0] + ys.at(-1)) / 2, ty: w.ty, members, trunk: k,
      top: ys[0], bottom: ys.at(-1), net: 'trunk:' + k })
  }
  return links
}

/**
 * Connected components of cards joined by links or by sharing a box, in
 * source order: each lists its cards in source order.
 */
export function components(cards, links) {
  const root = cards.map((_, i) => i)
  const find = x => { while (root[x] !== x) x = root[x] = root[root[x]]; return x }
  const join = (a, b) => { a = find(a); b = find(b); if (a !== b) root[Math.max(a, b)] = Math.min(a, b) }
  for (const l of links) join(l.from, l.to)
  const first = new Map()
  cards.forEach((c, i) => {
    for (const s of c.scopes) first.has(s.key) ? join(first.get(s.key), i) : first.set(s.key, i)
  })
  const order = cards.map((_, i) => i).sort((a, b) => cards[a].order - cards[b].order)
  const index = new Map(), of = new Array(cards.length), list = []
  for (const i of order) {
    const r = find(i)
    if (!index.has(r)) { index.set(r, list.length); list.push([]) }
    of[i] = index.get(r)
    list[of[i]].push(i)
  }
  return { of, list }
}

/**
 * Layer of each card: cycles broken by a depth-first search in source order
 * (an edge back to a card on the search path is reversed), then network
 * simplex per component, so a source sits next to its first consumer rather
 * than at layer 0. Every component starts at layer 0.
 */
function layering(cards, links, comps) {
  const out = cards.map(() => new Map())
  for (const l of links) out[l.from].set(l.to, (out[l.from].get(l.to) ?? 0) + 1)
  const state = new Uint8Array(cards.length), forward = cards.map(() => new Map())
  const order = cards.map((_, i) => i).sort((a, b) => cards[a].order - cards[b].order)
  for (const s of order) {
    if (state[s]) continue
    const stack = [[s, [...out[s].keys()].sort((a, b) => cards[a].order - cards[b].order), 0]]
    state[s] = 1
    while (stack.length) {
      const top = stack.at(-1), [x, next] = top
      if (top[2] === next.length) { state[x] = 2; stack.pop(); continue }
      const y = next[top[2]++], w = out[x].get(y)
      const [a, b] = state[y] === 1 ? [y, x] : [x, y]   // on the path: a back edge, reversed
      forward[a].set(b, (forward[a].get(b) ?? 0) + w)
      if (!state[y]) {
        state[y] = 1
        stack.push([y, [...out[y].keys()].sort((a, b) => cards[a].order - cards[b].order), 0])
      }
    }
  }
  const layer = new Int32Array(cards.length)
  for (const members of comps.list) {
    const local = new Map(members.map((c, i) => [c, i]))
    const e = { u: [], v: [], len: [], w: [] }
    for (const a of members) for (const [b, w] of forward[a]) {
      if (!local.has(b) || a === b) continue
      e.u.push(local.get(a)); e.v.push(local.get(b)); e.len.push(1); e.w.push(w)
    }
    const r = simplex(members.length, e)
    members.forEach((c, i) => { layer[c] = Math.round(r[i]) })
  }
  return layer
}
