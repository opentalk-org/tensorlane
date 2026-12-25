// Network simplex (Gansner, Koutsofios, North and Vo, 1993) over difference
// constraints: values r minimising the sum of w * (r[v] - r[u]) subject to
// r[v] - r[u] >= len for every edge u -> v. layers.js uses it for layering,
// coords.js for vertical coordinates. Pure.

const EPS = 1e-6

/**
 * Solve a constraint graph. It must be acyclic. Each connected component is
 * solved on its own, its least value 0. `limit` caps the pivots per
 * component: the result stays feasible, only less optimal.
 * @param {number} n node count
 * @param {{u: number[], v: number[], len: number[], w: number[]}} edges
 * @returns {Float64Array} the values
 */
export function simplex(n, edges, limit = Infinity) {
  const root = new Int32Array(n).map((_, i) => i)
  const find = x => { while (root[x] !== x) x = root[x] = root[root[x]]; return x }
  for (let e = 0; e < edges.u.length; e++) root[find(edges.u[e])] = find(edges.v[e])
  const parts = new Map()
  for (let i = 0; i < n; i++) {
    const k = find(i)
    if (!parts.has(k)) parts.set(k, [])
    parts.get(k).push(i)
  }
  if (parts.size === 1) return solve(n, edges, limit)
  const out = new Float64Array(n), local = new Int32Array(n)
  const byPart = new Map([...parts.keys()].map(k => [k, { u: [], v: [], len: [], w: [] }]))
  for (const nodes of parts.values()) nodes.forEach((x, i) => { local[x] = i })
  for (let e = 0; e < edges.u.length; e++) {
    const p = byPart.get(find(edges.u[e]))
    p.u.push(local[edges.u[e]]); p.v.push(local[edges.v[e]]); p.len.push(edges.len[e]); p.w.push(edges.w[e])
  }
  for (const [k, nodes] of parts) {
    const r = solve(nodes.length, byPart.get(k), limit)
    nodes.forEach((x, i) => { out[x] = r[i] })
  }
  return out
}

/** Network simplex on one connected constraint graph. */
function solve(n, { u, v, len, w }, limit) {
  const r = initial(n, u, v, len)
  const m = u.length
  const start = new Int32Array(n + 1)
  for (let e = 0; e < m; e++) { start[u[e] + 1]++; start[v[e] + 1]++ }
  for (let i = 0; i < n; i++) start[i + 1] += start[i]
  const inc = new Int32Array(2 * m), at = start.slice(0, n)
  for (let e = 0; e < m; e++) { inc[at[u[e]]++] = e; inc[at[v[e]]++] = e }
  const slack = e => r[v[e]] - r[u[e]] - len[e]
  const tree = tightTree(n, m, u, v, r, slack, start, inc)

  const par = new Int32Array(n), pe = new Int32Array(n), low = new Int32Array(n), lim = new Int32Array(n)
  const cut = new Float64Array(n), post = new Int32Array(n), stack = new Int32Array(n), next = new Int32Array(n)
  // Walk the tree from node 0: parents, postorder numbers (lim), subtree minima (low), ranks.
  const walk = () => {
    let top = 0, count = 0
    stack[top++] = 0; par[0] = -1; pe[0] = -1; next[0] = start[0]; low[0] = 1
    while (top) {
      const x = stack[top - 1]
      if (next[x] < start[x + 1]) {
        const e = inc[next[x]++]
        if (!tree[e] || e === pe[x]) continue
        const y = u[e] === x ? v[e] : u[e]
        par[y] = x; pe[y] = e; next[y] = start[y]; low[y] = count + 1
        r[y] = r[x] + (u[e] === x ? len[e] : -len[e])
        stack[top++] = y
      } else {
        top--
        post[count] = x; lim[x] = ++count
      }
    }
    for (let k = 0; k < n; k++) {
      const x = post[k]
      if (x === 0) continue
      const e0 = pe[x], tail = u[e0] === x
      let c = w[e0]
      for (let j = start[x]; j < start[x + 1]; j++) {
        const e = inc[j]
        if (e === e0) continue
        const out = u[e] === x, y = out ? v[e] : u[e], toHead = out === tail
        c += toHead ? w[e] : -w[e]
        if (tree[e]) c += toHead ? -cut[y] : cut[y]
      }
      cut[x] = c
    }
  }
  walk()
  let scan = 0
  for (let pivots = 0; pivots < limit; pivots++) {
    // Leaving edge: a tree edge with a negative cut value, searched cyclically.
    let leave = -1
    for (let k = 0; k < n; k++) {
      const x = (scan + k) % n
      if (x !== 0 && cut[x] < -EPS) { leave = x; scan = x + 1; break }
    }
    if (leave < 0) break
    const e0 = pe[leave], tail = u[e0] === leave, lo = low[leave], hi = lim[leave]
    const inside = y => lo <= lim[y] && lim[y] <= hi
    let enter = -1, best = Infinity
    for (let e = 0; e < m; e++) {
      if (tree[e] || inside(u[e]) === tail || inside(v[e]) !== tail) continue
      const s = slack(e)
      if (s < best) { best = s; enter = e }
    }
    if (enter < 0) break
    tree[e0] = 0; tree[enter] = 1
    walk()
  }
  let min = Infinity
  for (let i = 0; i < n; i++) min = Math.min(min, r[i])
  for (let i = 0; i < n; i++) r[i] -= min
  return r
}

/** Longest path from the sources, then each source raised to its nearest successor. */
function initial(n, u, v, len) {
  const indeg = new Int32Array(n), outs = Array.from({ length: n }, () => [])
  for (let e = 0; e < u.length; e++) { indeg[v[e]]++; outs[u[e]].push(e) }
  const r = new Float64Array(n), order = []
  for (let i = 0; i < n; i++) if (!indeg[i]) order.push(i)
  const sources = order.length
  for (let k = 0; k < order.length; k++) for (const e of outs[order[k]]) {
    r[v[e]] = Math.max(r[v[e]], r[u[e]] + len[e])
    if (--indeg[v[e]] === 0) order.push(v[e])
  }
  if (order.length < n) throw Error('Layout constraints form a cycle')
  for (let k = sources - 1; k >= 0; k--) {
    const x = order[k]
    if (outs[x].length) r[x] = Math.min(...outs[x].map(e => r[v[e]] - len[e]))
  }
  return r
}

/** A spanning tree of tight edges, shifting the tree's values toward the nearest edge until it spans. */
function tightTree(n, m, u, v, r, slack, start, inc) {
  const tree = new Uint8Array(m), inTree = new Uint8Array(n), nodes = [0], stack = [0]
  inTree[0] = 1
  for (;;) {
    while (stack.length) {
      const x = stack.pop()
      for (let j = start[x]; j < start[x + 1]; j++) {
        const e = inc[j], y = u[e] === x ? v[e] : u[e]
        if (inTree[y] || Math.abs(slack(e)) > EPS) continue
        inTree[y] = 1; tree[e] = 1; nodes.push(y); stack.push(y)
      }
    }
    if (nodes.length === n) return tree
    let pick = -1, best = Infinity
    for (let e = 0; e < m; e++) {
      if (inTree[u[e]] === inTree[v[e]]) continue
      const s = slack(e)
      if (s < best) { best = s; pick = e }
    }
    const delta = inTree[u[pick]] ? best : -best
    for (const x of nodes) r[x] += delta
    const y = inTree[u[pick]] ? v[pick] : u[pick]
    inTree[y] = 1; tree[pick] = 1; nodes.push(y); stack.push(y)
    // Edges of older tree nodes may have turned tight too; the next scan finds them at slack 0.
  }
}
