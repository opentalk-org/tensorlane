// Regression test for the lineage graph's layered layout (ui/workbench/graph/layered).
// Run: node ui/tests/graph-layout.js
//
// Fixtures are layout inputs (layout.js `layoutInput`) of example pipelines.
// On the drawn routes it asserts that no wire runs through a card, that every
// wire runs left to right unless it closes a cycle, and that the default
// (bundled) view stays at or under a crossing ceiling per fixture.
import { readFileSync } from 'node:fs'
import { strict as assert } from 'node:assert'
import { layout } from '../workbench/graph/layered/place.js'

const W = 244
/** Most crossings in the bundled view: the layout's result when this test was written. */
const CEILING = { demo_rl: 8, live_ticket_triage: 38, multisource_logs_merge: 1, earth_obs: 14, notebook_churn: 31 }

const segments = pts => pts.slice(1).map((q, i) => ({ p: pts[i], q }))
const onSegment = (e, { p, q }) => Math.abs((q.x - p.x) * (e.y - p.y) - (q.y - p.y) * (e.x - p.x)) < 0.5
  && Math.min(p.x, q.x) - 0.5 <= e.x && e.x <= Math.max(p.x, q.x) + 0.5 && Math.min(p.y, q.y) - 0.5 <= e.y && e.y <= Math.max(p.y, q.y) + 0.5
/** Where two segments cross inside both (not at an end), else null. */
function crossing(a, b) {
  const r = { x: a.q.x - a.p.x, y: a.q.y - a.p.y }, s = { x: b.q.x - b.p.x, y: b.q.y - b.p.y }
  const den = r.x * s.y - r.y * s.x
  if (Math.abs(den) < 1e-9) return null
  const t = ((b.p.x - a.p.x) * s.y - (b.p.y - a.p.y) * s.x) / den, u = ((b.p.x - a.p.x) * r.y - (b.p.y - a.p.y) * r.x) / den
  const la = Math.hypot(r.x, r.y), lb = Math.hypot(s.x, s.y)
  if (t * la < 0.5 || (1 - t) * la < 0.5 || u * lb < 0.5 || (1 - u) * lb < 0.5) return null
  return { x: a.p.x + t * r.x, y: a.p.y + t * r.y }
}

/** Cards on a cycle of wires (Tarjan): their wires may run right to left. */
function cyclic(n, wires) {
  const out = Array.from({ length: n }, () => [])
  for (const w of wires) out[w.from].push(w.to)
  const index = new Array(n).fill(-1), low = new Array(n), stack = [], on = new Array(n).fill(false), comp = new Array(n)
  let next = 0, comps = 0
  const visit = v => {
    index[v] = low[v] = next++; stack.push(v); on[v] = true
    for (const u of out[v]) {
      if (index[u] < 0) { visit(u); low[v] = Math.min(low[v], low[u]) } else if (on[u]) low[v] = Math.min(low[v], index[u])
    }
    if (low[v] === index[v]) { let u; do { u = stack.pop(); on[u] = false; comp[u] = comps } while (u !== v); comps++ }
  }
  for (let v = 0; v < n; v++) if (index[v] < 0) visit(v)
  return comp
}

for (const [name, ceiling] of Object.entries(CEILING)) {
  const input = JSON.parse(readFileSync(new URL(`fixtures/graph/${name}.json`, import.meta.url), 'utf8'))
  const out = layout({ ...input, seed: [] })
  const routes = new Map(out.routes)
  const rects = input.cards.map((c, i) => ({ x0: out.pos[i].x, x1: out.pos[i].x + W, y0: out.pos[i].y, y1: out.pos[i].y + c.h }))

  // Every wire has a route, and none runs through a card.
  for (const w of [...input.wires, ...input.prev]) {
    const pts = routes.get(w.key)
    assert.ok(pts?.length >= 2, `${name}: no route for ${w.key}`)
    for (const { p, q } of segments(pts)) for (const [i, r] of rects.entries()) {
      const through = Math.max(p.x, q.x) > r.x0 + 1 && Math.min(p.x, q.x) < r.x1 - 1 && Math.max(p.y, q.y) > r.y0 + 1 && Math.min(p.y, q.y) < r.y1 - 1
      assert.ok(!through, `${name}: ${w.key} runs through card ${input.cards[i].id}`)
    }
  }

  // Left to right, unless the wire closes a cycle.
  const comp = cyclic(input.cards.length, input.wires)
  for (const w of input.wires) {
    if (comp[w.from] === comp[w.to]) continue
    assert.ok(out.pos[w.to].x > out.pos[w.from].x, `${name}: ${w.key} runs right to left`)
  }

  // Crossings in the bundled view: each lone wire, each trunk's leg and each
  // feedback wire (a trunk's columns are drawn one by one only when hovered).
  const bundled = new Map()
  for (const w of input.wires) if (input.wires.filter(o => o.trunk && o.trunk === w.trunk).length < 2) bundled.set(w.key, w)
  const drawn = [...routes].filter(([k]) => k.startsWith('trunk:') || bundled.has(k) || input.prev.some(p => p.key === k))
    .map(([key, pts]) => ({ key, pts, segs: segments(pts) }))
  const points = new Set()
  for (let i = 0; i < drawn.length; i++) for (let j = i + 1; j < drawn.length; j++) {
    const a = drawn[i], b = drawn[j]
    // Paths that meet at an end are one net (a fan-out or a shared socket).
    const ends = (x, y) => [x.pts[0], x.pts.at(-1)].some(e => y.segs.some(s => onSegment(e, s)))
    if (ends(a, b) || ends(b, a)) continue
    for (const s of a.segs) for (const t of b.segs) {
      const pt = crossing(s, t)
      if (pt) points.add(Math.round(pt.x) + ',' + Math.round(pt.y))
    }
  }
  assert.ok(points.size <= ceiling, `${name}: ${points.size} crossings, ceiling ${ceiling}`)
  console.log(`ok ${name}: ${input.cards.length} cards, ${points.size} crossings (ceiling ${ceiling})`)
}
