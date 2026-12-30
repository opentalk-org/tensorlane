// Regression test for the lineage graph's layered layout (ui/workbench/graph/layered).
// Run: node ui/tests/graph-layout.js
//
// Fixtures are layout inputs (layout.js `layoutInput`) of example pipelines.
// On the drawn routes it asserts that no wire runs through a card, that every
// wire runs left to right unless it closes a cycle, and that the default
// (bundled) view stays at or under a crossing ceiling per fixture.
// Then the graph view (graph/view.js) draws demo_rl in a browser: clicks,
// focus, zoom, drags and what it leaves behind when it closes.
import { readFileSync } from 'node:fs'
import { createServer } from 'node:http'
import { extname } from 'node:path'
import { strict as assert } from 'node:assert'
import { chromium } from 'playwright-core'
import { layout } from '../workbench/graph/layered/place.js'
import { expand } from '../workbench/graph/loops.js'
import { lineage, model } from '../workbench/graph/model.js'
import { locateChromium } from './workbench.js'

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

// The Workbench's own files, without a server behind them. The SDK is served below the Workbench.
const ui = new URL('../', import.meta.url), TYPES = { '.js': 'text/javascript', '.css': 'text/css', '.json': 'application/json' }
const server = createServer((request, response) => {
  const path = new URL(request.url, 'http://x').pathname.slice(1)
  if (!path) return response.setHeader('content-type', 'text/html').end(`<!doctype html><html data-theme="dark">
    ${['tokens', 'base', 'graph', 'run', 'changes'].map(name => `<link rel="stylesheet" href="/workbench/theme/${name}.css">`).join('')}
    <div id="root" style="position:fixed;inset:0"></div>`)
  try {
    const body = readFileSync(path.startsWith('workbench/sdk/') ? new URL('../sdks/js/' + path.slice(14), ui) : new URL(path, ui))
    response.setHeader('content-type', TYPES[extname(path)] ?? 'application/octet-stream').end(body)
  } catch { response.writeHead(404).end() }
})
await new Promise(done => server.listen(0, '127.0.0.1', done))
const browser = await chromium.launch({ executablePath: locateChromium(), headless: true, args: ['--disable-dev-shm-usage'] })
try {
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } }), errors = []
  page.setDefaultTimeout(10000)
  page.on('pageerror', e => errors.push(e.message))
  await page.goto(`http://127.0.0.1:${server.address().port}/`)
  await page.evaluate(async () => {
    const { render } = await import('/workbench/graph/view.js'), { state, set } = await import('/workbench/lib/store.js')
    const data = { ...await (await fetch('/tests/fixtures/model/demo_rl.json')).json(), can_run: false }
    set({ data, tab: 'lineage', layout: { ...state.layout, minimap: true } })
    Object.assign(window, { state, set, data, close: render(null, document.querySelector('#root')) })
  })
  const card = name => page.locator(`.card[data-card$=":${name}"]`), frame = () => page.evaluate(() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done))))
  const classes = () => page.evaluate(() => ({ hot: document.querySelectorAll('.wire.hot').length, wrong: document.querySelectorAll('.wire.hot.dim').length,
    trunks: document.querySelectorAll('.wires .badge').length, dimTrunks: document.querySelectorAll('.wires .badge.dim').length }))
  /** Press a card and move it, without letting go. */
  const grab = async (name, dx, dy) => {
    const { x, y } = await card(name).boundingBox()
    await page.mouse.move(x + 40, y + 6)
    await page.mouse.down()
    await page.mouse.move(x + 40 + dx, y + 6 + dy, { steps: 3 })
    await frame()
    assert.equal(await page.locator('.viewport.dragging').count(), 1, name)
  }
  await card('eval_delta').waitFor()

  // Both ways over the zoom where columns appear.
  await page.evaluate(() => { for (let i = 0; i < 9; i++) document.querySelector('.gtools [title^="Zoom out"]').click() })
  assert.deepEqual([await page.locator('.col').count(), await page.locator('.sock').count()], [0, 0])
  await page.locator('.gtools .search').fill('eval_delta')
  await page.locator('.gtools .search').press('Enter')
  await page.locator('.gtools .search').fill('')
  await page.locator('.gtools .zoom').click()
  assert.equal(await card('eval_delta').locator('.col').count(), 3)
  assert(await card('eval_delta').locator('.sock').count() >= 8)
  await page.locator('.viewport').dispatchEvent('wheel', { deltaY: 770, clientX: 700, clientY: 450 })
  await page.waitForFunction(() => document.querySelector('.viewport.far') && !document.querySelector('.col, .sock') && document.querySelectorAll('.card').length > 5)
  await page.locator('.gtools .zoom').click()

  // The overview map is painted only while it is in view, and shows again what it missed.
  const painted = async shown => page.evaluate(async shown => {
    const { state, set } = window, proto = CanvasRenderingContext2D.prototype, clear = proto.clearRect
    let count = 0
    proto.clearRect = function (...rect) { count++; clear.apply(this, rect) }
    set({ layout: { ...state.layout, minimap: shown } })
    set({ sel: { table: shown ? 'data.tlane:eval_delta' : 'data.tlane:qc_summary' } })
    document.querySelector('.viewport').dispatchEvent(new WheelEvent('wheel', { deltaX: 1, deltaY: 1, cancelable: true }))
    await new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done)))
    proto.clearRect = clear
    return [document.querySelector('.minimap').hidden, count > 0]
  }, shown)
  assert.deepEqual([await painted(false), await painted(true)], [[true, false], [false, true]])

  // A click on a column selects it: the press is captured, so only its start knows the column.
  await card('eval_delta').locator('.col[data-column="domain"]').click()
  assert.equal(await page.evaluate(() => window.state.sel.column), 'domain')
  assert.deepEqual(await page.locator('.col.selected').evaluateAll(all => all.map(e => e.dataset.column)), ['domain'])

  // A wire that leaves the lineage steps back whole: it is not lit, and its bundle stays one.
  await page.evaluate(() => window.set({ sel: {} }))
  await page.locator('.viewport').press('f')
  await frame()
  const all = await classes()
  await page.evaluate(() => window.set({ sel: { table: 'data.tlane:qc_summary' } }))
  const focused = await classes()
  const graph = model(expand(JSON.parse(readFileSync(new URL('tests/fixtures/model/demo_rl.json', ui), 'utf8'))))
  const near = lineage(graph.wires).of(graph.cards.find(c => c.key === 'data.tlane:qc_summary').id)
  const inside = graph.wires.filter(w => near.has(w.from.card) && near.has(w.to.card)).length
  assert(inside < graph.wires.filter(w => near.has(w.from.card) || near.has(w.to.card)).length, 'some wires leave the lineage')
  assert.deepEqual([focused.hot, focused.wrong], [inside, 0])
  assert(all.trunks > 0 && focused.dimTrunks > 0 && focused.dimTrunks === focused.trunks, JSON.stringify([all, focused]))
  await page.evaluate(() => window.set({ sel: {} }))

  // A loop's previous-iteration wires follow the bottom of its box, whichever of its cards is dragged.
  const lanes = () => page.evaluate(() => {
    const box = document.querySelector('.frame.loop').getBoundingClientRect()
    return { bottom: box.bottom, wires: [...document.querySelectorAll('.wire.prev')].map(e => e.getBoundingClientRect().bottom) }
  })
  const before = await lanes()
  assert(before.wires.length > 0)
  await grab('rl_batches', 0, 300)
  const after = await lanes()
  assert(after.bottom > before.bottom + 50, 'the box grew')
  assert(after.wires.every((y, i) => y > before.wires[i] + 50 && y < after.bottom), JSON.stringify([before, after]))

  // A cancelled pointer lets go of the card; so does a new layout.
  const lets = async name => {
    assert.equal(await page.locator('.viewport.dragging').count(), 0)
    const at = await card(name).boundingBox()
    await page.mouse.move(300, 300, { steps: 2 })
    await frame()
    assert.deepEqual(await card(name).boundingBox(), at)
    await page.mouse.up()
  }
  await page.locator('.viewport').dispatchEvent('pointercancel')
  await lets('rl_batches')
  await grab('eval_delta', 0, 30)
  await page.evaluate(() => window.set({ data: { ...window.data } }))
  await page.locator('.viewport:not(.dragging)').waitFor()
  await lets('eval_delta')

  // Closing cancels every frame asked for: the first fit, a redraw in another theme and a move.
  const left = await page.evaluate(async () => {
    window.close()
    const { render } = await import('/workbench/graph/view.js'), root = document.querySelector('#root'), open = new Set()
    const ask = window.requestAnimationFrame, cancel = window.cancelAnimationFrame
    window.requestAnimationFrame = fn => { const id = ask(t => { open.delete(id); fn(t) }); open.add(id); return id }
    window.cancelAnimationFrame = id => { open.delete(id); cancel(id) }
    const drawn = new Promise(done => new MutationObserver((_, o) => { if (root.querySelector('.graph')) { o.disconnect(); done() } }).observe(root, { childList: true }))
    const close = render(null, root)
    await drawn
    const fit = open.size
    window.set({ theme: 'light' })
    root.querySelector('.viewport').dispatchEvent(new WheelEvent('wheel', { deltaX: 5, deltaY: 5, cancelable: true }))
    const asked = open.size
    close()
    return [fit, asked, open.size]
  })
  assert.deepEqual(left, [1, 3, 0])
  assert.deepEqual(errors, [])
  console.log('ok view: column click, focus, zoom, loop wires, cancelled drags and closing')
} finally {
  await browser.close()
  server.close()
}
