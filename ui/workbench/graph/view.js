// Graph tab: placed cards, wires, pan/zoom, selection, lineage focus,
// search and keyboard navigation. Selection is the shared store selection.
import { LABEL, describe } from '../modes.js'
import { h, s, icon, mount, loading, empty, failure } from '../lib/h.js'
import { state, select, go, layout } from '../lib/store.js'
import { scope } from '../lib/life.js'
import { model as build } from './model.js'
import { expand } from './loops.js'
import { place, cardHeight, G } from './layout.js'
import { cardEl, wireEls } from './render.js'
import { minimap } from './minimap.js'
import { fnHover } from './hover.js'
import { depExtras } from '../views/deps/imports.js'
import { describes } from '../lib/screen.js'

/**
 * `source` feeds the graph from elsewhere than the shown run (Changes): its
 * `data()`, `selected()` and `pick(sel)`, and `mark(card)` for what changed.
 */
export function render(tab, root, source = null) {
  const program = () => source ? source.data() : state.data
  const chosen = () => source ? source.selected() : state.sel
  const choose = source ? source.pick : select
  const sc = scope()
  const svg = s('svg', { class: 'wires' })
  const layer = h('div.cards')
  const frames = h('div.frames')
  const world = h('div.world', frames, svg, layer)
  const viewport = h('div.viewport', { tabindex: 0, 'aria-label': 'Pipeline graph' }, world)
  const searchBox = h('input.field.search', { placeholder: 'Find table, column or op', spellcheck: 'false' })
  const zoomLabel = h('button.btn.zoom', { title: 'Reset zoom (0)', onClick: () => zoomTo(1) }, '100%')
  const mapBtn = h('button.btn.icon', { title: 'Overview map', onClick: () => layout({ minimap: !state.layout.minimap }) }, icon('details'))
  const toolbar = h('div.gtools.float',
    h('div.searchwrap', icon('search'), searchBox, h('kbd', '/')),
    h('span.vsep'),
    h('button.btn.icon', { title: 'Zoom out (-)', onClick: () => zoomTo(view.k / 1.2) }, icon('minus')), zoomLabel,
    h('button.btn.icon', { title: 'Zoom in (+)', onClick: () => zoomTo(view.k * 1.2) }, icon('plus')),
    h('button.btn.icon', { title: 'Fit to screen (F)', onClick: () => fit() }, icon('fit')),
    h('button.btn.icon', { title: 'Re-run layout', onClick: () => relayout(true) }, icon('refresh')), mapBtn)
    const mini = minimap(p => center(p, false))
  const stage = h('div.graph', viewport, toolbar, mini.el)
  mount(root, loading('Laying out pipeline…'))

  const view = { k: 1, x: 0, y: 0 }
  let fitted = false   // laid out while hidden, it fits once shown
  let m = null, pos = new Map(), size = { width: 0, height: 0 }, hover = null, query = '', laidOut = false
  let routes = new Map(), boxes = [], moved = new Set()
  // Each card's top in the last layout: the next one starts from it, so a small change moves little.
  let seed = new Map(), corner = ''   // corner: where the overview map sits; '' is bottom right
  const expanded = new Set()
  const els = new Map()

  // ---- model and layout -------------------------------------------------
  const relayout = sc.latest(async ({ active }, reset) => {
    const data = program()
    if (!data) return
    try {
      // The shown cards keep their places until the new ones have theirs: a
      // selection or hover may draw while the layout still runs.
      const next = build(expand(data))
      if (!next.cards.length) { m = null; return mount(root, empty('No pipeline')) }
      // Re-run layout (`reset`) starts afresh; a data change starts from the last layout.
      const placed = await place(next.cards, next.wires, reset ? new Map() : seed)
      if (!active()) return
      m = next
      pos = placed.pos
      size = placed
      routes = placed.routes; boxes = placed.boxes; moved = new Set()
      seed = new Map([...pos].map(([card, p]) => [card, p.y]))
      if (!stage.isConnected) mount(root, stage)
      draw()
      if (reset || !laidOut) requestAnimationFrame(() => { fit(true); reveal() })
      laidOut = true
    } catch (e) {
      if (active()) mount(root, failure(e, () => relayout(true)))
    }
  })

  // ---- drawing ----------------------------------------------------------
  function selectedCard() {
    const { table, node } = chosen()
    return m?.cards.find(c => (table && c.key === table) || (!table && node && (c.op?.id === node || c.key === node)))
  }
  function lineage(id) {
    const up = new Set([id]), down = new Set([id])
    for (let grew = true; grew;) {
      grew = false
      for (const w of m.wires) {
        if (up.has(w.to.card) && !up.has(w.from.card)) { up.add(w.from.card); grew = true }
        if (down.has(w.from.card) && !down.has(w.to.card)) { down.add(w.to.card); grew = true }
      }
    }
    return new Set([...up, ...down])
  }
  function matches(card) {
    if (!query) return true
    const q = query.toLowerCase()
    return [card.title, ...card.aliases || [], card.op?.name, ...card.columns.map(c => c.name)].some(x => x?.toLowerCase().includes(q))
  }
  function draw() {
    if (!m) return
    const sel = selectedCard()
    expanded.clear()
    if (sel) expanded.add(sel.id)
    const focusId = hover || (!source && sel?.id)   // Changes keeps every mark lit beside open details
    const focus = focusId ? lineage(focusId) : null
    els.clear()
    layer.replaceChildren(...m.cards.map(card => {
      const el = cardEl(card, { expanded: expanded.has(card.id), selected: card === sel, column: chosen().column, program: program(), mark: source?.mark(card) })
      const p = pos.get(card.id)
      el.style.transform = `translate(${p.x}px, ${p.y}px)`
      el.classList.toggle('dim', Boolean(focus && !focus.has(card.id)) || !matches(card))
      if (source) el.classList.toggle('same', source.dims && !source.mark(card))
      el.classList.toggle('hit', Boolean(query) && matches(card))
      els.set(card.id, el)
      return el
    }))
    drawWires(focus)
    drawFrames()
    mini.draw(m.cards.map(c => ({ ...pos.get(c.id), w: G.width, h: cardHeight(c, false), status: c.status, sel: c === sel })), size, viewRect())
  }
  function drawWires(focus) {
    const at = c => pos.get(c.id)
    const paths = wireEls(m, at, { focus, expanded, routes, moved, boxes })
    for (const p of paths) if (focus && !(focus.has(p.dataset.from) && focus.has(p.dataset.to))) p.classList.add('dim')
    svg.replaceChildren(...paths)
  }
  // Scope frames (file, fn call, loop): the layout's boxes; once a card
  // moves or changes size, refitted around their cards, innermost first.
  // Routed wires keep clear of the layout's boxes, so they stay while the
  // cards do, as routes do (render.js `placed`).
  function drawFrames() {
    let list = boxes
    if (moved.size || [...expanded].some(id => { const c = m.cards.find(c => c.id === id); return c && cardHeight(c, true) !== cardHeight(c, false) })) {
      const skip = new Set(m.cards.map(c => c.scopes[0].key)).size > 1 ? 0 : 1
      const fit = new Map()
      const grow = (key, sc, depth, x0, y0, x1, y1) => {
        const b = fit.get(key) || { ...sc, depth, x0: Infinity, y0: Infinity, x1: -Infinity, y1: -Infinity }
        fit.set(key, { ...b, x0: Math.min(b.x0, x0), y0: Math.min(b.y0, y0), x1: Math.max(b.x1, x1), y1: Math.max(b.y1, y1) })
      }
      for (const c of m.cards) {
        const p = pos.get(c.id), scopes = c.scopes.slice(skip)
        scopes.forEach((sc, depth) => grow(sc.key, sc, depth, p.x, p.y, p.x + G.width, p.y + cardHeight(c, expanded.has(c.id))))
      }
      // An outer box holds its inner boxes with their padding.
      const pad = b => ({ x: b.x0 - 20, y: b.y0 - 40, width: b.x1 - b.x0 + 40, height: b.y1 - b.y0 + 60 })
      const byDepth = [...fit.values()].sort((a, b) => b.depth - a.depth)
      for (const b of byDepth) {
        const box = pad(b)
        for (const outer of fit.values()) if (outer.depth === b.depth - 1 && m.cards.some(c => {
          const sc = c.scopes.slice(skip)
          return sc[b.depth]?.key === b.key && sc[outer.depth]?.key === outer.key
        })) grow(outer.key, outer, outer.depth, box.x, box.y, box.x + box.width, box.y + box.height)
      }
      list = [...fit.values()].map(b => ({ ...b, ...pad(b) }))
    }
    const glyph = { file: 'file', fn: 'method', loop: 'refresh', dep: 'link' }
    frames.replaceChildren(...list.sort((a, b) => a.depth - b.depth).map(b =>
      h('div.frame.' + b.kind, { style: { transform: `translate(${b.x}px, ${b.y}px)`, width: b.width + 'px', height: b.height + 'px' },
        title: b.at ? `${b.at.file}:${b.at.range.start.line + 1}` : b.label },
      h('span.label', icon(glyph[b.kind] || 'file'), b.label, b.kind === 'dep' && depExtras(b), b.kind === 'loop' && !source && loopState(b.node)))))
  }

  // ---- viewport ---------------------------------------------------------
  const apply = () => {
    world.style.transform = `translate(${view.x}px, ${view.y}px) scale(${view.k})`
    // Zoomed out, card names keep their size on screen (theme/graph.css .far).
    world.style.setProperty('--unzoom', String(1 / view.k))
    viewport.classList.toggle('far', view.k < .55)
    zoomLabel.textContent = Math.round(view.k * 100) + '%'
    if (m) mini.view(viewRect())
    paintMap()
  }
  /** The map helps only while part of the pipeline is out of view, and where it leaves room. */
  function paintMap() {
    const r = viewRect(), on = state.layout.minimap
    const whole = r.x <= 0 && r.y <= 0 && r.x + r.w >= size.width && r.y + r.h >= size.height
    mapBtn.setAttribute('aria-pressed', String(on))
    mini.el.hidden = !on || whole || viewport.clientWidth < 520 || viewport.clientHeight < 360
    if (mini.el.hidden || !m) return
    // It stays in its corner while that is free of cards, else takes a free one.
    const w = 190 / view.k, hgt = 130 / view.k
    const free = corner => {
      const x = corner === 'left' ? r.x : r.x + r.w - w, y = corner === 'top' ? r.y : r.y + r.h - hgt
      return !m.cards.some(c => { const p = pos.get(c.id); return p.x < x + w && p.x + G.width > x && p.y < y + hgt && p.y + cardHeight(c, false) > y })
    }
    if (!free(corner)) corner = ['', 'left', 'top'].find(free) ?? ''
    mini.el.classList.toggle('left', corner === 'left')
    mini.el.classList.toggle('top', corner === 'top')
  }
  const viewRect = () => ({ x: -view.x / view.k, y: -view.y / view.k, w: viewport.clientWidth / view.k, h: viewport.clientHeight / view.k })
  function zoomTo(k, cx = viewport.clientWidth / 2, cy = viewport.clientHeight / 2) {
    k = Math.min(2.5, Math.max(.12, k))
    view.x = cx - (cx - view.x) * (k / view.k)
    view.y = cy - (cy - view.y) * (k / view.k)
    view.k = k
    apply()
  }
  /** Fit everything; `readable` stops where card names no longer fit and starts where the pipeline starts. */
  function fit(readable = false) {
    const w = viewport.clientWidth, hgt = viewport.clientHeight
    if (!w || !size.width) return
    fitted = true
    const whole = Math.min((w - 60) / size.width, (hgt - 76) / size.height)
    const k = Math.min(1, Math.max(readable ? .25 : .12, whole))
    const fits = k <= whole + 1e-6
    // Too large even for names: start at the first file's top-left corner,
    // where the pipeline begins, rather than the empty corner of the canvas.
    const start = boxes.filter(b => b.depth === 0).sort((a, b) => a.x - b.x || a.y - b.y)[0] || { x: 0, y: 0 }
    Object.assign(view, { k, x: fits ? (w - size.width * k) / 2 : 20 - start.x * k + 20,
      y: fits ? Math.max(56, (hgt + 40 - size.height * k) / 2) : 56 - start.y * k + 10 })
    apply()
  }
  function center(p, onlyIfHidden = true) {
    const r = viewRect()
    if (onlyIfHidden && p.x > r.x + 20 && p.y > r.y + 20 && p.x < r.x + r.w - 60 && p.y < r.y + r.h - 60) return
    view.x = viewport.clientWidth / 2 - p.x * view.k
    view.y = viewport.clientHeight / 2 - p.y * view.k
    apply()
  }

  /** Bring the selected card into view. */
  function reveal() {
    const sel = selectedCard()
    if (sel && (source || state.tab === 'lineage') && viewport.clientWidth) center(pos.get(sel.id))
  }

  viewport.addEventListener('wheel', e => {
    e.preventDefault()
    const r = viewport.getBoundingClientRect()
    if (e.ctrlKey || e.metaKey || !e.deltaX && Math.abs(e.deltaY) >= 40) zoomTo(view.k * Math.exp(-e.deltaY * (e.ctrlKey ? .01 : .0018)), e.clientX - r.left, e.clientY - r.top)
    else { view.x -= e.deltaX; view.y -= e.deltaY; apply() }
  }, { passive: false })

  // Drag background to pan; drag a card header to move it; click selects.
  viewport.addEventListener('pointerdown', e => {
    // Links inside a card (an op name) and a dependency box's Open take their own click; no drag capture.
    if (e.button !== 0 || e.target.closest('.gtools, .fn.link, .dep-jump')) return
    const cardNode = e.target.closest('.card')
    const start = { x: e.clientX, y: e.clientY }, origin = cardNode ? { ...pos.get(cardNode.dataset.card) } : { x: view.x, y: view.y }
    let dragged = false
    viewport.setPointerCapture(e.pointerId)
    viewport.onpointermove = ev => {
      const dx = ev.clientX - start.x, dy = ev.clientY - start.y
      if (!dragged && Math.hypot(dx, dy) < 4) return
      dragged = true
      viewport.classList.add('dragging')
      if (cardNode) {
        const id = cardNode.dataset.card
        pos.set(id, { x: origin.x + dx / view.k, y: origin.y + dy / view.k })
        moved.add(id)
        els.get(id).style.transform = `translate(${pos.get(id).x}px, ${pos.get(id).y}px)`
        drawWires(hover || selectedCard() ? lineage(hover || selectedCard().id) : null)
        drawFrames()
      } else { view.x = origin.x + dx; view.y = origin.y + dy; apply() }
    }
    viewport.onpointerup = ev => {
      viewport.onpointermove = viewport.onpointerup = null
      viewport.classList.remove('dragging')
      if (dragged) return
      if (!cardNode) return choose({})
      const card = m.cards.find(c => c.id === cardNode.dataset.card)
      // A second click on the same card opens it. Pointer capture retargets
      // native dblclick to the viewport, and selection redraws the cards.
      const again = lastClick.id === card.id && ev.timeStamp - lastClick.at < 400
      lastClick = again ? { id: null, at: 0 } : { id: card.id, at: ev.timeStamp }
      if (again) return openCard(card)
      const column = ev.target.closest('.col')?.dataset.column
      choose(card.type === 'table' ? { table: card.key, node: card.row.node, column } : { node: card.op.id })
    }
  })
  let lastClick = { id: null, at: 0 }
  function openCard(card) {
    if (source) return
    const op = card.op || card.row
    if (op?.path) go.source(op.path, op.line)
    // A loop body's binding (loops.js) that is not returned has no stored table.
    else if (card.table?.loop && !card.table.exports?.length) go.source(card.file, card.table.range?.start.line ?? 0)
    else if (card.type === 'table') go.data(card.key)
  }
  viewport.addEventListener('pointerover', e => {
    const id = e.target.closest('.card')?.dataset.card ?? null
    if (id !== hover && !viewport.classList.contains('dragging')) { hover = id; draw() }
  })
  viewport.addEventListener('pointerleave', () => { if (hover) { hover = null; draw() } })
  const unhover = fnHover(viewport, id => expand(program())?.nodes.find(n => n.id === id), () => program()?.files || [])

  // ---- keyboard and search ---------------------------------------------
  searchBox.addEventListener('input', () => { query = searchBox.value.trim(); draw() })
  searchBox.addEventListener('keydown', e => {
    if (e.key === 'Enter') {
      const hit = m?.cards.find(matches)
      if (hit) {
        if (view.k < .55) zoomTo(.75)
        choose(hit.type === 'table' ? { table: hit.key, node: hit.row.node } : { node: hit.op.id })
        center(pos.get(hit.id), false)
      }
    }
    if (e.key === 'Escape') { searchBox.value = query = ''; draw(); viewport.focus() }
  })
  root.addEventListener('keydown', e => {
    if (e.target === searchBox || e.metaKey || e.ctrlKey || e.altKey) return
    const sel = selectedCard()
    if (e.key === '/') { e.preventDefault(); searchBox.focus() }
    else if (e.key === 'f') fit()
    else if (e.key === '+' || e.key === '=') zoomTo(view.k * 1.2)
    else if (e.key === '-') zoomTo(view.k / 1.2)
    else if (e.key === '0') zoomTo(1)
    else if (e.key === 'Escape') choose({})
    else if (e.key === 'Enter' && sel) openCard(sel)
    else if (sel && e.key.startsWith('Arrow')) {
      e.preventDefault()
      const next = neighbor(sel, e.key)
      if (next) { choose(next.type === 'table' ? { table: next.key, node: next.row.node } : { node: next.op.id }); center(pos.get(next.id)) }
    }
  })
  /** Arrow keys walk wires left/right and cards above/below. */
  function neighbor(card, key) {
    const p = pos.get(card.id)
    const ids = key === 'ArrowLeft' ? m.wires.filter(w => w.to.card === card.id).map(w => w.from.card)
      : key === 'ArrowRight' ? m.wires.filter(w => w.from.card === card.id).map(w => w.to.card)
      : m.cards.filter(c => Math.abs(pos.get(c.id).x - p.x) < G.width && (key === 'ArrowUp' ? pos.get(c.id).y < p.y : pos.get(c.id).y > p.y)).map(c => c.id)
    const dist = id => Math.hypot(pos.get(id).x - p.x, pos.get(id).y - p.y)
    const best = [...new Set(ids)].sort((a, b) => dist(a) - dist(b))[0]
    return m.cards.find(c => c.id === best)
  }

  if (source) source.redraw = () => { draw(); reveal() }
  else sc.on(['data'], () => { relayout(false) })
  sc.on(['layout'], paintMap)
  sc.on(['theme'], () => requestAnimationFrame(draw))
  if (!source) sc.on(['sel'], () => {
    draw()
    reveal()
  })
  const resize = new ResizeObserver(() => { if (m) { if (!fitted) fit(true); else if (source) reveal(); mini.view(viewRect()); paintMap() } })
  resize.observe(viewport)
  /** The cards on screen, for `tl ui state`. */
  function describeView(full) {
    if (!m) return { loading: !root.querySelector('.state strong') }
    const r = viewRect(), sel = selectedCard(), label = c => c.type === 'table' ? c.key : c.title
    const feeds = (from, to) => [...new Set(m.wires.filter(w => w[to].card === sel.id).map(w => label(m.cards.find(c => c.id === w[from].card))))]
    const facts = c => ({ card: label(c), kind: c.kind ?? c.type, operation: c.op?.name, status: c.status, rows: c.rows, columns: c.columns.map(x => x.name) })
    const seen = m.cards.filter(c => { const p = pos.get(c.id); return p.x < r.x + r.w && p.x + G.width > r.x && p.y < r.y + r.h && p.y + cardHeight(c, expanded.has(c.id)) > r.y })
    return { search: query || null, zoom: Math.round(view.k * 100) + '%', in_view: `${seen.length} of ${m.cards.length} cards`,
      selected: sel && { ...facts(sel), column: chosen().column, reads: feeds('from', 'to'), feeds: feeds('to', 'from') },
      status: Object.fromEntries([...Map.groupBy(m.cards, c => LABEL[c.status] ?? c.status ?? 'none')].map(([status, cards]) => [status, cards.length])),
      ...(full ? { cards: seen.map(facts) } : seen.length <= 12 ? { cards: seen.map(label) } : {}) }
  }
  /** Center the selected card, close enough to read. */
  function focus(name) {
    const sel = selectedCard()
    if (!sel) throw Error(`${name} has no card in this run's graph`)
    if (view.k < .55) zoomTo(.75)
    center(pos.get(sel.id), false)
  }
  if (!source) sc.add(describes('lineage', { describe: describeView, open: focus }))
  sc.add(() => resize.disconnect())
  sc.add(unhover)
  relayout(true)
  return sc.dispose
}

/** A loop box carries its loop's state: its body's operations have none of their own. */
function loopState(n) {
  const st = n?.status
  return st && h('span.st.' + st, { title: describe(n, n.rows) }, h('i.dot.' + st), LABEL[st] ?? st)
}
