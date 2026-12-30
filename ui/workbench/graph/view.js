// Graph tab: layout, pan/zoom, selection, lineage focus, search and keyboard
// navigation; scene.js has the drawing. Selection is the shared store selection.
import { LABEL } from '../modes.js'
import { h, icon, mount, loading, empty, failure } from '../lib/h.js'
import { state, select, go, layout } from '../lib/store.js'
import { scope } from '../lib/life.js'
import { model as build, lineage } from './model.js'
import { expand } from './loops.js'
import { place, G } from './layout.js'
import { scene, meets, FAR } from './scene.js'
import { minimap } from './minimap.js'
import { fnHover } from './hover.js'
import { cardMenu } from './cardmenu.js'
import { canRun } from '../shell/runactions.js'
import { openRunPlan } from '../views/changes/plan.js'
import { targets } from '../shell/runtarget.js'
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
  const drawn = scene({ options: cardOptions, states: !source, focusLost: () => viewport.focus({ preventScroll: true }) })
  const world = h('div.world', drawn.el)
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
  let m = null, size = { width: 0, height: 0 }, hover = null, query = '', laidOut = false
  let boxes = [], reads = lineage([])
  // Each card's top in the last layout: the next one starts from it, so a small change moves little.
  let seed = new Map(), corner = ''   // corner: where the overview map sits; '' is bottom right
  let width = 0, height = 0   // of the viewport; reading them there makes the browser lay the page out
  let frame = 0, fitting = 0, recolor = 0   // what the next frame draws, fits and paints in another theme
  let press = null, moving = null   // the pointer's press until it ends, and the card that the next frame moves

  // ---- model and layout -------------------------------------------------
  const relayout = sc.latest(async ({ active }, reset) => {
    const data = program()
    if (!data) return
    try {
      // The shown cards keep their places until the new ones have theirs: a
      // selection or hover may draw while the layout still runs.
      const next = build(expand(data))
      if (!next.cards.length) { forget(true); m = null; return mount(root, empty('No pipeline')) }
      // Re-run layout (`reset`) starts afresh; a data change starts from the last layout.
      const placed = await place(next.cards, next.wires, reset ? new Map() : seed)
      if (!active()) return
      forget(reset)
      m = next
      size = placed
      boxes = placed.boxes
      seed = new Map([...placed.pos].map(([card, p]) => [card, p.y]))
      reads = lineage(m.wires)
      if (!stage.isConnected) mount(root, stage)
      runs = runnable()
      drawn.load(m, placed)
      paint()
      stale = true
      // Fitted first, the cards of the final view are the only ones made.
      if (reset || !laidOut || fitting) {
        cancelAnimationFrame(fitting)
        fitting = requestAnimationFrame(() => { fitting = 0; fit(true); reveal() })
      } else apply()
      laidOut = true
    } catch (e) {
      if (active()) mount(root, failure(e, () => relayout(true)))
    }
  })

  /** Leave what belongs to the cards of the last layout. A pan goes on unless the view is `reset` too. */
  function forget(reset) {
    hover = moving = null
    marks.clear()
    if (press?.from && (press.card || reset)) release()
  }

  // ---- drawing ----------------------------------------------------------
  function selectedCard() {
    const { table, node } = chosen()
    return m?.cards.find(c => (table && c.key === table) || (!table && node && (c.op?.id === node || c.key === node)))
  }
  function matches(card) {
    const q = query.toLowerCase()
    return [card.title, ...card.aliases || [], card.op?.name, ...card.columns.map(c => c.name)].some(x => x?.toLowerCase().includes(q))
  }
  let runs = new Set(), allowed = false   // the tables that can run, and whether any may now
  const marks = new Map()   // each drawn card's mark (Changes)
  function runnable() {
    allowed = !source && canRun()   // Changes only shows changes
    return new Set(allowed ? targets(state.data).tables : [])
  }
  function cardOptions(card) {
    const mark = source ? source.mark(card) : undefined
    if (source) marks.set(card.id, JSON.stringify(mark))
    return { program: program(), mark, same: Boolean(source?.dims) && !mark, run: runs.has(card.key) ? () => openRunPlan(card.key) : null }
  }
  /** Show what is selected, in focus and found. */
  function paint() {
    if (!m) return
    // Whether a run may start changes while another version loads.
    if (!source && canRun() !== allowed) {
      const before = runs
      runs = runnable()
      drawn.redraw(card => before.has(card.key) !== runs.has(card.key))
    }
    const sel = selectedCard()
    const focusId = hover || (!source && sel?.id)   // Changes keeps every mark lit beside open details
    drawn.mark({ focus: focusId ? reads.of(focusId) : null, selected: sel?.id, column: chosen().column, matches: query ? matches : null })
  }
  let stale = false   // the overview map shows cards as they were; it is drawn again once it is in view
  const drawMap = () => { stale = true; paintMap() }

  // ---- viewport ---------------------------------------------------------
  let zoomed = 0   // the zoom that the page shows
  function apply() {
    cancelAnimationFrame(frame)
    frame = 0
    if (moving) {
      drawn.move(moving.id, moving.x, moving.y)
      moving = null
      stale = true
    }
    world.style.transform = `translate(${view.x}px, ${view.y}px) scale(${view.k})`
    if (zoomed !== view.k) {
      zoomed = view.k
      // Zoomed out, card names keep their size on screen (theme/graph.css .far).
      if (view.k < FAR) world.style.setProperty('--unzoom', String(1 / view.k))
      viewport.classList.toggle('far', view.k < FAR)
      zoomLabel.textContent = Math.round(view.k * 100) + '%'
    }
    if (!m || !width) return
    drawn.cull(viewRect(), view.k)
    paintMap()
  }
  /** Draw in the next frame: a pointer or wheel can report several moves for one. */
  const soon = () => { frame ||= requestAnimationFrame(apply) }
  /** The map helps only while part of the pipeline is out of view, and where it leaves room. */
  function paintMap() {
    const r = viewRect()
    const whole = r.x <= 0 && r.y <= 0 && r.x + r.w >= size.width && r.y + r.h >= size.height
    mini.el.hidden = !state.layout.minimap || whole || width < 520 || height < 360
    if (mini.el.hidden || !m) return
    // It stays in its corner while that is free of cards, else takes a free one.
    const w = 190 / view.k, hgt = 130 / view.k
    const free = corner => {
      const area = { x: corner === 'left' ? r.x : r.x + r.w - w, y: corner === 'top' ? r.y : r.y + r.h - hgt, w, h: hgt }
      return !drawn.cards.some(c => meets(c, area))
    }
    if (!free(corner)) corner = ['', 'left', 'top'].find(free) ?? ''
    mini.el.classList.toggle('left', corner === 'left')
    mini.el.classList.toggle('top', corner === 'top')
    if (!stale) return mini.view(r)
    stale = false
    const sel = selectedCard()
    mini.draw(drawn.cards.map(({ card, x, y, w, h }) => ({ x, y, w, h, status: card.status, sel: card === sel })), size, r)
  }
  const pressMap = () => mapBtn.setAttribute('aria-pressed', String(state.layout.minimap))
  const viewRect = () => ({ x: -view.x / view.k, y: -view.y / view.k, w: width / view.k, h: height / view.k })
  /** Read the viewport's size. A step that a person or `tl ui` asks for starts with this, a frame of a movement does not. */
  const measure = () => { width = viewport.clientWidth; height = viewport.clientHeight }
  function scale(k, cx, cy) {
    k = Math.min(2.5, Math.max(.12, k))
    view.x = cx - (cx - view.x) * (k / view.k)
    view.y = cy - (cy - view.y) * (k / view.k)
    view.k = k
  }
  function zoomTo(k) {
    measure()
    scale(k, width / 2, height / 2)
    apply()
  }
  /** Fit everything; `readable` stops where card names no longer fit and starts where the pipeline starts. */
  function fit(readable = false) {
    measure()
    if (!width || !size.width) return
    fitted = true
    const whole = Math.min((width - 60) / size.width, (height - 76) / size.height)
    const k = Math.min(1, Math.max(readable ? .25 : .12, whole))
    const fits = k <= whole + 1e-6
    // Too large even for names: start at the first file's top-left corner,
    // where the pipeline begins, rather than the empty corner of the canvas.
    const start = boxes.filter(b => b.depth === 0).sort((a, b) => a.x - b.x || a.y - b.y)[0] || { x: 0, y: 0 }
    Object.assign(view, { k, x: fits ? (width - size.width * k) / 2 : 20 - start.x * k + 20,
      y: fits ? Math.max(56, (height + 40 - size.height * k) / 2) : 56 - start.y * k + 10 })
    apply()
  }
  function center(p, onlyIfHidden = true) {
    measure()
    const r = viewRect()
    if (onlyIfHidden && p.x > r.x + 20 && p.y > r.y + 20 && p.x < r.x + r.w - 60 && p.y < r.y + r.h - 60) return
    view.x = width / 2 - p.x * view.k
    view.y = height / 2 - p.y * view.k
    apply()
  }

  /** Bring the selected card into view. */
  function reveal() {
    const sel = selectedCard()
    if (sel && (source || state.tab === 'lineage') && viewport.clientWidth) center(drawn.card(sel.id))
  }

  viewport.addEventListener('wheel', e => {
    e.preventDefault()
    const r = viewport.getBoundingClientRect()
    if (e.ctrlKey || e.metaKey || !e.deltaX && Math.abs(e.deltaY) >= 40) scale(view.k * Math.exp(-e.deltaY * (e.ctrlKey ? .01 : .0018)), e.clientX - r.left, e.clientY - r.top)
    else { view.x -= e.deltaX; view.y -= e.deltaY }
    soon()
  }, { passive: false })

  // Drag background to pan; drag a card header to move it; click selects.
  viewport.addEventListener('pointerdown', e => {
    // Links inside a card (an op name) and a dependency box's Open take their own click; no drag capture.
    if (e.button !== 0 || e.target.closest('.gtools, .fn.link, .card-run, .dep-jump')) return
    // The capture below makes the viewport the target of what follows, so what was pressed is read here.
    press = { card: e.target.closest('.card')?.dataset.card, column: e.target.closest('.col')?.dataset.column, x: e.clientX, y: e.clientY, from: null }
    viewport.setPointerCapture(e.pointerId)
  })
  viewport.addEventListener('pointermove', e => {
    if (!press) return
    const { card } = press, dx = e.clientX - press.x, dy = e.clientY - press.y
    if (!press.from) {
      const at = card ? drawn.card(card) : view
      if (!at || Math.hypot(dx, dy) < 4) return
      press.from = { x: at.x, y: at.y }
      viewport.classList.add('dragging')
    }
    const { x, y } = press.from
    if (card) moving = { id: card, x: x + dx / view.k, y: y + dy / view.k }
    else { view.x = x + dx; view.y = y + dy }
    soon()
  })
  /** End the press; answers what it was. */
  function release() {
    const was = press
    press = null
    viewport.classList.remove('dragging')
    return was
  }
  viewport.addEventListener('pointercancel', () => { if (release()?.from) apply() })
  viewport.addEventListener('pointerup', e => {
    const was = release()
    if (!was) return
    if (was.card) viewport.focus({ preventScroll: true })   // the keys walk the graph from here
    if (was.from) return apply()
    if (!was.card) return choose({})
    const card = m?.cards.find(c => c.id === was.card)
    if (!card) return   // gone with a new layout
    // A second click on the same card opens it. Pointer capture retargets
    // native dblclick to the viewport.
    const again = lastClick.id === card.id && e.timeStamp - lastClick.at < 400
    lastClick = again ? { id: null, at: 0 } : { id: card.id, at: e.timeStamp }
    if (again) return openCard(card)
    choose(card.type === 'table' ? { table: card.key, node: card.row.node, column: was.column } : { node: card.op.id })
  })
  /** Select a table's card and open its menu. Changes only shows changes, so it has none. */
  function menuAt(x, y, card) {
    choose({ table: card.key, node: card.row.node })
    cardMenu(x, y, card, viewport)
  }
  viewport.addEventListener('contextmenu', e => {
    const id = e.target.closest('.card')?.dataset.card, card = !source && m?.cards.find(c => c.id === id)
    if (!card || card.type !== 'table') return
    e.preventDefault()
    e.stopPropagation()
    menuAt(e.clientX, e.clientY, card)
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
    if (id !== hover && !viewport.classList.contains('dragging')) { hover = id; paint() }
  })
  viewport.addEventListener('pointerleave', () => { if (hover) { hover = null; paint() } })
  const unhover = fnHover(viewport, id => expand(program())?.nodes.find(n => n.id === id), () => program()?.files || [])

  // ---- keyboard and search ---------------------------------------------
  searchBox.addEventListener('input', () => { query = searchBox.value.trim(); paint() })
  searchBox.addEventListener('keydown', e => {
    if (e.key === 'Enter') {
      const hit = m?.cards.find(card => !query || matches(card))
      if (hit) {
        if (view.k < FAR) zoomTo(.75)
        choose(hit.type === 'table' ? { table: hit.key, node: hit.row.node } : { node: hit.op.id })
        center(drawn.card(hit.id), false)
      }
    }
    if (e.key === 'Escape') { searchBox.value = query = ''; paint(); viewport.focus() }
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
    else if (!source && sel?.type === 'table' && (e.key === 'ContextMenu' || e.key === 'F10' && e.shiftKey)) {
      e.preventDefault()
      const el = drawn.card(sel.id)?.el
      if (!el) return
      const r = el.getBoundingClientRect()
      menuAt(r.left + 12, r.top + 12, sel)
    }
    else if (sel && e.key.startsWith('Arrow')) {
      e.preventDefault()
      const next = neighbor(sel, e.key)
      if (next) { choose(next.type === 'table' ? { table: next.key, node: next.row.node } : { node: next.op.id }); center(drawn.card(next.id)) }
    }
  })
  /** Arrow keys walk wires left/right and cards above/below. */
  function neighbor(card, key) {
    const p = drawn.card(card.id)
    const ids = key === 'ArrowLeft' ? reads.inputs(card.id) : key === 'ArrowRight' ? reads.readers(card.id)
      : drawn.cards.filter(c => Math.abs(c.x - p.x) < G.width && (key === 'ArrowUp' ? c.y < p.y : c.y > p.y)).map(c => c.id)
    const dist = id => Math.hypot(drawn.card(id).x - p.x, drawn.card(id).y - p.y)
    const best = ids.toSorted((a, b) => dist(a) - dist(b))[0]
    return m.cards.find(c => c.id === best)
  }

  if (source) source.redraw = (show = true) => {
    drawn.redraw(card => JSON.stringify(source.mark(card)) !== marks.get(card.id))
    paint()
    drawMap()
    if (show) reveal()
  }
  else {
    sc.on(['data'], () => { relayout(false) })
    sc.on(['sel'], () => { paint(); drawMap(); reveal() })
  }
  pressMap()
  sc.on(['layout'], () => { pressMap(); paintMap() })
  sc.on(['theme'], () => { cancelAnimationFrame(recolor); recolor = requestAnimationFrame(drawMap) })
  const resize = new ResizeObserver(() => {
    measure()
    if (!m) return
    if (!fitted) return fit(true)
    if (source) reveal()
    apply()
  })
  resize.observe(viewport)
  /** The cards on screen, for `tl ui state`. */
  function describeView(full) {
    if (!m) return { loading: !root.querySelector('.state strong') }
    measure()
    const r = viewRect(), sel = selectedCard(), label = c => c.type === 'table' ? c.key : c.title
    const feeds = (from, to) => [...new Set(m.wires.filter(w => w[to].card === sel.id).map(w => label(m.cards.find(c => c.id === w[from].card))))]
    const facts = c => ({ card: label(c), kind: c.kind ?? c.type, operation: c.op?.name, status: c.status, rows: c.rows, columns: c.columns.map(x => x.name) })
    const seen = drawn.cards.filter(c => meets(c, r)).map(c => c.card)
    return { search: query || null, zoom: Math.round(view.k * 100) + '%', in_view: `${seen.length} of ${m.cards.length} cards`,
      selected: sel && { ...facts(sel), column: chosen().column, reads: feeds('from', 'to'), feeds: feeds('to', 'from') },
      status: Object.fromEntries([...Map.groupBy(m.cards, c => LABEL[c.status] ?? c.status ?? 'none')].map(([status, cards]) => [status, cards.length])),
      ...(full ? { cards: seen.map(facts) } : seen.length <= 12 ? { cards: seen.map(label) } : {}) }
  }
  /** Center the selected card, close enough to read. */
  function focus(name) {
    const sel = selectedCard()
    if (!sel) throw Error(`${name} has no card in this run's graph`)
    if (view.k < FAR) zoomTo(.75)
    center(drawn.card(sel.id), false)
  }
  if (!source) sc.add(describes('lineage', { describe: describeView, open: focus }))
  sc.add(() => { resize.disconnect(); for (const id of [frame, fitting, recolor]) cancelAnimationFrame(id) })
  sc.add(unhover)
  relayout(true)
  return sc.dispose
}
