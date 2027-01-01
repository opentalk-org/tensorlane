// Graph tab: layout, pan/zoom, selection, lineage focus, search and keyboard
// navigation; scene.js has the drawing. Selection is the shared store selection.
import { h, mount, loading, empty, failure } from '../lib/h.js'
import { state, select, go, layout } from '../lib/store.js'
import { scope } from '../lib/life.js'
import { model as build, lineage } from './model.js'
import { expand } from './loops.js'
import { place, G } from './layout.js'
import { scene, around, meets, portAt, FAR } from './scene.js'
import { minimap } from './minimap.js'
import { describeGraph, dragging, toolbar } from './chrome.js'
import { fnMatches, folding, seeded, topsOf } from './collapse.js'
import { fnHover } from './hover.js'
import { cardMenu, openCard } from './cardmenu.js'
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
  const choose = sel => { picked = null; (source ? source.pick : select)(sel) }
  const sc = scope()
  const drawn = scene({ options: cardOptions, states: !source, focusLost: () => viewport.focus({ preventScroll: true }), toggle: key => toggle(key) })
  const world = h('div.world', drawn.el)
  const viewport = h('div.viewport', { tabindex: 0, 'aria-label': 'Pipeline graph' }, world)
  const tools = toolbar({ reset: () => zoomTo(1), out: () => zoomTo(view.k / 1.2), in: () => zoomTo(view.k * 1.2), fit: () => fit(), layout: () => relayout(true),
    boxes: () => { picked = null; fold.toggleAll() }, map: () => layout({ minimap: !state.layout.minimap }) }), searchBox = tools.search
  const mini = minimap(p => center(p, false))
  const stage = h('div.graph', viewport, tools.el, mini.el)
  mount(root, loading('Laying out pipeline…'))

  const view = { k: 1, x: 0, y: 0 }
  let fitted = false   // laid out while hidden, it fits once shown
  let m = null, size = { width: 0, height: 0 }, hover = null, port = null, query = '', laidOut = false, laying = false
  let boxes = [], reads = lineage([])
  let picked = null   // the collapsed box that is selected; the shared selection has no name for one
  const fold = folding({ drawn, relayout: () => relayout(false), chosen: () => chosenCard(), area: () => { measure(); return viewRect() }, center: (to, hidden) => center(to, hidden) })
  /** Collapse or expand a box. One that was selected as a card is no longer. */
  const toggle = key => { picked = null; fold.toggle(key) }
  // Each card's top in the last layout: the next one starts from it, so a small change moves little.
  let seed = new Map(), corner = ''   // corner: where the overview map sits; '' is bottom right
  let width = 0, height = 0   // of the viewport; reading them there makes the browser lay the page out
  let frame = 0, fitting = 0, recolor = 0   // what the next frame draws, fits and paints in another theme
  let moving = null   // the card that the next frame moves

  // ---- model and layout -------------------------------------------------
  const relayout = sc.latest(async ({ active }, reset) => {
    const data = program()
    laying = Boolean(data)
    if (!data) return fold.drop()
    try {
      // The shown cards keep their places until the new ones have theirs: a
      // selection or hover may draw while the layout still runs.
      const whole = build(expand(data)), next = fold.model(whole)
      if (!next.cards.length) { forget(true); m = null; fold.drop(); return mount(root, empty('No pipeline')) }
      // Re-run layout (`reset`) starts afresh; a data change starts from the last layout.
      const placed = await place(next.cards, next.wires, reset ? new Map() : seeded(seed, next.cards))
      if (!active()) return
      forget(reset)
      if (reset) fold.drop()   // the whole pipeline comes into view
      m = next
      fold.loaded(whole, m)
      size = placed
      boxes = placed.boxes
      seed = topsOf(m.cards, placed.pos, seed)
      reads = lineage(m.wires)
      if (!stage.isConnected) mount(root, stage)
      runs = runnable()
      drawn.load(m, placed)
      tools.showBoxes(fold.some, fold.any)
      paint()
      stale = true
      // Fitted first, the cards of the final view are the only ones made.
      if (reset || !laidOut || fitting) {
        cancelAnimationFrame(fitting)
        fitting = requestAnimationFrame(() => { fitting = 0; fit(true); reveal(); fold.arrive() })
      } else { apply(); fold.arrive() }
      laidOut = true
    } catch (e) {
      if (!active()) return
      fold.drop()
      mount(root, failure(e, () => relayout(true)))
    } finally { if (active()) laying = false }
  })

  /** Leave what belongs to the cards of the last layout. A pan goes on unless the view is `reset` too. */
  function forget(reset) {
    hover = port = moving = null
    marks.clear()
    drag.forget(reset)
  }

  // ---- drawing ----------------------------------------------------------
  /** The selection's card, which may be in a collapsed box. */
  function chosenCard() {
    const { table, node: id } = chosen(), node = expand(program())?.folded?.get(id) ?? id   // a spread's call is in the card of them all
    return fold.cards.find(c => (table && c.key === table) || (!table && node && (c.op?.id === node || c.key === node)))
      ?? (!table && node ? fold.cards.find(c => c.columns.some(x => x.producer === node)) : undefined)   // it makes a column of a table
  }
  /** The drawn card that is selected, or that has the selection in it. */
  const selectedCard = () => { const card = chosenCard(); return (card ? fold.item(card.id) : drawn.card(picked))?.card }
  const matches = card => card.type === 'fn' ? fnMatches(card, named) : named(card)
  function named(card) {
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
    // Changes stays on its own page: nothing in its graph links out of it.
    return { program: program(), mark, same: Boolean(source?.dims) && !mark, links: !source, run: runs.has(card.key) ? () => openRunPlan(card.key) : null,
      rows: !source && card.table?.rows != null ? () => go.data(card.key) : null, expand: () => toggle(card.key) }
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
    drawn.mark({ focus: focusId ? () => reads.of(focusId) : null, selected: sel?.id, column: chosen().column, matches: query ? matches : null, port })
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
      tools.zoom.textContent = Math.round(view.k * 100) + '%'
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
  const pressMap = () => tools.map.setAttribute('aria-pressed', String(state.layout.minimap))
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
  const drag = dragging(viewport, {
    at: card => card ? drawn.card(card) : view,
    move(card, { x, y }, dx, dy) {
      if (card) moving = { id: card, x: x + dx / view.k, y: y + dy / view.k }
      else { view.x = x + dx; view.y = y + dy }
      soon()
    },
    drop: apply,
    up: was => { if (was.card) viewport.focus({ preventScroll: true }) },   // the keys walk the graph from here
    click(was, e) {
      if (!was.card) return choose({})
      const card = m?.cards.find(c => c.id === was.card)
      if (!card) return   // gone with a new layout
      // With Cmd/Ctrl a click is never the second one of a double click.
      if (!source && (e.ctrlKey || e.metaKey)) {
        lastClick = { id: null, at: 0 }
        pick(card)
        return openCard(card)
      }
      // A second click on the same card opens it. Pointer capture retargets
      // native dblclick to the viewport.
      const again = lastClick.id === card.id && e.timeStamp - lastClick.at < 400
      lastClick = again ? { id: null, at: 0 } : { id: card.id, at: e.timeStamp }
      again ? open(card) : pick(card, was.column)
    },
  })
  function pick(card, column) {
    if (card.type !== 'fn') return choose(card.type === 'table' ? { table: card.key, node: card.row.node, ...column ? { column } : {} } : { node: card.op.id })
    choose({})
    picked = card.id
    paint()
    drawMap()
  }
  /** What a double click or Enter does with a card: a collapsed box expands, others open their code. */
  const open = card => card.type === 'fn' ? toggle(card.key) : source ? null : openCard(card)
  /** Select a card and open its menu. Changes only shows changes, so it has none. */
  function menuAt(x, y, card) {
    drag.release()   // on a Mac, Ctrl+click opens the menu and is no click on the card
    pick(card)
    cardMenu(x, y, card, viewport, () => toggle(card.key))
  }
  viewport.addEventListener('contextmenu', e => {
    const id = e.target.closest('.card')?.dataset.card, card = !source && m?.cards.find(c => c.id === id)
    if (!card) return
    e.preventDefault()
    e.stopPropagation()
    menuAt(e.clientX, e.clientY, card)
  })
  let lastClick = { id: null, at: 0 }
  viewport.addEventListener('pointerover', e => {
    const id = e.target.closest('.card')?.dataset.card ?? null, at = portAt(e.target)
    if ((id !== hover || at?.socket !== port?.socket) && !viewport.classList.contains('dragging')) { hover = id; port = at; paint() }
  })
  viewport.addEventListener('pointerleave', () => { if (hover) { hover = port = null; paint() } })
  const unhover = fnHover(viewport, id => expand(program())?.nodes.find(n => n.id === id), () => program()?.files || [])

  // ---- keyboard and search ---------------------------------------------
  searchBox.addEventListener('input', () => { query = searchBox.value.trim(); paint() })
  searchBox.addEventListener('keydown', e => {
    if (e.key === 'Enter') {
      const hit = m?.cards.find(card => !query || matches(card))
      if (hit) {
        if (view.k < FAR) zoomTo(.75)
        // What is found in a collapsed box is shown out of it, also a table that the box lists.
        const inside = query && hit.members?.find(named)
        pick(inside || hit)
        if (!inside) center(drawn.card(hit.id), false)
        else fold.expandTo(inside.id)   // already on its way where the selection leads to it
      }
    }
    if (e.key === 'Escape') { searchBox.value = query = ''; paint(); viewport.focus() }
  })
  root.addEventListener('keydown', e => {
    if (e.target === searchBox || e.metaKey || e.ctrlKey || e.altKey) return
    if (e.key === 'Enter' && e.target.closest('button, input, a, [contenteditable]')) return   // it is that one's
    const sel = selectedCard()
    if (e.key === '/') { e.preventDefault(); searchBox.focus() }
    else if (e.key === 'f') fit()
    else if (e.key === '+' || e.key === '=') zoomTo(view.k * 1.2)
    else if (e.key === '-') zoomTo(view.k / 1.2)
    else if (e.key === '0') zoomTo(1)
    else if (e.key === 'Escape') choose({})
    else if (e.key === 'Enter' && sel) open(sel)
    else if (!source && sel && (e.key === 'ContextMenu' || e.key === 'F10' && e.shiftKey)) {
      e.preventDefault()
      const el = drawn.card(sel.id)?.el
      if (!el) return
      const r = el.getBoundingClientRect()
      menuAt(r.left + 12, r.top + 12, sel)
    }
    else if (sel && e.key.startsWith('Arrow')) {
      e.preventDefault()
      const next = neighbor(sel, e.key)
      if (next) { pick(next); center(drawn.card(next.id)) }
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
    if (show) picked = null   // progress alone keeps what is selected
    drawn.redraw(card => JSON.stringify(source.mark(card)) !== marks.get(card.id))
    paint()
    drawMap()
    if (show && !fold.select()) reveal()
  }
  else {
    sc.on(['data'], () => { relayout(false) })
    sc.on(['sel'], () => { picked = null; paint(); drawMap(); if (!fold.select()) reveal() })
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
  function describeView(all) {
    if (!m || laying || fold.moving) return { loading: laying || !root.querySelector('.state strong') }
    measure()
    const r = viewRect()
    return describeGraph(m, { seen: drawn.cards.filter(c => meets(c, r)).map(c => c.card), selected: selectedCard(), column: chosen().column, search: query, zoom: view.k, full: all })
  }
  /** Center the selected card, close enough to read, or fit the cards of `file`. */
  function focus({ name, file }) {
    const inside = file ? drawn.cards.filter(item => item.card.file === file) : [], sel = selectedCard()
    if (file ? !inside.length : !sel) throw Error(file ? `${file} has no cards in this run's graph` : `${name} has no card in this run's graph`)
    cancelAnimationFrame(fitting)   // it would show the whole graph again, in a hidden tab once that is seen
    fitting = 0
    fitted = true
    if (file) {
      measure()
      const r = around(inside)
      view.k = Math.min(1, Math.max(.12, Math.min((width - 80) / r.w, (height - 116) / r.h)))
      return center({ x: r.x + r.w / 2, y: r.y + r.h / 2 }, false)
    }
    if (view.k < FAR) zoomTo(.75)
    center(drawn.card(sel.id), false)
  }
  if (!source) sc.add(describes('lineage', { describe: describeView, open: focus }))
  sc.add(() => { resize.disconnect(); for (const id of [frame, fitting, recolor]) cancelAnimationFrame(id) })
  sc.add(unhover)
  relayout(true)
  return sc.dispose
}
