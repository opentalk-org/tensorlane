// What the graph has in the page: the cards, wires and boxes near the view.
// A pipeline can have thousands, so what is far outside is not there, and
// zoomed out a card is only its header. Moving within what is mounted
// changes no element, and hover, selection and search only change classes.
import { h, s } from '../lib/h.js'
import { G, cardHeight } from './layout.js'
import { fnSocket } from './model.js'
import { cardEl, frameEl, trace, traceBox, wireEl, wireGroups } from './render.js'

/** Below this zoom a card is only its header (theme/graph.css .far). */
export const FAR = .55

/** @typedef {{ x: number, y: number, w: number, h: number }} Rect */
/**
 * A line of a card, by the socket that its wires use: a column's name, or an operation's `fnSocket`.
 * @typedef {{ card: string, socket: string }} Port
 */
/**
 * What to mark: the cards in `focus` (null for all), the selected card's id and its column, whether a card
 * matches the search (null without one), and the `port` under the pointer, whose own wires go before the focus.
 * @typedef {{ focus: (() => Set<string>) | null, selected?: string, column?: string, matches: ((card: any) => boolean) | null, port?: Port | null }} Look
 */
/** The port that an element of the page is in. @param {Element} el @returns {Port | null} */
export function portAt(el) {
  const line = /** @type {HTMLElement | null} */ (el.closest('.col[data-column], .sec[data-fn], .opline[data-fn]'))
  const card = /** @type {HTMLElement | null | undefined} */ (line?.closest('.card'))
  return card ? { card: card.dataset.card, socket: line.dataset.column ?? fnSocket(line.dataset.fn) } : null
}

/** @param {Rect} a @param {Rect} b */
export const meets = (a, b) => a.x < b.x + b.w && a.x + a.w > b.x && a.y < b.y + b.h && a.y + a.h > b.y
/** The rectangle around some. @param {Rect[]} rects @returns {Rect} */
export function around(rects) {
  const x = Math.min(...rects.map(r => r.x)), y = Math.min(...rects.map(r => r.y))
  return { x, y, w: Math.max(...rects.map(r => r.x + r.w)) - x, h: Math.max(...rects.map(r => r.y + r.h)) - y }
}
/** @param {Rect} a @param {number} x @param {number} y @returns {Rect} */
const grown = (a, x, y) => ({ x: a.x - x, y: a.y - y, w: a.w + 2 * x, h: a.h + 2 * y })
const holds = (a, b) => a.x <= b.x && a.y <= b.y && a.x + a.w >= b.x + b.w && a.y + a.h >= b.y + b.h
const at = r => `translate(${r.x}px, ${r.y}px)`

/**
 * `options(card)` is what `cardEl` draws a card with, `states` whether a loop's box says how far it is, and
 * `focusLost()` runs when the element with the keyboard focus is taken out. `toggle(key)` collapses the `fn` box of that key.
 */
export function scene({ options, states, focusLost, toggle }) {
  const svg = s('svg', { class: 'wires' }), layer = h('div.cards'), frames = h('div.frames')
  const byId = new Map()   // card id → its item
  let cards = [], wires = [], boxes = [], routes = new Map()
  /** @type {Omit<Look, 'focus'> & { focus: Set<string> | null }} */
  let look = { focus: null, matches: null }
  let lit = null   // the wire items at `look.port`, each with its ends there; null when it has none
  /** @type {{ area: Rect, k: number, far: boolean } | null} */
  let mounted = null   // the area whose items are in the page, and the zoom it was chosen for

  function drop(item) {
    if (item.el.contains(document.activeElement)) focusLost()
    item.el.remove()
    item.el = null
    item.forms = {}
  }
  /** Mount what is near and drop the rest; elements keep the order of their items. */
  function sync(parent, items, make) {
    for (let i = items.length - 1, next = null; i >= 0; i--) {
      const item = items[i]
      if (!meets(item, mounted.area) && !(item.card && item.id === look.selected)) { if (item.el) drop(item); continue }
      if (!item.el) parent.insertBefore(item.el = make(item), next)
      next = item.el
    }
  }
  function syncAll() {
    if (!mounted) return
    sync(frames, boxes, item => place(frameEl(item.box, states, toggle), item))
    sync(svg, wires, paintWire)
    sync(layer, cards, item => {
      const el = cardEl(item.card, { far: mounted.far, ...options(item.card) })
      el.style.transform = at(item)
      return paintCard(item, el)
    })
  }
  const place = (el, r) => {
    Object.assign(el.style, { transform: at(r), width: r.w + 'px', height: r.h + 'px' })
    return el
  }

  function paintCard(item, el = item.el) {
    const selected = item.id === look.selected, found = !look.matches || look.matches(item.card)
    el.classList.toggle('selected', selected)
    el.classList.toggle('dim', Boolean(look.focus && !look.focus.has(item.id)) || !found)
    el.classList.toggle('hit', Boolean(look.matches) && found)
    const column = selected ? look.column : undefined
    if (item.column !== column || el !== item.el) for (const c of el.querySelectorAll('.col')) c.classList.toggle('selected', c.dataset.column === column)
    item.column = column
    return el
  }
  /** The wires at a port. Only its card's are looked at. @param {Port} port */
  function wiresAt({ card, socket }) {
    const found = new Map()
    for (const item of byId.get(card)?.wires ?? []) {
      const { from, to, ends } = item.group
      const here = ends.filter(end => from === card && end.column === socket || to === card && end.toColumn === socket)
      if (here.length) found.set(item, new Set(here))
    }
    return found.size ? found : null
  }
  /** The element of a wire group as the port or the focus wants it; a bundle that is lit is split into its wires. */
  function paintWire(item) {
    const { focus } = look, { from, to, ends } = item.group, here = lit?.get(item)
    const hot = lit ? Boolean(here) : Boolean(focus?.has(from) && focus.has(to))
    const split = hot && ends.length > 1
    const el = item.forms[split ? 'split' : 'whole'] ??= wireEl(item.group, item.trace, split)
    for (const [i, part] of [...el.localName === 'g' ? el.children : [el]].entries()) {
      const on = hot && (!split || !here || here.has(ends[i]))   // a split group has one path for each end
      part.classList.toggle('hot', on && part.classList.contains('wire'))
      part.classList.toggle('dim', Boolean(focus) && !on)
    }
    return el
  }
  function repaintWire(item) {
    const el = paintWire(item)
    if (el === item.el) return
    item.el.replaceWith(el)
    item.el = el
  }

  function traceItem(item) {
    const { group } = item, a = byId.get(group.from), b = byId.get(group.to)
    item.trace = trace(group, a, b, a.moved || b.moved || item.loop?.fitted ? null : routes, item.loop)
    item.forms = {}
    Object.assign(item, traceBox(item.trace))
  }
  /** Fit a box around its cards and inner boxes, with room for its label. */
  function fit(item) {
    let x0 = Infinity, y0 = Infinity, x1 = -Infinity, y1 = -Infinity
    for (const r of item.holds) { x0 = Math.min(x0, r.x); y0 = Math.min(y0, r.y); x1 = Math.max(x1, r.x + r.w); y1 = Math.max(y1, r.y + r.h) }
    Object.assign(item, { x: x0 - 20, y: y0 - 40, w: x1 - x0 + 40, h: y1 - y0 + 60, fitted: true })
    if (item.el) place(item.el, item)
  }

  return {
    el: [frames, svg, layer],
    get cards() { return cards },
    card: id => byId.get(id),
    /** Take a new layout; the next `cull` draws it. */
    load(model, placed) {
      for (const item of [...cards, ...wires, ...boxes]) if (item.el) drop(item)
      mounted = lit = null
      routes = placed.routes
      cards = model.cards.map(card => ({ id: card.id, card, ...placed.pos.get(card.id), w: G.width, h: cardHeight(card, false), el: null, moved: false, wires: [], boxes: [] }))
      byId.clear()
      for (const item of cards) byId.set(item.id, item)
      // Outer boxes first: the inner ones lie over them.
      boxes = [...placed.boxes].sort((a, b) => a.depth - b.depth).map(box => ({ box, x: box.x, y: box.y, w: box.width, h: box.height, el: null, fitted: false, holds: new Set(), feedback: [] }))
      const byKey = new Map(boxes.map(item => [item.box.key, item]))
      for (const item of cards) {
        item.boxes = item.card.scopes.map(scope => byKey.get(scope.key)).filter(Boolean)
        for (const [i, box] of item.boxes.entries()) box.holds.add(item.boxes[i + 1] ?? item)
      }
      wires = wireGroups(model).map(group => {
        const item = { group, loop: byKey.get(group.loop), el: null }
        item.loop?.feedback.push(item)
        traceItem(item)
        for (const id of new Set([group.from, group.to])) byId.get(id).wires.push(item)
        return item
      })
    },
    /**
     * Show the part of the graph in `view` at zoom `k`. Around it half a view more is mounted, so most movement stays
     * inside that; it is chosen again once half of the margin is used up, or when it has become far more than needed.
     * @param {Rect} view @param {number} k
     */
    cull(view, k) {
      const far = k < FAR, x = Math.max(view.w / 2, 300 / k), y = Math.max(view.h / 2, 300 / k)
      if (mounted?.far === far && k <= mounted.k * 1.5 && holds(mounted.area, grown(view, x / 2, y / 2))) return
      if (mounted && mounted.far !== far) for (const item of cards) if (item.el) drop(item)
      mounted = { area: grown(view, x, y), k, far }
      syncAll()
    },
    /** @param {Look} next */
    mark(next) {
      lit = next.port ? wiresAt(next.port) : null
      look = { ...next, focus: lit ? new Set([...lit.keys()].flatMap(({ group }) => [group.from, group.to])) : next.focus?.() ?? null }
      const selected = byId.get(look.selected)
      if (selected && !selected.el) syncAll()   // the keyboard needs it wherever it is
      for (const item of cards) if (item.el) paintCard(item)
      for (const item of wires) if (item.el) repaintWire(item)
    },
    /** Draw the cards again that `changed` picks: their `options` are others now. */
    redraw(changed) {
      for (const item of cards) if (item.el && changed(item.card)) drop(item)
      syncAll()
    },
    /** Move a card, with its wires and the boxes around it. */
    move(id, x, y) {
      const item = byId.get(id)
      if (!item) return   // gone with a new layout
      Object.assign(item, { x, y, moved: true })
      if (item.el) item.el.style.transform = at(item)
      for (const box of item.boxes.toReversed()) fit(box)
      // A loop's previous-iteration wires run along the bottom of its box, whichever cards they join.
      for (const wire of new Set([...item.wires, ...item.boxes.flatMap(box => box.feedback)])) {
        traceItem(wire)
        if (wire.el) repaintWire(wire)
      }
      syncAll()
    },
  }
}
