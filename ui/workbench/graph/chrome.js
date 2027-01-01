// What the graph view (view.js) has around its cards: the toolbar, the pointer and its description for `tl ui state`.
import { h, icon, mount } from '../lib/h.js'
import { LABEL } from '../modes.js'

/** The buttons over the graph: search, zoom, layout, `fn` boxes and the map. `on` has what each button does. Answers the bar and the parts that show a state. */
export function toolbar(on) {
  const search = h('input.field.search', { placeholder: 'Find table, column or op', spellcheck: 'false' })
  const zoom = h('button.btn.zoom', { title: 'Reset zoom (0)', onClick: on.reset }, '100%')
  const boxes = h('button.btn.icon.fold-all', { hidden: true, onClick: on.boxes })
  const map = h('button.btn.icon', { title: 'Overview map', onClick: on.map }, icon('details'))
  const el = h('div.gtools.float',
    h('div.searchwrap', icon('search'), search, h('kbd', '/')),
    h('span.vsep'),
    h('button.btn.icon', { title: 'Zoom out (-)', onClick: on.out }, icon('minus')), zoom,
    h('button.btn.icon', { title: 'Zoom in (+)', onClick: on.in }, icon('plus')),
    h('button.btn.icon', { title: 'Fit to screen (F)', onClick: on.fit }, icon('fit')),
    h('button.btn.icon', { title: 'Re-run layout', onClick: on.layout }, icon('refresh')), boxes, map)
  return { el, search, zoom, map,
    /** Offer to collapse the `fn` boxes, or to expand them where `any` is collapsed; `has` whether there are some. */
    showBoxes(has, any) {
      const title = any ? 'Expand all fn boxes' : 'Collapse all fn boxes'
      boxes.hidden = !has
      boxes.title = title
      mount(boxes, icon(any ? 'unfold' : 'fold'))
      boxes.setAttribute('aria-label', title)
      boxes.setAttribute('aria-pressed', String(any))
    } }
}

/** What takes its own click: links and buttons inside a card or a box. */
const OWN = '.gtools, .fn.link, .rows.link, .card-run, .card-rows, .card-expand, .frame-jump, .frame-toggle, .dep-jump'

/**
 * The pointer on the graph: a drag of the background pans, one of a card moves it, and a press without a move is a click.
 * `at(card)` is where a drag starts from (of the view, without a card), `move(card, from, dx, dy)` how far it is from there and
 * `drop()` its end. `click(press, event)` is one without a move, with the `card` and `column` pressed; `up(press)` runs before either.
 */
export function dragging(viewport, { at, move, drop, up, click }) {
  let press = null   // until it ends
  /** End the press; answers what it was. */
  function release() {
    const was = press
    press = null
    viewport.classList.remove('dragging')
    return was
  }
  viewport.addEventListener('pointerdown', e => {
    if (e.button !== 0 || e.target.closest(OWN)) return
    // The capture below makes the viewport the target of what follows, so what was pressed is read here.
    press = { card: e.target.closest('.card')?.dataset.card, column: e.target.closest('.col')?.dataset.column, x: e.clientX, y: e.clientY, from: null }
    viewport.setPointerCapture(e.pointerId)
  })
  viewport.addEventListener('pointermove', e => {
    if (!press) return
    const dx = e.clientX - press.x, dy = e.clientY - press.y
    if (!press.from) {
      const from = at(press.card)
      if (!from || Math.hypot(dx, dy) < 4) return
      press.from = { x: from.x, y: from.y }
      viewport.classList.add('dragging')
    }
    move(press.card, press.from, dx, dy)
  })
  viewport.addEventListener('pointercancel', () => { if (release()?.from) drop() })
  viewport.addEventListener('pointerup', e => {
    const was = release()
    if (!was) return
    up(was)
    was.from ? drop() : click(was, e)
  })
  return { release,
    /** A new layout: a pan goes on, unless the view is `reset` too. */
    forget(reset) { if (press?.from && (press.card || reset)) release() } }
}

const label = c => c.type === 'table' ? c.key : c.title
const facts = c => ({ card: label(c), kind: c.kind ?? c.type, operation: c.op?.name, status: c.status, rows: c.rows, columns: c.columns.map(x => x.name) })

/** What the graph says of itself to `tl ui state`. `seen` are the cards in view of `model`, `selected` the selected one, `full` whether to tell all of `seen`. */
export function describeGraph(model, { seen, selected, column, search, zoom, full }) {
  const feeds = (from, to) => [...new Set(model.wires.filter(w => w[to].card === selected.id).map(w => label(model.cards.find(c => c.id === w[from].card))))]
  return { search: search || null, zoom: Math.round(zoom * 100) + '%', in_view: `${seen.length} of ${model.cards.length} cards`,
    selected: selected && { ...facts(selected), column, reads: feeds('from', 'to'), feeds: feeds('to', 'from') },
    status: Object.fromEntries([...Map.groupBy(model.cards, c => LABEL[c.status] ?? c.status ?? 'none')].map(([status, cards]) => [status, cards.length])),
    ...(full ? { cards: seen.map(facts) } : seen.length <= 12 ? { cards: seen.map(label) } : {}) }
}
