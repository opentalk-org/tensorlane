// The full diff: every changed file of a comparison stacked in one feed, each
// under a header that stays in view and collapses it. Files load a few at a
// time as they come near the view, and are held only there: a file far away or
// collapsed keeps its height and nothing else.
import { h, icon, mount, loading, failure } from '../../lib/h.js'
import { count } from '../../lib/format.js'
import { fileDiff, isSplit, modeToggle } from './diff.js'
import { STATUS, lineCounts, treeOrder } from './files.js'
import { totals } from './impact.js'

const LOADS = 4            // files read at once
const AHEAD = '800px 0px'  // how far outside the view files are prepared
const ROW = 20, TALLEST = 2400   // px: a row, and the most room kept for a file before it is drawn

/**
 * The feed for `files` between revisions `a` and `b`, in the file list's
 * order. `pick(file)` opens one alone; `truncated` says more files changed.
 */
export function fullDiff({ a, b, files, truncated, pick }) {
  const el = h('div.chg-editor'), bar = h('div.chg-ebar'), feed = h('div.chg-feed', { tabindex: 0 })
  const life = new AbortController()
  const near = new Set()   // cards in or close to the view
  const held = new Set()   // cards whose file is in memory
  let reading = 0

  const cards = treeOrder(files).map((file, index) => {
    const room = Math.min(TALLEST, ((file.added ?? 0) + (file.removed ?? 0) + 6) * ROW)
    const body = h('div.chg-cbody.wait', { ref: e => e.style.setProperty('--room', room + 'px') }, loading())
    const card = { file, index, body, open: true, status: 'idle', drawn: null, el: null, toggle: null, diff: null }
    card.diff = fileDiff({ a, b, file, redraw: () => draw(card) })
    card.toggle = h('button.btn.ghost.icon', { 'aria-label': 'Collapse ' + file.path, 'aria-expanded': 'true', onClick: () => turn(card) }, icon('chevron', 'chev'))
    card.el = h('section.chg-card', { 'aria-label': file.path }, h('div.chg-chead', card.toggle,
      h('span.chg-st.' + file.status, { title: STATUS[file.status] }, file.status),
      h('button.chg-link.chg-epath', { title: `Open only ${file.path}`, onClick: () => pick(file) },
        file.old_path && h('span.faint', file.old_path + ' → '), file.path),
      lineCounts(file)), body)
    return card
  })

  const t = totals(files)
  const all = h('button.btn.ghost.small', { onClick: () => {
    const open = !cards.some(c => c.open)
    for (const card of cards) fold(card, open)
    feed.scrollTop = 0
    header()
    update()
  } })
  mount(bar, h('strong', `${count(t.files)} ${t.files === 1 ? 'file' : 'files'} changed`), lineCounts(t),
    truncated && h('span.chg-tag', { title: 'More files changed than one comparison lists' }, 'more not shown'),
    h('span.grow'), all, modeToggle(remode))
  function header() { all.textContent = cards.some(c => c.open) ? 'Collapse all' : 'Expand all' }

  function fold(card, open) {
    card.open = open
    card.body.hidden = !open
    card.toggle.setAttribute('aria-expanded', String(open))
    card.toggle.setAttribute('aria-label', `${open ? 'Collapse' : 'Expand'} ${card.file.path}`)
  }
  function turn(card) {
    fold(card, !card.open)
    // Collapsed from far down, its header stays where it was: at the top.
    if (!card.open && card.el.getBoundingClientRect().top < feed.getBoundingClientRect().top) card.el.scrollIntoView({ block: 'start' })
    header()
    update()
  }

  function draw(card) {
    card.diff.render(card.body)
    card.body.classList.remove('wait')
    card.drawn = isSplit()
  }

  /** Drop what is far or collapsed, unless the keyboard is in it. Heights are read before anything moves. */
  function evict() {
    const far = [...held].filter(c => !(c.open && near.has(c)) && !(c.open && c.body.contains(document.activeElement)))
    const heights = far.map(c => c.body.offsetHeight)
    far.forEach((card, i) => {
      if (heights[i]) card.body.style.setProperty('--room', heights[i] + 'px')
      held.delete(card)
      card.diff.release()
      wait(card)
    })
  }
  function wait(card) {
    card.status = 'idle'
    card.drawn = null
    card.body.classList.add('wait')
    mount(card.body, loading())
  }

  /** Hold just what is near: draw what is ready, and read what is missing, top first. */
  function update() {
    evict()
    for (const card of [...near].sort((x, y) => x.index - y.index)) {
      if (!card.open) continue
      if (card.status === 'ready' && card.drawn !== isSplit()) draw(card)
      else if (card.status === 'idle' && reading < LOADS) read(card)
    }
  }
  async function read(card) {
    card.status = 'reading'
    reading++
    try {
      await card.diff.load(life.signal)
      if (life.signal.aborted) return card.diff.release()
      card.status = 'ready'
      held.add(card)
    } catch (error) {
      if (life.signal.aborted) return
      card.status = 'failed'
      card.body.classList.remove('wait')
      mount(card.body, failure(error, () => { wait(card); update() }))
    } finally { reading-- }
    update()
  }

  /** Redraw in the other mode with the same file at the top. */
  function remode() {
    const top = feed.getBoundingClientRect().top
    const first = cards.find(c => c.el.getBoundingClientRect().bottom > top)
    const offset = first?.el.getBoundingClientRect().top
    header()
    update()
    if (first) feed.scrollTop += first.el.getBoundingClientRect().top - offset
  }

  const byEl = new Map(cards.map(card => [card.el, card]))
  const watch = new IntersectionObserver(entries => {
    for (const { target, isIntersecting } of entries) {
      const card = byEl.get(target)
      isIntersecting ? near.add(card) : near.delete(card)
    }
    update()
  }, { root: feed, rootMargin: AHEAD })

  header()
  mount(feed, cards.map(c => c.el))
  mount(el, bar, feed)
  for (const card of cards) watch.observe(card.el)
  el.dispose = () => { life.abort(); watch.disconnect(); for (const card of held) card.diff.release() }
  return el
}
