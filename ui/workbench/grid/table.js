// Virtualized table: only visible rows exist in the DOM. Fixed row height,
// sticky header with type and sort, drag-to-resize columns, a cell cursor
// driven by mouse or keyboard.
import { h, icon, mount } from '../lib/h.js'
import { cell, text, isNumericType } from './cells.js'
import { family } from '../graph/render.js'

const ROW = 26, OVERSCAN = 8
const widths = new Map()   // table → {column → px}, kept for the session
const initial = (name, type) => name === '_pos' ? 72 : name === '_id' ? 132
  : /^list/.test(type) ? 230 : isNumericType(type) ? 124 : /bytes|binary/i.test(type) ? 180 : /bool/.test(type) ? 76 : 190

/** `onHead(event, column)` is asked for a column header's menu. System columns (`_pos`, `_id`) are nobody's code: they have none. */
export function table({ onCursor, onSort, onMore, onOpen, onHead = null }) {
  const head = h('div.thead')
  const spacer = h('div.spacer')
  const rowsEl = h('div.rows')
  const body = h('div.tbody', { tabindex: 0 }, spacer, rowsEl)
  const el = h('div.dgrid', head, body)
  let t = { key: '', schema: [], rows: [], sort: null, desc: false, more: false }, cursor = null, frame = 0

  const cols = () => t.schema.filter(c => !t.hidden?.has(c.name))
  const width = c => widths.get(t.key)?.[c.name] ?? initial(c.name, c.type)
  function template() {
    el.style.setProperty('--cols', cols().map(c => width(c) + 'px').join(' ') + ' minmax(24px, 1fr)')
  }
  function renderHead() {
    mount(head, cols().map(c => h('div.th', {
      class: [t.sort === c.name && 'sorted', c.name.startsWith('_') && 'sys', isNumericType(c.type) && 'right'].filter(Boolean).join(' '),
      title: `${c.name}: ${c.type}${c.op ? '\ncomputed by ' + c.op : ''}\nClick to sort`,
      onClick: e => { if (!e.target.closest('.grip')) onSort(c.name) },
      onContextmenu: onHead && !c.name.startsWith('_') && (e => onHead(e, c.name)),
    }, h('span.n', c.name), !c.name.startsWith('_') && h('span.ty.t-' + family(c.type), c.type),
      t.sort === c.name && icon(t.desc ? 'down' : 'chevron', 'sorti'),
      h('span.grip', { onPointerdown: e => resize(e, c) }))), h('div.th.fill'))
  }
  function resize(e, c) {
    e.preventDefault()
    e.stopPropagation()
    const start = e.clientX, w0 = width(c), grip = e.target
    grip.setPointerCapture(e.pointerId)
    grip.onpointermove = m => {
      widths.set(t.key, { ...widths.get(t.key), [c.name]: Math.max(48, w0 + m.clientX - start) })
      template()
    }
    grip.onpointerup = () => { grip.onpointermove = null }
  }
  function renderRows() {
    frame = 0
    const top = body.scrollTop, height = body.clientHeight
    const first = Math.max(0, Math.floor(top / ROW) - OVERSCAN)
    const last = Math.min(t.rows.length, Math.ceil((top + height) / ROW) + OVERSCAN)
    spacer.style.height = t.rows.length * ROW + 'px'
    const list = cols()
    const out = []
    for (let i = first; i < last; i++) {
      const r = t.rows[i]
      out.push(h('div.tr', { style: { transform: `translateY(${i * ROW}px)` }, dataset: { i },
        class: cursor?.row === i ? 'current' : '' },
      list.map((c, j) => h('div.td', {
        class: [c.name.startsWith('_') && 'sys', cursor?.row === i && cursor?.col === j && 'cursor', isNumericType(c.type) && 'right'].filter(Boolean).join(' '),
        dataset: { j },
      }, cell(r[c.name], c.type))), h('div.td.fill')))
    }
    rowsEl.replaceChildren(...out)
    if (t.more && last >= t.rows.length - 4) onMore()
  }
  const schedule = () => { frame ||= requestAnimationFrame(renderRows) }
  body.addEventListener('scroll', schedule)
  new ResizeObserver(schedule).observe(body)

  function move(row, col, reveal = true) {
    if (!t.rows.length) return
    row = Math.max(0, Math.min(t.rows.length - 1, row))
    col = Math.max(0, Math.min(cols().length - 1, col))
    cursor = { row, col }
    if (reveal) {
      if (row * ROW < body.scrollTop) body.scrollTop = row * ROW
      else if ((row + 1) * ROW > body.scrollTop + body.clientHeight - 2) body.scrollTop = (row + 1) * ROW - body.clientHeight + 2
      const x = cols().slice(0, col).reduce((a, c) => a + width(c), 0), w = width(cols()[col])
      if (x < body.scrollLeft) body.scrollLeft = x
      else if (x + w > body.scrollLeft + body.clientWidth) body.scrollLeft = x + w - body.clientWidth
    }
    renderRows()
    onCursor(t.rows[row], cols()[col].name)
  }
  // Rows are rebuilt on every cursor move, so the browser never sees two
  // clicks on one element and fires no dblclick: detect it here instead.
  let last = { at: 0, row: -1, col: -1 }
  body.addEventListener('click', e => {
    const tr = e.target.closest('.tr'), td = e.target.closest('.td')
    if (!tr || td?.dataset.j == null) return
    const row = Number(tr.dataset.i), col = Number(td.dataset.j)
    const double = e.timeStamp - last.at < 400 && last.row === row && last.col === col
    last = { at: double ? 0 : e.timeStamp, row, col }
    move(row, col, false)
    if (double) onOpen(t.rows[row], cols()[col].name)
  })
  // A media cell keeps its clicks (a waveform seeks), so its row stays and dblclick does fire.
  body.addEventListener('dblclick', e => {
    const tr = e.target.closest('.tr'), td = e.target.closest('.td')
    if (!tr || td?.dataset.j == null || e.target.closest('button')) return
    move(Number(tr.dataset.i), Number(td.dataset.j), false)
    onOpen(t.rows[cursor.row], cols()[cursor.col].name)
  })
  body.addEventListener('keydown', e => {
    if (!cursor && /^Arrow/.test(e.key)) return move(0, 0)
    if (!cursor) return
    const page = Math.floor(body.clientHeight / ROW) - 1
    const keys = { ArrowDown: [1, 0], ArrowUp: [-1, 0], ArrowLeft: [0, -1], ArrowRight: [0, 1], PageDown: [page, 0], PageUp: [-page, 0] }
    if (keys[e.key]) { e.preventDefault(); move(cursor.row + keys[e.key][0], cursor.col + keys[e.key][1]) }
    else if (e.key === 'Home') { e.preventDefault(); move(e.ctrlKey || e.metaKey ? 0 : cursor.row, 0) }
    else if (e.key === 'End') { e.preventDefault(); move(e.ctrlKey || e.metaKey ? t.rows.length - 1 : cursor.row, cols().length - 1) }
    else if (e.key === 'Enter') onOpen(t.rows[cursor.row], cols()[cursor.col].name)
    else if ((e.metaKey || e.ctrlKey) && e.key === 'c') {
      e.preventDefault()
      const v = t.rows[cursor.row][cols()[cursor.col].name]
      navigator.clipboard?.writeText(e.shiftKey ? JSON.stringify(t.rows[cursor.row]) : text(v))
    }
  })
  // Keep the header aligned with horizontal scroll.
  body.addEventListener('scroll', () => { head.style.transform = `translateX(${-body.scrollLeft}px)` })

  return {
    el,
    set(next) {
      const reset = next.key !== t.key || next.sort !== t.sort || next.desc !== t.desc || next.filter !== t.filter || next.rows.length < t.rows.length
      t = next
      if (reset) { cursor = null; body.scrollTop = 0 }
      template()
      renderHead()
      renderRows()
    },
    focus: () => body.focus(),
    /** The rows and the cursor on screen, for `tl ui state`. */
    view() {
      if (!el.isConnected) return { first: 0, rows: [], cell: null }
      const first = Math.min(t.rows.length, Math.ceil(body.scrollTop / ROW)), last = Math.min(t.rows.length, Math.floor((body.scrollTop + body.clientHeight) / ROW))
      return { first, rows: t.rows.slice(first, last), cell: cursor && { row: t.rows[cursor.row], column: cols()[cursor.col].name } }
    },
    /** Move the cursor to a loaded row; `column` by name. */
    move: (row, column) => move(row, Math.max(0, cols().findIndex(c => c.name === column))),
    /** Move the cursor `dir` rows and open that row (the record card's ‹ ›). */
    step(dir) {
      if (!cursor) return
      move(cursor.row + dir, cursor.col)
      onOpen(t.rows[cursor.row], cols()[cursor.col].name)
    },
  }
}
