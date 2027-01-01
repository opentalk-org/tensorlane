// The diff editor of one changed file (diff.js), with next/previous change
// and a change map beside the scrollbar.
import { h, icon, mount, loading, failure } from '../../lib/h.js'
import { count } from '../../lib/format.js'
import { fileDiff, modeToggle } from './diff.js'
import { STATUS } from './files.js'

/**
 * The editor for `file` between revisions `a` and `b`. `line`
 * reveals a new-side line once loaded.
 */
export function diffEditor({ a, b, file, line: reveal }) {
  const el = h('div.chg-editor')
  const bar = h('div.chg-ebar'), scroll = h('div.chg-scroll', { tabindex: 0 }), map = h('div.chg-map')
  mount(el, bar, h('div.chg-ebody', scroll, map))
  let blocks = [], at = -1, loaded = false
  const life = new AbortController()
  const diff = fileDiff({ a, b, file, redraw: draw })

  const place = h('span.faint.chg-at')
  const previous = h('button.btn.ghost.icon', { title: 'Previous change (Shift+F7)', onClick: () => step(-1) }, icon('chevron', 'up'))
  const following = h('button.btn.ghost.icon', { title: 'Next change (F7)', onClick: () => step(1) }, icon('down'))
  mount(bar,
    h('span.chg-st.' + file.status, { title: STATUS[file.status] }, file.status),
    h('span.chg-epath', file.old_path ? [h('span.faint', file.old_path + ' → '), file.path] : file.path),
    file.added != null && h('span.chg-nums', h('span.d-add', '+' + count(file.added)), h('span.d-del', '−' + count(file.removed))),
    h('span.grow'), place, previous, following, modeToggle(draw))
  function header() {
    place.textContent = blocks.length ? `${at < 0 ? '-' : at + 1} of ${blocks.length}` : ''
    previous.disabled = following.disabled = !blocks.length
  }

  function draw() {
    if (loaded) {
      blocks = diff.render(scroll)
      paintMap()
    }
    header()
  }

  function paintMap() {
    const rows = scroll.querySelectorAll('.chg-row')
    const total = rows.length || 1
    const marks = []
    rows.forEach((r, i) => {
      const del = r.querySelector('.del'), add = r.querySelector('.add')
      if (r.classList.contains('del') || del) marks.push([i, 'del'])
      if (r.classList.contains('add') || add) marks.push([i, 'add'])
    })
    mount(map, marks.map(([i, k]) => h('i.' + k, { style: { top: (i / total * 100) + '%' } })))
    map.onclick = e => {
      const box = map.getBoundingClientRect()
      scroll.scrollTop = (e.clientY - box.top) / box.height * scroll.scrollHeight - scroll.clientHeight / 2
    }
  }

  function step(dir) {
    if (!blocks.length) return
    at = Math.max(0, Math.min(blocks.length - 1, at + dir))
    blocks[at].scrollIntoView({ block: 'center' })
    scroll.querySelector('.chg-row.cur')?.classList.remove('cur')
    blocks[at].classList.add('cur')
    header()
  }
  scroll.addEventListener('keydown', e => {
    if (e.key === 'F7' || ((e.key === 'n' || e.key === 'p') && !e.metaKey && !e.ctrlKey)) {
      e.preventDefault()
      step(e.shiftKey || e.key === 'p' ? -1 : 1)
    }
  })

  mount(scroll, loading())
  header()
  diff.load(life.signal).then(() => {
    loaded = true
    draw()
    if (reveal) {   // the new side's number is a row's last
      const target = [...scroll.querySelectorAll('.chg-row')].find(r => [...r.querySelectorAll('.no')].at(-1)?.textContent === String(reveal))
      target?.scrollIntoView({ block: 'center' })
    } else if (blocks.length) step(1)
  }).catch(e => { if (!life.signal.aborted) mount(scroll, failure(e)) })
  el.dispose = () => { life.abort(); diff.release() }
  return el
}
