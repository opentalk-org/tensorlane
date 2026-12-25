// The diff editor of one changed file: side by side or inline, both sides'
// line numbers, syntax colors at each side's revision (compiler tokens for
// .tlane, Tree-sitter for Python and Rust), changed words inside changed
// lines, folded unchanged stretches, next/previous change, and a change map
// beside the scrollbar.
import { h, icon, mount, loading, empty, failure } from '../../lib/h.js'
import { semantic, captures, language, line as paint, indentWidth } from '../../lib/highlight.js'
import { count } from '../../lib/format.js'
import { pageOf, programAt } from './model.js'
import { linesOf, inline, sideBySide, unfold } from './rows.js'

const INLINE = 'tensorlane.changes.inline'
const STATUS = { M: 'Modified', A: 'Added', D: 'Deleted', R: 'Renamed', T: 'Type changed', C: 'Copied' }

/** Each side's colors by 0-based line: `{primary, secondary}`. */
async function colorsOf(rev, path, text) {
  if (text == null) return { primary: new Map(), secondary: new Map() }
  const program = await programAt(rev).catch(() => null)
  const file = program?.files.find(f => f.path === path)
  // Compiler tokens describe exactly this revision's text; otherwise Tree-sitter alone.
  const primary = path.endsWith('.tlane') && file?.text === text ? semantic(file.semantic, program.legend) : new Map()
  return { primary, secondary: await captures(text, language(path)).catch(() => new Map()) }
}

/** Mark `ranges` ([start, end) in UTF-16 units of the line's text) in a CSS highlight. */
function markWords(el, ranges, highlight) {
  if (!highlight || !ranges?.length) return
  const walker = document.createTreeWalker(el, NodeFilter.SHOW_TEXT)
  /** @type {Array<[Text, number]>} */
  const nodes = []
  let at = 0
  for (let n = walker.nextNode(); n; n = walker.nextNode()) {
    const text = /** @type {Text} */ (n)
    nodes.push([text, at])
    at += text.length
  }
  /** @param {number} offset @returns {[Text, number] | null} */
  const point = offset => {
    for (const [n, start] of nodes) if (offset <= start + n.length) return [n, offset - start]
    return null
  }
  for (const [s, e] of ranges) {
    const a = point(s), b = point(e)
    if (!a || !b) continue
    const range = new Range()
    range.setStart(a[0], a[1])
    range.setEnd(b[0], b[1])
    highlight.add(range)
  }
}
function registry(name) {
  if (!globalThis.CSS?.highlights) return null
  if (!CSS.highlights.has(name)) CSS.highlights.set(name, new Highlight())
  return CSS.highlights.get(name)
}

/**
 * The editor for `file` between revisions `a` and `b`. `line`
 * reveals a new-side line once loaded.
 */
export function diffEditor({ a, b, file, line: reveal }) {
  const el = h('div.chg-editor')
  const bar = h('div.chg-ebar'), scroll = h('div.chg-scroll', { tabindex: 0 }), map = h('div.chg-map')
  mount(el, bar, h('div.chg-ebody', scroll, map))
  let split = localStorage.getItem(INLINE) !== 'on'
  let hunks = [], next = 0, before = null, after = null, colors = null, opened = new Set(), blocks = [], at = -1
  const words = [registry('chg-word-del'), registry('chg-word-add')]
  const added = []   // ranges this editor put in the shared highlights

  function header() {
    mount(bar,
      h('span.chg-st.' + file.status, { title: STATUS[file.status] }, file.status),
      h('span.chg-epath', file.old_path ? [h('span.faint', file.old_path + ' → '), file.path] : file.path),
      file.added != null && h('span.chg-nums', h('span.d-add', '+' + count(file.added)), h('span.d-del', '−' + count(file.removed))),
      h('span.grow'),
      blocks.length > 0 && h('span.faint.chg-at', `${at < 0 ? '–' : at + 1} of ${blocks.length}`),
      h('button.btn.ghost.icon', { title: 'Previous change (Shift+F7)', disabled: !blocks.length, onClick: () => step(-1) }, icon('chevron', 'up')),
      h('button.btn.ghost.icon', { title: 'Next change (F7)', disabled: !blocks.length, onClick: () => step(1) }, icon('down')),
      h('div.seg',
        h('button.btn.small', { class: split ? 'active' : '', onClick: () => setSplit(true) }, 'Side by side'),
        h('button.btn.small', { class: split ? '' : 'active', onClick: () => setSplit(false) }, 'Inline')))
  }
  function setSplit(on) {
    split = on
    localStorage.setItem(INLINE, on ? 'off' : 'on')
    draw()
  }

  const num = n => h('span.no', n ?? '')
  const text = (row, side) => {
    const c = side === 'old' ? colors[0] : colors[1]
    const i = (side === 'old' ? row.old : row.new) - 1
    const span = h('span.tx', paint(row.text, c.primary.get(i), c.secondary.get(i)))
    if (row.words) span.dataset.words = side
    return span
  }
  const sign = row => h('span.sg', row.type === '-' ? '−' : row.type === '+' ? '+' : '')
  const kind = row => row?.type === '-' ? 'del' : row?.type === '+' ? 'add' : 'ctx'

  function lineRow(row) {
    if (split) return null
    const r = h('div.chg-row.inl.' + kind(row), num(row.old), num(row.new), sign(row), text(row, row.type === '-' ? 'old' : 'new'))
    r._words = row.words && [row.type === '-' ? 0 : 1, row.words]
    return r
  }
  function pairRow(p) {
    const side = (row, which) => row && (which === 'old' ? row.type !== '+' : row.type !== '-')
      ? [num(which === 'old' ? row.old : row.new), sign(row.type === ' ' ? row : row), text(row, which)]
      : [h('span.no'), h('span.sg'), h('span.tx.blank')]
    const left = p.left?.type === '+' ? null : p.left, right = p.right?.type === '-' ? null : p.right
    const r = h('div.chg-row.pair', h('div.chg-half.' + (left ? kind(left) : 'none'), side(left, 'old')),
      h('div.chg-half.' + (right ? kind(right) : 'none'), side(right, 'new')))
    r._pair = [left?.type === '-' && left.words, right?.type === '+' && right.words]
    return r
  }
  function foldRow(f) {
    const open = () => {
      opened.add(f.new)
      draw()
    }
    return h('div.chg-row.fold', { onClick: before || after ? open : null, title: before || after ? 'Show these unchanged lines' : null },
      h('span.chg-foldtext', before || after ? `Show ${count(f.count)} unchanged ${f.count === 1 ? 'line' : 'lines'}`
        : `${count(f.count)} unchanged ${f.count === 1 ? 'line' : 'lines'}`))
  }
  const hunkRow = hk => h('div.chg-row.hunk', h('span.chg-hh', `@@ −${hk.old} +${hk.new} @@`))

  function draw() {
    for (const [hl, r] of added) hl.delete(r)
    added.length = 0
    header()
    if (!colors) return
    const model = split ? sideBySide(hunks, after) : inline(hunks, after)
    const out = []
    blocks = []
    let changing = false
    for (const row of model) {
      if (row.kind === 'fold') {
        if (opened.has(row.new)) {
          for (const r of unfold(row, before, after)) out.push(split ? pairRow({ left: r, right: r }) : lineRow(r))
        } else out.push(foldRow(row))
        changing = false
        continue
      }
      if (row.kind === 'hunk') { out.push(hunkRow(hunks[row.index])); changing = false; continue }
      const el = row.kind === 'pair' ? pairRow(row) : lineRow(row)
      const change = row.kind === 'pair' ? (row.left?.type !== ' ' || row.right?.type !== ' ') : row.type !== ' '
      if (change && !changing) blocks.push(el)
      changing = change
      out.push(el)
    }
    if (next) out.push(h('div.chg-row.more', h('button.btn.ghost.small', { onClick: more }, 'Load more of this file')))
    if (!hunks.length) out.push(h('div.chg-row.fold', h('span.chg-foldtext', file.added == null ? 'Binary file: no line changes to show' : 'Only renamed: the contents are the same')))
    mount(scroll, h('div.chg-lines', { class: split ? 'split' : 'inline' }, out))
    for (const el of scroll.querySelectorAll('.chg-row')) {
      const marks = el._pair ? el._pair.map((w, i) => w && [i, w]).filter(Boolean) : el._words ? [el._words] : []
      for (const [side, ranges] of marks) {
        const tx = el._pair ? el.children[side].querySelector('.tx') : el.querySelector('.tx')
        const hl = words[side]
        if (!hl) continue
        const before = new Set(hl)
        markWords(tx, ranges, hl)
        for (const r of hl) if (!before.has(r)) added.push([hl, r])
      }
    }
    header()
    paintMap()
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

  async function more() {
    const page = await pageOf(a, b, file, next)
    hunks = hunks.concat(page.hunks)
    next = page.next ?? 0
    draw()
  }

  mount(scroll, loading())
  header()
  ;(async () => {
    const page = await pageOf(a, b, file, 0)
    hunks = page.hunks
    next = page.next ?? 0
    const texts = [page.before?.text ?? null, page.after?.text ?? null]
    before = linesOf(texts[0]); after = linesOf(texts[1])
    if (page.before?.bytes != null || page.after?.bytes != null) { before = null; after = null }
    scroll.style.setProperty('--indent', indentWidth(texts[1] ?? texts[0] ?? ''))
    colors = await Promise.all([colorsOf(a, file.old_path || file.path, texts[0]), colorsOf(b, file.path, texts[1])])
    if (file.dependency) return mount(scroll, empty('Pin changed', file.path))
    draw()
    if (reveal) {
      const target = [...scroll.querySelectorAll('.chg-row')].find(r => [...r.querySelectorAll('.no')].some(n => n.textContent === String(reveal)))
      target?.scrollIntoView({ block: 'center' })
    } else if (blocks.length) step(1)
  })().catch(e => mount(scroll, failure(e)))
  el.dispose = () => { for (const [hl, r] of added) hl.delete(r) }
  return el
}
