// One changed file's diff as rows, for the single-file editor and the full
// diff: side by side or inline, both sides' line numbers, syntax colors at
// each side's revision (compiler tokens for .tlane, Tree-sitter for Python
// and Rust), changed words inside changed lines and folded unchanged lines.
import { h, mount, empty } from '../../lib/h.js'
import { semantic, captures, language, line as colored, indentWidth } from '../../lib/highlight.js'
import { count } from '../../lib/format.js'
import { ensureFile } from '../../program.js'
import { STATUS } from './files.js'
import { pageOf, programAt } from './model.js'
import { linesOf, inline, sideBySide, unfold } from './rows.js'

const INLINE = 'tensorlane.changes.inline'

/** Whether diffs show side by side; one choice for every diff. */
export const isSplit = () => localStorage.getItem(INLINE) !== 'on'
/** The mode buttons. `changed` runs once a choice is stored. */
export function modeToggle(changed) {
  const mode = (on, name) => h('button.btn.small', { onClick: () => {
    localStorage.setItem(INLINE, on ? 'off' : 'on')
    paint()
    changed()
  } }, name)
  const buttons = [mode(true, 'Side by side'), mode(false, 'Inline')]
  const paint = () => buttons.forEach((button, i) => {
    const active = isSplit() === (i === 0)
    button.classList.toggle('active', active)
    button.setAttribute('aria-pressed', String(active))
  })
  paint()
  return h('div.seg', buttons)
}

/** Each side's colors by 0-based line: `{primary, secondary}`. */
async function colorsOf(rev, path, text) {
  if (text == null) return { primary: new Map(), secondary: new Map() }
  // Compiler tokens describe exactly this revision's text; otherwise Tree-sitter alone.
  const compiled = async () => {
    const program = await programAt(rev), file = await ensureFile(program, path)
    return file?.text === text && file.semantic ? semantic(file.semantic, program.legend) : new Map()
  }
  const primary = path.endsWith('.tlane') ? await compiled().catch(() => new Map()) : new Map()
  return { primary, secondary: await captures(text, language(path)).catch(() => new Map()) }
}

/** DOM ranges of `words` ([start, end) in UTF-16 units of the line's text) in `el`. */
function wordRanges(el, words) {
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
  return words.flatMap(([s, e]) => {
    const a = point(s), b = point(e)
    if (!a || !b) return []
    const range = new Range()
    range.setStart(a[0], a[1])
    range.setEnd(b[0], b[1])
    return [range]
  })
}
/** The page-wide CSS highlight of a name, which every open diff shares. */
function registry(name) {
  if (!globalThis.CSS?.highlights) return null
  if (!CSS.highlights.has(name)) CSS.highlights.set(name, new Highlight())
  return CSS.highlights.get(name)
}

const num = n => h('span.no', n ?? '')
const sign = row => h('span.sg', row.type === '-' ? '−' : row.type === '+' ? '+' : '')
const kind = row => row.type === '-' ? 'del' : row.type === '+' ? 'add' : 'ctx'
const hunkRow = hk => h('div.chg-row.hunk', h('span.chg-hh', `@@ −${hk.old} +${hk.new} @@`))
/** Why a file without hunks shows none. */
const unchanged = file => file.added == null ? 'Binary file: no line changes to show'
  : file.status === 'R' || file.status === 'C' ? `Only ${STATUS[file.status].toLowerCase()}: the contents are the same`
    : file.status === 'A' || file.status === 'D' ? 'Empty file' : 'No line changes'

/**
 * The diff of `file` between revisions `a` and `b`. `load(signal)` reads its
 * first page; `render(target)` then draws it in the stored mode and returns
 * the first row of each change. `redraw` runs when a fold opens or another
 * page arrives. `release()` drops everything read and drawn; a later `load`
 * reads as far as before and keeps the opened folds.
 */
export function fileDiff({ a, b, file, redraw }) {
  let hunks = [], next = 0, before = null, after = null, colors = null, indent = '0'
  let reach = 0        // where the last page read ended: a reload reads up to there again
  let pending = null   // the one page on its way
  let problem = null   // why the last one did not come
  let moreRow = null   // the drawn row that asks for it
  const opened = new Set()
  /** @type {Array<[any, Range]>} */
  const marked = []   // ranges of this diff in the shared highlights

  async function load(signal) {
    if (file.dependency) return
    const page = await pageOf(a, b, file, 0)
    signal?.throwIfAborted()
    const texts = [page.before?.text ?? null, page.after?.text ?? null]
    const found = await Promise.all([colorsOf(a, file.old_path || file.path, texts[0]), colorsOf(b, file.path, texts[1])])
    signal?.throwIfAborted()
    let read = page.hunks, at = page.next ?? 0
    while (at && at < reach) {
      const more = await pageOf(a, b, file, at)
      signal?.throwIfAborted()
      read = read.concat(more.hunks)
      at = more.next ?? 0
    }
    hunks = read
    next = at
    // A side too large to send comes without its text: folds then stay closed.
    const cut = page.before?.bytes != null || page.after?.bytes != null
    before = cut ? null : linesOf(texts[0])
    after = cut ? null : linesOf(texts[1])
    indent = indentWidth(texts[1] ?? texts[0] ?? '')
    colors = found
  }

  const mark = (side, el, words) => {
    const highlight = registry(side === 'old' ? 'chg-word-del' : 'chg-word-add')
    if (highlight) for (const range of wordRanges(el, words)) { highlight.add(range); marked.push([highlight, range]) }
  }
  function unmark() {
    for (const [highlight, range] of marked) highlight.delete(range)
    marked.length = 0
  }

  const text = (row, side) => {
    const c = colors[side === 'old' ? 0 : 1], i = row[side] - 1
    const el = h('span.tx', colored(row.text, c.primary.get(i), c.secondary.get(i)))
    if (row.type !== ' ' && row.words?.length) mark(side, el, row.words)
    return el
  }
  const lineRow = row => h('div.chg-row.inl.' + kind(row), num(row.old), num(row.new), sign(row), text(row, row.type === '-' ? 'old' : 'new'))
  const half = (row, side) => h('div.chg-half.' + (row ? kind(row) : 'none'),
    row ? [num(row[side]), sign(row), text(row, side)] : [h('span.no'), h('span.sg'), h('span.tx.blank')])
  const pairRow = p => h('div.chg-row.pair', half(p.left, 'old'), half(p.right, 'new'))
  function foldRow(f) {
    const known = before || after, lines = `${count(f.count)} unchanged ${f.count === 1 ? 'line' : 'lines'}`
    return known ? h('button.chg-row.fold', { title: 'Show these unchanged lines', onClick: () => { opened.add(f.new); redraw() } }, h('span.chg-foldtext', 'Show ' + lines))
      : h('div.chg-row.fold', h('span.chg-foldtext', lines))
  }
  function paintMore() {
    if (!moreRow) return
    const [note, button] = moreRow.children
    note.textContent = problem ?? ''
    button.textContent = pending ? 'Loading…' : problem ? 'Retry' : 'Load more of this file'
    button.setAttribute('aria-disabled', String(Boolean(pending)))
  }
  /** Read the next page once, however often the diff is redrawn meanwhile; a released diff drops it. */
  async function more() {
    if (pending) return
    const mine = pending = pageOf(a, b, file, next)
    problem = null
    paintMore()
    try {
      const page = await mine
      if (pending !== mine) return
      hunks = hunks.concat(page.hunks)
      next = page.next ?? 0
      reach = next || Infinity
    } catch (error) {
      if (pending !== mine) return
      problem = error.message
    }
    pending = null
    problem ? paintMore() : redraw()
  }

  /** The pressed button is gone: go on from the one that took its place, else from the diff itself. */
  function refocus(target, at) {
    const buttons = target.querySelectorAll('button')
    const el = buttons[Math.min(at, buttons.length - 1)] ?? target.closest('[tabindex]')
    el?.focus({ preventScroll: true })
  }

  function render(target) {
    unmark()
    if (file.dependency) { mount(target, empty('Pin changed', file.path)); return [] }
    const split = isSplit(), out = [], blocks = []
    let changing = false
    // Until the last page is here, what follows the last hunk is not known to be unchanged.
    for (const row of (split ? sideBySide : inline)(hunks, next ? null : after)) {
      if (row.kind === 'fold' || row.kind === 'hunk') {
        changing = false
        if (row.kind === 'hunk') out.push(hunkRow(hunks[row.index]))
        else if (!opened.has(row.new)) out.push(foldRow(row))
        else for (const r of unfold(row, before, after)) out.push(split ? pairRow({ left: r, right: r }) : lineRow(r))
        continue
      }
      const el = split ? pairRow(row) : lineRow(row)
      const change = split ? row.left?.type !== ' ' || row.right?.type !== ' ' : row.type !== ' '
      if (change && !changing) blocks.push(el)
      changing = change
      out.push(el)
    }
    moreRow = next ? h('div.chg-row.more', h('span.chg-foldtext'), h('button.btn.ghost.small', { onClick: more })) : null
    if (moreRow) { paintMore(); out.push(moreRow) }
    if (!hunks.length) out.push(h('div.chg-row.fold', h('span.chg-foldtext', unchanged(file))))
    const lines = h('div.chg-lines', { class: split ? 'split' : 'inline' }, out)
    lines.style.setProperty('--indent', indent)
    const at = [...target.querySelectorAll('button')].indexOf(/** @type {any} */ (document.activeElement))
    mount(target, lines)
    if (at >= 0) refocus(target, at)
    return blocks
  }

  function release() {
    unmark()
    hunks = []; next = 0; before = after = colors = pending = problem = moreRow = null
  }

  return { load, render, release }
}
