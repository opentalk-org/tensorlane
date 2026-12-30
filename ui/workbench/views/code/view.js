// A source tab: one file of the selected commit, read-only. Lines carry the
// compiler's colors. Like the editor extension, a binding gets a gutter mark
// and one short end-of-line badge in the shown revision's terms (modes.js);
// columns defined on their own line get their own badge. Details and actions
// live in the hover card. The editor adds inlay hints, diagnostics and
// Ctrl/⌘-click definitions. Python and Rust files mark the operations they define.
import { editorButton } from '../../lib/platform.js'
import { h, mount, loading, empty, failure } from '../../lib/h.js'
import { state, on, set, go } from '../../lib/store.js'
import { ask, codeOf } from '../../host.js'
import { ROOT, ensureFile } from '../../program.js'
import { model } from '../../graph/model.js'
import { expand } from '../../graph/loops.js'
import { semantic, captures, language, line as paint, indentWidth } from '../../lib/highlight.js'
import { interactions } from './hover.js'
import { anchorsOf, insertAt, rangeOf } from './text.js'
import { worst, describe, badge, cardBadge } from '../../modes.js'
import { callsIn, bodyColors, expansion, twisty, chainKey } from './expand.js'
import { describes } from '../../lib/screen.js'
import { describeCode } from './screen.js'

// What a file of a commit or of frozen code has never changes; the last few of
// each kind stay loaded. A failed load is tried again.
function cached(cache, data, path, load) {
  const version = codeOf(data)
  if (!version) return load()
  const key = `${data.project ?? ''}\0${JSON.stringify(version)}\0${path}`
  if (!cache.has(key)) {
    const pending = load()
    cache.set(key, pending)
    pending.catch(() => { if (cache.get(key) === pending) cache.delete(key) })
    if (cache.size > 32) cache.delete(cache.keys().next().value)
  }
  return cache.get(key)
}
// Views, manifests and locks that the Explorer lists.
const texts = new Map()
const textOf = (data, path) => cached(texts, data, path, async () => {
  const [answer] = await ask([{ path: '', method: 'tensorlane/source', params: { path } }])
  if (answer.error) throw new Error(answer.error)
  return { path, text: answer.result }
}).catch(() => null)
// Editor extras of pipeline files.
const extras = new Map()
const extrasOf = (data, path) => cached(extras, data, path, async () => {
  if (!path.endsWith('.tlane')) return { lenses: [], hints: [], problems: [] }
  const doc = { textDocument: { uri: ROOT + path } }
  const all = { ...doc, range: { start: { line: 0, character: 0 }, end: { line: 1 << 30, character: 0 } } }
  const [lens, hints, diag] = await ask([
    { path, method: 'textDocument/codeLens', params: doc },
    { path, method: 'textDocument/inlayHint', params: all },
    { path, method: 'textDocument/diagnostic', params: doc }])
  return { lenses: lens.result || [], hints: hints.result || [], problems: diag.result?.items || [] }
})

/** Shared highlight registries for diagnostics (see ::highlight in shell.css). */
function registry(name) {
  if (!globalThis.CSS?.highlights) return null
  if (!CSS.highlights.has(name)) CSS.highlights.set(name, new Highlight())
  return CSS.highlights.get(name)
}

export function render(tab, root) {
  const path = tab.ref
  const code = h('div.code', { tabindex: 0 })
  const bar = tab.tools
  const box = h('div.scroll.grow.codewrap', code)
  mount(root, h('div.sourceview', box))
  // The marked jump or selection, the selection already handled, whether to
  // scroll to the mark, and the reader's place to return to after a redraw.
  let target = null, seen = null, due = false, top = 0, redrawn = false
  let painted = null, drawn = false, anchors = new Map(), problems = [], marked = [], shapes = new Map(), cards = new Map()
  // Opened fn calls by chain key (expand.js); they stay open across redraws.
  const opened = new Set()
  const detach = interactions(code, path, () => problems, key => cards.get(key), key => shapes.get(key))

  function unmark() {
    for (const [name, range] of marked) registry(name)?.delete(range)
    marked = []
  }

  async function draw() {
    const data = state.data
    if (!data) return mount(code, loading())
    if (painted === data) return reveal()
    painted = data
    drawn = false
    mount(code, loading())
    const tlane = path.endsWith('.tlane')
    const calls = tlane ? callsIn(data, path) : new Map()
    let file, colors = new Map()
    try {
      file = await ensureFile(data, path)
      if (painted !== data) return   // textOf reads the version that is shown now
      // What the program lists and refuses is data, which nothing else shows either.
      if (!file && !data.files.some(f => f.path === path)) file = await textOf(data, path)
      if (file && calls.size) colors = await bodyColors(data, path)
    } catch (error) {
      if (painted !== data) return
      drawn = true
      return mount(code, failure(error, () => { painted = null; draw() }))
    }
    if (painted !== data) return
    drawn = true
    if (!file) return mount(code, empty('Not in this commit, or not a file that is shown here', path))
    const lines = file.text.split('\n')
    code.style.setProperty('--indent', indentWidth(file.text))
    // Compiler tokens exist only for .tlane; Tree-sitter colors every known language.
    const primary = tlane ? semantic(file.semantic ?? [], data.legend) : new Map()
    const secondary = await captures(file.text, language(path)).catch(() => new Map())
    if (painted !== data) return
    // Loop bodies expanded as in the graph, so their operations mark their definitions too.
    const flat = expand(data)
    const built = model(flat)
    cards = new Map(built.cards.filter(c => c.type === 'table').map(c => [c.key, c]))
    anchors = anchorsOf(flat, path, built)
    const columns = tlane ? columnBadges(data, path) : new Map()
    const toggle = key => { opened.has(key) ? opened.delete(key) : opened.add(key); painted = null; draw() }
    const ctx = { data, colors, cards: built.cards, open: opened, toggle, eol }
    redrawn = true
    mount(code, lines.map((text, i) => {
      const here = anchors.get(i)
      const status = here && worst(here.map(a => a.node.status))
      const call = calls.get(i), key = call && chainKey([call]), open = Boolean(call && opened.has(key))
      return [h('div.ln', { dataset: { line: i }, class: here ? 'anchor' : '' },
        h('span.gut', call && twisty(open, () => toggle(key)), h('span.no', i + 1), here && h('i.dot.' + (status || 'idle'),
          { title: here.map(a => `${a.card.title}: ${describe(a.node, a.card.rows)}`).join('\n') })),
        h('span.tx', paint(text, primary.get(i), secondary.get(i))),
        here ? eol(here, tlane) : columns.get(i)),
      open && expansion([call], ctx)]
    }))
    paintBar()
    reveal()
    const more = await extrasOf(data, path).catch(() => null)
    if (painted !== data || !more) return
    problems = more.problems
    annotate(more)
    paintBar()
  }

  function paintBar() {
    const errors = problems.filter(d => d.severity === 1).length
    mount(bar, errors ? h('span.src-errors', `${errors} ${errors === 1 ? 'problem' : 'problems'}`) : null,
      editorButton(path))
  }

  /** Inlay hints as ghost text, diagnostics as highlights and gutter marks. */
  function annotate({ hints, problems: list, lenses }) {
    unmark()
    const tx = i => code.querySelector(`.ln:not(.xln)[data-line="${i}"] .tx`)
    const sorted = [...hints].sort((a, b) => b.position.line - a.position.line || b.position.character - a.position.character)
    for (const hint of sorted) {
      const el = tx(hint.position.line)
      if (!el) continue
      const label = typeof hint.label === 'string' ? hint.label : hint.label.map(p => p.value).join('')
      insertAt(el, hint.position.character, h('span.inlay' + (hint.kind === 1 ? '.type' : '.param'),
        { title: hint.tooltip?.value ?? hint.tooltip ?? '' }, label))
    }
    for (const d of list) {
      const name = d.severity === 1 ? 'tl-error' : 'tl-warning'
      for (let i = d.range.start.line; i <= d.range.end.line; i++) {
        const el = tx(i)
        if (!el) continue
        el.closest('.ln').classList.add(d.severity === 1 ? 'has-error' : 'has-warning')
        const start = i === d.range.start.line ? d.range.start.character : 0
        const end = i === d.range.end.line ? d.range.end.character : el.textContent.length
        const range = rangeOf(el, start, Math.max(end, start + 1))
        if (range && registry(name)) { registry(name).add(range); marked.push([name, range]) }
      }
    }
    // The compiler's invocation summaries ("1 → N, per row") for hover cards;
    // a lens without a tooltip only opens the graph.
    shapes = new Map(lenses.filter(l => l.command.tooltip).map(l => [l.command.arguments?.[0], l.command.title]))
  }

  /**
   * The end-of-line badge of a binding line: one item per table it fills
   * (a destructuring fills several), named when there is more than one.
   */
  function eol(here, tlane) {
    const byCard = new Map()
    for (const a of here) if (!byCard.has(a.card) || a.node === a.card.op) byCard.set(a.card, a)
    const named = !tlane || byCard.size > 1
    return h('span.eol', [...byCard.values()].map(({ card: c, node }) => {
      const text = c.type === 'table' ? cardBadge(c, state.data.nodes) : badge(node, c.rows)
      const status = c.type === 'table' ? c.status : node.status
      return h('span.eol-item.' + (status || 'idle'), { dataset: { key: c.key } },
        named && h('span.eol-name', c.title), text || 'not stored')
    }))
  }

  /** Mark the jump target or the selected binding, and scroll to it once. */
  function reveal() {
    const at = i => code.querySelector(`.ln:not(.xln)[data-line="${i}"]`)
    if (!at(0)) return   // still loading; draw() comes back here
    // An explicit jump (Explorer, lens, palette) wins over the selection.
    const flash = state.flash?.path === path ? state.flash : null
    if (flash ? flash !== target : state.sel !== seen) {
      target = flash ?? state.sel
      due = true
    } else if (!flash && target && 'line' in target) target = null
    seen = state.sel
    for (const el of code.querySelectorAll('.ln.sel')) el.classList.remove('sel')
    const [from, to] = target ? linesOf(target) : []
    const first = from != null && at(from), last = first && at(to) || first
    if (first) for (let i = from; i <= to; i++) at(i)?.classList.add('sel')
    if (!box.clientHeight) return   // hidden: scrolls when it is opened
    if (due && first) box.scrollTop += offset(first, last)
    else if (redrawn) box.scrollTop = top
    due = redrawn = false
  }
  /** The first and last line of a jump or a selection, if it is in this file. */
  function linesOf(target) {
    if ('line' in target) return [target.line, target.end ?? target.line]
    for (const [i, list] of anchors)
      if (list.some(a => target.table ? a.card.key === target.table : target.node && a.node.id === target.node)) return [i, i]
    return []
  }
  /** How far to scroll to center these lines, or to start with the first when they do not fit. */
  function offset(first, last) {
    const start = first.getBoundingClientRect(), view = box.getBoundingClientRect()
    const spare = view.height - (last.getBoundingClientRect().bottom - start.top)
    return start.top - view.top - Math.max(spare / 2, start.height)
  }
  /** A click anywhere ends the mark; what it opens can set the next one. */
  function clear() {
    if (!target || !box.clientHeight) return
    target = null
    if (state.flash?.path === path) set({ flash: null })
    else reveal()
  }
  box.addEventListener('scroll', () => { if (code.querySelector('.ln')) top = box.scrollTop })
  document.addEventListener('click', clear, true)
  code.addEventListener('dblclick', e => {
    const ln = e.target.closest('.ln')
    const a = !ln?.dataset.path && anchors.get(Number(ln?.dataset.line))?.[0]   // expanded lines (expand.js) are another file's
    if (a?.card.type === 'table') go.data(a.card.key)
  })
  const off = [describes(tab.id, { describe: full => ({ ...describeCode(code, path, problems, full), loading: !drawn }) }), on(['data'], draw), on(['sel', 'active', 'flash', 'tab', 'view'], reveal)]
  draw()
  return () => { off.forEach(f => f()); document.removeEventListener('click', clear, true); unmark(); detach() }
}

/**
 * Badges for columns defined on their own line (e.g. inside `extend { … }`),
 * marked by their producer: "⟳ recompute (op changed)".
 */
function columnBadges(data, path) {
  const out = new Map(), nodes = new Map(data.nodes.map(n => [n.id, n]))
  for (const t of data.tables) {
    if (t.file !== path || !t.fields || !t.range) continue
    for (const [field, range] of Object.entries(t.fields)) {
      const producer = nodes.get(t.producers?.[field]?.node)
      const line = range.start.line
      if (!producer || producer.id === t.row.node || line === t.range.start.line || out.has(line)) continue
      const text = badge(producer, null)
      if (text) out.set(line, h('span.eol', h('span.eol-item.' + producer.status, { dataset: { key: t.name } }, text)))
    }
  }
  return out
}
