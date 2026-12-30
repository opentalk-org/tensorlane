// Changes between two revisions A → B, one view for both readings:
//   - the shown run's changes (A = its parent), followed until A or B is picked;
//   - Compare, any A → B picked above.
// B may be Local changes (the checkout). Files come first, Source Control
// style, each opening a diff editor, and all of them stacked in the full
// diff; below them what recomputed and which tables changed, cross-linked
// with the code that caused it.
import { h, icon, mount, loading, empty, failure } from '../../lib/h.js'
import { state, set, go } from '../../lib/store.js'
import { scope, isAbort } from '../../lib/life.js'
import { LOCAL, revisionOf } from '../../host.js'
import { ago, count } from '../../lib/format.js'
import { rows, subscribe, openRun } from '../runs/commits.js'
import { finished } from '../runs/graph.js'
import { switcher } from '../runs/switcher.js'
import { nameOf, parentOf, listOf, programAt, runOf, planOf } from './model.js'
import { operations, tables, totals, moved } from './impact.js'
import { fileTree, lineCounts } from './files.js'
import { diffEditor } from './editor.js'
import { fullDiff } from './all.js'
import { changeMap } from './map.js'
import { dataList, opDetail, tableDetail, overview } from './data.js'
import { describes } from '../../lib/screen.js'
import { describeChanges, itemOf } from './screen.js'

const LIST = 'tensorlane.changes.list'
const ALL = '/'   // the open "file" of the full diff, in the URL too; no file has this path

/** Open Compare on `a → b` (b defaults to the shown revision), optionally at a file. */
export function openChanges(a, b = revisionOf(state.data), file = null) {
  set({ view: 'compare', changes: { a, b, file } })
}
/** A History or run picker row's changes: its parent → it (Local changes: the head → the checkout). */
export function commitChanges(c) {
  openChanges(c.local ? state.local?.head ?? null : c.parent ?? null, c.commit)
}
/** Local changes against the branch's last run: the diff of `path` when it changed, else every file. */
export async function localChanges(path = null) {
  const head = state.local?.head ?? null
  const files = path ? (await listOf(head, LOCAL).catch(() => null))?.files : null
  openChanges(head, LOCAL, files?.some(f => f.path === path) ? path : null)
}
/** The default Compare: the last pair, else the shown revision against main's head or its parent. */
export async function compare(preset) {
  const d = state.data
  if (!d) return
  const b = revisionOf(d)
  const head = name => {
    const hit = (d.branches || []).find(x => typeof x !== 'string' && x.name === name)
    return typeof hit === 'object' ? hit?.commit : undefined
  }
  const a = head(preset) ?? preset ?? (state.changes?.b === b ? state.changes.a : undefined) ??
    (d.branch !== 'main' ? head('main') : undefined) ?? await parentOf(b).catch(() => null)
  openChanges(a ?? null, b)
}

export function render(_arg, root) {
  const sc = scope()
  const following = () => !state.changes?.b   // B is the shown revision, A its parent
  const bar = h('div.viewbar.chg-bar'), side = h('div.chg-side'), main = h('div.chg-main')
  const resize = h('div.chg-resize', { title: 'Drag to resize' })
  mount(root, h('div.chg-view', bar, h('div.chg-body', side, resize, main)))
  let shown = null, view = null, sel = null, asked = null, closed = new Set(), editor = null
  let map = null, asList = localStorage.getItem(LIST) === 'on'   // the graph of the shown comparison; or the same as a list

  async function pair() {
    const b = state.changes?.b ?? revisionOf(state.data)
    if (!b) return null
    const a = state.changes?.a !== undefined ? state.changes.a : await parentOf(b)
    return { a, b }
  }

  /** No comparison is shown: only `el`. What the last one still loads finds its view gone. */
  function blank(el) {
    shown = null; view = null
    closeEditor()
    mount(side); mount(main, el)
  }

  const paint = sc.latest(async ({ active }) => {
    if (!state.data) return blank(loading())
    let p
    try { p = await pair() } catch (error) {
      if (active()) blank(failure(error, paint))
      return
    }
    if (!active()) return
    if (!p) return blank(empty('No commits'))
    const key = `${p.a}>${p.b}>${p.b === LOCAL ? state.local?.fingerprint : ''}`
    paintBar(p, view && shown === key ? view : null)
    // The URL names the open file: follow it when it changes (Back, or another file's Changes).
    const file = state.changes?.file ?? null
    if (shown !== key || file !== asked) sel = file === ALL ? { kind: 'all' } : file ? { kind: 'file', id: file } : null
    asked = file
    if (shown === key && view) return draw()
    blank(loading('Comparing…'))
    shown = key
    mount(side, loading())
    // Opening a file repaints this same comparison: its data half keeps loading.
    let mine = null
    const current = () => mine ? view === mine : active()
    try {
      const list = await listOf(p.a, p.b)
      if (!active()) return
      view = mine = { ...p, list, files: list.files, ops: null, tables: null }
      draw()
      await details(mine, current)
    } catch (e) {
      if (!isAbort(e) && current()) blank(failure(e, paint))
    }
  })

  /** The data half: both programs, and B's run records or its plan. */
  async function details(v, active) {
    const local = v.b === LOCAL
    const parent = local ? null : await parentOf(v.b).catch(() => undefined)
    const runId = !local && parent === v.a ? rows().find(c => c.commit === v.b)?.run_id : null
    const earlier = runId && rows().find(c => c.commit === v.a)?.run_id
    const [before, after, run, plan, ran] = await Promise.all([programAt(v.a), programAt(v.b),
      runId ? runOf(runId) : null, local ? planOf() : null, earlier ? runOf(earlier) : null])
    if (!active()) return
    Object.assign(v, { before, after, run, plan, local,
      ops: operations({ before, after, list: v.list, run, ran, plan }), tables: tables({ before, after, list: v.list, local, plan }) })
    paintBar(v, v)
    draw()
  }

  function paintBar(p, v) {
    const sides = { A: nameOf(p.a), B: nameOf(p.b) }
    const branches = sides.A.branch && sides.B.branch && sides.A.branch !== sides.B.branch
    const pick = (which, title) => {
      const { title: name, branch, at, status, detail } = sides[which]
      return h('button.chg-pick', { 'aria-haspopup': 'listbox', title: [title, detail].filter(Boolean).join('\n'), onClick: e => choose(e.currentTarget, which, p) },
        branches && branch && h('span.chg-branch', branch), h('span.chg-run', name),
        status && !finished(status) && h('span.mo-status.' + status, h('i.dot.' + status), status),
        at && h('span.chg-when', ago(at)), icon('down', 'small'))
    }
    const t = v ? totals(v.files) : null
    mount(bar, pick('A', 'Before'), h('span.chg-to', '→'), pick('B', 'After'),
      h('button.btn.ghost.icon', { title: 'Swap before and after', 'aria-label': 'Swap before and after', disabled: p.a == null || p.b === LOCAL,
        onClick: () => openChanges(p.b, p.a, sel?.kind === 'all' ? ALL : null) }, '⇄'),
      h('span.grow'),
      t && h('span.chg-sum', t.files > 0 && h('span', `${count(t.files)} ${t.files === 1 ? 'file' : 'files'}`), lineCounts(t),
        v.ops && !v.ops.some(moved) && !v.tables.some(x => x.changed) && h('span', 'same results')),
      h('button.btn.ghost.icon', { title: asList ? 'Show as graph' : 'Show as list', 'aria-label': asList ? 'Show as graph' : 'Show as list', onClick: () => {
        asList = !asList
        localStorage.setItem(LIST, asList ? 'on' : 'off')
        paintBar(p, v)
        pickItem(sel?.kind === 'file' || sel?.kind === 'all' ? null : sel)
      } }, icon(asList ? 'graph' : 'list')))
  }

  function choose(anchor, which, p) {
    switcher(anchor, { current: which === 'A' ? p.a : p.b,
      items: () => which === 'B' ? rows().filter(c => !c.active) : [...rows().filter(c => !c.local && !c.active), { commit: null, title: 'Before the first run' }],
      pick: c => openChanges(which === 'A' ? c.commit : p.a, which === 'B' ? c.commit : p.b, sel?.kind === 'all' ? ALL : null) })
  }

  const pickItem = item => {
    if (!view) return   // still loading: nothing to pick in
    sel = item
    const file = item?.kind === 'all' ? ALL : item?.kind === 'file' ? item.id : null
    if (file || state.changes?.file) {
      asked = file
      const open = file ? { file } : {}
      set({ changes: !following() ? { a: view.a, b: view.b, ...open } : file ? open : null })
    }
    draw()
  }
  const ctx = () => ({ ...view, pick: pickItem, selected: sel,
    openFile: (path, line) => {
      const file = view.files.find(f => f.path === path)
      if (file) return pickItem({ kind: 'file', id: path, line })
      // Unchanged here: show it at B in the workspace.
      go.source(path, line != null ? line - 1 : null)
    },
    openRows: (rev, table) => {
      const c = rows().find(r => r.commit === rev)
      if (c) openRun(c); else set({ view: 'run', commit: rev })
      go.data(table)
    },
  })

  function closeEditor() {
    editor?.el.dispose()
    editor = null
  }
  /** The open file's diff or the full one. A repaint of the same selection keeps it, and what it has loaded. */
  function openEditor(make) {
    if (editor?.view === view && editor.sel === sel) return
    closeEditor()
    editor = { view, sel, el: make() }
    mount(main, editor.el)
  }
  /** A page of its own above the file list: the overview, or the full diff. */
  const pageItem = (item, glyph, name, ...more) => {
    const active = (sel?.kind ?? null) === (item?.kind ?? null)
    return h('button.chg-item.chg-home', { class: active ? 'active' : '', 'aria-current': active ? 'page' : null, dataset: { key: 'page:' + (item?.kind ?? 'overview') },
      onClick: () => { if (!active) pickItem(item) } }, icon(glyph), h('span.name', name), ...more)
  }

  function draw() {
    if (!view) return
    const files = view.files
    if (sel?.kind === 'all' && !files.length) sel = null   // nothing to stack: the overview says so
    const selected = sel?.kind === 'file' ? sel.id : null
    const focused = side.contains(document.activeElement) && /** @type {HTMLElement} */ (document.activeElement).dataset.key
    mount(side,
      view.ops && pageItem(null, 'layers', 'What changes'),
      files.length > 0 && pageItem({ kind: 'all' }, 'diff', 'Full diff', h('span.grow'), h('span.chg-count', count(files.length))),
      h('div.chg-sec', 'Files', h('span.chg-count', count(files.length)),
        view.list.truncated && h('span.chg-tag', { title: 'More files changed than one comparison lists' }, 'more not shown')),
      files.length ? fileTree(files, { selected, pick: f => pickItem({ kind: 'file', id: f.path }), closed,
        toggle: path => { closed.has(path) ? closed.delete(path) : closed.add(path); draw() } })
        : h('div.chg-none', 'No file changed'),
      view.ops && dataList(view, { selected: sel, pick: pickItem }))
    if (focused) /** @type {HTMLElement | null} */ (side.querySelector(`[data-key="${CSS.escape(focused)}"]`))?.focus({ preventScroll: true })
    const { a, b } = view
    if (sel?.kind === 'all') return openEditor(() => fullDiff({ a, b, files, truncated: view.list.truncated, pick: f => pickItem({ kind: 'file', id: f.path }) }))
    const file = sel?.kind === 'file' && files.find(f => f.path === sel.id)
    if (file) return openEditor(() => diffEditor({ a, b, file, line: sel.line }))
    closeEditor()
    if (!view.ops) return mount(main, loading('Reading what recomputed…'))
    const c = ctx()
    const op = sel?.kind === 'op' && view.ops.find(o => o.id === sel.id)
    const table = sel?.kind === 'table' && view.tables.find(t => t.name === sel.id)
    const detail = op ? opDetail(op, c) : table ? tableDetail(table, c) : null
    const beside = detail && h('aside.chg-aside', h('button.btn.ghost.icon.chg-close', { title: 'Close', 'aria-label': 'Close', onClick: () => pickItem(null) }, icon('x')), detail)
    if (asList || !view.after.tables.length) {
      const at = main.querySelector('.chg-pane')?.scrollTop ?? 0
      mount(main, h('div.chg-split', h('div.chg-pane', overview(c)), beside))
      main.querySelector('.chg-pane').scrollTop = at
      return
    }
    // One graph per comparison: it keeps its place while details open beside it.
    if (map?.view !== view) {
      map?.dispose()
      const el = h('div.chg-graph')
      map = { view, el, ...changeMap(view, el, { selected: () => sel, pick: pickItem }) }
    } else map.redraw()
    if (map.el.parentElement?.classList.contains('chg-split') && map.el.isConnected) {
      const split = map.el.parentElement
      split.querySelector('.chg-aside')?.remove()
      if (beside) split.append(beside)
    } else mount(main, h('div.chg-split', map.el, beside))
  }

  // The file list's width, dragged like the workspace's panes.
  resize.addEventListener('pointerdown', e => {
    e.preventDefault()
    resize.setPointerCapture(e.pointerId)
    const start = e.clientX, width = side.offsetWidth
    const move = ev => { side.style.width = Math.max(200, Math.min(640, width + ev.clientX - start)) + 'px' }
    resize.addEventListener('pointermove', move)
    resize.addEventListener('pointerup', () => resize.removeEventListener('pointermove', move), { once: true })
  })

  sc.add(describes('compare', { describe: full => describeChanges(view, sel, asList, full), open: at => pickItem(itemOf(at, view)) }))
  sc.on(['data', 'changes', 'local'], paint)
  sc.add(subscribe(() => view && paintBar(view, view)))
  sc.add(() => { closeEditor(); view = null; map?.dispose(); map = null })
  paint()
  return sc.dispose
}
