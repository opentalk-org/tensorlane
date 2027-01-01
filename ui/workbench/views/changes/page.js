// Changes between two revisions A → B, one view for both readings:
//   - the shown run's changes (A = its parent), followed until A or B is picked;
//   - Compare, any A → B picked above.
// B may be Local changes (the checkout). Files come first, Source Control
// style, each opening a diff editor, and all of them stacked in the full
// diff; below them what recomputed and which tables changed, cross-linked
// with the code that caused it. The Run Plan of one target (plan.js) is the same
// page: its pair is the head and the local edits, its data half is the plan, and
// the bar runs it.
import { h, icon, mount, place, loading, empty, failure } from '../../lib/h.js'
import { state, set, go, replacing } from '../../lib/store.js'
import { scope, isAbort } from '../../lib/life.js'
import { LOCAL, renew, revisionOf, settled } from '../../host.js'
import { live, runStatus } from '../../modes.js'
import { ago, count, short } from '../../lib/format.js'
import { rows, subscribe, openRun } from '../runs/commits.js'
import { finished } from '../runs/graph.js'
import { switcher } from '../runs/switcher.js'
import { nameOf, parentOf, listOf, programAt, runOf, planOf } from './model.js'
import { operations, tables, totals, moved } from './impact.js'
import { fileTree, lineCounts } from './files.js'
import { diffEditor } from './editor.js'
import { fullDiff } from './all.js'
import { changeMap } from './map.js'
import { dataList, opDetail, tableDetail, overview, planOverview } from './data.js'
import { markLive, openRunPlan, askPlan, planDetails, plannedPair } from './plan.js'
import { planSummary, runBar } from './runbar.js'
import { targetPicker } from './targets.js'
import { atHead } from '../../launch.js'
import { canRun } from '../../shell/runactions.js'
import { active as running } from '../../shell/runs.js'
import { defaultTarget } from '../../shell/runtarget.js'
import { describes } from '../../lib/screen.js'
import { describeChanges, itemFor } from './screen.js'

const LIST = 'tensorlane.changes.list', PLAN_GRAPH = 'tensorlane.plan.graph'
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
  const planned = () => state.changes?.target ?? null
  const bar = h('div.viewbar.chg-bar'), side = h('div.chg-side'), main = h('div.chg-main'), nav = h('div'), items = h('div'), notice = h('div.plan-notice')
  const resize = h('div.chg-resize', { title: 'Drag to resize' })
  mount(root, h('div.chg-view', bar, h('div.chg-body', side, resize, main)))
  let shown = null, view = null, sel = null, asked = null, closed = new Set(), editor = null
  let map = null   // the graph of the shown comparison
  let asList = localStorage.getItem(LIST) === 'on', planAsList = localStorage.getItem(PLAN_GRAPH) !== 'on'   // or the same as a list
  const listed = () => planned() ? planAsList : asList
  let pending = null, attempt = 0, ran = null   // what loads now, and what a plan was made after: a retry, the last run that ended
  let stale = false   // the owner refused the shown plan, and what it was made of is read anew
  let unread = null   // why that could not be read: until it is, nothing is planned beside files that may be old
  let waiting = true   // without a view: whether one is on its way
  let cachedOpen = false
  /** What loads now is `next`. A plan that something else takes the place of is not asked for again. */
  const load = next => { pending?.stop.abort(); pending = next }
  const lead = h('div.plan-lead')
  const picker = targetPicker(target => openRunPlan(target, { mode: state.changes?.mode }))
  const controls = runBar({ replan: () => paint(), refresh, redraw: () => drawNotice(), pick: id => pickItem({ kind: 'op', id }),
    // The plan is of the loaded branch and version too, not only of the target.
    shown: () => pending || stale || !view?.target || view.target !== planned() || view.branch !== state.data?.branch || view.commit !== state.data?.commit ? null : view })

  async function pair() {
    if (planned()) return plannedPair(state.data)
    const b = state.changes?.b ?? revisionOf(state.data)
    if (!b) return null
    const a = state.changes?.a !== undefined ? state.changes.a : await parentOf(b)
    return { a, b }
  }
  /** What a plan depends on beside its pair. A run that ended changed what is stored, but one that is under way changes nothing here. */
  function planKey() {
    if (!planned()) return ''
    if (!live(state.run)) ran = `${state.run?.progress?.run}:${runStatus(state.run?.progress)}`
    return [planned(), state.data.branch, state.data.head, atHead(state.data) ? '' : `${state.data.commit}>${controls.into}`, ran, attempt].join('>')
  }

  /** Read the files, the program and the plan together, as they are now. */
  async function refresh() {
    if (stale) return
    const { branch, commit } = state
    stale = true
    unread = null
    try {
      controls.update(state.data)
      if (view?.error) blank(loading('Planning…'), true)
      await renew()
    } catch (error) {
      if (state.branch === branch && state.commit === commit) unread = error
    } finally { stale = false }
    shown = null
    attempt++
    paint()
  }

  /** No comparison is shown: only `el`. What the last one still loads finds its view gone. `waits`: another one is on its way. */
  function blank(el, waits = false) {
    shown = null; view = null; load(null); waiting = waits
    closeEditor()
    mount(nav, planned() && pageItem(null, 'layers', 'Execution plan')); mount(items); mount(main, el)
  }

  const paint = sc.latest(async ({ active }) => {
    if (state.view !== 'compare' || stale) return   // it is brought up to date when it is shown again, or read anew
    if (!state.data) return blank(loading(), true)
    const target = planned()
    if (target) {
      picker.update(state.data, target)
      if (!picker.el.isConnected) mount(side, nav, picker.el, items)
      controls.update(state.data)
      // Another branch or version is on its way, and tells when it is here.
      if (!settled()) return view ? undefined : blank(loading(), true)
    } else if (side.childNodes.length !== 2) mount(side, nav, items)
    waiting = true
    let p
    try { p = await pair() } catch (error) {
      if (active()) blank(failure(error, paint))
      return
    }
    if (!active()) return
    if (!p) return blank(empty('No commits'))
    const files = `${p.a}>${p.b}>${p.b === LOCAL ? state.local?.fingerprint : ''}`, key = `${files}|${planKey()}`
    const same = shown?.key === key && view
    // The same files, planned for something else: they stay, and so does the old plan until the new one is here.
    const again = shown?.files === files && view?.list && view
    paintBar(p, same || again ? view : null)
    // The URL names the open file: follow it when it changes (Back, or another file's Changes).
    const file = state.changes?.file ?? null
    if (shown?.files !== files || file !== asked) sel = file === ALL ? { kind: 'all' } : file ? { kind: 'file', id: file } : null
    asked = file
    if (same) return draw()
    // Opening a file repaints this same comparison: its data half keeps loading.
    /** @type {any} */
    const mine = { ...p, target, branch: state.data.branch, commit: state.data.commit, into: controls.into, list: again?.list, files: again?.files, ops: null, tables: null, stop: new AbortController() }
    const current = () => pending === mine
    if (!again) blank(loading(target ? 'Planning…' : 'Comparing…'), true)
    shown = { key, files }
    load(mine)
    if (again) paintBar(p, view)
    main.classList.toggle('plan-wait', Boolean(again))
    try {
      if (target && unread) throw unread
      const asked = target && askPlan(mine, state.data, mine.stop.signal)
      if (!again) {
        // One version beside itself, as a plan without local edits is, has no changed files.
        mine.list = p.a === p.b ? { files: [], truncated: false } : await listOf(p.a, p.b)
        if (!current()) return
        mine.files = mine.list.files
        view = mine
        draw()
      }
      const found = target ? await planDetails(mine, asked) : await details(mine)
      if (!current()) return
      Object.assign(mine, found)
    } catch (e) {
      if (isAbort(e) || !current()) return
      if (!target) return blank(failure(e, paint))
      // The files and the picker stay: another target may plan. Files that could not be read are not no files.
      const error = mine.list ? e : Error(`The changed files could not be read: ${e.message}`, { cause: e })
      Object.assign(mine, { files: mine.list?.files ?? [], ops: [], tables: [], error })
    }
    pending = null
    if (again && again.target !== target && sel && !['all', 'file'].includes(sel.kind)) sel = null
    view = mine
    main.classList.remove('plan-wait')
    paintBar(p, view)
    draw()
  })

  /** The data half of a comparison: both programs, and B's run records or its plan. */
  async function details(v) {
    const local = v.b === LOCAL
    const parent = local ? null : await parentOf(v.b).catch(() => undefined)
    const runId = !local && parent === v.a ? rows().find(c => c.commit === v.b)?.run_id : null
    const earlier = runId && rows().find(c => c.commit === v.a)?.run_id
    const [before, after, run, plan, ran] = await Promise.all([programAt(v.a), programAt(v.b),
      runId ? runOf(runId) : null, local ? planOf() : null, earlier ? runOf(earlier) : null])
    return { before, after, run, plan, local,
      ops: operations({ before, after, list: v.list, run, ran, plan }), tables: tables({ before, after, list: v.list, local, plan }) }
  }

  const showAs = list => {
    if (planned()) localStorage.setItem(PLAN_GRAPH, (planAsList = list) ? 'off' : 'on')
    else localStorage.setItem(LIST, (asList = list) ? 'on' : 'off')
  }
  const asGraph = p => h('button.btn.ghost.icon', { title: listed() ? 'Show as graph' : 'Show as list', 'aria-label': listed() ? 'Show as graph' : 'Show as list', onClick: () => {
    showAs(!listed())
    paintBar(planned() ? plannedPair(state.data) : p, view)
    pickItem(sel?.kind === 'file' || sel?.kind === 'all' ? null : sel)
  } }, icon(listed() ? 'graph' : 'list'))
  const fileSum = t => [t.files > 0 && h('span', `${count(t.files)} ${t.files === 1 ? 'file' : 'files'}`), lineCounts(t)]

  /** The bar of a Run Plan: what is planned from, its numbers, and how to run it. */
  function paintPlanBar(p, v) {
    const { branch, commit, head } = state.data, t = v?.files && totals(v.files)
    if (bar.lastChild !== controls.el) mount(bar, lead, controls.el)
    place(lead, [h('span.plan-from', { title: nameOf(p.b).detail || null }, h('strong', branch), p.b === LOCAL ? h('span.plan-local', 'Local changes') : commit === head ? '@head' : `@${short(commit)}`),
      h('button.btn.ghost', { title: 'Compare two versions instead', onClick: () => {
        const { a, b } = plannedPair(state.data)   // the button outlives the pair it was made for
        if (a === b) set({ changes: null }); else openChanges(a, b, sel?.kind === 'all' ? ALL : sel?.kind === 'file' ? sel.id : null)
      } }, 'Compare'),
      h('span.grow'),
      h('span.chg-sum', pending ? h('span', 'Planning…') : v?.summary && planSummary(v), t?.files > 0 && fileSum(t)), asGraph(p)])
    controls.update(state.data)
  }

  function paintBar(p, v) {
    if (planned()) return paintPlanBar(p, v)
    const sides = { A: nameOf(p.a), B: nameOf(p.b) }
    const branches = sides.A.branch && sides.B.branch && sides.A.branch !== sides.B.branch
    const pick = (which, title) => {
      const { title: name, branch, at, status, detail } = sides[which]
      return h('button.chg-pick', { 'aria-haspopup': 'listbox', title: [title, detail].filter(Boolean).join('\n'), onClick: e => choose(e.currentTarget, which, p) },
        branches && branch && h('span.chg-branch', branch), h('span.chg-run', name),
        status && !finished(status) && h('span.mo-status.' + status, h('i.dot.' + status), status),
        at && h('span.chg-when', ago(at)), icon('down', 'small'))
    }
    const t = v?.files ? totals(v.files) : null, target = canRun() && defaultTarget(state.data)
    mount(bar, pick('A', 'Before'), h('span.chg-to', '→'), pick('B', 'After'),
      h('button.btn.ghost.icon', { title: 'Swap before and after', 'aria-label': 'Swap before and after', disabled: p.a == null || p.b === LOCAL,
        onClick: () => openChanges(p.b, p.a, sel?.kind === 'all' ? ALL : null) }, '⇄'),
      h('span.grow'),
      t && h('span.chg-sum', fileSum(t),
        v.ops && !v.ops.some(moved) && !v.tables.some(x => x.changed) && h('span', 'same results')),
      asGraph(p),
      target && h('button.btn.ghost.plan-open', { title: `See what running ${target} would recompute and why`, onClick: () => openRunPlan(target) }, icon('play'), 'Plan & Run'))
  }

  function choose(anchor, which, p) {
    switcher(anchor, { current: which === 'A' ? p.a : p.b,
      items: () => which === 'B' ? rows().filter(c => !c.active) : [...rows().filter(c => !c.local && !c.active), { commit: null, title: 'Before the first run' }],
      pick: c => openChanges(which === 'A' ? c.commit : p.a, which === 'B' ? c.commit : p.b, sel?.kind === 'all' ? ALL : null) })
  }

  const pickItem = item => {
    if (!view?.files) return   // still loading: nothing to pick in
    sel = item
    const file = item?.kind === 'all' ? ALL : item?.kind === 'file' ? item.id : null
    if (file || state.changes?.file) {
      asked = file
      const open = file ? { file } : {}, { target, mode } = state.changes ?? {}
      set({ changes: target ? { target, ...(mode ? { mode } : {}), ...open } : !following() ? { a: view.a, b: view.b, ...open } : file ? open : null })
    }
    draw()
  }
  const ctx = () => ({ ...view, pick: pickItem, selected: sel, cachedOpen, toggleCached: () => { cachedOpen = !cachedOpen; draw() },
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

  /** Above a Run Plan, in both readings. */
  function drawNotice() { place(notice, view?.target && (view.ops || running()) ? controls.notice(view, !listed()) : []) }

  /** Show `el` below the notice, which stays attached: its buttons keep the focus and a press that is under way. */
  function under(el) {
    if (main.firstChild === notice && main.childNodes.length === 2) main.lastChild.replaceWith(el)
    else mount(main, notice, el)
  }

  function draw() {
    if (!view) return
    const plan = Boolean(view.target)   // while another reading loads, what is shown stays what it is
    if (plan) markLive(view, state.run, state.data)
    const files = view.files
    if (sel?.kind === 'all' && !files.length) sel = null   // nothing to stack: the overview says so
    const selected = sel?.kind === 'file' ? sel.id : null
    const focused = side.contains(document.activeElement) && /** @type {HTMLElement} */ (document.activeElement).dataset.key
    mount(nav,
      (view.ops || plan) && pageItem(null, 'layers', plan ? 'Execution plan' : 'What changes'),
      files.length > 0 && pageItem({ kind: 'all' }, 'diff', 'Full diff', h('span.grow'), h('span.chg-count', count(files.length))))
    mount(items,
      (files.length > 0 || !plan) && [h('div.chg-sec', 'Files', h('span.chg-count', count(files.length)),
        view.list.truncated && h('span.chg-tag', { title: 'More files changed than one comparison lists' }, 'more not shown')),
      files.length ? fileTree(files, { selected, pick: f => pickItem({ kind: 'file', id: f.path }), closed,
        toggle: path => { closed.has(path) ? closed.delete(path) : closed.add(path); draw() } })
        : h('div.chg-none', 'No file changed')],
      view.ops && dataList(view, { selected: sel, pick: pickItem }))
    if (focused) /** @type {HTMLElement | null} */ (side.querySelector(`[data-key="${CSS.escape(focused)}"]`))?.focus({ preventScroll: true })
    const { a, b } = view
    if (sel?.kind === 'all') return openEditor(() => fullDiff({ a, b, files, truncated: view.list.truncated, pick: f => pickItem({ kind: 'file', id: f.path }) }))
    const file = sel?.kind === 'file' && files.find(f => f.path === sel.id)
    if (file) return openEditor(() => diffEditor({ a, b, file, line: sel.line }))
    closeEditor()
    drawNotice()
    if (!view.ops) return plan ? under(loading('Planning…')) : mount(main, loading('Reading what recomputed…'))
    if (view.error) return under(failure(view.error, () => { if (unread) refresh(); else { attempt++; paint() } }))
    const c = ctx()
    const op = sel?.kind === 'op' && view.ops.find(o => o.id === sel.id)
    const table = sel?.kind === 'table' && view.tables.find(t => t.name === sel.id)
    const detail = op ? opDetail(op, c) : table ? tableDetail(table, c) : null
    const beside = detail && h('aside.chg-aside', h('button.btn.ghost.icon.chg-close', { title: 'Close', 'aria-label': 'Close', onClick: () => pickItem(null) }, icon('x')), detail)
    if (listed() || !view.after.tables.length) {
      const at = main.querySelector('.chg-pane')?.scrollTop ?? 0
      // Progress draws the list again and in another order: the keyboard stays at the same operation's or table's button.
      const focus = /** @type {HTMLElement} */ (document.activeElement), row = /** @type {HTMLElement | null} */ (focus?.closest('.chg-split tr[data-op], .chg-split tr[data-table]'))
      const inRow = row && (row.dataset.op ? `[data-op="${CSS.escape(row.dataset.op)}"]` : `[data-table="${CSS.escape(row.dataset.table)}"]`)
      const buttons = () => /** @type {HTMLElement[]} */ ([...main.querySelectorAll(`.chg-split ${inRow ?? ''} button`)]).filter(b => inRow || !b.closest('tr[data-op], tr[data-table]')), held = buttons().indexOf(focus)
      under(h('div.chg-split', h('div.chg-pane', plan ? planOverview(c) : overview(c)), beside))
      main.querySelector('.chg-pane').scrollTop = at
      if (held >= 0) buttons()[held]?.focus({ preventScroll: true })
      return
    }
    // One graph per comparison: it keeps its place while details open beside it.
    if (map?.view !== view) {
      map?.dispose()
      const el = h('div.chg-graph')
      map = { view, el, ...changeMap(view, el, { selected: () => sel, pick: pickItem }) }
    } else map.redraw(map.sel !== sel)   // progress leaves the graph where it was moved
    map.sel = sel
    if (map.el.parentElement?.classList.contains('chg-split') && map.el.isConnected) {
      const split = map.el.parentElement
      split.querySelector('.chg-aside')?.remove()
      if (beside) split.append(beside)
    } else under(h('div.chg-split', map.el, beside))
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

  /** What `tl ui show` asks for, in the page's history entry. */
  function open(ask) {
    if (!view) return   // there is nothing to compare, and the page says so
    const item = itemFor(ask, view)
    if (ask.layout) { showAs(ask.layout === 'list'); paintBar(view, view) }
    replacing(() => pickItem(item))
  }
  sc.add(describes('compare', { describe: full => describeChanges(view, sel, listed(), full, stale || Boolean(pending) || (view ? !settled() : waiting)), open }))
  sc.on(['changes'], () => { if (planned() !== view?.target) controls.forget() })
  sc.on(['branch', 'commit'], () => { unread = null; controls.forget() })
  sc.on(['local'], () => { unread = null })   // just read
  sc.on(['data', 'changes', 'local', 'view'], paint)
  // A plan also tells how its run is doing.
  sc.on(['run', 'view', 'changes'], () => controls.track())
  sc.on(['run', 'continuous', 'branch', 'commit'], () => { if (planned()) paint() })
  sc.add(subscribe(() => view && paintBar(view, view)))
  sc.add(() => { closeEditor(); controls.dispose(); view = null; load(null); map?.dispose(); map = null })
  paint()
  return sc.dispose
}
