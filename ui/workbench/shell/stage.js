// The stage: in the run workspace a tab bar (opened source files on the left,
// run view icons on the right) over the active page; global views fill the stage.
// Pages load lazily and stay alive while hidden, so scroll and state survive.
import { h, icon, mount, loading, failure } from '../lib/h.js'
import { state, set, on, replacing } from '../lib/store.js'
import { fileIcon } from '../lib/fileicons.js'
import { tableSymbol } from '../lib/symbols.js'
import { model } from '../graph/model.js'
import { tableName } from '../lib/format.js'
import { forget, textOf } from '../views/sql/tabs.js'
import { contextMenu } from './menu.js'
import { entityMenuItems, storedCards, storedUnder } from '../lib/entity.js'
import { runCapsule } from './runs.js'
import { load } from '../host.js'

const PAGE = {
  lineage: { label: 'Lineage', icon: 'graph', load: () => import('../graph/view.js') },
  data: { label: 'Data', icon: 'table', load: () => import('../views/data/view.js') },
  empty: { load: async () => ({ render: (_tab, root) => { mount(root, h('div.state', 'Open a file or table from the sidebar')) } }) },
  apps: { label: 'Apps', icon: 'apps', load: () => import('../views/apps/page.js') },
  views: { label: 'Views', icon: 'external', load: () => import('../views/custom/view.js') },
}
const VIEW = {
  history: () => import('../views/runs/page.js'),
  fleet: () => import('../views/fleet/page.js'),
  storage: () => import('../views/storage/page.js'),
  compare: () => import('../views/changes/page.js'),
}
const source = () => import('../views/code/view.js')
const OPENED = { app: { icon: 'apps', load: () => import('../views/apps/tab.js') }, view: { icon: 'external', load: () => import('../views/custom/tab.js') },
  page: { icon: 'external', load: () => import('../views/custom/tab.js') } }
/** An app, view or shown page tab: its kind, and its name without `views/` or a page's number. */
const opening = id => { const [, kind, name] = /^(app|view|page):(?:views\/|\d+\/)?(.*)$/.exec(id) ?? []; return kind && { ...OPENED[kind], name } }

/** The module and argument for one page key: a tab id, or an activity view. */
function target(key) {
  if (key.startsWith('src:')) return { load: source, arg: { id: key, ref: key.slice(4) } }
  if (opening(key)) return { load: opening(key).load, arg: { id: key } }
  if (PAGE[key]) return { load: PAGE[key].load, arg: { id: key } }
  return { load: VIEW[key], arg: { id: key, ref: '' } }
}

export function stage() {
  const bar = h('div#tabsbar')
  const tabs = h('div.tabs', { role: 'tablist', 'aria-label': 'Open files', tabindex: -1 })
  const tools = h('div.editor-tools')
  const host = h('div#stage')
  // A first load that failed (for example a busy project) has no data for
  // any page: show the error with Retry instead of every page's spinner.
  const blocked = h('div.stage-blocked')
  const pages = new Map()   // key → {el, dispose}
  const slots = new Map()   // source page key → its buttons in the tab bar
  mount(bar, tabs, h('span.grow'), tools, runCapsule())

  // Opened tabs in the order they were opened, kept for this browser tab.
  // Tables, files and queries are also in the link.
  const KEY = 'tensorlane.tabs.' + (new URLSearchParams(location.search).get('project') || '')
  let opened = JSON.parse(sessionStorage.getItem(KEY) || '["lineage"]')
  const cards = () => state.data ? model(state.data).cards.filter(c => c.type === 'table') : []
  const current = () => state.tab !== 'data' ? state.tab : state.sql ? 'sql:' + state.sql : 'tbl:' + (state.table ?? '')
  /** The state that shows tab `id`. @returns {Partial<import('../lib/types.js').WorkbenchState>} */
  const showing = id => id.startsWith('tbl:') ? { tab: 'data', sql: false, table: id.slice(4) } : id.startsWith('sql:') ? { tab: 'data', sql: Number(id.slice(4)) } : { tab: id }
  const activate = id => set({ view: 'run', ...showing(id) })
  function sync() {
    const query = state.sql
    if (state.tab === 'data' && query && !state.queries.includes(query)) replacing(() => set({ queries: [...state.queries, query] }))
    if (state.tab === 'data' && !state.sql) {
      const table = state.table ?? storedCards(state.data)[0]?.key
      if (table && (table !== state.table || !state.tables.includes(table)))
        replacing(() => set({ table, tables: state.tables.includes(table) ? state.tables : [...state.tables, table] }))
    }
    const at = current(), keep = new Set(['lineage', 'views', 'apps', ...state.queries.map(q => 'sql:' + q), ...state.files.map(p => 'src:' + p), ...state.tables.map(t => 'tbl:' + t), ...state.pages])
    opened = opened.filter(id => keep.has(id))
    for (const id of [...keep]) if (!opened.includes(id) && (id === at || id.includes(':'))) opened.push(id)
    sessionStorage.setItem(KEY, JSON.stringify(opened))
  }
  /** What takes the focus of tab `id`: its element as drawn now, else the shown tab, else the empty bar. @returns {HTMLElement} */
  const focusFor = id => tabs.querySelector(`[data-tab="${CSS.escape(id)}"]`) ?? tabs.querySelector('.active') ?? tabs
  /** Close tabs in one step. Closing the shown one shows the nearest tab left of it, else right of it. */
  function closeMany(ids) {
    const gone = new Set(ids), at = opened.indexOf(current()), stays = id => !gone.has(id)
    const left = (list, prefix) => list.every(x => stays(prefix + x)) ? list : list.filter(x => stays(prefix + x))
    const next = gone.has(current()) ? opened.slice(0, at).findLast(stays) ?? opened.slice(at + 1).find(stays) ?? 'empty' : null
    opened = opened.filter(stays)
    for (const id of ids) if (id.startsWith('sql:')) forget(id.slice(4))
    const tables = left(state.tables, 'tbl:')
    /** @type {Partial<import('../lib/types.js').WorkbenchState>} */
    const patch = {
      files: left(state.files, 'src:'), queries: left(state.queries, 'sql:'), tables, pages: left(state.pages, ''),
      // A closed table or query is not what `go.data()` or `go.sql()` returns to.
      ...(state.table && gone.has('tbl:' + state.table) ? { table: tables.at(-1) ?? null } : {}),
      ...(gone.has('sql:' + state.sql) ? { sql: false } : {}),
      ...(state.seed && gone.has('sql:' + state.seed.id) ? { seed: null } : {}),
      ...(next ? showing(next) : {}),
    }
    // One update: between two, `sync` would open a shown table or query again. It draws the tabs,
    // unless only `opened` changed (a hidden Lineage, Views or Apps tab).
    if (Object.keys(patch).some(k => patch[k] !== state[k])) replacing(() => set(patch))
    else { renderTabs(); show() }
  }
  const close = id => closeMany([id])
  /** The tab's menu: the other views of its table or file, then ways to close. What each item closes is fixed here: a tab opened or closed meanwhile changes nothing. */
  function tabMenu(x, y, t) {
    const at = opened.indexOf(t.id)
    if (at < 0) return
    const others = opened.filter(id => id !== t.id), before = opened.slice(0, at), after = opened.slice(at + 1), all = [...opened]
    const elsewhere = t.id.startsWith('tbl:') ? entityMenuItems({ table: t.id.slice(4) }, { here: 'rows' })
      : t.id.startsWith('src:') ? entityMenuItems({ file: t.id.slice(4) }, { here: t.id.endsWith('.tlane') ? 'tlane' : 'impl' }) : []
    contextMenu(x, y, [
      ...elsewhere, ...elsewhere.length ? ['-'] : [],
      { label: 'Close', disabled: !t.close, run: () => close(t.id) },
      { label: 'Close Others', disabled: !others.length, run: () => closeMany(others) },
      { label: 'Close to the Right', disabled: !after.length, run: () => closeMany(after) },
      { label: 'Close to the Left', disabled: !before.length, run: () => closeMany(before) },
      '-',
      { label: 'Close All', run: () => closeMany(all) },
    ], () => focusFor(t.id))
  }
  function describeTab(id, list) {
    if (id.startsWith('src:')) return { id, label: id.split('/').at(-1).replace('src:', ''), title: id.slice(4), icon: fileIcon(id.slice(4)), close: true }
    if (id.startsWith('tbl:')) return { id, label: tableName(id.slice(4)), title: id.slice(4), icon: tableSymbol(storedUnder(list, id.slice(4))?.kind), close: true }
    if (id.startsWith('sql:')) return { id, label: 'SQL ' + id.slice(4), title: textOf(id.slice(4)) || 'SQL', icon: icon('terminal'), close: true }
    const other = opening(id)
    if (other) return { id, label: other.name, title: other.name, icon: icon(other.icon), close: true }
    return { id, label: PAGE[id].label, title: PAGE[id].label, icon: icon(PAGE[id].icon), close: true }
  }

  /** Arrows, Home and End move the focus; Enter or Space opens the tab; Delete closes it; the menu key or Shift+F10 opens its menu. */
  function tabKey(e, t) {
    const all = [...e.currentTarget.parentElement.children], at = all.indexOf(e.currentTarget)
    const to = { ArrowRight: (at + 1) % all.length, ArrowLeft: (at - 1 + all.length) % all.length, Home: 0, End: all.length - 1 }[e.key]
    if (to != null) all[to].focus()
    else if (e.key === 'Enter' || e.key === ' ') activate(t.id)
    else if (e.key === 'Delete' && t.close) close(t.id)
    else if (e.key === 'ContextMenu' || (e.key === 'F10' && e.shiftKey)) {
      const r = e.currentTarget.getBoundingClientRect()
      tabMenu(r.left, r.bottom, t)
    } else return
    e.preventDefault()
  }

  function renderTabs() {
    sync()
    const at = current(), list = cards()
    // One tab of each list is a Tab stop (the shown one, else the first); arrows move between them.
    const tab = (t, i, list) => h('div.tab', {
      class: [t.page && 'tab-view', at === t.id && 'active'].filter(Boolean).join(' '), role: 'tab', 'data-tab': t.id,
      'aria-selected': String(at === t.id), 'aria-label': t.label,
      tabindex: at === t.id || (i === 0 && !list.some(x => x.id === at)) ? '0' : '-1',
      title: t.title, onClick: () => activate(t.id), onKeydown: e => tabKey(e, t),
      onAuxclick: e => { if (e.button === 1 && t.close) close(t.id) },
      onContextmenu: e => { e.preventDefault(); e.stopPropagation(); tabMenu(e.clientX, e.clientY, t) },
    }, t.icon, h('span.tab-name', t.label), t.close && h('span.tab-close', { title: 'Close', onClick: e => { e.stopPropagation(); close(t.id) } }, icon('x')))
    // Drawing the tabs again keeps the keyboard's place.
    const focused = /** @type {HTMLElement | null} */ (bar.contains(document.activeElement) ? document.activeElement : null)?.dataset.tab
    mount(tabs, opened.map(id => describeTab(id, list)).map(tab),
    )
    tabs.querySelector('.active')?.scrollIntoView({ block: 'nearest', inline: 'nearest' })
    if (focused) focusFor(focused).focus()
  }

  function show() {
    bar.hidden = state.view !== 'run'
    const key = state.view === 'run' ? state.tab : state.view
    for (const [k, p] of pages) p.el.hidden = k !== key
    if (!pages.has(key)) {
      const el = h('div.page', loading())
      const page = { el }
      pages.set(key, page)
      host.append(el)
      const t = target(key)
      if (key.startsWith('src:')) { slots.set(key, h('span.tab-tools')); t.arg.tools = slots.get(key) }
      t.load().then(m => { if (pages.get(key) === page) page.dispose = m.render(t.arg, mount(el)) },
        e => mount(el, failure(e)))
    }
    mount(tools, slots.get(key))
    // Closed source, app and view tabs release their page, and the last table or query the Data page.
    const closed = k => k.startsWith('src:') ? !state.files.includes(k.slice(4)) : k === 'data' ? k !== key && !state.tables.length && !state.queries.length
      : opening(k) && !state.pages.includes(k)
    for (const [k, p] of pages) if (closed(k)) { p.dispose?.(); p.el.remove(); pages.delete(k); slots.delete(k) }
  }
  on(['tab', 'files', 'pages', 'tables', 'table', 'sql', 'queries', 'data', 'view'], () => { renderTabs(); show() })
  function guard() {
    const failed = state.conn.status === 'error' && !state.data
    host.hidden = failed
    blocked.hidden = !failed
    if (failed) mount(blocked, failure(state.conn.error, () => load()))
  }
  on(['conn', 'data'], guard)
  guard()
  renderTabs()
  show()
  return { el: h('div#stagewrap', bar, host, blocked), tools }
}
