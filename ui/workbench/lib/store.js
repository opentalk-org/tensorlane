// One application state. Views subscribe to the top-level keys they read and
// re-render only their own subtree. Layout preferences persist per browser;
// navigation (commit, view, tab, selection) lives in the URL so links reproduce a view.
const PREFS = 'tensorlane.workbench.v2'
const saved = (() => { try { return JSON.parse(localStorage.getItem(PREFS)) || {} } catch { return {} } })()

export const VIEWS = ['run', 'history', 'fleet', 'storage', 'compare']
export const PAGES = ['lineage', 'data', 'views', 'apps', 'empty']   // run tabs after the file tabs
const OPENED = /^(app|view|page):/   // an app, a view or a page shown by `tl ui show`

/** @type {import('./types.js').WorkbenchState} */
export const state = {
  theme: saved.theme || 'dark',
  layout: { side: 280, runs: 300, bottom: 240, inspector: 440, sideOpen: true, sideNarrow: false, minimap: true, bottomOpen: false,
    drawer: 'errors', inlay: true, ...saved.layout },
  live: saved.live ?? true,
  conn: { status: 'connecting', error: null },
  data: null,          // last `state` response for the selected commit
  branch: null,
  commit: null,        // null follows the branch: its active run, else its head; 'local' is Local changes (host.js LOCAL)
  view: 'run',        // activity bar
  tab: 'lineage',      // 'src:<path>' | 'py:<path>' | one of PAGES
  files: [],           // opened source files, closable tabs
  tables: [],          // opened tables, closable tabs
  pages: [],           // opened apps and views: 'app:<name>' | 'view:<path>' | 'page:<id>/<title>'
  apps: {},            // '<branch>/<name>' → what is known of a running app (views/apps/run.js)
  table: null,         // table shown in the Data tab
  sql: false,          // number of the query the Data tab shows instead of a table
  queries: [],         // numbers of the opened query tabs
  flash: null,         // {path, line, end}: reveal and mark once in a source tab
  changes: null,       // {a, b, file, target, mode}: the Changes page's revisions (commit, 'local' or null; without b, the shown run) and open file,
                       // or the Run Plan of `target`, to 'try' or 'watch' instead of run (views/changes/plan.js)
  seed: null,          // {sql, run}: query handed to the SQL editor
  sel: {},             // {node, table, column, row}: one selection shared by every view
  run: null,           // live progress of the run on the branch head
  picked: null,        // {target, shown}: what Run runs instead of what is shown (shell/runtarget.js)
  continuous: {},      // the continuous runs started here, by project and branch ({project, branch, run_id, target, debounce_ms, started_at}; launch.js `watched`)
  again: false,        // plan the code of `commit` again instead of showing what it stored
  local: null,         // {fingerprint, head} while the checkout differs from the head (host.js LOCAL)
}
/** @type {Map<string, Set<(s: import('./types.js').WorkbenchState) => void>>} */
const listeners = new Map()

/**
 * Merge `patch` into state and notify subscribers of the changed keys.
 * @param {Partial<import('./types.js').WorkbenchState>} patch
 */
export function set(patch) {
  // `again` belongs to the picked commit: picking another one ends it.
  if ('commit' in patch && !('again' in patch)) patch = { ...patch, again: false }
  const changed = Object.keys(patch).filter(k => state[k] !== patch[k])
  Object.assign(state, patch)
  if (changed.some(k => k === 'theme' || k === 'layout' || k === 'live'))
    localStorage.setItem(PREFS, JSON.stringify({ theme: state.theme, layout: state.layout, live: state.live }))
  if (changed.some(k => ['branch', 'commit', 'view', 'tab', 'table', 'sql', 'sel', 'files', 'tables', 'pages', 'queries', 'changes', 'again'].includes(k))) scheduleUrl()
  const called = new Set()
  for (const key of changed) for (const fn of listeners.get(key) || []) {
    if (called.has(fn)) continue
    called.add(fn)
    fn(state)
  }
}
/**
 * Subscribe to top-level state key changes.
 * @param {Array<keyof import('./types.js').WorkbenchState | string>} keys
 * @param {(s: import('./types.js').WorkbenchState) => void} fn
 * @returns {() => void}
 */
export function on(keys, fn) {
  for (const key of keys) {
    if (!listeners.has(key)) listeners.set(key, new Set())
    listeners.get(key).add(fn)
  }
  return () => keys.forEach(k => listeners.get(k)?.delete(fn))
}
/** @param {Partial<import('./types.js').LayoutPrefs>} patch */
export const layout = patch => set({ layout: { ...state.layout, ...patch } })
// On a phone-sized screen the Explorer covers the page, so it opens there only when asked.
const sideKey = () => globalThis.matchMedia?.('(max-width: 720px)').matches ? 'sideNarrow' : 'sideOpen'
export const sideShown = () => state.layout[sideKey()]
export const toggleSide = () => layout({ [sideKey()]: !sideShown() })
// A new selection ends a one-shot source jump.
/** @param {import('./types.js').Selection} sel */
export const select = sel => set({ sel, flash: null })

/** Navigation helpers shared by lenses, hovers, graph, palette and drawer. */
export const go = {
  tab: tab => set({ view: 'run', tab }),
  source: (path, line) => {
    const files = state.files.includes(path) ? state.files : [...state.files, path]
    set({ view: 'run', files, tab: 'src:' + path, flash: line != null ? { path, line } : null })
  },
  page: id => set({ view: 'run', tab: id, pages: state.pages.includes(id) ? state.pages : [...state.pages, id] }),
  data: table => set({ view: 'run', tab: 'data', sql: false, table: table ?? state.table }),
  lineage: sel => set({ view: 'run', tab: 'lineage', ...(sel ? { sel } : {}) }),
  /** Open `sql` in a query tab of its own; without it, return to the last query tab. `table` is the one it was opened from. */
  sql: (sql, run = true, table = null) => {
    const next = Math.max(0, ...state.queries) + 1
    const id = sql != null ? next : state.sql || state.queries.at(-1) || next
    set({ view: 'run', tab: 'data', sql: id, queries: state.queries.includes(id) ? state.queries : [...state.queries, id],
      ...(sql ? { seed: { sql, run, id, table, at: Date.now() } } : {}) })
  },
}
export function closeFile(path) {
  const files = state.files.filter(p => p !== path)
  replacing(() => set({ files, tab: state.tab === 'src:' + path ? 'lineage' : state.tab }))
}

// URL: #c=<commit>&again=1&v=<view>&tab=<tab>&f=<a,b>&t=<table>&o=<app:name,view:path>&sql=1&n=<node>&s=<sel table>&col=<column>&ca=<A>&cb=<B>&cf=<file> (Changes; A 'none' is before the first run)
// &ct=<target>&cm=<try|watch> (its Run Plan).
// The token fragment is consumed before this module reads the hash.
// Showing another page adds a browser history entry, so Back returns to the
// page before it. Moving the selection or closing a file updates the entry.
const DETAIL = ['n', 's', 'col', 'f', 'd', 'o', 'q']
function pageOf(url) {
  const p = new URLSearchParams(url.hash.slice(1))
  for (const key of DETAIL) p.delete(key)
  return url.searchParams.get('branch') + '#' + p
}

let scheduled = false, replaceOnly = false, pushes = false
/** Changes made by `change` update the current history entry: the user did not navigate. */
export function replacing(change) {
  const outer = replaceOnly
  replaceOnly = true
  try { change() } finally { replaceOnly = outer }
}
// One action may set state several times (select, then open): it is one entry.
function scheduleUrl() {
  pushes ||= !replaceOnly
  if (scheduled) return
  scheduled = true
  queueMicrotask(() => {
    const push = pushes
    scheduled = pushes = false
    writeUrl(push)
  })
}
function writeUrl(push) {
  const p = new URLSearchParams()
  if (state.commit) p.set('c', state.commit)
  if (state.view !== 'run') p.set('v', state.view)
  if (state.tab !== 'lineage') p.set('tab', state.tab)
  if (state.files.length) p.set('f', state.files.join(','))
  if (state.tables.length) p.set('d', state.tables.join(','))
  if (state.pages.length) p.set('o', state.pages.map(encodeURIComponent).join(','))
  if (state.table) p.set('t', state.table)
  if (state.queries.length) p.set('q', state.queries.join(','))
  if (state.sql) p.set('sql', String(state.sql))
  if (state.sel.node) p.set('n', state.sel.node)
  if (state.sel.table) p.set('s', state.sel.table)
  if (state.sel.column) p.set('col', state.sel.column)
  if (state.changes) {
    if (state.changes.b) p.set('ca', state.changes.a ?? 'none')
    if (state.changes.b) p.set('cb', state.changes.b)
    if (state.changes.file) p.set('cf', state.changes.file)
    if (state.changes.target) p.set('ct', state.changes.target)
    if (state.changes.mode) p.set('cm', state.changes.mode)
  }
  if (state.again) p.set('again', '1')
  const url = new URL(location.href)
  if (state.branch) url.searchParams.set('branch', state.branch)
  url.searchParams.delete('commit')
  url.searchParams.delete('local')
  // A search result's target opens once; reloading the entry must show its own page.
  for (const key of ['table', 'source', 'line']) url.searchParams.delete(key)
  url.hash = p.toString()
  const here = new URL(location.href)
  if (url.href === here.href) return
  // Until the first load names the default branch, the page is still starting.
  if (push && here.searchParams.has('branch') && pageOf(url) !== pageOf(here)) history.pushState(null, '', url.href)
  else history.replaceState(null, '', url.href)
}
/**
 * The navigation state a URL hash describes.
 * @returns {Pick<import('./types.js').WorkbenchState, 'commit' | 'view' | 'files' | 'tables' | 'pages' | 'tab' | 'table' | 'sql' | 'queries' | 'changes' | 'again' | 'sel'>}
 */
function parseUrl(hash) {
  const p = new URLSearchParams(hash)
  // `v=sql` and `v=apps` are links from when these were pages of their own.
  const page = p.get('v') === 'sql', tab = page ? 'data' : p.get('v') === 'apps' ? 'apps' : p.get('tab') || 'lineage'
  const opened = p.get('o')?.split(',').filter(Boolean).map(decodeURIComponent).filter(id => OPENED.test(id)) || []
  return {
    commit: p.get('c'),
    // `tab=changes` is a link from when Changes was a run tab.
    view: p.get('tab') === 'changes' && !p.has('v') ? 'compare' : VIEWS.includes(p.get('v')) ? p.get('v') : 'run',
    files: p.get('f')?.split(',').filter(Boolean) || [],
    tables: p.get('d')?.split(',').filter(Boolean) || [],
    pages: OPENED.test(tab) && !opened.includes(tab) ? [...opened, tab] : opened,
    tab: PAGES.includes(tab) || tab.startsWith('src:') || OPENED.test(tab) ? tab : 'lineage',
    table: p.get('t'),
    sql: page || p.has('sql') ? Number(p.get('sql')) || 1 : false,
    queries: p.get('q')?.split(',').map(Number).filter(Boolean) || [],
    changes: p.get('ct') ? { target: p.get('ct'), file: p.get('cf'), ...(['try', 'watch'].includes(p.get('cm')) ? { mode: /** @type {'try' | 'watch'} */ (p.get('cm')) } : {}) }
      : p.has('ca') ? { a: p.get('ca') === 'none' ? null : p.get('ca'), b: p.get('cb'), file: p.get('cf') }
      : p.has('cf') ? { file: p.get('cf') } : null,
    again: p.has('again'),
    sel: { node: p.get('n') || undefined, table: p.get('s') || undefined, column: p.get('col') || undefined },
  }
}
/** Restore navigation from the URL when the page starts. */
export const readUrl = hash => { Object.assign(state, parseUrl(hash)) }
/**
 * Show the page of the entry Back or Forward moved to. Files closed since
 * stay closed, except the one that page shows. Returns whether the caller
 * must load: a commit change loads by itself (begin.js).
 */
export function restoreUrl() {
  const next = parseUrl(location.hash.slice(1))
  const branch = new URLSearchParams(location.search).get('branch') || state.branch
  const file = next.tab.startsWith('src:') ? next.tab.slice(4) : null
  const files = file && !state.files.includes(file) ? [...state.files, file] : state.files
  const moved = branch !== state.branch
  const reload = next.commit === state.commit && (moved || next.again !== state.again)
  replacing(() => set({ ...next, branch, files, pages: OPENED.test(next.tab) ? [...new Set([...state.pages, next.tab])] : state.pages, queries: next.sql ? [...new Set([...state.queries, next.sql])] : state.queries, tables: [...new Set([...state.tables, ...(next.tab === 'data' && next.table ? [next.table] : [])])], flash: null, ...(moved ? { data: null } : {}) }))
  return reload
}
