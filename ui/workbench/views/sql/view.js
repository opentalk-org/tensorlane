// SQL in the Data tab: one editor, a scope switch that says which snapshot the query
// reads (the selected commit, or the branch head like `tl sql`), history and the shared results component.
import { shortcut } from '../../lib/platform.js'
import { h, icon, mount } from '../../lib/h.js'
import { state, go } from '../../lib/store.js'
import { scope } from '../../lib/life.js'
import { short, tableName } from '../../lib/format.js'
import { keep, originOf, setOrigin, textOf } from './tabs.js'
import { dialog } from '../../shell/dialog.js'
import { toast } from '../../shell/toast.js'
import { db, projectName } from '../../host.js'
import { APP_LIMITS } from '../apps/run.js'
import { editor } from './editor.js'
import { results } from './results.js'
import { remember, historyMenu } from './history.js'

const quote = name => '"' + name.replaceAll('"', '""') + '"'

/**
 * One query tab. `id` is its number, `tables` lists
 * its table cards and `onOpen` shows a result row. `open` starts from the shown table and its filter.
 */
export function sqlView(id, tables, onOpen) {
  const sc = scope()
  // A restored tab keeps its text; a new one starts from the project's errors, which live at the head.
  const kept = textOf(id), last = kept != null ? { sql: kept, latest: false } : { sql: 'SELECT *\nFROM errors\nLIMIT 100', latest: true }
  const ed = editor({ value: last.sql, onRun: () => run(), onEscape: () => res.cancel(), onChange: text => keep(id, text) })
  const res = results(onOpen)
  let latest = Boolean(last.latest)
  const scopeEl = h('div.seg.sql-scope', { role: 'radiogroup', 'aria-label': 'Snapshot read by the query' })
  const runBtn = h('button.btn.primary', { title: `Run the selection or the whole query (${shortcut('⌘↵')})`, onClick: () => run() }, icon('play'), 'Run')
  const stopBtn = h('button.btn.danger', { hidden: true, title: 'Cancel (Esc)', onClick: () => res.cancel() }, icon('stop'), 'Cancel')

  function renderScope() {
    const at = state.data ? short(state.data.git_sha || state.data.commit) : '…'
    const option = (value, label, title) => h('button', { class: latest === value ? 'active' : '', role: 'radio', 'aria-checked': String(latest === value), title,
      onClick: () => { latest = value; renderScope() } }, label)
    mount(scopeEl,
      option(false, ['This commit ', h('code', at)], 'Read the selected commit: its tables and its nodes, edges and tables pages'),
      option(true, ['Branch head ', h('code', state.data?.branch ?? '')], 'Read the branch head like `tl sql`: jobs, calls, logs, errors, refs and every other project-wide table'))
  }

  const back = h('button.btn.outline', { 'aria-pressed': 'true', onClick: () => go.data(originOf(id).table) }, icon('terminal'), 'SQL')
  const renderBack = () => {
    const table = originOf(id)?.table
    back.hidden = !table
    back.title = table ? 'Back to ' + tableName(table) : ''
  }

  const el = h('div.sqlview',
    h('div.tbar.data-bar.sql-bar', back, scopeEl,
      h('div.data-tools',
      h('button.btn.outline', { title: `Recent queries. Click loads, ${shortcut('⇧')}-click runs`, onClick: e => historyMenu(e.currentTarget, load) }, icon('history'), 'History', icon('down', 'small')),
      h('button.btn.outline', { title: 'Connect external BI or SQL tools over PostgreSQL wire / Arrow Flight SQL', onClick: () => connectPopover() }, icon('link'), 'Connect'),
      res.exportBtn, stopBtn, runBtn)),
    ed.el, res.el)

  async function run() {
    const sql = ed.query()
    if (!sql || !state.data) return
    runBtn.hidden = true; stopBtn.hidden = false
    try {
      const r = await res.run(sql, latest)
      if (r) remember({ sql, latest, at: Date.now(), rows: r.rows, truncated: r.truncated, ms: r.ms })
    } finally { runBtn.hidden = res.running; stopBtn.hidden = !res.running }
  }
  /** Load a query and its scope; optionally run it. */
  function load({ sql, latest: at }, now) {
    ed.set(sql)
    latest = Boolean(at)
    renderScope()
    ed.focus()
    if (now) run()
  }

  // The sidebar's tables insert their name into the shown query.
  sc.listen(window, 'sql-insert', e => { if (el.offsetParent !== null) ed.insert(quote(e.detail)) })

  function connectPopover() {
    const host = location.hostname || '127.0.0.1'
    const project = projectName()
    const branch = state.data?.branch || state.branch || 'main'
    const database = `${project}@${branch}`
    const pgUri = `postgres://tensorlane@${host}:5432/${encodeURIComponent(database)}?sslmode=prefer`
    const flightUri = `grpc://${host}:8815/?database=${encodeURIComponent(database)}`
    const copy = async (text, label) => {
      await navigator.clipboard?.writeText(text)
      toast(`Copied ${label}`)
    }
    const copyReadOnlyToken = async () => {
      try {
        const { tables } = await db(branch).schema({ at: state.data?.commit ?? undefined })
        const { secret } = await db().tokens.create('sql-readonly', { allow: { read: tables.map(table => table.target) }, limits: APP_LIMITS })
        await copy(secret, 'scoped read-only SQL token')
      } catch (error) {
        toast(`Could not create a read-only token: ${error.message}`, 'error')
      }
    }
    dialog('Connect via SQL Wire (Read-Only)',
      h('p.muted', h('code', project), ' ', h('code', branch), ', password: read-only token'),
      h('div.sql-connect-block',
        h('span.k', 'PostgreSQL Wire (psql / DuckDB / BI)'),
        h('pre.raw.sql-connect-uri', pgUri),
        h('button.btn.outline.small', { onClick: () => copy(pgUri, 'PostgreSQL URI') }, icon('copy'), 'Copy PostgreSQL URI')),
      h('div.sql-connect-block',
        h('span.k', 'Arrow Flight SQL'),
        h('pre.raw.sql-connect-uri', flightUri),
        h('button.btn.outline.small', { onClick: () => copy(flightUri, 'Flight SQL URI') }, icon('copy'), 'Copy Flight SQL URI')),
      h('div.apps-actions',
        h('button.btn.primary', { onClick: () => copyReadOnlyToken() }, icon('key'), 'Copy read-only token')))
  }

  // Queries over tables read the selected commit: the one `go.sql` hands over,
  // else the shown table's. A query the user wrote or picked is never replaced.
  let consumed = null
  function open() {
    const s = state.seed
    if (!state.data || !s || s.id !== id || s.at === consumed) return
    consumed = s.at
    if (s.table) { setOrigin(id, s.table, s.sql); renderBack() }
    load({ sql: s.sql, latest: false }, s.run)
  }
  // Esc anywhere in the visible editor cancels a running query.
  const escape = e => {
    if (e.key === 'Escape' && res.running && el.offsetParent !== null) { e.preventDefault(); res.cancel() }
  }
  sc.listen(window, 'keydown', escape)
  sc.on(['data'], renderScope)
  sc.add(() => res.cancel())
  renderScope()
  renderBack()
  const describe = full => ({ query: ed.text(), reads: latest ? 'the branch head' : 'the shown commit', ...res.describe(full) })
  return { el, open, focus: ed.focus, describe, dispose: sc.dispose }
}
