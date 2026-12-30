// SQL in the Data tab: one editor, a scope switch that says which snapshot the query
// reads (the selected commit, or the branch head like `tl sql`), history and the shared results component.
import { shortcut } from '../../lib/platform.js'
import { h, icon, mount } from '../../lib/h.js'
import { state, go } from '../../lib/store.js'
import { scope } from '../../lib/life.js'
import { short, tableName } from '../../lib/format.js'
import { keep, originOf, setOrigin, textOf } from './tabs.js'
import { dialog } from '../../shell/dialog.js'
import { db, projectName } from '../../host.js'
import { APP_LIMITS } from '../apps/run.js'
import { editor } from './editor.js'
import { results } from './results.js'
import { remember, historyMenu } from './history.js'

/** Copy `text`, or throw. A plain HTTP page has no clipboard API, and only what is inside a modal dialog can be selected. */
async function copyText(text, inside) {
  if (navigator.clipboard) {
    try { return await navigator.clipboard.writeText(text) } catch { /* Not allowed: try the selection. */ }
  }
  const area = h('textarea.sqlc-offscreen', { 'data-secret': '', value: text, readOnly: true }), focused = /** @type {HTMLElement} */ (document.activeElement)
  let copied = false
  try {
    inside.append(area)
    area.select()
    copied = document.execCommand('copy')
  } finally {
    area.remove()
    focused?.focus()
  }
  if (!copied) throw Error('This browser does not let the page copy. Select the text and copy it yourself.')
}

/** How SQL clients reach the shown project and branch. The gateway names a database `<project>@<branch>`. */
function connection() {
  const branch = state.data?.branch || state.branch || 'main'
  const project = projectName().replace(/[^A-Za-z0-9_-]/gu, '_')
  const database = `${project}@${branch}`, user = 'tensorlane', port = '5432'
  const host = location.hostname || '127.0.0.1'
  // Safe inside the double quotes of a shell and the single quotes of SQL, too.
  const path = encodeURIComponent(database).replace(/[!'()*]/g, c => '%' + c.charCodeAt(0).toString(16).toUpperCase())
  const uri = `postgres://${user}@${host}:${port}/${path}?sslmode=prefer`
  const fields = { Host: host.replace(/^\[|\]$/g, ''), Port: port, Database: database, User: user }
  const clients = [
    { name: 'psql', code: `psql "${uri}"` },
    { name: 'DuckDB', code: `ATTACH '${uri}' AS tl (TYPE postgres, READ_ONLY);` },
    // The gateway has no transactions, which psycopg opens otherwise.
    { name: 'Python', code: `psycopg.connect("${uri}", autocommit=True)` },
  ]
  return { project: projectName(), branch, uri, fields, clients }
}

/** A token that only reads the tables of the branch head, which is what SQL clients see. */
async function readOnlyToken(branch) {
  const { tables } = await db(branch).schema()
  if (!tables.length) throw Error(`${branch} has no tables to read yet`)
  const { secret } = await db().tokens.create('sql-readonly', { allow: { read: tables.map(table => table.target) }, limits: APP_LIMITS })
  return secret
}

function connectDialog() {
  const { project, branch, uri, fields, clients } = connection()
  const { data } = state
  const older = data?.head && data.commit && data.commit !== data.head
  const status = h('div.sqlc-status', { role: 'alert' })
  const body = h('div.sqlc')
  /** Copy, and show it on the button for a moment. */
  const copy = async (button, text) => {
    mount(status)
    try { await copyText(text, body) } catch (error) { mount(status, icon('alert'), error.message); return false }
    button.classList.add('copied')
    setTimeout(() => button.classList.remove('copied'), 1600)
    return true
  }
  const marks = () => h('span.sqlc-marks', icon('copy'), icon('check'))
  const copyButton = (what, text) => h('button.btn.small.sqlc-copy', { title: `Copy ${what}`, onClick: e => copy(e.currentTarget, text()) },
    marks(), h('span.sqlc-words', h('span', 'Copy'), h('span', 'Copied')))

  let client = clients[0]
  const picks = clients.map(c => h('button', { onClick: () => pick(c) }, c.name)), code = h('code')
  const pick = next => {
    client = next
    picks.forEach((button, i) => {
      button.classList.toggle('active', clients[i] === client)
      button.setAttribute('aria-pressed', String(clients[i] === client))
    })
    mount(code, client.code)
    code.scrollLeft = 0
  }
  pick(client)

  let secret = null
  const mint = h('button.btn.primary.sqlc-mint', { onClick: async () => {
    mint.disabled = true
    mount(status)
    mount(mint, h('span.spinner'), secret ? 'Copying…' : 'Minting…')
    try {
      secret ??= await readOnlyToken(branch)
      if (!await copy(mint, secret)) mount(status, icon('alert'), h('span', 'Copy this token yourself. It is shown only here.', h('code', { 'data-secret': '' }, secret)))
    } catch (error) {
      mount(status, icon('alert'), `Could not create a read-only token: ${error.message}`)
    }
    mint.disabled = false
    face()
    setTimeout(face, 1700)
  } })
  const face = () => mint.disabled || mount(mint, ...mint.classList.contains('copied') ? [icon('check'), 'Token copied']
    : [icon('key'), secret ? 'Copy token again' : 'Mint & copy read-only token'])
  face()

  mount(body,
    h('div.sqlc-meta',
      h('span.pill', { title: 'Project' }, icon('folder'), project),
      h('span.pill', { title: 'Branch' }, icon('branch'), branch),
      older && h('span.pill.stale', { title: 'The commit shown in the Workbench' }, icon('commit'), 'Viewing ' + short(data.git_sha || data.commit)),
      h('span.pill.new', icon('lock'), 'Read-Only')),
    older && h('p.sqlc-note', `SQL clients read the head of ${branch}, not the commit shown here.`),
    h('section', h('span.k', 'Connection URI'),
      h('div.sqlc-line', h('code', uri), copyButton('the connection URI', () => uri))),
    h('div.sqlc-fields', Object.entries(fields).map(([name, value]) =>
      h('button', { title: `Copy ${name.toLowerCase()}`, onClick: e => copy(e.currentTarget, value) }, h('span.k', name), h('code', value), marks()))),
    h('section', h('div.sqlc-pick', h('span.k', 'Quick connect'), h('div.seg', { role: 'group', 'aria-label': 'Client' }, picks)),
      h('div.sqlc-line', code, copyButton('the snippet', () => client.code))),
    h('footer.sqlc-foot', h('span', 'Password: read-only token'), mint),
    status)
  dialog('Connect via SQL Wire', body)
}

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
      h('button.btn.outline', { title: 'Connect external BI or SQL tools over the PostgreSQL wire protocol', onClick: connectDialog }, icon('link'), 'Connect'),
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
