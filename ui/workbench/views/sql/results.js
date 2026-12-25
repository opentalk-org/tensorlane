// SQL results: status line, preview notice, export, `_id` lineage and the
// shared virtualized grid. The console and the Data tab's inline editor mount it.
import { h, icon, mount, empty, failure, loading } from '../../lib/h.js'
import { state, go } from '../../lib/store.js'
import { sql as read } from '../../host.js'
import { shortcut } from '../../lib/platform.js'
import { count, short, tableName } from '../../lib/format.js'
import { table as grid } from '../../grid/table.js'
import { download, csv, json } from '../../grid/export.js'
import { menu } from '../../shell/menu.js'
import { lineageInto } from '../data/record.js'
import { plain, plainRow } from '../../lib/screen.js'

let instances = 0
const shell = s => "'" + s.replaceAll("'", "'\\''") + "'"

/** A result column's Arrow type as the type name the language uses, e.g. `Binary` → `bytes`. */
export function displayType(arrow) {
  const list = /^(?:Large|FixedSize)?List(?:View)?\((?:\d+ x )?(?:non-null )?(\w+)/.exec(arrow || '')
  if (list) return `list[${displayType(list[1]) || list[1]}]`
  /** @type {Array<[RegExp, string]>} */
  const names = [[/^(Large)?Utf8(View)?/, 'str'], [/^U?Int\d+/, 'int'], [/^(Float\d+|Decimal)/, 'float'], [/^Boolean/, 'bool'], [/Binary/, 'bytes']]
  return names.find(([type]) => type.test(arrow || ''))?.[1] ?? null
}
/** A type the mapping does not name: infer one from the values for alignment. */
function guess(rows, name) {
  const v = rows.find(r => r[name] != null)?.[name]
  return typeof v === 'bigint' ? 'int' : typeof v === 'number' ? (rows.every(r => r[name] == null || Number.isInteger(r[name])) ? 'int' : 'float')
    : Array.isArray(v) ? 'list' : typeof v === 'boolean' ? 'bool' : 'str'
}

/** `onOpen` receives a double-clicked row as record.js shows it. */
export function results(onOpen) {
  const info = h('span.sql-info')
  const notice = h('span.sql-notice', { hidden: true })
  const exportBtn = h('button.btn.icon', { disabled: true, title: 'Export', 'aria-haspopup': 'menu', onClick: e => exportMenu(e.currentTarget) }, icon('external'))
  const lineage = h('div.rec-lineage.sql-lineage', { hidden: true })
  const out = h('div.sqlout', empty('No results yet', `Run a query with ${shortcut('⌘↵')}. Results appear here.`))
  const view = grid({ onCursor: () => {}, onSort: () => {}, onMore: () => {}, onOpen: open })
  const el = h('div.sqlres', { id: 'sqlres-' + ++instances }, lineage, out, h('div.tfoot', info, notice))
  let ctrl = null, shown = null   // shown: {sql, latest, table, columns, schema, rows, truncated}
  function open(row, column) {
    onOpen({ row, column, title: 'Row ' + count(shown.rows.indexOf(row) + 1), sub: shown.table ? tableName(shown.table) : 'SQL result',
      columns: shown.schema, table: row._pos != null ? shown.table : null, step: view.step })
  }

  // An `_id` cell opens that row's lineage (pinned reads of one stored table only).
  view.el.addEventListener('click', e => {
    const td = e.target.closest('.td'), tr = e.target.closest('.tr')
    if (!td || !tr || !shown?.table || shown.columns[td.dataset.j] !== '_id') return
    const row = shown.rows[Number(tr.dataset.i)]
    if (row?._pos == null) return
    lineage.hidden = false
    mount(lineage, h('span.faint', 'Lineage of ', h('code', short(row._id))))
    const crumbs = h('span.sql-crumbs')
    lineage.append(crumbs, h('button.btn.ghost.icon', { title: 'Close lineage', onClick: () => { lineage.hidden = true } }, icon('x')))
    lineageInto(crumbs, { table: shown.table, position: row._pos, id: row._id }, t => go.data(t.table))
  })

  async function run(sql, latest) {
    ctrl?.abort()
    const mine = ctrl = new AbortController()
    lineage.hidden = true
    info.textContent = 'Running… (Esc cancels)'
    notice.hidden = true
    if (!shown) mount(out, loading())
    el.classList.add('busy')
    const t0 = performance.now()
    try {
      const r = await read(sql, { latest, signal: mine.signal })
      const ms = Math.round(performance.now() - t0)
      // Lineage needs the row's table, `_id` and `_pos`; `SELECT *` returns neither column.
      // The owner names the stored tables a pinned query read: `_id` belongs to the only one.
      const table = !latest && r.tables.length === 1 && r.columns.includes('_id') && r.columns.includes('_pos') ? r.tables[0] : null
      const schema = r.columns.map((name, i) => ({ name, type: displayType(r.types?.[i]) || guess(r.rows, name) }))
      shown = { sql, latest, table, columns: r.columns, schema, rows: r.rows, truncated: r.truncated }
      const where = latest ? `${state.data?.branch ?? 'branch'} head` : `commit ${short(state.data?.git_sha || state.data?.commit)}`
      info.textContent = `${count(r.rows.length)} ${r.rows.length === 1 ? 'row' : 'rows'}, ${ms} ms, ${where}`
      notice.hidden = !r.truncated
      if (r.truncated) mount(notice, icon('alert', 'small'), `Preview: first ${count(r.rows.length)} rows. `,
        h('code', 'tl sql --format ndjson'), latest ? ' returns every row.' : ' returns every row, read at the branch head.',
        h('button.btn.link', { title: 'Copy the command', onClick: () => navigator.clipboard?.writeText(`tl sql --format ndjson ${shell(sql)}`) }, 'Copy command'))
      exportBtn.disabled = !r.rows.length
      el.classList.toggle('traceable', Boolean(table))
      if (!r.rows.length) mount(out, empty('No rows'))
      else {
        view.set({ key: 'sql:' + sql, schema, rows: r.rows, more: false, hidden: new Set() })
        mount(out, view.el)
        if (table) linkColumn(r.columns.indexOf('_id'))
      }
      return { rows: r.rows.length, truncated: r.truncated, ms }
    } catch (e) {
      if (mine !== ctrl) return null
      info.textContent = ''
      shown = null
      exportBtn.disabled = true
      if (e.name === 'AbortError') mount(out, empty('Cancelled'))
      else mount(out, failure(e))
      return null
    } finally { if (mine === ctrl) { ctrl = null; el.classList.remove('busy') } }
  }
  // Grid cells carry only their index; one rule marks the `_id` column as a link.
  const style = h('style')
  el.append(style)
  function linkColumn(j) {
    style.textContent = j < 0 ? '' : `#${el.id}.traceable .tr > .td:nth-child(${j + 1}), #${el.id}.traceable .tr > .td:nth-child(${j + 1}) > span { color: var(--accent); cursor: pointer; text-decoration: underline dotted; }`
  }

  function exportMenu(anchor) {
    if (!shown) return
    const base = shown.table ? tableName(shown.table) : 'query'
    const n = `${count(shown.rows.length)} shown rows${shown.truncated ? ' (preview)' : ''}`
    menu(anchor, [
      { label: 'CSV', hint: n, run: () => download(base + '.csv', 'text/csv', csv(shown.columns, shown.rows)) },
      { label: 'JSON', hint: n, run: () => download(base + '.json', 'application/json', json(shown.columns, shown.rows)) },
    ])
  }

  return {
    el, run, exportBtn,
    get running() { return ctrl != null },
    cancel: () => ctrl?.abort(),
    /** The result on screen, for `tl ui state`. */
    describe(full) {
      if (!shown || ctrl) return { loading: ctrl != null }
      const { rows, cell } = view.view(), limit = full ? 2000 : 200
      return { result: info.textContent + (shown.truncated ? ' (a preview; the query has more)' : ''), columns: shown.schema.map(c => `${c.name} ${c.type}`),
        result_of: shown.sql, cell: cell && { column: cell.column, value: plain(cell.row[cell.column], limit) },
        ...(full ? { rows: rows.map(r => plainRow(r, shown.columns, limit)) } : {}) }
    },
  }
}
