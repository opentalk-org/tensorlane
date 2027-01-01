// Data tab: one table in the grid, or SQL over all of them. Every type renders as its own
// component inside the cell; opening a cell (double click or Enter) shows the
// full value in a card floating over that cell, never in a side pane.
import { h, icon, mount, empty, loading } from '../../lib/h.js'
import { state, set, go } from '../../lib/store.js'
import { scope } from '../../lib/life.js'
import { count, tableName } from '../../lib/format.js'
import { fileIcon } from '../../lib/fileicons.js'
import { facets, openPlace, storedCards, storedUnder } from '../../lib/entity.js'
import { render as grid } from '../../grid/view.js'
import { record } from './record.js'
import { sqlView } from '../sql/view.js'
import { originOf, queryOf, textOf } from '../sql/tabs.js'
import { LOCAL, db, sourceSnapshot } from '../../host.js'
import { toast } from '../../shell/toast.js'
import { describes, plainRow } from '../../lib/screen.js'

/** One step of a row's lineage, for `tl ui state`. */
const describeStep = (t, limit) => ({ table: t.table, columns: t.columns, kind: t.kind, _pos: t.position, _id: t.row_id, values: plainRow(t.values ?? {}, Object.keys(t.values ?? {}), limit) })

export function render(_tab, root) {
  const sc = scope()
  // The grid's toolbar starts with the mode switch and table picker, and ends with Follow live.
  const lead = h('span.data-lead'), live = h('span.data-live')
  const gridHost = h('div.exp-grid')
  // The open row is a centered dialog over a dimmed backdrop.
  const peek = h('div.peek.float', { role: 'dialog', 'aria-modal': 'true', tabindex: -1 })
  const backdrop = h('div.peek-back', { hidden: true, onPointerdown: e => { if (e.target === backdrop) close() } }, peek)
  const wrap = h('div.exp-wrap', gridHost)
  mount(root, wrap)
  document.body.append(backdrop)
  const sqls = new Map()   // query tab number → its editor
  let shown = null, dispose = null, screen = null, filter = '', followLive = false, following = null, followed = null, liveCount = 0

  function stopLive() {
    following?.abort()
    following = null
  }
  /** One subscription for the shown table on the picked branch and revision. Another one waits until
   *  that revision is loaded, since it starts there. A newer head of the same branch keeps it. */
  function syncLive() {
    const next = followLive && shown && sourceSnapshot() ? JSON.stringify([shown, state.branch, state.commit]) : null
    if (next === followed) return
    stopLive()
    followed = next
    liveCount = 0
    if (!next) return
    const table = shown, stop = new AbortController()
    following = stop
    const follow = async () => {
      for await (const delta of db().table(table).watch({ since: state.data?.commit, signal: stop.signal })) {
        if (stop.signal.aborted) return
        // The count of missed commits is not known: the grid reads the table again.
        liveCount += delta.rows_added + delta.rows_updated + delta.rows_deleted
        dispatchEvent(new CustomEvent('grid-delta', { detail: { table, delta } }))
        renderLead()
      }
    }
    follow().catch(err => { if (!stop.signal.aborted) toast(`Live follow disconnected: ${err.message}`, 'error') })
  }
  async function copySchemaJson() {
    const payload = await db().schema({ at: state.data?.commit ?? undefined })
    if (!navigator.clipboard) throw Error('The browser lets only a secure page copy')
    await navigator.clipboard.writeText(JSON.stringify(payload, null, 2))
    toast('Copied schema JSON to clipboard')
  }

  const tables = () => storedCards(state.data)
  /** The table that is asked for, else the first: by the name asked for where that is stored, also as an alias, else by the one it is stored by.
   *  One without rows shows no other in its place. */
  const chosen = list => {
    if (!state.table) return list[0]?.key
    return [state.table, facets({ table: state.table }).rows?.key].find(name => name && storedUnder(list, name))
  }
  /** Show the mode in the URL; each keeps its state while the other is shown. */
  function renderMode() {
    const active = state.sql
    for (const [id, q] of sqls) if (!state.queries.includes(id)) { q.dispose(); q.el.remove(); sqls.delete(id) }
    if (active && !sqls.has(active)) { sqls.set(active, sqlView(active, tables, row => { result = row; renderPeek() })); wrap.append(sqls.get(active).el) }
    gridHost.hidden = Boolean(active)
    for (const [id, q] of sqls) q.el.hidden = id !== active
    if (!active) return renderTable()
    sqls.get(active).open()
  }
  /** Show the table's query. It is written again only while the user has not changed it. */
  function querySql(table) {
    const sql = `SELECT * FROM "${table}"${filter ? `\nWHERE ${filter}\n` : ' '}LIMIT 100`
    const id = queryOf(table, state.queries), made = originOf(id)?.sql
    if (!id) return go.sql(sql, true, table)
    set({ sql: id, ...(textOf(id) === made && sql !== made ? { seed: { sql, run: true, id, table, at: Date.now() } } : {}) })
  }
  /** The other views of the shown table. */
  function others(table) {
    const { tlane, impl, lineage } = facets({ table }), name = at => at.file.split('/').pop()
    return lineage && [h('button.btn.outline', { title: `Show ${lineage.label} in Lineage`, onClick: () => go.lineage(lineage.sel) }, icon('graph'), 'Lineage'),
      tlane && h('button.btn.outline', { title: `Open its definition\n${tlane.label}`, onClick: () => openPlace(tlane) }, fileIcon(tlane.file), name(tlane)),
      impl && h('button.btn.outline', { title: `Open its implementation\n${impl.label}`, onClick: () => openPlace(impl) }, icon('code'), `${name(impl)}:${impl.line + 1}`)]
  }
  function renderLead() {
    const current = chosen(tables())
    mount(lead, h('button.btn.outline', { title: 'Query this table with SQL', disabled: !current, 'aria-pressed': 'false', onClick: () => querySql(current) }, icon('terminal'), 'SQL'), others(current ?? state.table))
    mount(live, h('button.btn.outline', {
      'aria-pressed': String(followLive),
      title: 'Add newly committed rows to this table as they arrive',
      onClick: () => { followLive = !followLive; syncLive(); renderLead() },
    }, h('i.dot', { class: followLive ? 'running' : 'idle' }), followLive ? `Following${liveCount ? ` (+${liveCount})` : ''}` : 'Follow live'))
  }
  const exports = [{ label: 'Copy project schema (JSON)', title: 'The same as `tl schema --json`',
    run: () => copySchemaJson().catch(e => toast(e.message, 'error')) }]
  function renderTable() {
    renderLead()
    const current = chosen(tables())
    if (current && current === shown) return
    dispose?.()
    shown = current
    screen = null
    filter = ''
    syncLive()
    renderLead()
    dispose = current ? grid({ ref: current, lead, live, exports, onFilter: text => { filter = text }, onScreen: s => { screen = s } }, gridHost)
      : (mount(gridHost, h('div.tbar.data-bar', lead), !state.data ? loading()
        : state.table && tables().length ? empty(`${tableName(state.table)} has no stored rows in this run`) : empty('No stored tables')), null)
  }
  // The open row: the selection's in Table mode, `result` (from the SQL results) in SQL mode.
  let result = null, opened = null, before = null   // before: what had the focus when the dialog opened
  let lineage = null   // of the open row, once it is asked for: `{ loading }`, `{ steps }` or `{ error }`
  const close = () => { result = null; state.sql ? renderPeek() : set({ sel: { ...state.sel, open: false } }) }
  function renderPeek() {
    const sel = state.sel
    if (state.tab !== 'data' || !state.sql) result = null
    opened = state.tab !== 'data' ? null : state.sql ? result
      : sel.open && sel.row && sel.table === shown ? { row: sel.row, column: sel.column, table: shown,
        title: 'Row ' + count(sel.row._pos), sub: tableName(shown), columns: storedUnder(tables(), shown)?.columns || [],
        step: dir => dispatchEvent(new CustomEvent('grid-step', { detail: { table: shown, dir } })) } : null
    const opening = opened && backdrop.hidden, inside = peek.contains(document.activeElement)
    backdrop.hidden = !opened
    lineage = null
    const mine = opened
    if (opened) mount(peek, record(opened, close, { autoTrace: Boolean(!state.sql && sel.trace), onTrace: found => { if (opened === mine) lineage = found } }))
    // The dialog's keys work wherever the focus was, e.g. in a filter.
    if (opening) { before = document.activeElement; peek.focus() }
    else if (!opened && inside) before?.focus({ preventScroll: true })
  }
  // Esc closes; ↑/↓ (or k/j) step through rows while the dialog stays open.
  const keys = e => {
    if (backdrop.hidden || e.target.closest?.('input, textarea')) return
    const dir = { Escape: 0, ArrowUp: -1, k: -1, ArrowDown: 1, j: 1 }[e.key]
    if (dir === undefined) return
    e.preventDefault(); e.stopPropagation()
    if (dir === 0) close()
    else opened.step(dir)
  }
  sc.add(describes('data', {
    describe: full => {
      const part = state.sql ? sqls.get(state.sql)?.describe(full) : screen?.describe(full), limit = full ? 20000 : 300
      return { ...part, following: followLive && !state.sql, open_row: opened && plainRow(opened.row, Object.keys(opened.row), limit),
        ...(lineage ? { lineage: lineage.error ? { error: lineage.error } : lineage.steps?.map(t => describeStep(t, limit)) } : {}), loading: Boolean(part?.loading || lineage?.loading) }
    },
    open: ask => screen?.apply(ask),
  }))
  sc.listen(window, 'keydown', keys, true)
  sc.on(['data', 'table', 'sql', 'queries', 'seed'], renderMode)
  // Whoever picks a run wants its rows, not those that came after it.
  sc.on(['commit'], () => { if (state.commit && state.commit !== LOCAL) followLive = false })
  sc.on(['data', 'branch', 'commit'], () => { syncLive(); renderLead() })
  sc.on(['sql'], () => { result = null; if (state.sql) requestAnimationFrame(() => sqls.get(state.sql)?.focus()) })
  sc.on(['sel', 'tab', 'sql'], renderPeek)
  sc.add(() => { stopLive(); dispose?.(); for (const q of sqls.values()) q.dispose(); backdrop.remove() })
  renderMode()
  renderPeek()
  return sc.dispose
}
