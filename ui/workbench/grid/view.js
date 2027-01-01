// Table tab: keyset-paged rows of one stored table at the selected commit.
// Filters scan block by block with visible progress and can be cancelled.
import { h, icon, mount, loading, empty, failure } from '../lib/h.js'
import { state, select } from '../lib/store.js'
import { scope, isAbort } from '../lib/life.js'
import { tableRows } from '../host.js'
import { count, tableName, short } from '../lib/format.js'
import { text } from './cells.js'
import { table as grid } from './table.js'
import { menu } from '../shell/menu.js'
import { entityMenu } from '../lib/entity.js'
import { expand } from '../graph/loops.js'
import { dialog } from '../shell/dialog.js'
import { download, csv, jsonLines } from './export.js'
import { evictedPanel, readEviction } from '../views/storage/evicted.js'
import { screen } from './screen.js'

export const PAGE = 250, CAP = 20000
export const SORT_LIMIT = 100_000

/**
 * `tab.ref` is the table. The Data tab adds to this toolbar: `lead` starts it,
 * `live` is its Follow live button and `exports` are more Export menu items;
 * `onFilter` hears the applied WHERE text and `onScreen` gets what `tl ui`
 * reads and shows here (screen.js).
 */
export function render(tab, root) {
  const sc = scope()
  const key = tab.ref
  const filter = h('input.field.mono.where', { placeholder: 'WHERE …', spellcheck: 'false' })
  const jump = h('input.field.num.jump', { placeholder: 'Go to _pos', inputmode: 'numeric' })
  const foot = h('div.tfoot')
  const stage = h('div.tstage')
  const view = grid({
    onCursor: (row, column) => select({ table: key, node: tableNode(), column, row }),
    onSort: name => sortBy(name),
    onMore: () => more(),
    onOpen: (row, column) => select({ table: key, node: tableNode(), column, row, open: true }),
    onHead: (e, column) => entityMenu(() => ({ table: key, column }), { here: 'rows', returnFocusTo: () => view.el.querySelector('.tbody') })(e),
  })
  const bar = h('div.tbar.data-bar', tab.lead,
    h('label.wherewrap', icon('filter'), filter),
    h('div.data-tools', jump,
    h('button.btn.icon', { title: 'Columns', onClick: e => columnsMenu(e.currentTarget) }, icon('columns')),
    h('button.btn.icon#stats', { title: 'Block statistics', onClick: () => statistics() }, icon('chart')),
    h('button.btn.icon', { title: 'Export', 'aria-haspopup': 'menu', onClick: e => exportMenu(e.currentTarget) }, icon('external')),
    h('button.btn.icon', { title: 'Reload', onClick: () => reload() }, icon('refresh')), tab.live))
  mount(root, h('div.tableview', bar, stage, foot))
  // The record card steps rows through this grid.
  const stepper = e => { if (e.detail.table === key) view.step(e.detail.dir) }
  // Follow live tells of each commit that changed the table, without its rows: read them at that
  // commit. Those that come while one is read are one step, so a fast writer never starves the page.
  let followed = null, missed = false, advancing = false
  const onDelta = async e => {
    if (e.detail.table !== key) return
    followed = e.detail.delta.commit_id
    // After missed commits the columns may be others too.
    missed ||= e.detail.delta.lagged
    if (advancing) return
    advancing = true
    try {
      while (!sc.disposed && state.data && followed && followed !== at?.commit) {
        const keepSchema = !missed
        missed = false
        await reload({ keepSchema, keepRows: true })
      }
    } finally { advancing = false }
  }
  sc.listen(window, 'grid-step', stepper)
  sc.listen(window, 'grid-delta', onDelta)

  let t = { key, schema: [], rows: [], sort: null, desc: false, more: false, filter: '', hidden: new Set() }
  let next = null, total = null, blocks = 0, scanned = 0, first = null
  // The one version every page of these rows comes from, and the fill that is reading.
  let at = null, busy = null
  const tableNode = () => state.data?.tables.find(x => x.name === key)?.node

  async function fetchPage(signal, cursor, opts = {}) {
    const q = { table: key, limit: PAGE, sort: t.sort || undefined, desc: t.desc, filter: t.filter || undefined, position: cursor ?? undefined, continuation: Boolean(cursor), ...opts }
    return tableRows(q, signal, at)
  }
  /** Load rows until `want` more rows arrive or the table ends; filters may scan many blocks. */
  async function fill(signal, want, start) {
    const turn = busy = {}
    let got = 0, cursor = start
    try {
      while (true) {
        const page = await fetchPage(signal, cursor)
        // A page of an earlier fill must not land among the rows of a newer one.
        signal.throwIfAborted()
        if (!t.schema.length) t.schema = annotate(page.schema)
        first ??= page.block
        total = page.total; blocks = page.blocks; scanned = page.through ?? scanned
        t.rows = t.rows.concat(page.rows)
        got += page.rows.length
        next = page.next
        cursor = next
        t.more = Boolean(next) && t.rows.length < CAP
        status()
        if (!next || got >= want || t.rows.length >= CAP) break
        if (!page.rows.length && !t.filter) break
      }
    } finally { if (busy === turn) busy = null }
    view.set({ ...t })
    status()
  }
  function annotate(schema) {
    // The server names a loop as the producer of all it returns; its body says which operation makes each column.
    const flat = expand(state.data), made = flat?.tables.find(x => x.name === key)
    const ops = new Map((flat?.nodes || []).map(n => [n.id, n.name])), row = made?.row.node
    return schema.map(c => {
      const node = made?.producers?.[c.name]?.node ?? (made?.loop ? row : c.node)
      return { ...c, op: node && node !== row ? ops.get(node) : null }
    })
  }
  const reload = sc.latest(async ({ signal, active }, opts = {}) => {
    if (!state.data) return mount(stage, loading('Connecting…'))
    loadMore.abort()
    const { branch, commit, head } = state.data
    at = followed ? { branch, commit: followed, head: followed } : { branch, commit, head }
    const want = Math.max(PAGE, opts.keepRows ? t.rows.length : 0)
    t = { ...t, rows: [], schema: opts.keepSchema ? t.schema : [] }
    next = null; first = null
    // Collection withdrew this table: say so, without a read that must fail.
    const gone = state.data?.tables.find(x => x.name === key)?.evicted
    if (gone && !gone.column) return mount(stage, evictedPanel(key, gone))
    if (!stage.contains(view.el)) mount(stage, loading('Reading ' + tableName(key) + '…'))
    try {
      if (opts.jump != null) {
        const page = await fetchPage(signal, opts.jump, { jump: true, position: opts.jump })
        if (!active()) return
        t.schema = t.schema.length ? t.schema : annotate(page.schema)
        t.rows = page.rows; next = page.next; total = page.total; blocks = page.blocks
        first = page.block
        t.more = Boolean(next)
        view.set({ ...t })
      } else await fill(signal, t.filter ? 50 : want, null)
      if (!active()) return
      if (!stage.contains(view.el)) mount(stage, view.el)
      if (!t.rows.length) mount(stage, empty(t.filter ? 'No rows match' : 'This table is empty',
        t.filter ? 'The filter scanned every block at this commit.' : 'Run its target to produce rows.'))
    } catch (e) {
      if (isAbort(e)) return status('Cancelled')
      if (!active()) return
      const evicted = readEviction(key, e)
      mount(stage, evicted ? evictedPanel(key, evicted) : failure(e, () => reload()))
    }
  })
  const loadMore = sc.latest(async ({ signal }) => {
    try { await fill(signal, PAGE, next) } catch (e) { if (!isAbort(e)) status(e.message) }
  })
  function more() {
    if (busy || !next) return
    loadMore()
  }
  function sortBy(name) {
    if (total > SORT_LIMIT) return status(`Sorting is disabled above ${count(SORT_LIMIT)} rows. Filter first or use SQL.`)
    if (t.sort === name && t.desc) Object.assign(t, { sort: null, desc: false })
    else Object.assign(t, { sort: name, desc: t.sort === name })
    reload({ keepSchema: true })
  }
  function status(message) {
    const filtering = busy && t.filter
    mount(foot,
      busy && h('div.spinner.small'),
      h('span', message || (filtering ? `Scanning block ${count(scanned)} of ${count(blocks)}, ${count(t.rows.length)} matches`
        : t.filter ? `${count(t.rows.length)} matching rows${next ? ' so far, scroll for more' : ''}`
        : `${count(t.rows.length)} of ${count(total)} rows loaded, ${count(t.schema.length)} columns`)),
      busy && h('button.btn.danger', { onClick: () => { reload.abort(); loadMore.abort() } }, icon('stop'), 'Cancel'),
      h('span.grow'),
      t.sort && h('span.faint', `sorted by ${t.sort} ${t.desc ? '↓' : '↑'}`),
      blocks > 1 && h('span.faint', `${count(blocks)} blocks`),
      at && h('span.faint', 'snapshot ', h('code', short(at.commit === state.data?.commit && state.data.git_sha || at.commit))))
  }

  const setFilter = text => { t.filter = text; tab.onFilter(text) }
  filter.addEventListener('keydown', e => {
    if (e.key === 'Enter') { setFilter(filter.value.trim()); reload({ keepSchema: true }) }
    if (e.key === 'Escape' && filter.value) { filter.value = ''; setFilter(''); reload({ keepSchema: true }) }
  })
  jump.addEventListener('keydown', e => {
    if (e.key !== 'Enter') return
    const n = Number(jump.value)
    if (!Number.isSafeInteger(n) || n < 0) return status('Enter a row position (_pos) of 0 or more')
    setFilter(''); t.sort = null; filter.value = ''
    reload({ keepSchema: true, jump: n })
  })
  function columnsMenu(anchor) {
    menu(anchor, t.schema.map(c => ({
      label: c.name, check: !t.hidden.has(c.name),
      run: () => { t.hidden.has(c.name) ? t.hidden.delete(c.name) : t.hidden.add(c.name); view.set({ ...t, hidden: new Set(t.hidden) }) },
      keep: true,
    })))
  }
  function exportMenu(anchor) {
    const visible = t.schema.filter(c => !t.hidden.has(c.name)).map(c => c.name)
    menu(anchor, [
      { label: `CSV (${count(t.rows.length)} loaded rows)`, run: () => download(`${tableName(key)}.csv`, 'text/csv', csv(visible, t.rows)) },
      { label: `JSON Lines (${count(t.rows.length)} loaded rows)`, run: () => download(`${tableName(key)}.jsonl`, 'application/x-ndjson', jsonLines(visible, t.rows)) },
      '-', ...tab.exports,
    ])
  }

  /** Min, max and nulls per column over the first block, read from stored statistics. */
  async function statistics() {
    const out = h('div', loading('Reading block statistics…'))
    dialog('Block statistics: ' + tableName(key), out)
    try {
      if (first == null) throw Error('Load rows before reading block statistics')
      const r = await tableRows({ table: key, block: first, statistics: t.schema.map(({ op, ...c }) => c) }, undefined, at)
      const stats = r.columns || {}
      mount(out, h('p.muted', `Blocks ${count(r.scope[0] + 1)}-${count(r.scope[1])}, ${count(r.rows)} rows before filtering`),
        h('table.plain#columns', h('thead', h('tr', ['Column', 'Type', 'Min', 'Max', 'Nulls'].map(x => h('th', x)))),
          h('tbody', t.schema.map(c => { const v = stats[c.name]
            return h('tr', h('td', c.name), h('td', h('code', c.type)), h('td.num', { title: text(v?.min ?? '') }, text(v?.min ?? '-')), h('td.num', { title: text(v?.max ?? '') }, text(v?.max ?? '-')), h('td.num', count(v?.null_count))) }))))
    } catch (e) { mount(out, h('p.err', e.message)) }
  }

  tab.onScreen(screen({ view, table: () => t, facts: () => ({ total, busy: Boolean(busy) || !at }),
    async show(patch, jump) {
      filter.value = patch.filter
      setFilter(patch.filter)
      Object.assign(t, patch)
      await reload({ keepSchema: true, jump })
      return t.rows
    },
    open: (row, column, { trace }) => select({ table: key, node: tableNode(), column, row, open: true, trace }) }))
  // Picking a version counts also when the page had it loaded: following may have moved these rows on.
  const picked = () => JSON.stringify([state.branch, state.commit, state.data?.commit])
  let loaded = picked()
  sc.on(['data'], () => {
    if (picked() === loaded) return
    loaded = picked()
    // The page moved: it shows that version, and following goes on from there.
    followed = null
    if (state.data?.commit !== at?.commit) reload()
  })
  reload()
  return sc.dispose
}
