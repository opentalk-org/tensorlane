// The data half of Changes: every operation that moved, with the exact columns
// it computes and the exact inputs that made it run, and every table that
// changed, with what computes it. Details show one of them with
// links to the code behind it.
import { h, icon } from '../../lib/h.js'
import { count, compact, bytes, short } from '../../lib/format.js'
import { fileIcon } from '../../lib/fileicons.js'
import { facets } from '../../lib/entity.js'
import { go } from '../../lib/store.js'
import { symbol, tableSymbol } from '../../lib/symbols.js'
import { kindOf } from '../../graph/model.js'
import { moved, isListed, isReused, isWorked, urgent, begins, downstream, inOrder, routes } from './impact.js'

const seconds = s => s == null ? '-' : s < 1 ? `${Math.round(s * 1000)} ms` : `${s.toFixed(1)} s`
function delta(a, b) {
  if (a == null || b == null || a === b) return null
  return h('span.' + (b > a ? 'd-add' : 'd-del'), (b > a ? '+' : '−') + count(Math.abs(b - a)))
}
const KIND = { Sql: 'SQL', Input: 'Input data' }
/** The files of this comparison that hold the operation's own code. */
const edits = (op, ctx) => ctx.files.filter(f => f.ops?.includes(op.id) || op.sites.new.some(s => s.path === f.path))
const writesOf = (op, ctx) => ctx.tables.filter(t => t.producers.includes(op.id))
/** Operations that read `t`, other than those that fill it. */
const readersOf = (t, ctx) => ctx.ops.filter(op => !op.removed && !t.producers.includes(op.id) && (op.node.inputs || []).some(e => t.producers.includes(e.id)))
/** A value written inside a call is an input without a table of its own; its place is the call's. */
const isConstant = op => op.node.kind === 'Input' && !op.node.tables?.length
const fnName = op => op.node.kind === 'Compute' ? op.name : isConstant(op) ? 'Constant' : KIND[op.node.kind] || op.node.kind
/** An operation named on its own, away from its outputs: SQL by the table it writes. */
const refName = op => op.node.kind === 'Loop' ? 'Loop' : isConstant(op) ? 'Constant' : op.name
const kindIcon = op => symbol(kindOf(op.node), op.node)
const tableIcon = (t, ops) => tableSymbol(kindOf(ops.find(op => op.id === t.table.row.node)?.node))
const stateOf = item => item.live?.status ?? (item.status === 'same' ? 'changed' : item.status)

/** A heading's count by status: "(17 recompute, 1 failed)". */
function tally(items, ...more) {
  const counts = new Map()
  for (const item of items) counts.set(stateOf(item), (counts.get(stateOf(item)) || 0) + 1)
  const parts = [...counts].map(([s, n]) => `${count(n)} ${s === 'recomputes' ? 'recompute' : s}`)
  return items.length > 0 && h('span.chg-count', `(${[...parts, ...more].join(', ')})`)
}

/** Changed tables in the order the change reaches them. */
function reached(ops, tables) {
  const at = t => { const i = ops.findIndex(op => t.producers.includes(op.id)); return i < 0 ? ops.length : i }
  return tables.filter(t => t.changed).map(t => ({ t, i: at(t) })).sort((a, b) => a.i - b.i).map(x => x.t)
}

const DOT = { running: 'running', failed: 'failed', done: 'done', waiting: 'waiting' }
/** What an active run is doing with `op`, as a dot. */
const liveDot = op => op.live && DOT[op.live.status] && h('i.dot.' + DOT[op.live.status], { title: op.live.status })

/** The heading of what a plan computes, or of what its run is doing. */
const worksOn = ops => ops.some(op => op.active && op.live) ? 'Live operations' : 'Will compute'

/** Left list: operations that moved, then tables that changed, each heading counted by status. A Run Plan has all it computes, and no heading without an entry. */
export function dataList({ ops, tables, target }, { selected, pick }) {
  const group = (title, kind, items, idOf, nameOf, glyph, more) => (items.length > 0 || !target) && [h('div.chg-sec', title, tally(items)),
      items.length ? items.map(item => h('div.group.chg-item', { role: 'treeitem', title: `${nameOf(item)}: ${stateOf(item)}`,
        'aria-selected': String(selected?.kind === kind && selected.id === idOf(item)), onClick: () => pick({ kind, id: idOf(item) }) },
      glyph(item), h('span.name', nameOf(item)), h('span.grow'), more?.(item))) : h('div.chg-none', 'None changed')]
  const flow = target ? downstream(ops.filter(isWorked), ops) : inOrder(ops.filter(moved), ops)
  const shown = target ? urgent(flow) : flow.filter(isListed)
  return [(shown.length > 0 || !flow.length) && group(target ? worksOn(ops) : 'Operations', 'op', shown, op => op.id, op => op.name, kindIcon, liveDot),
    group(target ? 'Affected tables' : 'Tables', 'table', reached(flow, tables), t => t.name, t => t.title, t => tableIcon(t, ops), t => delta(...t.rows))]
}

/** `[table, column names]` that `op` computes; no names when it makes only the rows. */
const computes = (op, ctx) => writesOf(op, ctx).map(t => [t, t.table.schema.map(f => f.name).filter(name => producerOf(t, name) === op.id)])
const producerOf = (t, column) => (t.table.producers?.[column] || t.table.row).node

/** What `op` reads from operations that `keep`: `[table or operation, column names]`. */
function inputsOf(op, ctx, keep) {
  const found = new Map()
  for (const e of op.node.inputs || []) {
    const from = ctx.ops.find(o => o.id === e.id)
    if (!from || from === op || !keep(from)) continue
    const same = p => p.node === e.id && (p.port ?? '') === (e.port ?? '')
    let at = null, column = null
    for (const t of writesOf(from, ctx)) {
      const name = e.ordinal != null && t.table.schema.map(f => f.name).find(name => {
        const p = t.table.producers?.[name]
        return p && same(p) && p.column === e.ordinal
      })
      if (name) { at = t; column = name; break }
      if (!at && same(t.table.row)) at = t
    }
    const key = at || writesOf(from, ctx)[0] || from
    if (!found.has(key)) found.set(key, new Set())
    if (column) found.get(key).add(column)
  }
  return [...found].map(([item, columns]) => [item, [...columns]])
}

/** A table absent from A: new as a whole, so its columns are not marked one by one. */
const isNew = t => t.columns.length > 0 && t.columns.every(c => c.status === 'added')
/** A column's name, coloured when the schema of a table on both sides changed. */
function columnName(t, name) {
  const s = isNew(t) ? 'same' : t.columns.find(c => c.name === name)?.status
  return h('span.chg-col', { class: s && s !== 'same' ? s : '', title: s && s !== 'same' ? s : name }, name)
}
const SHOWN = 3, FAULTS = 20   // columns of a table on one line, and failures of an operation
/** Parts with commas between; a comma stays on the line of what it follows. */
const listed = parts => parts.flatMap((x, i) => i < parts.length - 1 ? [h('span.chg-nb', x, h('span.faint', ',')), ' '] : [x])
const inline = (name, title, open) => h('button.chg-link', { title, onClick: e => { e.stopPropagation(); open() } }, name)
/** Tables on one line, each with the columns meant; every column goes without saying. */
const lines = (list, ctx) => listed(list.map(([item, columns]) => {
  if (!item.table) return inline(refName(item), item.status, () => ctx.pick({ kind: 'op', id: item.id }))
  const all = columns.length === item.table.schema.length, more = columns.length - SHOWN
  return h('span.chg-item-of', inline(item.title, columns.join(', '), () => ctx.pick({ kind: 'table', id: item.name })),
    !all && columns.length > 0 && h('span.chg-colset', { title: columns.join(', ') }, '(', listed(columns.slice(0, SHOWN).map(c => columnName(item, c))), more > 0 && `, +${more}`, ')'))
}))

/** Why `op` moved: where a change begins stands out; what follows names the exact inputs. */
function because(op, ctx) {
  const inputs = op.reasons.includes('an input changed') ? inputsOf(op, ctx, moved) : []
  const files = op.edited ? edits(op, ctx) : [], file = files[0]
  const own = op.edited && h('span.chg-root', file ? 'code changed' : 'own code differs from last run')
  const at = file && h('span.chg-item-of', inline(file.path, 'Open the diff', () => ctx.openFile(file.path, op.sites.new.find(s => s.path === file.path)?.line)))
  const all = [own, at, inputs.length && lines(inputs, ctx)].filter(Boolean)
  if (!all.length && !op.reasons.length) return null
  return all.length ? listed(all) : begins(op) ? h('span.chg-root', op.reasons.join(', ')) : op.reasons.join(', ')
}
/** Why `op` moved, in every view. What is gone, or has no stored result to compare with, may come without a reason. */
const reasonOf = (op, ctx) => because(op, ctx) ?? (op.removed ? 'operation removed' : op.status === 'first run' ? 'no stored result yet' : null)
/** What `op` reads; a value written inside its call is part of its code. */
const readsOf = (op, ctx) => inputsOf(op, ctx, from => !isConstant(from))
function reads(op, ctx) {
  const inputs = readsOf(op, ctx)
  return inputs.length > 0 && lines(inputs, ctx)
}
/** Where `op` is defined: its function, else its place in the pipeline. */
function definedAt(op, ctx) {
  const at = op.sites.new.at(-1)
  return at && inline(`${at.path}:${at.line}`, 'Open the code', () => ctx.openFile(at.path, at.line))
}

/** A table of rows that open their details. `columns` are `[label, cell, class]`; one with nothing to say is left out. */
function grid(kind, items, idOf, columns, ctx) {
  const cells = items.map(item => columns.map(([, cell]) => cell(item)))
  const kept = columns.map(([label, , cls], i) => ({ label, cls, i })).filter(c => cells.some(row => row[c.i] != null && row[c.i] !== false && row[c.i] !== ''))
  return h('table.chg-table', h('thead', h('tr', kept.map(c => h('th.' + c.cls, c.label)))),
    h('tbody', items.map((item, n) => h('tr', { dataset: { [kind]: idOf(item) }, 'aria-selected': String(ctx.selected?.kind === kind && ctx.selected.id === idOf(item)), onClick: () => ctx.pick({ kind, id: idOf(item) }) },
      kept.map(c => h('td.' + c.cls, cells[n][c.i]))))))
}

/** The functions behind a table. */
const computedBy = (t, ctx) => listed(t.producers.map(id => ctx.ops.find(o => o.id === id)).filter(Boolean)
  .map(op => inline(fnName(op), op.status, () => ctx.pick({ kind: 'op', id: op.id }))))
const named = (glyph, state, name) => h('button.chg-fn', { title: state }, glyph, h('span', name))
const statusText = s => h('span', { class: s === 'failed' ? 'd-del' : '' }, s)
/** Which of a table's columns are computed again. */
function recomputed(t, ctx) {
  const names = t.table.schema.map(f => f.name), again = names.filter(name => ctx.ops.some(op => op.id === producerOf(t, name) && moved(op)))
  if (!again.length) return null
  return again.length === names.length ? 'all' : [columnsOf(t, again), h('span.chg-colset', ` (${again.length} of ${names.length})`)]
}

/** The first of a table's columns, by name. */
const columnsOf = (t, names) => [listed(names.slice(0, SHOWN).map(name => columnName(t, name))), names.length > SHOWN && h('span.chg-colset', `, +${names.length - SHOWN}`)]
/** Rows in B; a table without any says why. */
function rowsAfter(t, ctx) {
  if (t.rows[1] != null) return count(t.rows[1])
  if (t.status === 'removed') return null
  const op = ctx.ops.find(op => op.id === t.table.row.node)
  if (op?.status === 'failed' || op?.node.status === 'failed') return h('span.d-del', 'failed')
  return h('span.faint', op?.node.status === 'evicted' ? 'evicted' : 'not stored')
}

/** Everything that moved: where the change begins, what follows it in pipeline order, then the tables it reaches. */
export function overview(ctx) {
  const flow = inOrder(ctx.ops.filter(moved), ctx.ops), ops = flow.filter(isListed), tables = reached(flow, ctx.tables)
  if (!flow.length && !tables.length) return h('div.chg-list', h('h3', 'Same results'), h('div.faint', 'Nothing here changes what the pipeline computes.'))
  // One status for all is already in the heading.
  const mixed = items => new Set(items.map(stateOf)).size > 1
  const own = ops.filter(op => op.edited).length
  const minutes = ctx.plan?.seconds
  // With nothing to compare to, a row also says what the thing is: what it reads and where its code is.
  const freshOps = ops.every(op => op.fresh), freshTables = tables.every(isNew)
  return h('div.chg-list',
    ops.length > 0 && h('section', h('h3', 'Operations', tally(ops, ...(own && own < ops.length ? [`${count(own)} from ${own === 1 ? 'its' : 'their'} own code`] : []), ...(minutes ? [`about ${minutes < 90 ? seconds(minutes) : `${Math.round(minutes / 60)} min`} of work`] : []))), grid('op', ops, op => op.id, [
      ['Operation', op => named(kindIcon(op), op.status, fnName(op)), 'c-name'], ['Status', op => mixed(ops) && statusText(op.status), 'c-status'],
      freshOps && ['Reads', op => reads(op, ctx), 'c-reads'], ['Computes', op => lines(computes(op, ctx), ctx), 'c-what'],
      ['Reason', op => reasonOf(op, ctx), freshOps ? 'c-reason' : 'c-rest'], freshOps && ['Code', op => definedAt(op, ctx), 'c-code'],
      ['Rows out', op => op.run ? compact(op.run.rows_out) : null, 'num'], ['Time before', op => op.ran ? seconds(op.ran.worker_s) : null, 'num'], ['Time', op => op.run ? seconds(op.run.worker_s) : null, 'num']].filter(Boolean), ctx)),
    tables.length > 0 && h('section', h('h3', 'Tables', tally(tables)), grid('table', tables, t => t.name, [
      ['Table', t => named(tableIcon(t, ctx.ops), stateOf(t), t.title), 'c-name'], ['Status', t => mixed(tables) && statusText(stateOf(t)), 'c-status'],
      freshTables ? ['Columns', t => columnsOf(t, t.table.schema.map(f => f.name)), 'c-what'] : ['Columns recomputed', t => recomputed(t, ctx), 'c-what'], ['Computed by', t => computedBy(t, ctx), 'c-rest'],
      ...(ctx.local ? [] : [['Rows before', t => t.rows[0] == null ? null : count(t.rows[0]), 'num'], [freshTables ? 'Rows' : 'Rows after', t => rowsAfter(t, ctx), 'num'], ['Change', t => delta(...t.rows), 'num'],
        ['Size', t => t.bytes[1] == null ? null : bytes(t.bytes[1]), 'num']])], ctx)),
    ctx.list.data?.truncated && h('p.faint', { title: 'tl diff stops after 2048 changed operations, outputs and metrics' }, 'More changed than one comparison reads: some counts are partial.'))
}

/** The state of a planned operation: the active run's word, else the plan's. */
const planStatus = op => op.live ? h('span.plan-state.' + (op.live.status ?? 'none'), liveMark(op), op.live.status === 'reuse' ? 'reused' : op.live.status) : op.status
const liveMark = ({ live: { status } }) => status === 'running' ? h('i.dot.running') : status === 'failed' ? icon('x') : status === 'done' ? icon('check') : status === 'waiting' && h('span', '…')

/** What running the target computes, the tables it reaches, and what it reuses. `ctx.cachedOpen` shows the reused operations too. */
export function planOverview(ctx) {
  const flow = downstream(ctx.ops.filter(isWorked), ctx.ops), ops = urgent(flow), cached = downstream(ctx.ops.filter(isReused), ctx.ops), tables = reached(flow, ctx.tables)
  const operation = ['Operation', op => named(kindIcon(op), op.status, fnName(op)), 'c-name'], what = ['Computes', op => lines(computes(op, ctx), ctx), 'c-what']
  return h('div.chg-list',
    ops.length > 0 ? h('section', h('h3', worksOn(ops), tally(ops)), grid('op', ops, op => op.id, [
      operation, ['Status', planStatus, 'c-status'], what, ['Reason', op => reasonOf(op, ctx), 'c-rest'],
      ['Volume', op => op.volume && op.live?.rows == null && h('span.plan-volume', op.volume), 'c-volume'], ['Calls', op => op.live?.calls != null && count(op.live.calls), 'num'], ['Rows', op => op.live?.rows != null && count(op.live.rows), 'num']], ctx))
      : h('div.plan-same', icon('check'), h('strong', ctx.summary.stages.length ? `${count(ctx.summary.stages.length)} stages to compute inside operations that are otherwise cached`
        : cached.length ? `${cached.length === 1 ? '1 operation is' : `All ${count(cached.length)} operations are`} cached - nothing will recompute` : 'Nothing to compute')),
    tables.length > 0 && h('section', h('h3', 'Tables', tally(tables)), grid('table', tables, t => t.name, [
      ['Table', t => named(tableIcon(t, ctx.ops), stateOf(t), t.title), 'c-name'], ['Columns recomputed', t => recomputed(t, ctx), 'c-what'], ['Computed by', t => computedBy(t, ctx), 'c-rest'],
      ['Rows now', t => t.rows[0] == null ? null : count(t.rows[0]), 'num']], ctx)),
    cached.length > 0 && h('section.plan-cached', h('h3', h('button.plan-fold', { 'aria-expanded': String(ctx.cachedOpen), onClick: ctx.toggleCached }, icon(ctx.cachedOpen ? 'down' : 'chevron', 'small'), 'Cached', h('span.chg-count', `(${count(cached.length)})`))),
      ctx.cachedOpen && grid('op', cached, op => op.id, [operation, what, ['Reads', op => reads(op, ctx), 'c-rest']], ctx)))
}

/** An operation or a table named in the details: its icon and name, opening its own details. */
const opRef = (op, ctx) => h('button.chg-ref', { title: op.status, onClick: () => ctx.pick({ kind: 'op', id: op.id }) }, kindIcon(op), refName(op))
const tableRef = (t, ctx) => h('button.chg-ref', { title: stateOf(t), onClick: () => ctx.pick({ kind: 'table', id: t.name }) }, tableIcon(t, ctx.ops), t.title)
const refs = (ops, ctx) => h('div.chg-refs', ops.map(op => opRef(op, ctx)))

/** Where the code is, one line per file: changed ones open their diff, others the source. */
function code(ops, ctx) {
  const places = new Map()
  for (const op of ops) {
    for (const s of op.removed ? op.sites.old : op.sites.new) if (!places.has(s.path)) places.set(s.path, s.line)
    // Files the operation's hash reaches without being written there (tensorlane/fileRoles).
    for (const f of ctx.files) if (f.ops?.includes(op.id) && !places.has(f.path)) places.set(f.path, null)
  }
  return places.size > 0 && part('Code', [...places].map(([path, line]) => {
    const file = ctx.files.find(f => f.path === path)
    return h('button.chg-code', { title: file ? 'Open the diff' : 'Open the file', onClick: () => ctx.openFile(path, line) },
      fileIcon(path), h('span.name', path), line != null && h('span.faint', `:${line}`), file ? h('span.chg-st.' + file.status, file.status) : icon('chevron', 'small'))
  }))
}
const part = (title, ...body) => h('section.chg-part', h('div.chg-ptitle', title), body)
const facts = list => { const known = list.filter(Boolean); return known.length > 0 && h('dl.chg-facts', known.map(([k, v]) => [h('dt', k), h('dd', v)])) }
/** Two columns: a name, and what of it. */
const pairs = rows => h('div.chg-pairs', rows.flatMap(([name, what]) => [h('div', name), h('div', what)]))
/** Tables one per line, each with the columns meant; every column goes without saying. */
const itemized = (list, ctx) => pairs(list.map(([item, columns]) => item.table
  ? [tableRef(item, ctx), columns.length > 0 && columns.length < item.table.schema.length && listed(columns.map(c => columnName(item, c)))] : [opRef(item, ctx), null]))
/** The constants a call or its class was given. Without any, `constructor` is the one every object inherits, so only a list counts. */
const constants = (title, list) => Array.isArray(list) && list.length > 0 && part(title, pairs(list.map(a => [h('span.faint', a.name), h('code', a.value)])))

/** How the change got here: the shortest way from each place it began, each to its own `end()`. */
function route(op, ctx, end) {
  const ways = routes(op, ctx.ops)
  return ways.length > 0 && part('Change started at', ways.slice(0, 3).map(way => h('div.chg-refs', way.map(step => h('span.chg-step', opRef(step, ctx), h('span.faint', '→'))), end())), ways.length > 3 && h('p.faint', `and ${count(ways.length - 3)} more`))
}
/** Why a moved operation moved, in the words of its row. */
function reason(op, ctx) {
  const why = moved(op) && reasonOf(op, ctx)
  return why && part('Reason', h('p.chg-route', why), op.edited && !edits(op, ctx).length && h('p.chg-route.faint', 'No changed file contains its code.'))
}

/** What failed in one operation of the run, as far as its owner has told. */
function failuresOf(op) {
  const rows = (op.failures ?? []).flatMap(f => f.rows.map(([id, message]) => ({ ...f, id, message })))
  return rows.length > 0 && h('div.plan-faults', rows.slice(0, FAULTS).map(f => h('p', h('span.d-del', f.message),
    h('span.faint', [f.id && `row ${short(f.id)}`, f.worker, f.attempts != null && `${f.attempts} ${f.attempts === 1 ? 'try' : 'tries'}`].filter(Boolean).join(', ')))),
  rows.length > FAULTS && h('p.faint', `and ${count(rows.length - FAULTS)} more`))
}

/** The buttons of a detail, if it has any. */
const actions = (...buttons) => buttons.some(Boolean) && h('div.chg-actions', buttons)
/** Leaves Changes for Lineage, which shows the opened version: what that one does not have has no button. */
function lineageButton(entity) {
  const at = facets(entity).lineage
  return at && h('button.btn.outline.small', { onClick: () => go.lineage(at.sel) }, icon('graph'), 'Show in Lineage')
}

export function opDetail(op, ctx) {
  const r = op.run, inputs = readsOf(op, ctx), outputs = computes(op, ctx)
  const readers = ctx.ops.filter(x => !x.removed && x !== op && (x.node.inputs || []).some(e => e.id === op.id))   // what it makes may be a temporary table, which has no entry
  return h('div.chg-detail',
    h('div.chg-dhead', kindIcon(op), h('strong', fnName(op))), h('p.chg-out', op.node.kind === 'Compute' ? op.node.invocation : op.name),
    !moved(op) && (!op.live || op.live.status === 'reuse') && h('p.chg-out', !ctx.summary ? 'Not affected' : op.inPlan ? 'Cached, so its stored result is reused' : 'Not part of this plan'), reason(op, ctx), !begins(op) && moved(op) && route(op, ctx, () => h('span.chg-ref', kindIcon(op), refName(op))),
    inputs.length > 0 && part('Reads', itemized(inputs, ctx)),
    constants('Constructor', op.node.constructor), constants('Arguments', op.node.args),
    outputs.length > 0 && part('Computes', itemized(outputs, ctx)),
    readers.length > 0 && part('Read by', refs(readers, ctx)),
    code([op], ctx), actions(lineageButton({ node: op.id })),
    op.volume && part('Volume', h('p.chg-route.plan-volume', op.volume)),
    op.live && part(op.active ? 'Live run' : 'Last run', facts([['Status', planStatus(op)], op.live.calls != null && ['Calls', count(op.live.calls)], op.live.rows != null && ['Rows', count(op.live.rows)]]),
      failuresOf(op)),
    r && part('This run', facts([['Rows in', count(r.rows_in)], ['Rows out', count(r.rows_out)], r.rows_cached > 0 && ['Reused', count(r.rows_cached)],
      ['Calls', count(r.calls)], (r.failed || r.errors) && ['Failed', h('span.d-del', count(r.failed || r.errors))]])))
}

export function tableDetail(t, ctx) {
  const ops = t.producers.map(id => ctx.ops.find(o => o.id === id)).filter(Boolean)
  const blocks = t.blocks.changed + t.blocks.added + t.blocks.removed, readers = readersOf(t, ctx)
  // A table that came or went with its operation has no change to trace.
  const first = inOrder(ops.filter(moved), ctx.ops)[0], whole = isNew(t) ? 'new table' : t.status === 'removed' && 'table removed'
  const rowsAt = (rev, text) => h('button.btn.outline.small', { onClick: () => ctx.openRows(rev, t.name) }, icon('table'), text)
  const schema = isNew(t) ? [] : t.columns.filter(c => c.status !== 'same')
  return h('div.chg-detail',
    h('div.chg-dhead', tableIcon(t, ctx.ops), h('strong', t.title)),
    whole && part('Reason', h('p.chg-route', whole)),
    first && !(whole && (first.fresh || first.removed)) && (begins(first) ? part('Change started at', refs([first], ctx)) : route(first, ctx, () => opRef(first, ctx))),
    schema.length > 0 && part('Schema', pairs(schema.map(c => [columnName(t, c.name), c.status === 'retyped' ? `${c.from} → ${c.type}` : `${c.status}, ${c.type}`]))),
    part(`Columns (${t.table.schema.length})`, pairs(ops.map(op => [opRef(op, ctx), listed(t.table.schema.filter(f => producerOf(t, f.name) === op.id).map(f => columnName(t, f.name)))]))),
    facts(ctx.local ? [t.rows[0] != null && ['Rows now', count(t.rows[0])]] : [
      t.rows[0] != null && ['Rows before', count(t.rows[0])], t.rows[1] != null && ['Rows after', [count(t.rows[1]), ' ', delta(...t.rows)]],
      blocks > 0 && ['Blocks', `${count(t.blocks.changed)} changed, ${count(t.blocks.added)} added, ${count(t.blocks.removed)} removed`],
      t.bytes.some(v => v != null) && ['Stored', t.bytes.map(b => b == null ? 'none' : bytes(b)).join(' → ')]]),
    actions(t.rows[0] != null && ctx.a != null && rowsAt(ctx.a, ctx.local ? 'Open rows' : 'Rows before'), t.rows[1] != null && !ctx.local && rowsAt(ctx.b, 'Rows after'), lineageButton({ table: t.name })),
    readers.length > 0 && part('Read by', refs(readers, ctx)),
    code(ops, ctx))
}
