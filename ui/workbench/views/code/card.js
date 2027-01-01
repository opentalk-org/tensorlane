// The hover card of a table binding, after the editor extension's hover:
// what the mark means for the shown revision, then the facts (rows, columns,
// shape, operation), the columns with their own marks, a sample of stored
// rows and the actions. Everything comes from the loaded program (editor
// graph + system tables) and its plan or run; nothing is derived here.
import { h, icon, mount } from '../../lib/h.js'
import { tableSymbol } from '../../lib/symbols.js'
import { state, select, go } from '../../lib/store.js'
import { facets, openPlace } from '../../lib/entity.js'
import { tableRows } from '../../host.js'
import { tableName } from '../../lib/format.js'
import { cell } from '../../grid/cells.js'
import { LABEL, describeCard, causes } from '../../modes.js'
import { runActions } from './actions.js'
import { opLabel } from '../../graph/model.js'
import { expand } from '../../graph/loops.js'
import { targets } from '../../shell/runtarget.js'

const SAMPLE = 3

/** Where the card's facts are read: the commit, or the planned checkout. */
function ref(data) {
  if (data.mode === 'history') return `${data.branch}@${String(data.commit).slice(0, 8)}`
  if (data.mode === 'live') return `run on ${data.branch}`
  return data.checkout ? `checkout of ${data.branch}` : `${String(data.commit).slice(0, 8)} planned on ${data.branch}`
}

async function sample(table, signal) {
  const page = await tableRows({ table, limit: SAMPLE }, signal)
  const columns = page.schema.filter(c => !c.name.startsWith('_')).slice(0, 6)
  return h('div.hc-sample',
    h('table', h('thead', h('tr', columns.map(c => h('th', c.name)))),
      h('tbody', page.rows.slice(0, SAMPLE).map(r => h('tr', columns.map(c => h('td', cell(r[c.name], c.type))))))))
}

/**
 * The card of `card` (a graph model table card), optionally focused on one
 * column. `shape` is the compiler's invocation summary (e.g. "1 → N, per row").
 * `close` hides the hover before an action navigates.
 */
export function tableCard(card, { column, shape, close, signal }) {
  const data = state.data
  const nodes = new Map(expand(data).nodes.map(n => [n.id, n])), { table } = card
  const status = card.status
  const op = card.rowNode
  const { tlane, impl, rows: opens } = facets({ card, column }, data)
  const openAt = at => () => { close(); openPlace(at) }
  // The table is readable when its rows are stored, even if a column would be recomputed.
  const stored = !opens.disabled && table.rows != null
  const rows = card.rows ?? table.rows
  // Another name that the table is stored by: what a loop returns is unpacked into that.
  const alias = table.exports?.length ? tableName(opens.key) : card.title
  const pick = () => select({ table: card.key, node: card.row.node })

  const columns = card.columns.map(c => {
    const producer = nodes.get(c.producer)
    const own = c.producer !== card.row.node
    return h('div.hc-col', { class: c.name === column ? 'focus' : '' },
      h('i.dot.' + ((own ? producer?.status : op?.status) || 'idle'), { title: LABEL[own ? producer?.status : op?.status] || '' }),
      h('span.hc-name', c.name), h('span.hc-type', c.type || ''),
      // Every row fills the four grid cells, so an absent op keeps columns aligned.
      h('span.hc-op', producer && columnSource(producer, close)))
  })
  // Explain: what upstream makes this table recompute, with each cause's operation.
  const why = causes([op, ...card.columns.map(c => nodes.get(c.producer))], nodes)
  const explain = h('div.hc-explain', { hidden: true },
    h('div.hc-explain-title', why.length === 1 ? 'Cause' : `${why.length} causes`),
    why.map(({ node, reasons, depth }) => h('div.hc-cause',
      h('i.dot.' + (node.status || 'idle')), opLink(node, h('code', node.name), close),
      h('span', reasons.join(', ')),
      h('span.faint', depth === 0 ? 'this table' : `${depth} ${depth === 1 ? 'step' : 'steps'} upstream`))))
  const el = h('div.hc',
    h('div.hc-head', tableSymbol(card.kind), h('strong', card.title), alias !== card.title && h('span.faint', alias), column && h('span.hc-field', '.' + column),
      h('span.grow'), h('span.hc-ref', ref(data))),
    h('div.hc-actions',
      stored && h('button.lens-link', { onClick: () => { close(); go.data(opens.key) } }, icon('table'), 'Rows'),
      stored && h('button.lens-link', { onClick: () => { close(); go.sql(`SELECT * FROM "${opens.key}" LIMIT 100`) } }, icon('sql'), 'Query'),
      h('button.lens-link', { onClick: () => { close(); pick(); go.lineage() } }, icon('graph'), 'Lineage'),
      impl && h('button.lens-link', { title: impl.label, onClick: openAt(impl) }, icon('code'), 'Impl'),
      why.length > 0 && h('button.lens-link', { onClick: e => { explain.hidden = !explain.hidden; e.currentTarget.classList.toggle('on') } }, icon('info'), 'Explain'),
      h('span.grow'),
      // A loop runs whole, so its actions are the loop's.
      card.kind !== 'input' && targets(data).tables.includes(opens.key) && runActions(card, (table.loops ?? op?.loops)?.[0].node ?? op)),
    h('div.hc-state.' + (status || 'idle'),
      h('i.dot.' + (status || 'idle')), h('span', describeCard(card, nodes))),
    explain,
    h('div.hc-facts',
      rows != null && h('span', `${Intl.NumberFormat().format(rows)} ${rows === 1 ? 'row' : 'rows'}`),
      h('span', `${card.columns.length} columns`),
      shape && h('span', shape),
      op?.name && card.kind !== 'input' && h('span', 'op ', opLink(op, h('code', op.name), close)),
      tlane && h('button.hc-link.faint', { title: `Open ${tlane.label}`, onClick: openAt(tlane) }, tlane.label)),
    h('div.hc-cols', columns))
  if (stored) sample(opens.key, signal).then(rows => {
    if (!signal.aborted) el.querySelector('.hc-cols').after(rows)
  }, () => {})
  return el
}

/** Replace `host`'s content with `el`; kept for symmetry with mount callers. */
export const show = (host, el) => mount(host, el)

/**
 * What produces a column and where: a function at its definition; SQL, input
 * rows, a union or a loop at its place in the .tlane source.
 */
function columnSource(node, close) {
  const at = node.source ?? (node.path && node.line != null ? { file: node.path, line: node.line + 1 } : null)
  return opLink({ source: at }, [h('code', opLabel(node)), at && h('span.faint', ` ${at.file}:${at.line}`)], close)
}

/**
 * An operation's name that opens its definition. Where an op is defined comes
 * with the program (`tensorlane/operation`), so the click costs no request.
 */
function opLink(node, label, close) {
  const at = node?.source
  if (!at?.file) return label
  return h('button.hc-link', { title: `Open ${at.file}:${at.line}`, onClick: () => { close?.(); go.source(at.file, at.line - 1) } }, label)
}
