// Every stored table, largest first, under one total. A row opens to its
// versions in the same columns: a version's size is the data only it uses,
// and what several versions use is one line of its own, so sizes add up.
import { h, icon, mount } from '../../lib/h.js'
import { state, go } from '../../lib/store.js'
import { db, startRun } from '../../host.js'
import { ago, bytes, count, short, tableName, when } from '../../lib/format.js'
import { toast } from '../../shell/toast.js'
import { changeBranch, confirmInline, rowAction } from '../runs/branches.js'
import { openRun } from '../runs/commits.js'
import { confirmDelete } from './free.js'
import { until } from './rule.js'

/** A table by its name in the code of its runs, or else by its columns. */
export const label = t => t.name ? tableName(t.name) : t.columns.join(', ')

/** The one grid of this page: every list on it has these columns. */
export const grid = (head, rows) => h('table.sto-grid',
  h('colgroup', ['name', 'num', 'num', 'num', 'num', 'keep', 'when', 'acts'].map(c => h('col.sto-' + c))),
  h('thead', h('tr', head.map((text, i) => h('th', { class: i > 0 && i < 5 ? 'num' : i === 7 ? 'acts' : '' }, text)))),
  h('tbody', rows))

const num = (value, cls = '') => h('td.num', { class: cls }, value)
const freeable = n => num(n ? bytes(n) : '—', n ? 'sto-free' : 'faint')
const time = at => h('td', { title: when(at) }, ago(at))
const acts = (...buttons) => h('td.acts', { onClick: e => e.stopPropagation() }, buttons)

export function tablesView(ctx) {
  const box = h('div')
  const { tables, stored, free } = ctx.answer
  if (!tables.length && !stored) return h('div.sto-empty', 'Nothing stored yet')
  // Versions share their files, so an owner may know only what all of them take.
  if (!tables.length) return grid(['Data', 'Size', 'Can be freed', '', '', '', '', ''],
    h('tr.sto-row.whole', h('td.sto-first', 'All versions'), num(bytes(stored)), freeable(free?.bytes), num(''), num(''), h('td'), h('td'), h('td')))
  // Actor state, indexes and unused parts of files belong to no table.
  const other = ctx.answer.other_bytes > 0 && h('tr', h('td.sto-first.faint', 'Everything else'), num(bytes(ctx.answer.other_bytes)),
    freeable(0), num(''), num(''), h('td'), h('td'), h('td'))
  const total = h('tr.sto-total', h('td', 'Total'), num(bytes(stored)), freeable(free?.bytes),
    num(count(tables.reduce((n, t) => n + t.versions.length, 0))), num(''), h('td'), h('td'), h('td'))
  const paint = () => mount(box, grid(['Table', 'Size', 'Can be freed', 'Versions', 'Rows', 'Kept by', 'Last run', 'Actions'],
    [total, tables.map(t => {
      const isOpen = ctx.open.has(t.key)
      return [row(ctx, t, isOpen, () => { isOpen ? ctx.open.delete(t.key) : ctx.open.add(t.key); paint() }), isOpen && versions(ctx, t)]
    }), other]))
  paint()
  return box
}

function row(ctx, t, isOpen, toggle) {
  return h('tr.sto-row', { class: isOpen ? 'open' : '', onClick: toggle },
    h('td.sto-first', { title: t.name ?? '' }, icon(isOpen ? 'down' : 'chevron'), icon(t.source ? 'input' : 'table'),
      h('span', { class: t.in_code ? '' : 'faint' }, label(t), !t.in_code && ' (not in current code)')),
    t.evicted ? num('deleted', 'faint') : num(bytes(t.bytes)),
    freeable(t.free_bytes),
    num(count(t.versions.length)),
    num(t.evicted ? '—' : count(t.versions[0].rows), t.evicted ? 'faint' : ''),
    h('td', t.evicted ? null : keepers(t)),
    time(t.versions[0].seen_at),
    act(ctx, t))
}

function act(ctx, t) {
  if (t.evicted) return acts(t.in_code && rowAction('refresh', `Rebuild ${label(t)}`, 'Run it again', () => rebuild(t)))
  return acts(t.in_code && t.name && rowAction('table', `Open ${label(t)}`, 'Show its rows', () => go.data(t.name)),
    t.droppable && state.data.can_collect && ctx.answer.can_delete
      && rowAction('trash', `Delete ${label(t)}`, `The version on ${state.branch}`, () => confirmDelete(ctx, t), 'danger'))
}

async function rebuild(t) {
  try { await startRun({ target: t.name }); toast('Rebuilding ' + label(t)) } catch (e) { toast(e.message, 'error') }
}

const NAMES = { branch: 'branch', protected: 'branch', recent_tip: 'branch', pin: 'pin', tag: 'tag', failed: 'failed run', history: 'recent run', retry: 'failed run', active: 'open copy', uncertain: 'unknown' }

/** What keeps a table: branches by name, the rest counted. */
function keepers(t) {
  if (t.source) return h('span.faint', 'your input')
  const all = new Map(t.versions.flatMap(v => v.keep).map(k => [k.kind + k.name, k]))
  const kinds = kind => [...all.values()].filter(k => NAMES[k.kind] === kind)
  const words = kinds('branch').map(k => k.name)
  for (const [kind, many] of [['pin', 'pins'], ['tag', 'tags'], ['failed run', 'failed runs']]) {
    const n = kinds(kind).length
    if (n) words.push(`${n} ${n === 1 ? kind : many}`)
  }
  return words.length ? words.join(', ') : h('span.faint', 'nothing')
}

/** The stored versions, newest first, then the data several of them use. */
function versions(ctx, t) {
  return [t.versions.map(v => h('tr.sto-version',
    h('td.sto-first', h('button.fleet-run-open', { title: 'Open this run', onClick: () => openRun({ commit: v.commit, branch: state.branch }) }, v.title || (v.run_id ? 'Run ' + short(v.run_id) : 'Edit'))),
    v.evicted ? num('deleted', 'faint') : num(bytes(v.own_bytes)),
    freeable(v.free_bytes), num(''), num(count(v.rows)),
    h('td', v.keep.length ? v.keep.map(keeperName).join(', ') : !t.source && h('span.faint', why(v))),
    time(v.seen_at), acts(v.keep.map(k => release(ctx, k)))
  )),
  t.shared_bytes > 0 && h('tr.sto-version', h('td.sto-first', h('span.faint', 'Shared by these versions')), num(bytes(t.shared_bytes)), freeable(0),
    num(''), num(''), h('td'), h('td'), h('td'))]
}

export const keeperName = k => {
  if (NAMES[k.kind] === 'branch') return k.name
  const which = k.kind === 'pin' ? tableName(k.path) : k.kind === 'tag' ? k.name.slice('tag/'.length)
    : k.kind === 'failed' ? short(k.name.slice('failed/'.length)) : k.kind === 'history' ? short(k.name) : ''
  return `${NAMES[k.kind]} ${which}`.trim()
}

/** Why the rule leaves a version nothing else keeps, or nothing if it goes. */
function why(v) {
  if (v.free_bytes || v.evicted) return null
  if (v.reason === 'missing cost estimate') return 'unknown rebuild cost'
  return v.eligible_at * 1000 > Date.now() ? `too new, ${until(v.eligible_at - Date.now() / 1000)} left` : null
}

/** Remove one holder, where it is removable and the caller may. */
function release(ctx, k) {
  if (!state.data.can_edit) return null
  const button = (glyph, text, detail, action) => rowAction(glyph, `${text} ${keeperName(k)}`, detail, el => confirmInline(el, `${text} ${keeperName(k)}?`, text, async () => {
    try { await action(); ctx.reload() } catch (err) { toast(err.message, 'error') }
  }), 'danger')
  if (k.kind === 'pin') return button('x', 'Remove', 'Lets cleanup free this version', () => db().unpin(k.name))
  const branch = k.kind === 'recent_tip' || k.kind === 'branch'
  return branch && k.name !== state.branch && k.name !== 'main'
    && button('trash', 'Delete', 'Deletes the branch', () => changeBranch(k.name, 'delete'))
}
