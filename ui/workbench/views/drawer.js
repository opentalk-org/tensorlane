// Bottom drawer: Info, Logs, Errors and Calls of the selected run, the last three read from the
// `logs`, `errors` and `calls` system tables at the selected commit. A run writes those when it ends:
// while the active one goes on, all that is known is what its owner says of it (`state.run`).
import { failureRows, liveOps, nodeIds, LABEL } from '../modes.js'
import { h, icon, mount, place, loading, failure } from '../lib/h.js'
import { state, layout } from '../lib/store.js'
import { entityMenu, showInLineage } from '../lib/entity.js'
import { scope, isAbort } from '../lib/life.js'
import { settled, sql } from '../host.js'
import { count, short, ago, clock, someOf, tableName } from '../lib/format.js'
import { active as running, ended, idOf } from '../shell/runs.js'
import { liveInfo, openLive, runInfo } from './info.js'
import { subscribe } from './runs/commits.js'
import { describes, plainRow } from '../lib/screen.js'

/** @type {Array<['info' | 'logs' | 'errors' | 'calls', string]>} */
const TABS = [['info', 'Info'], ['logs', 'Logs'], ['errors', 'Errors'], ['calls', 'Calls']]
const LIMIT = 500, SAMPLE = 40   // rows of a log or list of errors, and single calls under an operation
const quote = s => "'" + String(s).replaceAll("'", "''") + "'"

export function drawer() {
  const sc = scope()
  // The head is made once: an active run draws it again and again, and the keyboard stays where it is.
  const tabs = TABS.map(([id, label]) => {
    const k = h('span.cnt', { hidden: id === 'info' })
    return { id, k, button: h('button.dtab', { onClick: () => layout({ drawer: id }) }, label, k) }
  })
  const body = h('div.drawer-body')
  const opPick = h('select.field.small', { 'aria-label': 'Operation', onChange: () => { picked = opPick.value; paint() } })
  const streamPick = h('select.field.small', { 'aria-label': 'Stream', onChange: () => paint() },
    ['stdout+stderr', 'stdout', 'stderr'].map(v => h('option', { value: v }, v)))
  const find = h('input.field.small', { placeholder: 'Filter…', spellcheck: 'false', onInput: () => paint() })
  const head = h('div.drawer-head', h('div.drawer-tabs', tabs.map(t => t.button)), h('span.grow'), opPick, streamPick, find,
    h('button.btn.ghost.icon', { title: 'Close', onClick: () => layout({ bottomOpen: false }) }, icon('x')))
  let picked = ''   // the operation that the lists are of
  let called = new Map()   // the operations in the lists, by name
  let loaded = null, data = {}, waiting = false, listed = [], drawn = null   // listed: the rows on screen; drawn: what the body shows, null while that is no list

  const names = () => new Map((state.data?.nodes || []).map(n => [n.id, n.name]))
  /** The system tables name an operation by a table it writes: `op` becomes its node, and `label` keeps that name. */
  const placed = (rows = []) => {
    const idOf = nodeIds(state.data?.tables)
    return rows.map(r => r.op ? { ...r, op: idOf(r.op), label: r.op } : r)
  }
  /** Before the first run there is no version to follow, only the checkout. */
  const follows = () => !state.commit || !state.data?.head
  const isLive = () => follows() && running()
  /** Between the end of a run and the version it made, what is loaded is still of the run before it. */
  const isLanding = () => follows() && !isLive() && state.data?.mode === 'live'
  /** Whether another branch, version or run is on its way: what is loaded says nothing of it. */
  const isAway = () => !isLive() && (!settled() || isLanding())
  /** The run whose records are shown. One that failed made no version, but it did write what it logged. */
  const runId = () => follows() && ended() ? idOf(state.run) : state.data?.run_id
  const keyOf = () => state.data?.commit + '|' + runId()

  /** Show the shown run's records, or say what is known of the active one. */
  function update() {
    const ahead = isLive() || isAway()
    if (ahead) { fetchAll.abort(); loaded = null; data = {}; waiting = isAway() }
    if (ahead || !state.layout.bottomOpen || !state.data || keyOf() === loaded) return paint()
    fetchAll()
  }
  const fetchAll = sc.latest(async ({ signal, active }) => {
    const run = runId()
    loaded = keyOf()
    waiting = Boolean(run)
    data = {}
    paint()
    if (!run) return
    const where = `WHERE job = ${quote(run)}`
    try {
      const [logs, errors, calls] = await Promise.all([
        sql(`SELECT op, worker, stream, line, time FROM logs ${where} ORDER BY time DESC LIMIT ${LIMIT}`, { latest: true, signal }),
        sql(`SELECT * FROM errors ${where} ORDER BY time DESC LIMIT ${LIMIT}`, { latest: true, signal }),
        sql(`SELECT op, count(*) AS calls, sum(rows_in) AS rows_in, sum(rows_out) AS rows_out, sum(rows_cached) AS rows_cached,
          sum(worker_s) AS worker_s, max(peak_ram_bytes) AS peak_ram_bytes FROM calls ${where} GROUP BY op`, { latest: true, whole: true, signal }),
      ])
      if (!active()) return
      waiting = false
      data = { logs: logs.rows, errors: errors.rows, calls: calls.rows, job: run }
    } catch (e) {
      if (isAbort(e) || !active()) return
      loaded = null
      waiting = false
      drawn = null
      return state.layout.drawer === 'info' ? paint() : mount(body, failure(e, update))
    }
    paint()
  })

  function paint() {
    const tab = state.layout.drawer
    listed = []
    const n = names()
    const live = isLive()
    // Once they are read, the records say more of the same failures.
    const recorded = placed(data.errors), same = (e, f) => (e.op || null) === (f.op || null) && (e._id ?? null) === (f._id ?? null) && e.message === f.message
    const failures = !follows() || !settled() ? [] : placed(failureRows(state.run)).map(({ call, ...f }) => f).filter(f => !recorded.some(e => same(e, f)))
    const lists = { logs: placed(data.logs), calls: live ? liveOps(state.run) : placed(data.calls), errors: [...failures, ...recorded] }
    called = new Map([...lists.logs, ...lists.errors, ...lists.calls].filter(r => r.op).map(r => [r.op, titleOf(r, n)]))
    // One of this run stays picked also when nothing is listed of it.
    if (picked && !called.has(picked)) { if (n.has(picked)) called.set(picked, n.get(picked)); else if (!waiting) picked = '' }
    place(opPick, [h('option', { value: '' }, 'All ops'), ...[...called].map(([op, title]) => h('option', { value: op, selected: op === picked }, title))])
    for (const { id, k, button } of tabs) {
      const n = id === 'calls' ? lists.calls.reduce((sum, r) => sum + num(r.calls), 0) : lists[id]?.length ?? 0
      button.classList.toggle('active', tab === id)
      k.classList.toggle('err', id === 'errors' && n > 0)
      k.textContent = count(n)
    }
    opPick.hidden = find.hidden = tab === 'info'
    streamPick.hidden = tab !== 'logs'
    if (tab === 'info' && isAway()) { drawn = null; return place(body, [loading()]) }
    if (tab === 'info' || live && tab === 'logs') {
      drawn = null
      return place(body, tab === 'logs' ? [h('div.empty.drawer-live', h('p', 'Run in progress. Worker logs are committed when the run finishes.'), openLive())]
        : live ? liveInfo(state.run) : [runInfo()])
    }
    // What failed is known before the records are read.
    if (waiting && !(tab === 'errors' && lists.errors.length)) { drawn = null; return place(body, [loading()]) }
    if (!live && !waiting && !loaded) return
    const q = find.value.trim().toLowerCase(), op = picked
    const keep = r => (!op || r.op === op) && (!q || [titleOf(r, n), ...Object.values(r)].some(v => String(v ?? '').toLowerCase().includes(q)))
    listed = lists[tab].filter(r => keep(r) && (tab !== 'logs' || streamPick.value === 'stdout+stderr' || r.stream === streamPick.value))
    // The same rows stay as they are, with what is unfolded in them.
    const key = JSON.stringify([tab, live, data.job, listed, listed.map(r => titleOf(r, n))])
    if (key === drawn) return
    drawn = key
    mount(body, live && tab === 'calls' ? liveCalls(listed, n) : { logs, errors: errorList, calls }[tab](listed, n, data.job))
  }

  /** The ID of the operation that `name` names: by its name, its ID or a table that it writes. */
  function operationOf(name) {
    const nodes = state.data?.nodes ?? [], tables = (state.data?.tables ?? []).map(t => t.name)
    const label = tables.includes(name) ? [name] : tables.filter(t => tableName(t) === name)
    const byName = [...new Set([...nodes.filter(x => x.name === name).map(x => x.id), ...[...called].filter(([, title]) => title === name).map(([id]) => id)])]
    const hits = called.has(name) || nodes.some(x => x.id === name) ? [name] : byName.length ? byName : [...new Set(label.map(nodeIds(state.data?.tables)))]
    if (hits.length === 1) return hits[0]
    if (hits.length) throw Error(`${name} runs in several places. Name one of its tables: ${nodes.filter(x => hits.includes(x.id)).flatMap(x => x.tables ?? []).join(', ')}`)
    const known = [...new Set([...nodes.map(x => x.name), ...called.values()])]
    throw Error(`no operation ${name} in this run${known.length ? `, it has ${someOf(known)}` : ''}`)
  }
  /** Narrow the open list as `tl ui show` asks, and to nothing else. @param {{ op?: string, stream?: string, filter?: string }} ask */
  function open({ op, stream, filter }) {
    const tab = state.layout.drawer
    if (tab === 'info' && (op || filter)) throw Error('Info lists nothing to filter')
    if (stream && tab !== 'logs') throw Error('only logs have a stream')
    if (stream && ![...streamPick.options].some(o => o.value === stream)) throw Error(`no stream ${stream}, expected stdout, stderr or stdout+stderr`)
    picked = op ? operationOf(op) : ''
    streamPick.value = stream ?? 'stdout+stderr'
    find.value = filter ?? ''
    paint()
  }
  sc.add(describes('drawer', { describe: full => {
    const n = names(), rows = listed.slice(0, full ? 200 : 5).map(({ label, ...r }) => ({ ...r, ...(r.op ? { op: titleOf({ op: r.op, label }, n) } : {}) }))
    return { tab: state.layout.drawer, filter: find.value.trim() || null, operation: picked ? n.get(picked) || called.get(picked) || picked : null, ...(state.layout.drawer === 'logs' ? { stream: streamPick.value } : {}), listed: listed.length,
      rows: rows.map(r => plainRow(r, Object.keys(r).filter(k => r[k] != null), full ? 4000 : 300)), loading: waiting }
  }, open }))
  sc.on(['data', 'layout', 'run', 'commit', 'branch'], update)
  sc.on(['local'], paint)
  sc.add(subscribe(paint))
  update()
  return [head, body]
}

/** An operation as the graph names it, or as the run did when this version no longer has it. */
const titleOf = ({ op, label }, names) => names.get(op) || (label && label.includes(':') ? tableName(label) : short(op))

/** An operation's name, which shows it in Lineage. */
const opLink = (r, n, cls = '') => h('button.btn.link', { class: cls, title: 'Show in Lineage', onContextmenu: opMenu(r),
  onClick: e => { e.preventDefault(); e.stopPropagation(); showInLineage({ node: r.op }) } }, titleOf(r, n))
/** On a name or its row; the name gets the focus back. */
const opMenu = r => entityMenu(() => ({ node: r.op }), { returnFocusTo: el => el.querySelector('.btn.link') ?? el })

function logs(rows, n) {
  if (!rows.length) return h('div.empty', 'No matching logs for this run.')
  return h('div.logs', rows.map(r => h('div.log', { class: r.stream === 'stderr' ? 'stderr' : '' },
    h('span.lt', clock(r.time)), r.op ? opLink(r, n, 'lo') : h('span.lo', 'worker'), h('span.ls', r.stream), h('span.lm', r.line))))
}

function errorList(rows, n) {
  if (!rows.length) return h('div.empty', 'No errors recorded for this run.')
  return h('div.errs', rows.map((e, i) => h('details.err', { open: i === 0 },
    h('summary', h('span.et', e.error_type || 'Error'),
      e.op && opLink(e, n),
      h('span.em', e.message),
      h('span.emeta', [e._id && `row ${short(e._id)}`, e.attempts != null && `${e.attempts} tries`, e.time && ago(e.time)].filter(Boolean).join(', '))),
    // Without a traceback the summary already holds the whole message.
    e.traceback && h('pre.tb', e.traceback))))
}

/** What the active run has done, by operation. How long its calls took is recorded only when it ends. */
const liveCalls = (rows, n) => [h('p.faint.drawer-note', 'Run in progress. CPU and RAM stats appear once the run finishes.'),
  rows.length ? h('table.plain.calls', h('thead', h('tr', ['Op', 'Status', 'Calls', 'Rows completed'].map(x => h('th', x)))),
    h('tbody', rows.slice(0, LIMIT).map(r => h('tr.group', { title: 'Show it in Lineage', onClick: () => showInLineage({ node: r.op }), onContextmenu: opMenu(r) },
      h('td', opLink(r, n)), h('td', h('span.plan-state.' + r.status, h('i.dot.' + r.status), LABEL[r.status])), h('td.num', count(r.calls)), h('td.num', count(r.rows_sealed))))))
    : h('div.empty', 'No operation has started yet.')]

/** One row per operation, which opens on its single calls: those that failed, then the longest. */
function calls(rows, n, job) {
  if (!rows.length) return h('div.empty', 'No call telemetry for this run.')
  const list = [...rows].sort((a, b) => num(b.worker_s) - num(a.worker_s))
  return h('table.plain.calls', h('thead', h('tr', ['Op', 'Batches', 'In', 'Out', 'Cached', 'Total CPU', 'Avg / Batch', 'Peak RAM'].map(x => h('th', x)))),
    list.map(g => {
      const single = h('tbody', { hidden: true })
      let read = false   // also while it is read; a failed read is tried again
      const open = async () => {
        single.hidden = !single.hidden
        if (single.hidden || read) return
        read = true
        const say = text => mount(single, h('tr.sub', h('td', { colSpan: 8 }, text)))
        say('Reading its calls…')
        try {
          const found = await sql(`SELECT status, attempt, rows_in, rows_out, rows_cached, worker_s, wait_s, peak_ram_bytes FROM calls
            WHERE job = ${quote(job)} AND op = ${quote(g.label)} ORDER BY status = 'failed' DESC, worker_s DESC LIMIT ${SAMPLE}`, { latest: true })
          mount(single, found.rows.map(call))
        } catch (e) { read = false; say(e.message) }
      }
      return [h('tbody', h('tr.group', { onClick: open, onContextmenu: opMenu(g) },
        h('td', '▸ ', opLink(g, n)), h('td.num', count(g.calls)), h('td.num', count(g.rows_in)), h('td.num', count(g.rows_out)),
        h('td.num', count(g.rows_cached)), h('td.num', dur(num(g.worker_s))), h('td.num', dur(num(g.worker_s) / num(g.calls))),
        h('td.num', bytesOr(num(g.peak_ram_bytes))))), single]
    }))
}
const call = c => h('tr.sub',
  h('td', '└ ', c.status, c.attempt > 1 ? `, attempt ${c.attempt}` : ''), h('td.num', '1'), h('td.num', count(c.rows_in)), h('td.num', count(c.rows_out)),
  h('td.num', count(c.rows_cached)), h('td.num', dur(c.worker_s)), h('td.num', `wait ${dur(c.wait_s)}`), h('td.num', bytesOr(c.peak_ram_bytes)))

const num = v => v == null ? 0 : Number(v)
const dur = s => s == null || Number.isNaN(s) ? '-' : s >= 1 ? s.toFixed(2) + 's' : (s * 1000).toFixed(1) + 'ms'
const bytesOr = b => !b ? '-' : b >= 1 << 30 ? (b / (1 << 30)).toFixed(1) + ' GiB' : b >= 1 << 20 ? (b / (1 << 20)).toFixed(1) + ' MiB' : (b / 1024).toFixed(0) + ' KiB'
