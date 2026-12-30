// Bottom drawer: Info, Logs, Errors and Calls of the selected run, the last three read from the
// `logs`, `errors` and `calls` system tables at the selected commit.
import { runFailures, failedAssignments, nodeIds } from '../modes.js'
import { h, icon, mount, loading, failure } from '../lib/h.js'
import { state, layout, select, go } from '../lib/store.js'
import { scope, isAbort } from '../lib/life.js'
import { sql } from '../host.js'
import { count, short, ago, clock, tableName } from '../lib/format.js'
import { runInfo } from './info.js'
import { subscribe } from './runs/commits.js'
import { describes, plainRow } from '../lib/screen.js'

/** @type {Array<['info' | 'logs' | 'errors' | 'calls', string]>} */
const TABS = [['info', 'Info'], ['logs', 'Logs'], ['errors', 'Errors'], ['calls', 'Calls']]
const LIMIT = 500, SAMPLE = 40   // rows of a log or list of errors, and single calls under an operation
const quote = s => "'" + String(s).replaceAll("'", "''") + "'"

export function drawer() {
  const sc = scope()
  const head = h('div.drawer-head')
  const body = h('div.drawer-body')
  const opPick = h('select.field.small', { 'aria-label': 'Operation', onChange: () => paint() })
  const streamPick = h('select.field.small', { 'aria-label': 'Stream', onChange: () => paint() },
    ['stdout+stderr', 'stdout', 'stderr'].map(v => h('option', { value: v }, v)))
  const find = h('input.field.small', { placeholder: 'Filter…', spellcheck: 'false', onInput: () => paint() })
  let loaded = null, data = {}, waiting = false, listed = []   // listed: the rows on screen

  const names = () => new Map((state.data?.nodes || []).map(n => [n.id, n.name]))
  /** The system tables name an operation by a table it writes: `op` becomes its node, and `label` keeps that name. */
  const placed = (rows = []) => {
    const idOf = nodeIds(state.data?.tables)
    return rows.map(r => r.op ? { ...r, op: idOf(r.op), label: r.op } : r)
  }
  const runId = () => state.data?.run_id

  const fetchAll = sc.latest(async ({ signal, active }) => {
    const run = runId()
    const key = state.data?.commit + '|' + run
    if (!state.layout.bottomOpen || !state.data || key === loaded) return paint()
    loaded = key
    if (state.layout.drawer === 'info') paint()
    else mount(body, loading())
    waiting = Boolean(run)
    if (!run) { data = { logs: [], errors: [], calls: [] }; return paint() }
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
      return state.layout.drawer === 'info' ? paint() : mount(body, failure(e, fetchAll))
    }
    paint()
  })

  function paint() {
    const tab = state.layout.drawer
    listed = []
    const n = names()
    const failures = state.commit ? [] : failedAssignments(state.run)
      .flatMap(f => f.rows.map(([id, message]) => ({ op: f.op, _id: id, message, attempts: f.attempts, error_type: 'Failure', worker: f.worker })))
    const lists = { logs: placed(data.logs), calls: placed(data.calls), errors: [...(state.commit ? [] : runFailures(state.run)), ...failures, ...placed(data.errors)] }
    const called = new Map([...lists.logs, ...lists.errors, ...lists.calls].filter(r => r.op).map(r => [r.op, titleOf(r, n)]))
    const picked = opPick.value
    mount(opPick, h('option', { value: '' }, 'All ops'), [...called].map(([op, title]) => h('option', { value: op, selected: op === picked }, title)))
    mount(head,
      h('div.drawer-tabs', TABS.map(([id, label]) => {
        const k = id === 'calls' ? lists.calls.reduce((sum, r) => sum + num(r.calls), 0) : lists[id]?.length ?? 0
        return h('button.dtab', { class: tab === id ? 'active' : '', onClick: () => layout({ drawer: id }) },
          label, id !== 'info' && h('span.cnt', { class: id === 'errors' && k ? 'err' : '' }, count(k)))
      })),
      h('span.grow'), tab !== 'info' && [opPick, tab === 'logs' && streamPick, find],
      h('button.btn.ghost.icon', { title: 'Close', onClick: () => layout({ bottomOpen: false }) }, icon('x')))
    if (tab === 'info') return mount(body, runInfo())
    if (!loaded) return
    const q = find.value.trim().toLowerCase(), op = opPick.value
    const keep = r => (!op || r.op === op) && (!q || [titleOf(r, n), ...Object.values(r)].some(v => String(v ?? '').toLowerCase().includes(q)))
    listed = lists[tab].filter(r => keep(r) && (tab !== 'logs' || streamPick.value === 'stdout+stderr' || r.stream === streamPick.value))
    mount(body, { logs, errors: errorList, calls }[tab](listed, n, data.job))
  }

  sc.add(describes('drawer', { describe: full => {
    const n = names(), rows = listed.slice(0, full ? 200 : 5).map(({ label, ...r }) => ({ ...r, ...(r.op ? { op: titleOf({ op: r.op, label }, n) } : {}) }))
    return { tab: state.layout.drawer, filter: find.value.trim() || null, operation: opPick.value ? n.get(opPick.value) || opPick.value : null, listed: listed.length,
      rows: rows.map(r => plainRow(r, Object.keys(r).filter(k => r[k] != null), full ? 4000 : 300)), loading: waiting }
  } }))
  sc.on(['data', 'layout'], fetchAll)
  sc.on(['run', 'local'], paint)
  sc.add(subscribe(paint))
  fetchAll()
  return [head, body]
}

/** An operation as the graph names it, or as the run did when this version no longer has it. */
const titleOf = ({ op, label }, names) => names.get(op) || (label && label.includes(':') ? tableName(label) : short(op))

function logs(rows, n) {
  if (!rows.length) return h('div.empty', 'No matching logs for this run.')
  return h('div.logs', rows.map(r => h('div.log', { class: r.stream === 'stderr' ? 'stderr' : '' },
    h('span.lt', clock(r.time)), h('span.lo', r.op ? titleOf(r, n) : 'worker'), h('span.ls', r.stream), h('span.lm', r.line))))
}

function errorList(rows, n) {
  if (!rows.length) return h('div.empty', 'No errors recorded for this run.')
  return h('div.errs', rows.map((e, i) => h('details.err', { open: i === 0 },
    h('summary', h('span.et', e.error_type || 'Error'),
      e.op && h('button.btn.link', { onClick: ev => { ev.preventDefault(); select({ node: e.op }); go.lineage() } }, titleOf(e, n)),
      h('span.em', e.message),
      h('span.emeta', [e._id && `row ${short(e._id)}`, e.attempts != null && `${e.attempts} tries`, e.time && ago(e.time)].filter(Boolean).join(', '))),
    // Without a traceback the summary already holds the whole message.
    e.traceback && h('pre.tb', e.traceback))))
}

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
      return [h('tbody', h('tr.group', { onClick: open },
        h('td', '▸ ', titleOf(g, n)), h('td.num', count(g.calls)), h('td.num', count(g.rows_in)), h('td.num', count(g.rows_out)),
        h('td.num', count(g.rows_cached)), h('td.num', dur(num(g.worker_s))), h('td.num', dur(num(g.worker_s) / num(g.calls))),
        h('td.num', bytesOr(num(g.peak_ram_bytes))))), single]
    }))
}
const call = c => h('tr.sub',
  h('td', '└ ', c.status, c.attempt > 1 ? `, attempt ${c.attempt}` : ''), h('td.num', '1'), h('td.num', count(c.rows_in)), h('td.num', count(c.rows_out)),
  h('td.num', count(c.rows_cached)), h('td.num', dur(c.worker_s)), h('td.num', `wait ${dur(c.wait_s)}`), h('td.num', bytesOr(c.peak_ram_bytes)))

const num = v => v == null ? 0 : Number(v)
const dur = s => s == null || Number.isNaN(s) ? '—' : s >= 1 ? s.toFixed(2) + 's' : (s * 1000).toFixed(1) + 'ms'
const bytesOr = b => !b ? '—' : b >= 1 << 30 ? (b / (1 << 30)).toFixed(1) + ' GiB' : b >= 1 << 20 ? (b / (1 << 20)).toFixed(1) + ' MiB' : (b / 1024).toFixed(0) + ' KiB'
