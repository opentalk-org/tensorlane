// Bottom drawer: Info, Logs, Errors and Calls of the selected run, the last three read from the
// `logs`, `errors` and `calls` system tables at the selected commit.
import { runFailures, failedAssignments } from '../modes.js'
import { h, icon, mount, loading, failure } from '../lib/h.js'
import { state, layout, select, go } from '../lib/store.js'
import { scope, isAbort } from '../lib/life.js'
import { sql } from '../host.js'
import { count, short, ago } from '../lib/format.js'
import { runInfo } from './info.js'
import { subscribe } from './runs/commits.js'
import { describes, plainRow } from '../lib/screen.js'

/** @type {Array<['info' | 'logs' | 'errors' | 'calls', string]>} */
const TABS = [['info', 'Info'], ['logs', 'Logs'], ['errors', 'Errors'], ['calls', 'Calls']]
const LIMIT = 500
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
        sql(`SELECT op, status, attempt, worker, rows_in, rows_out, rows_cached, worker_s, wait_s, transfer_s, peak_ram_bytes FROM calls ${where} LIMIT 5000`, { latest: true, signal }),
      ])
      if (!active()) return
      waiting = false
      data = { logs: logs.rows, errors: errors.rows, calls: calls.rows, truncated: logs.truncated || calls.truncated }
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
    const errors = [...(state.commit ? [] : runFailures(state.run)), ...failures, ...(data.errors || [])]
    const ops = [...new Set([...(data.logs || []), ...errors, ...(data.calls || [])].map(r => r.op).filter(Boolean))]
    const picked = opPick.value
    mount(opPick, h('option', { value: '' }, 'All ops'), ops.map(op => h('option', { value: op, selected: op === picked }, n.get(op) || short(op))))
    mount(head,
      h('div.drawer-tabs', TABS.map(([id, label]) => {
        const k = id === 'errors' ? errors.length : (data[id] || []).length
        return h('button.dtab', { class: tab === id ? 'active' : '', onClick: () => layout({ drawer: id }) },
          label, id !== 'info' && h('span.cnt', { class: id === 'errors' && k ? 'err' : '' }, count(k)))
      })),
      h('span.grow'), tab !== 'info' && [opPick, tab === 'logs' && streamPick, find],
      h('button.btn.ghost.icon', { title: 'Close', onClick: () => layout({ bottomOpen: false }) }, icon('x')))
    if (tab === 'info') return mount(body, runInfo())
    if (!loaded) return
    const q = find.value.trim().toLowerCase(), op = opPick.value
    const keep = r => (!op || r.op === op) && (!q || Object.values(r).some(v => String(v ?? '').toLowerCase().includes(q)))
    listed = (tab === 'errors' ? errors : data[tab] || []).filter(r => keep(r) && (tab !== 'logs' || streamPick.value === 'stdout+stderr' || r.stream === streamPick.value))
    mount(body, { logs, errors: errorList, calls }[tab](listed, n))
  }

  sc.add(describes('drawer', { describe: full => {
    const n = names(), rows = listed.slice(0, full ? 200 : 5).map(r => ({ ...r, ...(r.op ? { op: n.get(r.op) || r.op } : {}) }))
    return { tab: state.layout.drawer, filter: find.value.trim() || null, operation: opPick.value ? n.get(opPick.value) || opPick.value : null, listed: listed.length,
      rows: rows.map(r => plainRow(r, Object.keys(r).filter(k => r[k] != null), full ? 4000 : 300)), loading: waiting }
  } }))
  sc.on(['data', 'layout'], fetchAll)
  sc.on(['run', 'local'], paint)
  sc.add(subscribe(paint))
  fetchAll()
  return [head, body]
}

function logs(rows, n) {
  if (!rows.length) return h('div.empty', 'No matching logs for this run.')
  return h('div.logs', rows.map(r => h('div.log', { class: r.stream === 'stderr' ? 'stderr' : '' },
    h('span.lt', clock(r.time)), h('span.lo', n.get(r.op) || (r.op ? short(r.op) : 'worker')), h('span.ls', r.stream), h('span.lm', r.line))))
}

function errorList(rows, n) {
  if (!rows.length) return h('div.empty', 'No errors recorded for this run.')
  return h('div.errs', rows.map((e, i) => h('details.err', { open: i === 0 },
    h('summary', h('span.et', e.error_type || 'Error'),
      e.op && h('button.btn.link', { onClick: ev => { ev.preventDefault(); select({ node: e.op }); go.lineage() } }, n.get(e.op) || short(e.op)),
      h('span.em', e.message),
      h('span.emeta', [e._id && `row ${short(e._id)}`, e.attempts != null && `${e.attempts} tries`, e.time && ago(e.time)].filter(Boolean).join(', '))),
    // Without a traceback the summary already holds the whole message.
    e.traceback && h('pre.tb', e.traceback))))
}

function calls(rows, n) {
  if (!rows.length) return h('div.empty', 'No call telemetry for this run.')
  const groups = new Map()
  for (const r of rows) {
    const g = groups.get(r.op) || { op: r.op, calls: [], in: 0, out: 0, cached: 0, cpu: 0 }
    g.calls.push(r); g.in += num(r.rows_in); g.out += num(r.rows_out); g.cached += num(r.rows_cached); g.cpu += num(r.worker_s)
    groups.set(r.op, g)
  }
  const list = [...groups.values()].sort((a, b) => b.cpu - a.cpu)
  return h('table.plain.calls', h('thead', h('tr', ['Op', 'Batches', 'In', 'Out', 'Cached', 'Total CPU', 'Avg / Batch', 'Peak RAM'].map(x => h('th', x)))),
    h('tbody', list.map(g => {
      const rowsEl = g.calls.slice(0, 40).map(c => h('tr.sub', { hidden: true },
        h('td', '└ ', c.status, c.attempt > 1 ? `, attempt ${c.attempt}` : ''), h('td.num', '1'), h('td.num', count(c.rows_in)), h('td.num', count(c.rows_out)),
        h('td.num', count(c.rows_cached)), h('td.num', dur(c.worker_s)), h('td.num', `wait ${dur(c.wait_s)}`), h('td.num', bytesOr(c.peak_ram_bytes))))
      const head = h('tr.group', { onClick: () => rowsEl.forEach(r => { r.hidden = !r.hidden }) },
        h('td', '▸ ', n.get(g.op) || short(g.op)), h('td.num', count(g.calls.length)), h('td.num', count(g.in)), h('td.num', count(g.out)),
        h('td.num', count(g.cached)), h('td.num', dur(g.cpu)), h('td.num', dur(g.cpu / g.calls.length)),
        h('td.num', bytesOr(Math.max(...g.calls.map(c => num(c.peak_ram_bytes))))))
      return [head, rowsEl]
    })))
}

const num = v => v == null ? 0 : Number(v)
const dur = s => s == null || Number.isNaN(s) ? '—' : s >= 1 ? s.toFixed(2) + 's' : (s * 1000).toFixed(1) + 'ms'
const bytesOr = b => !b ? '—' : b >= 1 << 30 ? (b / (1 << 30)).toFixed(1) + ' GiB' : b >= 1 << 20 ? (b / (1 << 20)).toFixed(1) + ' MiB' : (b / 1024).toFixed(0) + ' KiB'
/** Log `time` is epoch seconds (tl-node process/logs.rs). */
const clock = t => t == null ? '' : new Date(Number(t) * 1000).toLocaleTimeString([], { hour12: false })
