// What the graph's marks say follows from the revision shown (host.js `load`):
//   a commit       what it stored (`tables` system table): `history`.
//   Local changes  what `tl plan` would do for the checkout: the owner freezes
//                  it and reports reuse or recomputation with the planner's
//                  reasons: `plan`. A commit can be planned again too: its
//                  recorded code against the branch head.
//   an active run  what it is doing now (the owner's live map): `live`.
// Each has its own status names, so a mark never means two things.

import { decided } from '../ide/plan.js'

const LEGEND = {
  history: [['stored', 'stored'], ['unstored', 'not stored'], ['evicted', 'evicted by GC'], ['failed', 'failed']],
  // Plan marks are what a run would do, so they read as intentions.
  plan: [['reuse', 'reused'], ['partial', 'new rows only'], ['recompute', 'recompute'], ['new', 'first run']],
  live: [['done', 'done'], ['running', 'running'], ['waiting', 'waiting'], ['reuse', 'reused'], ['failed', 'failed']],
}
/** Status name → label (names never collide). */
export const LABEL = Object.fromEntries(Object.values(LEGEND).flat())

const STATE = { Cached: 'reuse', Partial: 'partial', Stale: 'recompute', New: 'new' }
const REASON = {
  OpCodeChanged: 'operation code changed', ArgsOrSqlChanged: 'arguments or SQL changed',
  UpstreamChanged: 'an input changed', NewInputChunks: 'new input rows', RefreshSlice: 'refreshed slice',
  PriorFailures: 'retries failed rows', NonDeterministicActor: 'non-deterministic actor',
  VolatileSql: 'volatile SQL', RuntimeSecret: 'reads a runtime secret', Evicted: 'evicted from the store',
}
export const reasonText = code => REASON[code] || code

// Severity for combining the marks of a card's operations.
const RANK = { failed: 9, running: 8, recompute: 7, partial: 6, new: 5, waiting: 4, unstored: 3, evicted: 3.5, done: 2, stored: 2, reuse: 1 }
export const worst = list => list.filter(Boolean).sort((a, b) => (RANK[b] || 0) - (RANK[a] || 0))[0]

/**
 * Graph node IDs of the labels that plans and the `calls`, `logs` and `errors`
 * system tables name operations by: `file:table`, `file:table.field`, or the ID
 * itself of one that writes no table.
 */
export function nodeIds(tables = []) {
  const ids = new Map()
  for (const t of tables) {
    ids.set(t.name, t.row.node)
    for (const [field, r] of Object.entries(t.producers || {})) ids.set(`${t.name}.${field}`, r.node)
  }
  return label => ids.get(label) ?? label
}

/**
 * Mark nodes with what the plans would do. `plans` is the owner's answer:
 * one `{file, summary}` or `{file, error}` per .tlane file. A node several
 * plans mention keeps its most expensive state.
 */
export function applyPlan(data, plans) {
  const idOf = nodeIds(data.tables), byId = new Map(data.nodes.map(n => [n.id, n]))
  for (const n of data.nodes) { n.status = null; n.plan = null }
  for (const { summary } of plans) for (const p of (summary?.nodes || []).map(decided)) {
    const status = STATE[p.state]
    if (!status) continue
    for (const label of [p.name, ...p.outputs]) {
      const n = byId.get(idOf(label))
      if (!n || (n.plan && worst([n.status, status]) === n.status)) continue
      n.status = status
      n.plan = { state: p.state, reasons: p.reasons, pending: p.pending }
    }
  }
  markBodies(data)
}

/**
 * Mark the bodies of loops. A loop runs as one operation, so an operation of its body that makes a returned binding has
 * the state of the table it is returned as, and in a plan or a run the loop's own. What else it makes is never stored.
 * The bodies are copied: every load of a program shares them.
 */
export function markBodies({ tables = [], nodes }) {
  const byName = new Map(tables.map(t => [t.name, t])), makes = (t, n) => [t.row, ...Object.values(t.columns || {})].some(r => r.node === n.id)
  for (const loop of nodes) if (loop.body) {
    const mark = n => {
      const made = loop.body.tables.filter(t => makes(t, n)), names = made.flatMap(t => t.exports ?? [])
      if (!names.length) return { ...n, status: 'unstored', plan: null, live: null, rows: undefined }
      const as = names.map(name => byName.get(name)).filter(Boolean), kept = as.find(t => t.stored)
      const status = !['stored', 'unstored', 'evicted'].includes(loop.status) ? loop.status : kept ? 'stored' : as.some(t => t.evicted) ? 'evicted' : 'unstored'
      return { ...n, status, plan: loop.plan, live: null, rows: kept?.rows }
    }
    loop.body = { ...loop.body, nodes: loop.body.nodes.map(mark) }
  }
}

/**
 * What the plans would cost together. A file's plan includes the stages of
 * the files it reads, so a stage counts once however many plans list it.
 */
export function planTotals(plans) {
  const ok = plans.filter(p => p.summary), stages = new Set()
  for (const p of ok) for (const st of p.summary.stages) stages.add(st.name)
  // Estimates are per plan and overlap the same way; the largest bounds the whole from below.
  const seconds = Math.max(0, ...ok.map(p => p.summary.est_worker_s || 0))
  const usd = Math.max(0, ...ok.map(p => p.summary.est_usd || 0))
  return { stages: stages.size, seconds, usd, errors: plans.filter(p => p.error) }
}

// The owner's live operation states, as marks.
const LIVE = { Running: 'running', Done: 'done', Reused: 'reuse', Failed: 'failed' }
const URGENCY = ['running', 'failed', 'waiting', 'done', undefined, 'reuse']
/** Order of live marks, what is under way first. What the run says nothing of comes before what it only reused. */
export const byUrgency = (a, b) => URGENCY.indexOf(a) - URGENCY.indexOf(b)
/** What the active run did so far, one entry for each operation that it has reached: what is under way first. */
export const liveOps = run => Object.entries(run?.live?.ops ?? {})
  .map(([op, o]) => ({ op, status: LIVE[o.state], calls: o.calls, rows_sealed: o.rows_sealed })).sort((a, b) => byUrgency(a.status, b.status))

/**
 * Mark nodes with what the active run is doing: `ops` is the owner's live map
 * `{state, calls, rows_sealed}` by node ID. A node it does not name is reused
 * when the plan reused it, else it waits.
 */
export function applyLive(data, { ops = {}, failures = {} }) {
  for (const n of data.nodes) {
    const o = ops[n.id], status = o && LIVE[o.state]
    n.live = o && status !== 'reuse' ? { calls: o.calls, rows: o.rows_sealed, active: true } : null
    if (Object.hasOwn(failures || {}, n.id) || status === 'failed') n.status = 'failed'
    else if (o) n.status = status
    else n.status = n.plan?.state === 'Cached' ? 'reuse' : n.plan ? 'waiting' : null
    if (o && n.status !== 'reuse') n.rows = o.rows_sealed
  }
  markBodies(data)
}

/** `data` as the active `run` leaves it so far, with nodes of its own. Without a plan nothing is known of what the run does not name. */
export function asLive(data, run) {
  const shown = { ...data, mode: 'live', nodes: data.nodes.map(n => ({ ...n, plan: n.plan ?? null })) }
  applyLive(shown, { ops: run.live?.ops, failures: run.failures })
  return shown
}

/** Every failed assignment of a run, `{op, sequence, call, worker, attempts, rows}`, first failure first. */
export const failedAssignments = run => Object.entries(run?.failures || {})
  .flatMap(([op, list]) => list.map(f => ({ op, ...f }))).sort((a, b) => a.sequence - b.sequence)

/**
 * Everything known to have failed in `run`, one entry for each row, the run's own error first unless it only
 * repeats what an operation failed with. While a run goes on its owner may tell only which operations failed:
 * those say that the rest is still to come.
 */
export function failureRows(run) {
  const told = failedAssignments(run).flatMap(f => f.rows.map(([id, message]) => (
    { op: f.op, call: f.call, _id: id, message, attempts: f.attempts, error_type: 'Failure', worker: f.worker })))
  const said = new Set(told.map(f => f.message)), known = new Set(told.flatMap(f => [f.op, f.call?.split('/')[1]]))
  const untold = liveOps(run).filter(o => o.status === 'failed' && !known.has(o.op))
  return [...runFailures(run).filter(f => !f.message || !said.has(f.message)), ...told, ...untold.map(({ op }) => ({ op, message: 'Errors appear when the run finishes', error_type: 'Failure' }))]
}

const rowsText = n => n == null ? '' : `${Intl.NumberFormat(undefined, { notation: 'compact' }).format(n)} ${n === 1 ? 'row' : 'rows'}`

/** Short text for a node's mark: rows when stored or done, else the label and the planner's reasons. */
export function describe(node, rows) {
  const status = node?.status
  if (!status) return node?.plan === null ? 'not planned' : 'not stored'
  if (status === 'evicted') return 'evicted by GC' + (node.evicted?.at ? ' ' + new Date(node.evicted.at * 1000).toLocaleString() : '')
  if ((status === 'stored' || status === 'done') && rows != null) return rowsText(rows)
  if (status === 'running' && node.live) return `running, ${node.live.calls} calls, ${rowsText(node.live.rows)}`
  const reasons = node.plan?.reasons?.length ? ': ' + node.plan.reasons.map(reasonText).join(', ') : ''
  return (LABEL[status] || status) + (status === 'reuse' && rows != null ? ', ' + rowsText(rows) : reasons)
}

/** What makes a card's rows, in the card's own state where that is whether it is stored: another table of the same operation may not be. */
function rowOf(card) {
  const row = card.rowNode || card.op
  return ['stored', 'unstored'].includes(card.status) && row?.status !== card.status ? { ...row, status: card.status } : row
}

/**
 * A table card's mark: the most expensive of its row producer and column
 * producers. When a column, not the row, sets it, the text names the columns,
 * e.g. "recompute: snr_db (operation code changed)".
 */
export function describeCard(card, nodes) {
  const byId = nodes instanceof Map ? nodes : new Map(nodes.map(n => [n.id, n]))
  const row = rowOf(card)
  const status = card.status || row?.status
  if (!status || !card.columns?.length || row?.status === status) return describe(row || card, card.rows)
  const moved = card.columns.filter(c => c.producer !== card.row?.node && byId.get(c.producer)?.status === status)
  const why = moved.map(c => {
    const reasons = byId.get(c.producer)?.plan?.reasons || []
    return reasons.length ? `${c.name} (${reasons.map(reasonText).join(', ')})` : c.name
  })
  return `${LABEL[status] || status}: ${why.slice(0, 3).join(', ')}${why.length > 3 ? ` +${why.length - 3}` : ''}`
}

// Short causes for badges, local causes first (as in the editor extension).
const CAUSE = { OpCodeChanged: 'op changed', ArgsOrSqlChanged: 'recipe changed', NewInputChunks: 'new input',
  Evicted: 'evicted', PriorFailures: 'retries failures', RefreshSlice: 'refresh', UpstreamChanged: 'upstream changed' }
const cause = reasons => reasons?.slice().sort((a, b) => Number(a === 'UpstreamChanged') - Number(b === 'UpstreamChanged'))
  .map(r => CAUSE[r] || reasonText(r))[0]
const GLYPH = { stored: '✓', unstored: '○', evicted: '◌', failed: '×', reuse: '✓', recompute: '⟳', partial: '◐', new: '✦',
  done: '✓', running: '●', waiting: '…' }

/** An end-of-line badge for one node: glyph, label, then rows or the main cause. */
export function badge(node, rows) {
  const status = node?.status
  if (!status) return null
  const count = rows == null ? '' : `${Intl.NumberFormat().format(rows)} ${rows === 1 ? 'row' : 'rows'}`
  if (status === 'stored') return `✓ ${count || 'stored'}`
  if (status === 'done') return `✓ done${count ? ', ' + count : ''}`
  if (status === 'running') return `● running${node.live ? `, ${node.live.calls} calls, ${Intl.NumberFormat().format(node.live.rows)} rows` : ''}`
  const why = cause(node.plan?.reasons)
  return `${GLYPH[status]} ${LABEL[status]}${why ? ` (${why})` : ''}`
}

/** A table card's badge: a column, not the row, may set its state; then it names the column. */
export function cardBadge(card, nodes) {
  const byId = nodes instanceof Map ? nodes : new Map(nodes.map(n => [n.id, n]))
  const row = rowOf(card)
  if (!card.status || row?.status === card.status || !card.columns?.length) return badge(row, card.rows)
  const moved = card.columns.filter(c => c.producer !== card.row?.node && byId.get(c.producer)?.status === card.status)
  const first = byId.get(moved[0]?.producer)
  const why = first && cause(first.plan?.reasons)
  const names = moved.slice(0, 2).map(c => c.name).join(', ') + (moved.length > 2 ? ` +${moved.length - 2}` : '')
  return `${GLYPH[card.status]} ${LABEL[card.status]} (${names}${why ? ': ' + why : ''})`
}

// Run-level failure kinds (the run's `error` object) in words: a run that
// failed before any row is not an op error, so it names the stage instead.
const FAILED = { Definition: 'Could not plan this run', Storage: 'Storage failed', Worker: 'Worker failed', Cancelled: 'Cancelled' }

/** The run-level failures of a run as error rows for the Errors drawer. */
export function runFailures(run) {
  const error = run?.error
  if (!error) return []
  const entries = typeof error === 'string' ? [['Run', error]] : Object.entries(error)
  return entries.map(([kind, text]) => ({ error_type: FAILED[kind] || `Run failed (${kind})`,
    message: typeof text === 'string' ? text : JSON.stringify(text) }))
}

/**
 * Why `starts` would not be reused: walk upstream through inputs that are
 * not reused, and return each operation with a cause of its own (code,
 * arguments, new source rows, …), nearest first. "An input changed", and new
 * rows coming from a changed input, are not causes: the walk continues there.
 * What a loop's body makes has the causes of the loop, which is planned as one operation.
 */
export function causes(starts, nodes) {
  const byId = new Map(nodes instanceof Map ? nodes : nodes.map(n => [n.id, n]))
  for (const n of [...byId.values()]) for (const { node } of n.loops ?? []) byId.set(node.id, node)
  const whole = n => n.loops?.[0].node ?? n
  const found = [], seen = new Set()
  let level = starts.filter(Boolean).map(whole)
  for (let depth = 0; level.length; depth++) {
    const next = []
    for (const n of level) {
      if (seen.has(n.id)) continue
      seen.add(n.id)
      const reasons = n.plan?.reasons || []
      const upstream = (n.inputs || []).map(e => byId.get(e.id)).filter(Boolean).map(whole).filter(up => up.status && up.status !== 'reuse')
      // New rows that arrive from a changed input pass through; they are
      // a cause only where no input upstream changed (the source of the rows).
      const passing = r => r === 'UpstreamChanged' || (r === 'NewInputChunks' && upstream.length > 0)
      const own = reasons.filter(r => !passing(r))
      if (own.length) found.push({ node: n, reasons: own.map(reasonText), depth })
      if (reasons.some(passing)) next.push(...upstream)
    }
    level = next
  }
  return found
}

/**
 * Run state names: `Running`, `Queued`, `{Succeeded: commit}`, `{Failed: …}`, …
 * @param {import('./lib/types.js').RunProgress | null | undefined} progress
 * @returns {string}
 */
export function runStatus(progress) {
  const raw = progress?.state
  const name = (typeof raw === 'string' ? raw : Object.keys(raw || {})[0] || '').toLowerCase()
  return name === 'queued' ? 'running' : name
}
/** @param {import('./lib/types.js').RunObservation | null | undefined} run */
export const live = run => runStatus(run?.progress) === 'running'
/**
 * The later of two answers about one run, which may arrive in another order than they were given. `b` when they do not say.
 * @template {import('./lib/types.js').RunObservation} R @param {R} a @param {R} b
 */
export function later(a, b) {
  if (!live(a) || !live(b)) return live(a) ? b : a
  const told = run => [run.live?.elapsed_ms ?? 0, run.progress.completed_rows ?? 0], [x, y] = [told(a), told(b)]
  return (x[0] - y[0] || x[1] - y[1]) > 0 ? a : b
}
