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
}

/** Every failed assignment of a run, `{op, sequence, call, worker, attempts, rows}`, first failure first. */
export const failedAssignments = run => Object.entries(run?.failures || {})
  .flatMap(([op, list]) => list.map(f => ({ op, ...f }))).sort((a, b) => a.sequence - b.sequence)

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

/**
 * A table card's mark: the most expensive of its row producer and column
 * producers. When a column, not the row, sets it, the text names the columns,
 * e.g. "recompute: snr_db operation code changed".
 */
export function describeCard(card, nodes) {
  const byId = nodes instanceof Map ? nodes : new Map(nodes.map(n => [n.id, n]))
  const row = card.rowNode || card.op
  const status = card.status || row?.status
  if (!status || !card.columns?.length || row?.status === status) return describe(row || card, card.rows)
  const moved = card.columns.filter(c => c.producer !== card.row?.node && byId.get(c.producer)?.status === status)
  const why = moved.map(c => {
    const reasons = byId.get(c.producer)?.plan?.reasons || []
    return reasons.length ? `${c.name}: ${reasons.map(reasonText).join(', ')}` : c.name
  })
  return `${LABEL[status] || status}: ${why.slice(0, 3).join('; ')}${why.length > 3 ? ` +${why.length - 3}` : ''}`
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
  const row = card.rowNode || card.op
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
 */
export function causes(starts, nodes) {
  const byId = nodes instanceof Map ? nodes : new Map(nodes.map(n => [n.id, n]))
  const found = [], seen = new Set()
  let level = starts.filter(Boolean)
  for (let depth = 0; level.length; depth++) {
    const next = []
    for (const n of level) {
      if (seen.has(n.id)) continue
      seen.add(n.id)
      const reasons = n.plan?.reasons || []
      const upstream = (n.inputs || []).map(e => byId.get(e.id)).filter(up => up?.status && up.status !== 'reuse')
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
