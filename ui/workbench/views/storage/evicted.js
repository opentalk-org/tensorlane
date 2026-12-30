// Outputs collection withdrew, as the owner reports them: the `evicted`
// list of a `state` answer (one per stored output of the viewed commit) and
// the typed answer of a read that hit one. Each carries the collection's
// note when it was recorded: when, why, and which collection.
import { h, icon } from '../../lib/h.js'
import { state, set } from '../../lib/store.js'
import { show } from '../../host.js'
import { mayRun, startRun } from '../../launch.js'
import { toast } from '../../shell/toast.js'
import { when, tableName, short } from '../../lib/format.js'

const REASON = { ttl: 'ttl', break_even: 'break-even', budget: 'budget', drop: 'dropped' }

/** "evicted by GC Dec 21, 9:14 AM: ttl", or without a note, "evicted by GC". */
export function evictedText(note) {
  if (!note) return 'evicted by GC'
  const why = note.reason === 'drop' && note.target ? `tl gc --drop ${note.target}` : REASON[note.reason] ?? note.reason
  return `evicted by GC ${when(note.at)}: ${why}`
}

const key = (node, port) => node + '|' + (port ?? '')

/** Evicted outputs of the viewed commit, by `node|port`. */
export function evictedOutputs(data = state.data) {
  return new Map((data?.evicted || []).map(e => [key(e.node, e.port), e]))
}

/** The eviction of a table (its row output, else its first evicted column), or null. */
export function tableEviction(table, outputs = evictedOutputs()) {
  if (!table) return null
  const row = outputs.get(key(table.row.node, table.row.port))
  if (row) return row
  for (const [column, r] of Object.entries(table.producers || {})) {
    const hit = outputs.get(key(r.node, r.port))
    if (hit) return { ...hit, column }
  }
  return null
}

/**
 * History marks: an output collection withdrew reads `evicted`, never "not
 * stored" or an error. A table keeps its other stored columns readable.
 */
export function applyEvicted(data) {
  const outputs = evictedOutputs(data)
  if (!outputs.size) return
  const evictedNodes = new Map([...outputs.values()].map(e => [e.node, e]))
  // The `tables` system table still lists a withdrawn output's metadata:
  // its rows are gone, so it is evicted, not stored.
  for (const t of data.tables) {
    t.evicted = tableEviction(t, outputs)
    if (t.evicted && !t.evicted.column) { t.stored = false; t.rows = undefined }
  }
  for (const n of data.nodes) {
    const hit = evictedNodes.get(n.id)
    if (hit) { n.status = 'evicted'; n.evicted = hit.note ?? null; n.rows = undefined }
  }
}

/**
 * Whether the viewed commit keeps only its code: every stored output it
 * produced was withdrawn. Sources are never collected, so they do not count.
 */
export function codeOnly(data = state.data) {
  const stored = (data?.tables || []).filter(t => !t.temp && (t.stored || t.evicted))
  return stored.length > 0 && stored.every(t => t.evicted && !t.stored)
}

/**
 * Show the plan with the table selected. A plan of the whole file reuses a
 * final result and leaves an evicted intermediate under it alone; running
 * the table itself (`tl run <table>`) recomputes exactly what was evicted.
 */
export function showPlan(table) {
  set({ view: 'run', tab: 'lineage', sel: table ? { table, node: state.data?.tables.find(t => t.name === table)?.node } : state.sel })
  show(state.data.commit, true)
}

/** `tl run <table>` at the head: the owner plans it and recomputes the evicted stages. */
async function runTable(table) {
  try { toast(`Rebuilding ${tableName(table)} (${short(await startRun({ target: table }))})`) } catch (e) { toast(e.message, 'error') }
}

/** The Data tab's state for an evicted table, with what brings it back. */
export function evictedPanel(table, eviction) {
  const intermediate = (state.data?.tables || []).some(t => t.name !== table && !t.evicted && t.stored)
  const older = state.data && state.data.commit !== state.data.head
  return h('div.state.evicted',
    icon('disk'),
    h('strong', tableName(table) + (eviction.column ? '.' + eviction.column : '') + ' was evicted by GC'),
    h('span.faint', evictedText(eviction.note).replace(/^evicted by GC ?/, ''), eviction.note?.principal ? `, by ${eviction.note.principal}` : ''),
    h('div.row',
      older
        ? h('button.btn.primary', { onClick: () => showPlan(table) }, icon('refresh'), 'Plan this run\'s code')
        : mayRun() && h('button.btn.primary', { onClick: () => runTable(table) }, icon('refresh'), intermediate ? 'Rebuild intermediate' : 'Rebuild'),
      !older && h('button.btn.outline', { onClick: () => showPlan(table) }, 'Show plan'),
      h('button.btn.outline', { onClick: () => set({ view: 'storage' }) }, icon('disk'), 'Storage')))
}

/** A read answered "evicted": the matching output of this table, or null. */
export function readEviction(table, error) {
  if (!error?.evicted) return null
  const t = state.data?.tables.find(x => x.name === table)
  return tableEviction(t, new Map(error.evicted.map(e => [key(e.node, e.port), e])))
}

/** Banner for a commit that keeps only its code (History and Data). */
export function codeOnlyBanner() {
  if (!codeOnly()) return null
  return h('div.sto-banner', icon('disk'),
    h('span', 'Code only'),
    h('span.grow'), h('button.btn.small.outline', { onClick: () => showPlan() }, 'Plan this run\'s code'))
}

