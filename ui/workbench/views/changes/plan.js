// The Run Plan of one preset, file or table: what running it would compute and why, before it runs and while it does.
// The Changes page shows it (page.js) with the same lists, graph and diffs as a comparison.
//   - At the branch head the plan is of the checkout, or of the head's own code where nothing was edited.
//   - An earlier version is planned as it would run: its code and data, into a new branch.
import { state, set } from '../../lib/store.js'
import { db, LOCAL } from '../../host.js'
import { applyLive, applyPlan, live, nodeIds, runStatus } from '../../modes.js'
import { indexPlan, volume } from '../../../ide/plan.js'
import { short, tableName } from '../../lib/format.js'
import { defaultTarget, pickTarget, targets } from '../../shell/runtarget.js'
import { atHead } from '../../launch.js'
import { patiently, programAt } from './model.js'
import { isCached, isComputed, operations, tables } from './impact.js'

/**
 * Show what running `target` would compute, with the controls to do it.
 * @param {string | null} target
 * @param {{ mode?: 'run' | 'try' | 'watch' }} [options]
 */
export function openRunPlan(target, { mode = 'run' } = {}) {
  if (!target) return
  // What Run already says needs no pick. Try also takes one column, which Run cannot stand for.
  if (target !== defaultTarget(state.data) && Object.values(targets(state.data)).flat().includes(target)) pickTarget(target)
  set({ view: 'compare', changes: { target, ...(mode !== 'run' ? { mode } : {}) } })
}

/** The revisions a plan compares: the head and its local edits, else one version with itself. */
export function plannedPair(data) {
  if (atHead(data) && state.local) return { a: state.local.head, b: LOCAL }
  return { a: data.commit, b: data.commit }
}

/** A name for the branch that an earlier version runs into. */
export function newBranch(data) {
  const taken = branchNames(data), name = `${data.branch}-${short(data.commit)}`
  let next = name
  for (let n = 2; taken.has(next); n++) next = `${name}-${n}`
  return next
}
export const branchNames = data => new Set(['main', data.branch, ...(data.branches ?? []).map(b => typeof b === 'string' ? b : b.name)])

/** The owner's plan of `target`: at the head for its branch, else of the earlier version for the new branch `into`. */
const planTarget = (target, data, into, signal) => patiently(() => db(data.branch).plan(target,
  { signal, ...!atHead(data) && { commit: data.commit, from: data.commit, branch: into || newBranch(data) } }), signal)

/** Ask for both sides' programs and the plan, while the changed files are still being read. Whoever needs the answer
    hears of an error; without the files nobody may. `signal` stops the plan. */
export function askPlan({ a, b, target, into }, data, signal) {
  const asked = Promise.all([programAt(a), programAt(b), planTarget(target, data, into, signal)])
  asked.catch(() => {})
  return asked
}

/** Everything a Run Plan shows beside the changed files, from what `askPlan` asked for. */
export async function planDetails({ list, target }, asked) {
  const [before, after, summary] = await asked
  // What only a reused result was made of is left alone, whatever state it is in.
  const nodes = summary.nodes.map(n => n.pruned ? { ...n, state: 'Cached', reasons: [] } : n)
  const marked = { tables: after.tables, nodes: after.nodes.map(n => ({ ...n })) }
  applyPlan(marked, [{ file: target, summary: { ...summary, nodes } }])
  const plan = { nodes: marked.nodes }
  const ops = operations({ before, after, list, plan, run: null, ran: null }), work = volumes(summary, after.tables)
  for (const op of ops) op.volume = work.get(op.id) ?? null
  const planned = new Set(ops.filter(isComputed).map(op => op.id))
  const reached = tables({ before, after, list, local: true, plan })
  for (const t of reached) t.changed &&= t.producers.some(id => planned.has(id))
  return { before, after, plan, summary, ops, tables: reached, local: true }
}

/** `node id → what its stages read`, as far as the plan knows it. */
function volumes({ nodes, stages }, tables) {
  const idOf = nodeIds(tables), found = new Map()
  for (const [node, work] of indexPlan({ nodes, stages }).stages)
    found.set(idOf(node.name), [...new Set(work.map(stage => volume(stage)))].join('\n'))
  return found
}

/** The targets that the message of `run` names as `startRun` writes it, several where tables share a name. None for words of somebody's own, such as `run fast`. */
export function namedBy(run, data) {
  const name = /^(?:run|continuous) (\S+)$/.exec(run?.run_message ?? '')?.[1]
  if (!name) return []
  const { presets, files, tables } = targets(data), whole = [...presets, ...files, ...tables].find(target => target === name)
  return whole ? [whole] : tables.filter(target => tableName(target) === name)
}

/** Whether `run` says itself that it is of something else than the target of `view`: its plan is another one, and its message names another target. */
function isOther(run, { target, summary }, data) {
  if (run.plan_hash && run.plan_hash === summary?.plan_hash) return false
  const named = namedBy(run, data)
  return named.length > 0 && !named.includes(target)
}

/**
 * What failed in `run`, by operation. A failure names its call, `<run>/<operation>/<part>`: an operation that has changed
 * since has another ID and is not meant. Without a call there is only the table it writes, which tells as long as
 * nothing changed.
 */
function failedIn(run, view) {
  const idOf = nodeIds(view.after?.tables), byId = new Map((view.ops ?? []).map(op => [op.id, op])), found = {}
  for (const [label, list] of Object.entries(run.failures ?? {})) {
    const called = list.map(f => f.call?.split('/')[1]).filter(Boolean), op = byId.get(idOf(label))
    if (called.length) for (const id of called) found[id] = list
    else if (op && !op.edited && !op.code && !op.reasons.includes('an input changed')) found[op.id] = list
  }
  return found
}

/**
 * Say on each planned operation of `view` what `run` is doing with it. The plan's own word stays beside it.
 * A run of this very plan also says what still waits; of another one only what it names is known. A run of another
 * branch, as a try is, or of another target says nothing here, and none does at an earlier version.
 */
export function markLive(view, run, data) {
  const here = Boolean(run) && atHead(data) && run.branch === data.branch && !isOther(run, view, data), on = here && live(run)
  const failed = here ? failedIn(run, view) : {}
  // What stopped the head's last run stays marked until the next one.
  const failures = ['failed', 'partial'].includes(runStatus(run?.progress)) ? failed : {}
  const same = on && run.plan_hash === view.summary?.plan_hash, ops = run?.live?.ops ?? {}
  const marked = { nodes: (view.plan?.nodes ?? []).map(n => ({ ...n })) }
  if (on) applyLive(marked, { ops, failures: failed })
  const now = new Map(marked.nodes.map(n => [n.id, n]))
  for (const op of view.ops ?? []) {
    // The run may be of more than this target: what it names is shown, also outside the plan.
    const n = now.get(op.id), known = on && n && (Object.hasOwn(ops, op.id) || op.inPlan && same)
    op.active = on
    op.failures = failed[op.id] ?? []
    op.live = known ? { status: n.status, calls: n.live?.calls ?? null, rows: n.live?.rows ?? null }
      : op.inPlan && Object.hasOwn(failures, op.id) ? { status: 'failed', calls: null, rows: null } : null
  }
}

/** The numbers of a plan: what it computes, what it reuses, and the cost as far as earlier runs tell. */
export const planCounts = ({ ops, summary }) => ({
  compute: ops.filter(isComputed).length, cached: ops.filter(isCached).length,
  seconds: summary?.est_worker_s || 0, usd: summary?.est_usd || 0 })
