// What the Changes view shows between two revisions A → B, all from the
// owner: the SDK's `changes` (the engine path of `tl diff`: Git's diff of the
// archived sources, op_hash, output and metric changes), each side's program
// and file roles (editor requests at that revision), B's run records (`calls`,
// `errors`, `jobs`) and, for Local changes, the plan. Nothing is diffed here.
// A revision is a commit ID, `LOCAL` (the checkout) or null (before the first run).
import { state } from '../../lib/store.js'
import { db, sql as read, programOf, versionOf, LOCAL } from '../../host.js'
import { PlanStale } from '../../sdk/index.js'
import { rows } from '../runs/commits.js'
import { short, when } from '../../lib/format.js'
import { applyPlan, planTotals } from '../../modes.js'

const EMPTY = { files: [], legend: [], tables: [], nodes: [] }

/** A revision as people know it: its run's title, branch and time. Its commit is only in `detail`. */
export function nameOf(rev) {
  if (rev === LOCAL) return { title: 'Local changes', detail: 'The checkout, not run' }
  if (rev == null) return { title: 'Before the first run', detail: '' }
  const c = rows().find(r => r.commit === rev)
  if (!c) return { title: 'Run ' + short(rev), detail: rev }
  return { title: c.title, branch: c.branch, at: c.created_at, status: c.status,
    detail: [c.title, c.branch, when(c.created_at), short(c.git_sha || c.commit)].filter(Boolean).join('\n') }
}

/** The parent of B, a version of `branch`: null for a first commit, undefined when B is unknown. */
export async function parentOf(rev, branch = state.branch) {
  if (rev === LOCAL) return state.local?.head ?? state.data?.head ?? null
  const known = rows().find(c => c.commit === rev)
  if (known) return known.parent ?? null
  const [entry] = await db(branch).log({ at: rev, limit: 1 })
  if (entry?.commit !== rev) throw Error(`Unknown commit ${short(rev)}`)
  return entry.parent ?? null
}

// Answers for two commits never change; a pair with Local changes is keyed
// by the checkout's fingerprint, so an edit on disk reads anew.
const answers = new Map()
function once(key, load) {
  if (!answers.has(key)) {
    answers.set(key, load().catch(e => { answers.delete(key); throw e }))
    if (answers.size > 48) answers.delete(answers.keys().next().value)
  }
  return answers.get(key)
}
const keyOf = rev => rev === LOCAL ? 'local:' + (state.local?.fingerprint ?? '') : String(rev)

/** The owner answers PlanStale while a publication holds the catalog: ask again, until `signal` says that nobody waits.
    @template T @param {() => Promise<T>} ask @param {AbortSignal} [signal] @returns {Promise<T>} */
export async function patiently(ask, signal) {
  for (let attempt = 0; ; attempt++) {
    signal?.throwIfAborted()
    try { return await ask() } catch (e) {
      if (!(e instanceof PlanStale) || attempt >= 4) throw e
      await new Promise((resume, stop) => {
        const pause = setTimeout(resume, 250 * (attempt + 1))
        signal?.addEventListener('abort', () => { clearTimeout(pause); stop(signal.reason) }, { once: true })
      })
    }
  }
}
async function changes(a, b, file) {
  const [from, to] = [await versionOf(a), await versionOf(b)]
  return patiently(() => db().changes(from, to, file))
}

/** `{files, truncated, data?}`: the changed files, and for two commits `tl diff`'s data. */
export const listOf = (a, b) => once(`list ${keyOf(a)} ${keyOf(b)}`,
  () => changes(a, b))

/** One page of a file's hunks (`next` continues); the first page carries both texts. */
export const pageOf = (a, b, file, from = 0) => once(`page ${keyOf(a)} ${keyOf(b)} ${file.path} ${from}`,
  () => changes(a, b, { path: file.path, oldPath: file.old_path, line: from }))

/** A side's program (sources, tables, nodes with locations), as the workspace loads it. */
export const programAt = rev => rev == null ? Promise.resolve(EMPTY) : programOf(rev)

/** `path → {role, ops}` at a revision (tensorlane/fileRoles), or an empty map before the first run. */
export const rolesAt = rev => rev == null ? Promise.resolve(new Map()) : once('roles ' + keyOf(rev), async () => {
  const [answer] = await db().code.editor([{ path: '', method: 'tensorlane/fileRoles', params: {} }], { at: await versionOf(rev) })
  if (answer.error) throw Error(answer.error)
  return new Map(answer.result.files.map(f => [f.path, f]))
})

const quote = s => `'${String(s).replace(/'/g, "''")}'`
const sql = statement => read(statement, { latest: true, whole: true })

/**
 * What B's own run did, from its run records: per operation the calls by
 * status, rows in, out and reused, worker seconds and failures, and the
 * cache program it ran with (`jobs.options`).
 */
export const runOf = runId => once('run ' + runId, async () => {
  const [calls, errors, job] = await Promise.all([
    sql(`SELECT op, status, count(*) AS calls, sum(rows_in) AS rows_in, sum(rows_out) AS rows_out,
      sum(rows_cached) AS rows_cached, sum(worker_s) AS worker_s FROM calls WHERE job = ${quote(runId)} GROUP BY op, status`),
    sql(`SELECT op, count(*) AS errors FROM errors WHERE job = ${quote(runId)} GROUP BY op`),
    sql(`SELECT options FROM jobs WHERE id = ${quote(runId)}`),
  ])
  const ops = new Map()
  for (const r of calls.rows) {
    const o = ops.get(r.op) || { calls: 0, rows_in: 0, rows_out: 0, rows_cached: 0, worker_s: 0, failed: 0, errors: 0 }
    o.calls += Number(r.calls)
    for (const k of ['rows_in', 'rows_out', 'rows_cached', 'worker_s']) o[k] += Number(r[k] || 0)
    if (r.status === 'failed') o.failed += Number(r.calls)
    ops.set(r.op, o)
  }
  for (const r of errors.rows) {
    const o = ops.get(r.op) || { calls: 0, rows_in: 0, rows_out: 0, rows_cached: 0, worker_s: 0, failed: 0, errors: 0 }
    o.errors = Number(r.errors)
    ops.set(r.op, o)
  }
  let options = job.rows[0]?.options ?? null
  try { if (typeof options === 'string') options = JSON.parse(options) } catch { /* shown as text */ }
  return { ops, options }
})

/** The plan of Local changes: B's nodes marked reuse or recompute with the planner's reasons. */
export const planOf = () => once('plan ' + keyOf(LOCAL), async () => {
  const [planned, program] = await Promise.all([db().planFiles(), programOf(LOCAL)])
  const data = { ...program, nodes: program.nodes.map(n => ({ ...n })) }
  applyPlan(data, planned.plans)
  return { nodes: data.nodes, errors: planned.plans.filter(p => p.error), seconds: planTotals(planned.plans).seconds }
})
