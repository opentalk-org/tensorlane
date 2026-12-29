// The one place that talks to the owner, through the SDK: the connection, the
// run poller and request ordering stay here.
import { send } from '../session.js'
import { NotFound, Project, Server, Wire } from './sdk/index.js'
import { state, set, on, replacing } from './lib/store.js'
import { editor, program } from './program.js'
import { applyPlan, applyLive } from './modes.js'
import { inspection } from '../ide/data.js'
import { bounded, inspect, query } from './inspect.js'
import { applyEvicted } from './views/storage/evicted.js'

let serial = 0, poller, runBranch = null, authBase = '/api/', authToken = null, address = null
let wire, reads, granted = null
const opened = new Map()
/** The project through the SDK (docs/sdk.md), on the selected branch. What one branch watches shares a connection. */
export function db(branch = state.branch) {
  if (!opened.has(branch)) opened.set(branch, new Project(wire, branch ?? undefined))
  return opened.get(branch)
}
const fetcher = (url, init) => send(url, { ...init, redirect: 'error' })
const wireOf = (project, token, fetch = fetcher) => new Wire(() => ({ url: '', project, token, fetch }))
/** The calls of this window that span projects. */
export const site = (token = authToken) => new Server(token => ({ url: '', token, fetch: fetcher }), [token])
/** Another project of this window, on its own branch. */
export const otherProject = (name, branch, token = authToken) => new Project(wireOf(name, token), branch)

/** `project` is the project's name in the shared API. */
export function connect(base, token, project = null) {
  address = project
  authBase = base
  authToken = token
  opened.clear()
  // Another project may have the same branches, and even the same commits.
  programs.clear()
  granted = localSource = runBranch = null
  fixed = false
  wire = wireOf(project, token)
  reads = wireOf(project, token, bounded(fetcher))
}
export const connectionMeta = () => ({ base: authBase, hasToken: Boolean(authToken) })
export const sessionToken = () => authToken
export const projectName = () => address

/** Reads of one commit as the grid pages, traces and queries them. */
const readerOf = ({ branch, commit, head }) => inspection(
  { inspect: (statement, read, signal) => inspect(new Project(reads, branch), statement, read, signal) }, commit, commit === head)
const reader = () => readerOf({ ...state.data, branch: state.branch })
const sqlAt = (data, statement, signal) => readerOf(data).request('sql', { sql: statement }, signal)
/** A page of a table, or its columns' statistics. */
export const tableRows = (request, signal) => reader().request('rows', request, signal)
export const trace = (target, signal) => reader().request('trace', target, signal)
/** SQL over the shown commit or, with `latest`, over the branch head, where the system tables of all runs are. */
export async function sql(statement, { latest = false, branch = state.branch, signal = /** @type {AbortSignal} */ (undefined) } = {}) {
  if (!latest) return sqlAt({ ...state.data, branch }, statement, signal)
  const { columns, rows, truncated } = await query(new Project(reads, branch), statement, signal)
  return { columns: columns.map(c => c.name), types: columns.map(c => c.type), rows, truncated }
}

/**
 * The Local changes revision: the checkout, frozen as `tl plan` freezes it
 * and planned against the branch head. It has no commit and stores nothing;
 * `state.local` is set while its source differs from the head's (see
 * `checkPlan`). The sentinel
 * never reaches the owner: reads of its code name the frozen source as
 * their version, and data reads see the head it is planned against.
 */
export const LOCAL = 'local'
/** The files on disk now, as the SDK names them. They need not compile. */
export const CHECKOUT = { checkout: true }
let localSource = null
const frozen = async () => localSource ?? (localSource = (await db().planFiles()).source)
/** A revision as the SDK names a version: null is before the first run. */
export const versionOf = async rev => rev === LOCAL ? frozen() : rev ?? null
/** Editor requests at the commit the workspace shows. */
export const ask = (requests, signal) => editor(db(), requests, { at: state.data?.commit ?? undefined, signal })

/** The revision the workspace shows: a commit, or `LOCAL`. */
export const revisionOf = d => d?.checkout && state.local ? LOCAL : d?.commit

// Views and app manifests use the displayed source. Local changes still
// query the saved data of the head they were planned against. During a
// switch, never pair the new selection with the previous load's commit.
export function sourceSnapshot() {
  const d = state.data
  if (!d || d.branch !== state.branch) return null
  if (state.commit === LOCAL ? !d.checkout : d.commit !== (state.commit || d.head)) return null
  const local = state.commit === LOCAL || revisionOf(d) === LOCAL
  const query = new URLSearchParams({ branch: d.branch })
  if (local) query.set('local', '1')
  else if (d.commit) query.set('commit', d.commit)
  return { branch: d.branch, commit: d.commit, local, query: '?' + query, at: local ? CHECKOUT : d.commit,
    fingerprint: local ? d.fingerprint : null }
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

// A commit's or frozen tree's program never changes; the last few stay loaded.
const programs = new Map()
function cached(key, loader) {
  if (!programs.has(key)) {
    programs.set(key, loader().catch(error => { programs.delete(key); throw error }))
    if (programs.size > 4) programs.delete(programs.keys().next().value)
  }
  return programs.get(key)
}
function programAt(data) {
  return cached(data.branch + '@' + data.commit, () => data.commit
    ? program(requests => editor(db(data.branch), requests, { at: data.commit }), statement => sqlAt(data, statement)) : Promise.resolve({ files: [], legend: [], tables: [], nodes: [] }))
}
// A plan and an active run read the source the owner froze for the plan, and stored
// row counts at the branch head (unpinned, like `tl sql`).
function programOfSource(branch, source) {
  return cached(branch + '#' + JSON.stringify(source), () => program(
    requests => editor(db(branch), requests, { at: source }), statement => sql(statement, { latest: true, branch }).catch(unborn({ rows: [] }))))
}

/** The program of another revision, from the same cache as the selected one. */
export const programOf = async commit => commit === LOCAL
  ? programOfSource(state.branch, await frozen()) : programAt({ branch: state.branch, commit })

/** What the page may offer. It does not change while the page is open. */
const permissions = () => granted ??= db().permissions().then(names => new Set(names)).catch(error => { granted = null; throw error })

/** `fallback` for what a branch without a version does not have yet. */
const unborn = fallback => error => { if (error instanceof NotFound) return fallback; throw error }

/** The commit to show, or the head, with what the frame lists beside it. `evicted` is still on its way. */
async function version(branch, picked) {
  const project = db(branch)
  const [[newest], [entry], branches, resources, run, may] = await Promise.all([
    project.log({ limit: 1 }).catch(unborn([])), picked ? project.log({ at: picked, limit: 1 }) : [], project.branches(), project.resources(),
    project.runs.latest().then(latest => latest.info, unborn(null)), permissions()])
  const shown = picked ? entry : newest, commit = shown?.commit ?? null
  const evicted = commit ? project.storage.evicted({ at: commit }).then(answer => answer.evicted) : null
  evicted?.catch(() => {})   // reported where it is awaited
  return { branch, commit, head: newest?.commit ?? null, git_sha: shown?.git_sha ?? null, run_id: shown?.run_id ?? null, branches, resources, run, evicted,
    can_collect: may.has('storage'), can_manage: may.has('storage'), can_edit: may.has('branches') }
}

/**
 * Load the selected revision; it alone decides what the graph's marks say.
 * Local changes read as their plan. A picked commit reads as what it stored,
 * or, with `again`, as the plan of its recorded code against the branch
 * head. Following the branch (no commit picked) shows its active run, else
 * what its head stored. Later loads supersede earlier ones. A `quiet` load (a
 * replan after an edit on disk) keeps the shown plan and connection state; if
 * it fails, the plan stays and carries the error.
 */
export async function load({ quiet = false } = {}) {
  const id = ++serial
  clearTimeout(follower)
  if (!quiet) set({ conn: { ...state.conn, status: state.data ? 'refreshing' : 'connecting', error: null } })
  try {
    const local = state.commit === LOCAL
    const { evicted, ...meta } = await version(state.branch, local ? null : state.commit)
    // A run just started here may not be in the owner's answer yet; other
    // branches' runs say nothing about this one.
    const known = runBranch === meta.branch ? state.run : null
    const run = meta.head !== meta.commit || (live(known) && known.progress.run !== meta.run?.progress?.run) ? known : meta.run
    const again = !local && Boolean(state.commit) && state.again
    const mode = local || again ? 'plan' : !state.commit && live(run) ? 'live' : 'history'
    let data
    if (mode === 'history') {
      const loaded = await programAt(meta)
      // Nodes are copied per load: a failed run on the head marks the nodes it reported.
      data = { ...meta, ...loaded, evicted: await evicted, mode, nodes: loaded.nodes.map(n => ({ ...n })) }
      applyEvicted(data)
      if (data.head === data.commit && run?.failures)
        for (const n of data.nodes) if (Object.hasOwn(run.failures, n.id)) n.status = 'failed'
    } else {
      // Without a commit the owner plans the checkout, which an active run froze too.
      // Edits made since an active run started may not compile; the run is then
      // drawn on the head's graph.
      const planned = await db(meta.branch).planFiles({ commit: again ? meta.commit : undefined }).catch(error => {
        if (mode !== 'live') throw error
        return { plans: [], source: null, replanError: error.message }
      })
      if (!again) localSource = planned.source
      const loaded = planned.source ? await programOfSource(meta.branch, planned.source) : await programAt(meta)
      data = { ...meta, ...loaded, evicted: await evicted, mode, checkout: local, plans: planned.plans, hosted: planned.hosted, replanError: planned.replanError,
        fingerprint: planned.fingerprint, nodes: loaded.nodes.map(n => ({ ...n })) }
      applyPlan(data, planned.plans)
      if (mode === 'live') applyLive(data, { ops: run.live?.ops, failures: run.failures })
    }
    if (id !== serial) return
    runBranch = data.branch
    data.project = address
    set({ data, branch: data.branch, conn: { status: 'ready', error: null }, run })
    watch()
    // The plan carries its fingerprint: the first check can wait.
    followDelay = FOLLOW_MS[0]
    follow()
  } catch (error) {
    if (id !== serial) return
    if (quiet && state.data) {
      // Often transient: files changed while the owner froze them. Retry later.
      set({ data: { ...state.data, replanError: error?.message || String(error) } })
      follow()
    } else set({ conn: { status: 'error', error } })
  }
}

// The checkout is followed whatever is shown, while Auto-refresh is on and the
// tab is visible. The owner answers with a fingerprint of file stats over
// the checkout a plan freezes (no file is read), the branch head, and whether
// the checkout's source differs from the head's (frozen and compared only
// when the fingerprint or the head moved). That difference is the Local changes revision; the shown
// plan of the checkout is redone only when the fingerprint differs from the
// one it carries. A hosted owner has no checkout: it answers `fixed` and is
// never polled again. The interval doubles while nothing changes and resets
// on a change or a return.
const FOLLOW_MS = [1000, 8000]
let follower, followDelay = FOLLOW_MS[0], fixed = false
const following = () => !fixed && state.data && state.live && !document.hidden && state.conn.status === 'ready'

/** Schedule the next check; `now` checks at once and restarts the backoff. */
export function follow(now = false) {
  clearTimeout(follower)
  if (!following()) return
  if (now) followDelay = FOLLOW_MS[0]
  const delay = now ? 0 : followDelay
  followDelay = Math.min(followDelay * 2, FOLLOW_MS[1])
  follower = setTimeout(checkPlan, delay)
}

/** Keep whether the checkout differs from the head, as the owner just answered. */
function noteLocal(answer) {
  // Before the first run there is no head to differ from: the checkout is all there is.
  const local = answer.local || !answer.head ? { fingerprint: answer.fingerprint, head: answer.head } : null
  if (local?.fingerprint !== state.local?.fingerprint || local?.head !== state.local?.head) set({ local })
  return local
}
/** Show the newest run and checkout now: following is slower, and stops in a hidden tab. */
export async function catchUp() {
  const d = state.data
  /** @type {any} */
  let answer
  try { answer = await db().planFingerprint() } catch { return }   // sources that cannot be frozen: the plan says why
  if (answer.fixed || d !== state.data) return
  noteLocal(answer)
  const follows = !state.commit || state.commit === LOCAL
  if (follows && answer.head !== d.head || d.checkout && answer.fingerprint !== d.fingerprint) await load({ quiet: true })
}

async function checkPlan() {
  if (!following()) return
  const id = serial, d = state.data
  let answer = null
  try {
    answer = await db().planFingerprint()
  } catch { /* The replan of a shown checkout plan reports the error. */ }
  // A newer load (or leaving the page) supersedes this check.
  if (id !== serial || !following()) return
  if (answer?.fixed) { fixed = true; return set({ local: null }) }
  if (answer) {
    const local = noteLocal(answer)
    if (!answer.head && !state.commit) return replacing(() => set({ commit: LOCAL }))
    // A run published the same source, or the edit was undone: show the head.
    if (!local && state.commit === LOCAL) return replacing(() => set({ commit: null }))
    // A run published elsewhere moved the head the page shows.
    if (answer.head !== d.head && (!state.commit || state.commit === LOCAL)) return load({ quiet: true })
  }
  if (d.mode === 'plan' && d.checkout && answer?.fingerprint !== d.fingerprint) await load({ quiet: true })
  else follow()
}
on(['live'], () => follow(true))
document.addEventListener('visibilitychange', () => follow(true))

/**
 * Show a revision of the branch: null follows it, LOCAL is the checkout and
 * `again` plans a commit's code instead of showing what it stored.
 */
export function show(commit, again = false) {
  const same = commit === state.commit
  set({ commit, again })
  if (same) load()   // a commit change loads by itself (begin.js)
}

/** What running the checkout would do; without Local changes, that is the head planned again. */
export async function showCheckoutPlan() {
  const { local } = await db().planFingerprint()
  show(local ? LOCAL : state.data.head, !local)
}

/** Follow a live run on the head; reload the commit when it finishes. */
function watch() {
  clearTimeout(poller)
  const run = state.run
  if (!live(run)) return
  poller = setTimeout(async () => {
    try {
      const { info: next } = await db().runs.get(run.progress.run)
      if (next.branch !== state.branch) return watch()   // the page has just left that branch
      set({ run: next })
      if (!live(next)) {
        // The finished run now reads as what it stored; a picked commit stays, and learns the new head.
        return load()
      }
      // The marks follow the live map of this same answer.
      if (state.data?.mode === 'live') {
        const data = { ...state.data, nodes: state.data.nodes.map(n => ({ ...n })) }
        applyLive(data, { ops: next.live?.ops, failures: next.failures })
        set({ data })
      }
      watch()
    } catch { watch() }
  }, document.hidden ? 6000 : 1500)
}

/**
 * Run a table at the head, as `tl run` does, or with the code and data of the
 * earlier `commit` into the other branch `to`. `keep` names the operation
 * whose stored results stay, and `rows` tries that many first rows.
 */
export async function startRun({ target, commit = state.data.commit, keep = null, to = null, rows = null }) {
  const earlier = commit !== state.data.head
  if (earlier && (!to || to === state.branch)) throw Error('An earlier version runs into another branch. Name one')
  const cache = keep ? `KEEP ${keep}` : null
  const { id } = await db().run(target, { ...earlier && { commit, from: commit, branch: to }, cache, tryRows: rows ?? null,
    message: cache ?? (rows ? '' : `run ${target.split(':')[1]}`) })
  set({ run: { progress: { run: id, state: 'Queued', completed_rows: 0 }, run_message: target } })
  runBranch = state.branch
  // Follow the branch: it shows the started run.
  show(null)
  return id
}

export async function startContinuousRun({ target, debounce_ms = 500 }) {
  const { id } = await db().run(target, { message: `continuous ${target}`, continuous: true, debounceMs: debounce_ms, idleTtlS: 300 })
  const info = { run_id: id, target, debounce_ms, started_at: Date.now() }
  set({ continuous: info })
  set({ run: { progress: { run: id, state: 'Running', completed_rows: 0 }, run_message: `${target} (continuous)` } })
  runBranch = state.branch
  show(null)
  return info
}

/** Stop a run. False when it was already ending. */
export const cancelRun = id => db().one('CancelRun', 'Cancelled', id)

export async function stopContinuousRun() {
  const active = state.continuous
  if (active) await cancelRun(active.run_id)
  set({ continuous: null })
}
