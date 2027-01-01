// The one place that talks to the owner, through the SDK: the connection, the
// run poller and request ordering stay here.
import { send } from '../session.js'
import { NotFound, PermissionDenied, Project, Server, Wire } from './sdk/index.js'
import { state, set, on, replacing } from './lib/store.js'
import { program } from './program.js'
import { applyPlan, asLive, later, live, markBodies } from './modes.js'
import { outdateTurn, stopTurns, takeTurn } from './turns.js'
import { inspection } from '../ide/data.js'
import { METADATA_BYTES, bounded, inspect, inspectWhole, query, queryWhole } from './inspect.js'
import { applyEvicted } from './views/storage/evicted.js'
export { live, runStatus } from './modes.js'

let serial = 0, runBranch = null, authToken = null, address = null
/** @typedef {InstanceType<typeof Project>} Opened */
let wire, reads, metadata, granted = null
/** @type {Map<string | null | undefined, Opened>} */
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
/** Another project of this window, on its own branch.
    @returns {Opened} */
export const otherProject = (name, branch, token = authToken) => new Project(wireOf(name, token), branch)

/** `project` is the project's name in the API. */
export function connect(token, project = null) {
  // Nothing that is still under way or to be asked is of this project.
  serial++
  clearTimeout(follower)
  stopTurns()
  address = project
  authToken = token
  opened.clear()
  // Another project may have the same branches, and even the same commits.
  programs.clear()
  granted = localSource = runBranch = followed = null
  fixed = false
  set({ continuous: {} })
  wire = wireOf(project, token)
  reads = wireOf(project, token, bounded(fetcher))
  metadata = wireOf(project, token, bounded(fetcher, METADATA_BYTES))
}
export const sessionToken = () => authToken
export const projectName = () => address

/** Reads of one commit as the grid pages, traces and queries them. */
const readerOf = ({ branch, commit, head }) => inspection(
  { inspect: (statement, read, signal) => inspect(new Project(reads, branch), statement, read, signal) }, commit, commit === head)
/** Reads of the shown version, or of `at`: a `{ branch, commit, head }` that was shown before or came after. */
const reader = at => readerOf({ ...state.data, branch: state.branch, ...at })
const sqlAt = (data, statement, signal) => readerOf(data).request('sql', { sql: statement }, signal)
/** A page of a table, or its columns' statistics. `at` pins the version, as in `reader`. */
export const tableRows = (request, signal, at = null) => reader(at).request('rows', request, signal)
export const trace = (target, signal) => reader().request('trace', target, signal)
/** SQL over the shown commit or, with `latest`, over the branch head, where the system tables of all runs are.
    An answer of one row for each operation is read `whole`, or fails. */
export async function sql(statement, { latest = false, whole = false, branch = state.branch, signal = /** @type {AbortSignal} */ (undefined) } = {}) {
  if (!latest) return sqlAt({ ...state.data, branch }, statement, signal)
  const { columns, rows, truncated } = whole ? await queryWhole(new Project(metadata, branch), statement, signal)
    : await query(new Project(reads, branch), statement, signal)
  return { columns: columns.map(c => c.name), types: columns.map(c => c.type), rows, truncated }
}

// Metadata is read whole or not at all: marks drawn from a part of it would be wrong.
const metadataAt = ({ branch, commit, head }, statement) => inspectWhole(new Project(metadata, branch), statement, { commit, live: commit === head })
const metadataNow = (branch, statement) => queryWhole(new Project(metadata, branch), statement)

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
export const CHECKOUT = /** @type {const} */ ({ checkout: true })
/** The checkout as the owner last froze it, or does now, for one branch and until its fingerprint moves (`noteLocal`).
    @type {{ branch: string, fingerprint: string | null, source: any } | null} */
let localSource = null
async function frozen() {
  const { branch } = state
  if (localSource?.branch !== branch) {
    const mine = localSource = { branch, fingerprint: null, source: null }
    mine.source = db(branch).planFiles({ sourceOnly: true }).then(({ source, fingerprint }) => { mine.fingerprint = fingerprint; return source },
      error => { if (localSource === mine) localSource = null; throw error })
  }
  return localSource.source
}
/** A revision as the SDK names a version: null is before the first run. */
export const versionOf = async rev => rev === LOCAL ? frozen() : rev ?? null
/** The version whose code the workspace shows: what the owner froze for its plan or run, or else the commit. */
export const codeOf = data => data?.source ?? data?.commit ?? undefined
/** Editor requests at that version. */
export const ask = (requests, signal) => db().code.editor(requests, { at: codeOf(state.data), signal })

/** The revision the workspace shows: a commit, or `LOCAL`. */
export const revisionOf = d => d?.checkout && state.local ? LOCAL : d?.commit

/** Whether what is loaded is the selected branch and version. During a switch it is still the last one. */
export function settled() {
  const d = state.data
  return Boolean(d) && d.branch === state.branch && (state.commit === LOCAL ? Boolean(d.checkout) : d.commit === (state.commit || d.head))
}

// Views and app manifests use the displayed source. Local changes still
// query the saved data of the head they were planned against. During a
// switch, never pair the new selection with the previous load's commit.
export function sourceSnapshot() {
  const d = state.data
  if (!settled()) return null
  const local = state.commit === LOCAL || revisionOf(d) === LOCAL
  const query = new URLSearchParams({ branch: d.branch })
  if (local) query.set('local', '1')
  else if (d.commit) query.set('commit', d.commit)
  return { branch: d.branch, commit: d.commit, local, query: '?' + query, at: local ? d.source : d.commit,
    fingerprint: local ? d.fingerprint : null }
}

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
    ? program(requests => db(data.branch).code.editor(requests, { at: data.commit }), statement => metadataAt(data, statement)) : Promise.resolve({ files: [], legend: [], tables: [], nodes: [], deps: {}, presets: [] }))
}
// A plan and an active run read the source the owner froze for the plan, and stored
// row counts at the branch head (unpinned, like `tl sql`).
function programOfSource(branch, source) {
  return cached(branch + '#' + JSON.stringify(source), () => program(
    requests => db(branch).code.editor(requests, { at: source }), statement => metadataNow(branch, statement).catch(unborn({ rows: [] }))))
}

/** The program of another revision, from the same cache as the selected one. */
export const programOf = async commit => commit === LOCAL
  ? programOfSource(state.branch, await frozen()) : programAt({ branch: state.branch, commit })

/** What the page may offer. It does not change while the page is open. */
const permissions = () => granted ??= db().permissions().then(names => new Set(names)).catch(error => { granted = null; throw error })

/** `fallback` for what a branch without a version does not have yet. */
const unborn = fallback => error => { if (error instanceof NotFound) return fallback; throw error }

/** `fallback` for what this token may not see. The rest of the page does not need it. */
const withheld = fallback => error => { if (error instanceof PermissionDenied) return fallback; throw error }

/** The commit to show, or the head, with what the frame lists beside it. `evicted` is still on its way. */
async function version(branch, picked) {
  const project = db(branch)
  const [[newest], [entry], branches, resources, run, may] = await Promise.all([
    project.log({ limit: 1 }).catch(unborn([])), picked ? project.log({ at: picked, limit: 1 }) : [], project.branches(), project.resources().catch(withheld(null)),
    project.runs.latest().then(latest => latest.info, unborn(null)), permissions()])
  const shown = picked ? entry : newest, commit = shown?.commit ?? null
  const evicted = commit ? project.storage.evicted({ at: commit }).then(answer => answer.evicted, withheld(null)) : null
  evicted?.catch(() => {})   // reported where it is awaited
  return { branch, commit, head: newest?.commit ?? null, git_sha: shown?.git_sha ?? null, run_id: shown?.run_id ?? null, branches, resources, run, evicted,
    can_collect: may.has('storage'), can_manage: may.has('storage'), can_edit: may.has('branches'), can_run: may.has('run') }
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
  const id = ++serial, before = state.run
  clearTimeout(follower)
  if (runBranch && runBranch !== state.branch) stopTurns()   // also when this load fails
  if (!quiet) set({ conn: { ...state.conn, status: state.data ? 'refreshing' : 'connecting', error: null } })
  try {
    const local = state.commit === LOCAL
    const { evicted, ...meta } = await version(state.branch, local ? null : state.commit)
    // The owner's answer may not have a run just started here, or less of it than `watch` heard since. Other branches' runs say nothing here.
    const newest = () => {
      const known = runBranch === meta.branch ? state.run : null
      if (meta.head !== meta.commit) return known
      if (live(known) && known.progress.run !== meta.run?.progress?.run) return known
      return known === before || !live(known) ? meta.run : later(meta.run, known)
    }
    let run = newest()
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
      markBodies(data)
    } else {
      // Without a commit the owner plans the checkout, which an active run froze too.
      // Edits made since an active run started may not compile; the run is then
      // drawn on the head's graph.
      /** @type {Partial<Awaited<ReturnType<Opened['planFiles']>>> & { replanError?: string }} */
      const planned = await db(meta.branch).planFiles({ commit: again ? meta.commit : undefined }).catch(error => {
        if (mode !== 'live') throw error
        return { plans: [], source: null, replanError: error.message }
      })
      const loaded = planned.source ? await programOfSource(meta.branch, planned.source) : await programAt(meta)
      data = { ...meta, ...loaded, evicted: await evicted, mode, checkout: local, source: planned.source, plans: planned.plans, hosted: planned.hosted, replanError: planned.replanError,
        fingerprint: planned.fingerprint, nodes: loaded.nodes.map(n => ({ ...n })) }
      applyPlan(data, planned.plans)
    }
    if (id !== serial) return
    run = newest()   // one may have begun or gone on meanwhile
    if (!state.commit && live(run)) data = asLive(data, run)
    if (data.source && !again) localSource = { branch: data.branch, fingerprint: data.fingerprint, source: data.source }
    runBranch = data.branch
    data.project = address
    if (run !== state.run) outdateTurn()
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

// The checkout is followed whatever is shown, while Auto-refresh is on and the tab is visible. The owner answers with a
// fingerprint of file stats over the checkout a plan freezes (no file is read), the branch head, and whether the
// checkout's source differs from the head's (frozen and compared only when the fingerprint or the head moved). That
// difference is the Local changes revision; the shown plan of the checkout is redone only when the fingerprint differs
// from the one it carries. A hosted owner has no checkout: it answers `fixed` and is never polled again. The interval
// doubles while nothing changes and resets on a change or a return.
const FOLLOW_MS = [1000, 8000]
let follower, followDelay = FOLLOW_MS[0], fixed = false
/** Whether the project is on a server, which has no checkout. */
export const hosted = () => fixed || Boolean(authToken || state.data?.hosted)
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
  // An edit since: what was frozen is no longer the checkout.
  if (localSource?.fingerprint !== answer.fingerprint) localSource = null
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
  await arrive(answer)
}
/** Take in what the owner says of the checkout and the head, and load what moved. */
async function arrive(answer) {
  noteLocal(answer)
  const d = state.data
  if (!d) return   // the load under way brings the rest
  const follows = !state.commit || state.commit === LOCAL
  if (follows && answer.head !== d.head || d.checkout && answer.fingerprint !== d.fingerprint) await load({ quiet: true })
}

/** The owner refused a plan as stale: read the checkout and the head anew, also while Auto-refresh is paused. Throws when they cannot be read. */
export async function renew() {
  const { branch, data } = state, project = address
  localSource = null
  const answer = await db().planFingerprint()
  if (state.branch !== branch || address !== project) return   // the page that asked is gone
  if (answer.fixed || hosted()) await load({ quiet: true })   // no checkout, whose check would tell of another head
  else await arrive(answer)
  // A quiet load keeps what is shown, and only notes why it failed.
  if (state.data !== data && state.data?.replanError) throw Error(state.data.replanError)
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

/** Show what running the checkout would do; without Local changes, that is the head planned again.
    False when the page went to another branch before the owner answered. */
export async function showCheckoutPlan() {
  const { branch } = state, project = address
  const { local } = await db().planFingerprint()
  if (!state.data || state.branch !== branch || address !== project) return false
  show(local ? LOCAL : state.data.head, !local)
  return true
}

/** Follow a live run on the head; reload the commit when it finishes. `now` asks at once. */
function watch(now = false) {
  const run = state.run
  if (!live(run)) return stopTurns()
  // A try or a run of an earlier version writes to a branch of its own.
  const { run: id } = run.progress, branch = run.branch ?? state.branch
  takeTurn(id, async ends => {
    // Whether nothing newer was told meanwhile, and the page still shows that run.
    const counts = () => ends() && runBranch === state.branch && live(state.run) && state.run.progress.run === id
    try {
      const { info: next } = await db(branch).runs.get(id)
      if (!counts()) return
      set({ run: next })
      // The finished run now reads as what it stored; a picked commit stays, and learns the new head.
      if (!live(next)) return load()
      // The marks follow the live map of this same answer.
      if (state.data?.mode === 'live') set({ data: asLive(state.data, next) })
      watch()
    } catch (error) {
      if (!counts()) return
      if (!(error instanceof NotFound || error instanceof PermissionDenied)) return watch()
      // It will never answer: show what the branch says.
      runBranch = null
      load()
    }
  }, now)
}

/** The run that was last followed from here, and the branch whose page did. @type {{ id: string, branch: string } | null} */
let followed = null
/** Whether `run` is the shown branch's to tell of, stop and repeat: on it, a try of it, or started from its page into a branch of its own. */
export const ownRun = (run = state.run) => Boolean(run) && ([state.branch, `try/${state.branch}`].includes(run.branch)
  || followed?.branch === state.branch && followed.id === run.progress?.run)
/** Follow a run of the shown branch that was just started, on whatever page is open. */
export function followRun(run) {
  followed = { id: run.progress.run, branch: state.branch }
  runBranch = state.branch
  const { data: d, commit, local, conn } = state
  // The loaded head is what runs: planning the whole project again would tell nothing new.
  const ready = live(run) && !commit && !local && d?.head && !d.checkout && !d.replanError && settled() && conn.status !== 'error'
  // Pages forget the last run when the version changes, so that comes before they hear of this one.
  if (!ready) show(null)
  // They tell how a run ended that they saw going on, also one that was over at once.
  if (!live(run)) set({ run: { ...run, progress: { ...run.progress, state: 'Running' } } })
  set({ run })
  watch(true)   // its progress never waits for a load
  if (ready) set({ data: asLive(d, run) })
}
