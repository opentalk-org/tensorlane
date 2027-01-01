// Starting, repeating and stopping runs. An answer may come after the user went to another branch or project:
// the run goes on where it was started, but only that branch's own page follows it.
import { NotFound, PermissionDenied } from './sdk/index.js'
import { state, set } from './lib/store.js'
import { catchUp, db, followRun, projectName, settled, show } from './host.js'
import { live } from './modes.js'
import { retried } from './retry.js'

/** Remember the shown branch: the answer says whether the page still shows it. */
function staying() {
  const project = projectName(), { branch } = state
  return () => projectName() === project && state.branch === branch
}

/** Whether a run takes the checkout to the shown branch. Code of an earlier version runs into another branch. */
export const atHead = data => !data.commit || !data.head || data.commit === data.head
/** Whether this token may start, repeat and stop runs. */
export const mayRun = () => Boolean(state.data) && state.data.can_run !== false
function permitted() {
  if (!mayRun()) throw Error('This access may not start or stop runs')
}
/** A start takes its version from what is loaded, which during a switch is still another branch's or version's. */
function ready() {
  permitted()
  if (!settled()) throw Error(`${state.branch} is still loading. Try again in a moment`)
}

/**
 * Run a file or table at the head, as `tl run` does, or with the code and data of the
 * earlier `commit` into the new branch `to`. `keep` names the operation
 * whose stored results stay, and `rows` tries that many first rows. With `plan`, its hash, the
 * owner refuses to run anything else than that plan; a try has a plan of its own. `still` says
 * whether the page still shows what was pressed: once it does not, nothing starts.
 */
export async function startRun({ target, commit = state.data?.commit, keep = null, to = null, rows = null, plan = null, still = () => true }) {
  ready()
  const here = staying(), project = db(), { commit: at, data: { head } } = state
  // Before the first run there is no head: the checkout runs on the branch itself.
  const earlier = Boolean(commit && head && commit !== head)
  if (earlier) {
    if (!to || to === state.branch) throw Error('An earlier version needs a new branch to run into. Enter a name')
    // Results of old code would become the head of a branch that somebody works on.
    if (to === 'main' || (await project.branches()).some(branch => branch.name === to))
      throw Error(`Branch ${to} already exists. Pick a new branch name`)
    // The owner took a while to answer: the press was for the page as it was.
    if (!here() || state.commit !== at || !settled() || !still()) throw Error('Not started because the page has changed')
  }
  const label = target.includes(':') ? target.split(':')[1] : target
  const cache = keep ? `KEEP ${keep}` : null, message = cache ?? (rows ? '' : `run ${label}`)
  const { id, branch, info } = await project.run(target, { ...earlier && { commit, from: commit, branch: to }, cache, plan, tryRows: rows ?? null, message })
  // The answer already has the run's first state, and all of a run that had nothing to compute.
  if (here()) followRun({ progress: { run: id, state: 'Queued', completed_rows: 0 }, ...info, branch: branch ?? info?.branch, run_message: info?.run_message || message || target })
  return id
}

/** Repeat what failed in run `id` of `branch`, and follow that unless the user went elsewhere or follows another run by now. */
export async function retryRun(id, branch = state.run?.progress?.run === id && state.run.branch || state.branch) {
  permitted()
  const here = staying(), { commit } = state
  const info = await retried(db(branch), id, here)
  const next = info.progress.run, other = live(state.run) && ![id, next].includes(state.run.progress.run)
  if (here() && state.commit === commit && !other) followRun(info)
  return next
}

/** Stop a run. False when it was already ending. */
export async function cancelRun(id) {
  permitted()
  return db().runs.cancel(id)
}

const WATCH_MS = [1500, 6000]   // in a visible and in a hidden tab
/** The continuous run of the shown branch. One of another branch or project goes on, but is not this page's to show or stop. */
export const watched = () => state.continuous[placeOf({ project: projectName(), branch: state.branch })] ?? null
/** Each branch of a project has a slot of its own: watching one never loses another. */
const placeOf = ({ project, branch }) => `${project}\0${branch}`
const isKept = info => state.continuous[placeOf(info)] === info
/** Drop `info`, unless another one took its slot meanwhile. */
function forget(info) {
  if (!isKept(info)) return
  const { [placeOf(info)]: _, ...others } = state.continuous
  set({ continuous: others })
}

const beginning = new Set()   // the slots of those whose start the owner has not answered yet
/** Run `target` at the head whenever its inputs or code change. A branch has one such run at a time. */
export async function startContinuousRun({ target, debounce_ms = 500 }) {
  ready()
  if (!atHead(state.data)) throw Error('Only the branch head can be watched')
  const here = staying(), project = db(), scope = { project: projectName(), branch: state.branch }, slot = placeOf(scope)
  if (watched() || beginning.has(slot)) throw Error(watched() ? `Already watching ${watched().target}` : `${scope.branch} is already about to be watched`)
  beginning.add(slot)
  const { id } = await project.run(target, { message: `continuous ${target}`, continuous: true, debounceMs: debounce_ms, idleTtlS: 300 }).finally(() => beginning.delete(slot))
  if (!here()) {
    // No page would show it, so nobody could stop it.
    await project.runs.cancel(id)
    throw Error(`Stopped watching ${target}: the page left ${scope.branch} before it began`)
  }
  const info = { ...scope, run_id: id, target, debounce_ms, started_at: Date.now() }
  set({ continuous: { ...state.continuous, [placeOf(info)]: info } })
  attend(project, info)
  show(null)
  return info
}

/** Follow each run that a continuous one starts, and notice its end. The runs are ordinary ones of the branch. */
async function attend(project, info) {
  const waits = () => watched() === info && !state.commit && !live(state.run)
  while (isKept(info)) {
    let ended = false
    try { ended = !live((await project.runs.get(info.run_id)).info) }
    catch (error) { ended = error instanceof NotFound || error instanceof PermissionDenied }   // else ask again
    if (!isKept(info)) return
    if (ended) return forget(info)
    if (waits()) {
      const latest = await project.runs.latest().catch(() => null)   // none before the first run
      if (latest && waits() && live(latest.info)) {
        await catchUp()   // an edit may have started it: then the loaded head is not what runs
        if (waits()) followRun(latest.info)
      }
    }
    await new Promise(done => setTimeout(done, WATCH_MS[Number(document.hidden)]))
  }
}

/** Stop the shown branch's continuous run. False when there is none or it was already ending. */
export async function stopContinuousRun() {
  const active = watched()
  if (!active) return false
  const stopped = await cancelRun(active.run_id)
  forget(active)
  return stopped
}
