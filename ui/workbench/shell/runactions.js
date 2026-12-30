// What the Run controls do. Each one asks again whether this page may run: a menu or popover can outlive the answer.
import { state, go } from '../lib/store.js'
import { short } from '../lib/format.js'
import { shortcut } from '../lib/platform.js'
import { hosted, settled, show, showCheckoutPlan } from '../host.js'
import { atHead, mayRun, startRun, startContinuousRun, stopContinuousRun } from '../launch.js'
import { PlanStale } from '../sdk/index.js'
import { isTable, targetName } from './runtarget.js'
import { toast } from './toast.js'

export const RUN_KEYS = shortcut('⌘⇧↵')
/** Whether a run can start now: this token may, and what is loaded is the selected branch and version. */
export const canRun = () => mayRun() && settled()

let starting = false   // a second press before the owner answers is the same wish
/**
 * Do `start` and say `done`, or what refused it; `stale()` when that was a plan that no longer holds. Answers what
 * started, or null.
 */
async function launch(start, done, stale = () => {}) {
  if (starting || !canRun()) return null
  starting = true
  try {
    const started = await start()
    toast(done)
    return started
  } catch (error) {
    toast(error instanceof PlanStale ? 'The plan changed since it was shown. Look at it again, then run' : error.message, 'error')
    if (error instanceof PlanStale) stale()
    return null
  } finally { starting = false }
}

/**
 * Run `target` at the head of the shown branch, as `tl run` does; with the hash of a shown `plan`, exactly that one.
 * @param {string} target
 * @param {string | null} [plan]
 * @param {{ still?: () => boolean, stale?: () => void }} [page] whether it still shows what was pressed (`startRun`), and what to do with a stale plan
 */
export const runHead = (target, plan = null, { still, stale } = {}) =>
  launch(() => startRun({ target, commit: state.data.head, plan, still }), `Running ${targetName(target)} on ${state.branch}`, stale)
/** Run `target` with the code and data of the earlier `commit` into the new branch `to`: exactly the shown `plan`, whose hash names that branch too. */
export const runInto = (target, commit, to, plan, { still, stale }) =>
  launch(() => startRun({ target, commit, to, plan, still }), `Running ${targetName(target)} at ${short(commit)} into ${to}`, stale)
/** Run the first rows of a table into the branch's try branch. */
export const tryRows = (target, rows) => launch(() => startRun({ target, commit: state.data.head, rows }),
  `Trying ${rows} rows of ${targetName(target)}, publishes to try/${state.branch}`)
/** Run `target` whenever its inputs or its code change. */
export const watch = (target, debounce_ms = 500) => launch(() => startContinuousRun({ target, debounce_ms }), `Watching ${targetName(target)} on ${state.branch}`)
export async function stopContinuous() {
  if (!mayRun()) return
  try { toast(await stopContinuousRun() ? 'Stopped watching' : 'It was already ending') } catch (error) { toast(error.message, 'error') }
}

/** Why a try cannot run, or null: it needs a table and the branch's stored results. */
export const tryBlocker = (target, data) => !data.head ? 'Try needs a first run'
  : !atHead(data) ? 'Try works from the branch head' : isTable(target) ? null : 'Tables only'

/** Show the results of what is planned. */
export const leavePlan = data => show(data.checkout || data.commit === data.head ? null : data.commit)
/** Show in Lineage what a run of the checkout would do, or the results again. */
export async function togglePreview() {
  if (!state.data) return
  if (state.data.mode === 'plan') return leavePlan(state.data)
  try { if (await showCheckoutPlan()) go.lineage() } catch (error) { toast(error.message, 'error') }
}
/** Before the first run the plan is all there is, and a hosted project has no checkout. */
export const canPreview = () => Boolean(state.data?.head) && !hosted()
