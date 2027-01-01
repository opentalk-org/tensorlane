// The Run capsule at the end of the tabs. It is Run for what is open (runtarget.js) with its launcher (runpop.js), or
// else the active run's progress, beside how the last run ended, what is watched and the ways out of a shown plan. What
// Pipeline shows follows from the revision picked in the top bar or History (see `load` in ../host.js).
// A plan of Local changes follows edits on disk while Auto-refresh is on;
// regaining focus checks at once, or re-plans once while paused.
import { h, mount, icon } from '../lib/h.js'
import { state, set, on } from '../lib/store.js'
import { load, live, runStatus, follow, hosted, ownRun } from '../host.js'
import { atHead, cancelRun, mayRun, retryRun, watched } from '../launch.js'
import { planTotals } from '../modes.js'
import { localChanges } from '../views/changes/page.js'
import { openLiveRun } from '../views/changes/live.js'
import { openRunPlan } from '../views/changes/plan.js'
import { canRun, leavePlan, RUN_KEYS, stopContinuous } from './runactions.js'
import { closeRunPop, openRunPop, targetIcon } from './runpop.js'
import { defaultTarget, targetName } from './runtarget.js'
import { toast } from './toast.js'

export const seconds = s => s >= 90 ? `${Math.round(s / 60)} min` : `${Math.round(s)} s`
export const ENDED = { failed: 'Failed', partial: 'Partly failed', cancelled: 'Cancelled' }

/** History's controls: start a run, once or continuously. They stay the same elements, so the launcher keeps its anchor. */
export function runControls() {
  const once = h('button.btn.outline', { title: 'Run a preset, file or table', 'aria-haspopup': 'dialog', 'aria-expanded': 'false', onClick: () => openRunPop({ anchor: once }) }, icon('play'), 'Run')
  const often = h('button.btn.outline', { title: 'Run whenever inputs or code change', 'aria-haspopup': 'dialog', 'aria-expanded': 'false', onClick: () => openRunPop({ anchor: often, mode: 'watch' }) }, icon('loop'), 'Run continuously')
  const stop = h('button.btn.outline', { onClick: () => stopContinuous() }, icon('stop'), 'Stop continuous run')
  const root = h('div.run-controls', once, often, stop)
  function render() {
    const d = state.data, going = watched(), may = mayRun(), head = may && atHead(d)
    root.hidden = Boolean(d) && !may
    once.disabled = often.disabled = !canRun() || !defaultTarget(d)
    often.hidden = !head || Boolean(going)
    stop.hidden = !head || !going
    stop.title = going ? `Watching ${going.target}, debounce ${going.debounce_ms} ms` : ''
  }
  const off = on(['data', 'branch', 'continuous', 'picked'], render)
  render()
  return { el: root, close: off }
}

export const idOf = run => run?.progress?.run
/** Whether a run of the shown branch is followed that can be cancelled, and whether its last one ended without all its results. */
export const active = () => ownRun() && live(state.run)
export const ended = () => ownRun() && (!state.commit || !state.data?.head) && ENDED[runStatus(state.run?.progress)]

/** The runs being cancelled or retried: their buttons wait, also when progress draws them again. */
const busy = new Set(), waiting = new Set()
export const isBusy = id => busy.has(id)
/** Call `fn` whenever a run begins or ends to be busy. Answers how to stop that. */
export function onBusy(fn) { waiting.add(fn); return () => { waiting.delete(fn) } }
const told = () => { paint(); for (const fn of waiting) fn() }
async function change(id, act) {
  if (!id || !mayRun() || busy.has(id)) return
  busy.add(id)
  told()
  try { await act() } catch (error) { toast(error.message, 'error') } finally { busy.delete(id); told() }
}
export const stopRun = (id = idOf(state.run)) => change(id, async () => toast(await cancelRun(id) ? 'Cancellation requested' : 'Run already finishing'))
/** Repeat what failed in a run, also in one of another `branch` than the shown one. */
export const retry = (id = idOf(state.run), branch = undefined) => change(id, () => { toast('Retrying what failed'); return retryRun(id, branch) })

const cost = t => [t.stages ? `${t.stages} ${t.stages === 1 ? 'stage' : 'stages'} to compute` : 'Nothing to recompute',
  t.seconds > 0 && `~${seconds(t.seconds)}`, t.usd > 0 && `~$${t.usd.toFixed(2)}`].filter(Boolean).join(', ')

/** How far a run is: `Running (4/12)`, or its rows before it has stages.
    @param {import('../lib/types.js').RunObservation} run */
export function progressOf({ progress, live: at }) {
  const word = typeof progress.state === 'string' ? progress.state : 'Running', stages = at ? at.completed_stages + at.pending_stages : 0
  const done = stages > 0 ? `${at.completed_stages}/${stages}` : progress.completed_rows > 0 ? `${Intl.NumberFormat().format(progress.completed_rows)} rows` : null
  return word[0].toUpperCase() + word.slice(1).toLowerCase() + (done ? ` (${done})` : '')
}

/** What a shown plan could not plan, or an active run could not read: a few words, and all of it. */
function warningOf(d) {
  if (d.mode === 'live' && d.replanError) return ['Edits do not compile', `Local changes do not compile\n${d.replanError}\nThe graph shows the branch head, so progress of this run may be missing.`]
  if (d.mode !== 'plan') return null
  if (d.replanError) return ['Not planned', `${d.replanError}\nShowing the last good plan.`]
  const { errors } = planTotals(d.plans)
  return errors.length ? [`${errors.length} not planned`, errors.map(e => `${e.file}: ${e.error}`).join('\n')] : null
}

let paint = () => {}
/** Open Pipeline's bottom drawer. */
export const openDrawer = drawer => set({ view: 'run', layout: { ...state.layout, bottomOpen: true, drawer } })
/** The controls at the end of the tabs, the capsule last, so that it stays in place. They are made once and only shown or hidden, so the launcher keeps its anchor and the keyboard its place. */
export function runCapsule() {
  const glyph = h('span.run-icon'), name = h('span.run-name'), dot = h('i.run-local-dot', { title: 'With your local changes' })
  const pick = h('button.run-pick', { 'aria-haspopup': 'dialog', 'aria-expanded': 'false', onClick: () => openRunPop({ anchor: pick }) }, glyph, name, dot, icon('down', 'run-down'))
  const play = h('button.run-play', { onClick: () => openRunPlan(defaultTarget(state.data)) }, icon('play'))
  const text = h('span.run-text'), progress = h('button.run-progress', { onClick: () => openLiveRun() }, h('i.dot.running'), text)
  const stop = h('button.run-stop', { title: 'Stop this run (tl cancel)', 'aria-label': 'Stop this run', onClick: () => stopRun() }, icon('stop'))
  const cap = h('div.run-cap', pick, play, progress, stop)

  const how = h('span.run-how'), again = h('button.run-act', { title: 'Retry failed work with the same code and data (tl retry)', onClick: () => retry() }, 'Retry')
  const errors = h('button.run-act', { title: 'View errors', onClick: () => openDrawer('errors') }, 'Errors')
  const ending = h('div.run-ended', how, again, errors)

  const what = h('span.run-watching'), end = h('button.run-stop', { title: 'Stop watching', 'aria-label': 'Stop watching', onClick: () => stopContinuous() }, icon('stop'))
  const watching = h('div.run-watch', h('i.dot.running'), what, end)

  const edits = h('button.run-tool', { title: 'Changes\nSee your edits since the last run', 'aria-label': 'Changes',
    onClick: () => localChanges(state.tab.startsWith('src:') ? state.tab.slice(4) : null) }, icon('diff'))
  const results = h('button.run-act', { onClick: () => { if (state.data) leavePlan(state.data) } }, 'Results')
  const words = h('span'), warning = h('span.run-warn', { role: 'status' }, icon('alert'), words)
  const root = h('div.run-dock', warning, edits, results, ending, watching, cap)

  let drawn   // the target whose icon is shown, null for none; nothing is drawn yet
  paint = () => {
    const d = state.data, focused = /** @type {HTMLElement | null} */ (document.activeElement), held = root.contains(focused)
    const may = mayRun(), on = active(), id = idOf(state.run), target = may && !on ? defaultTarget(d) : null
    cap.hidden = !d || !may && !on
    pick.hidden = play.hidden = on
    progress.hidden = !on
    stop.hidden = !on || !may
    if (on) {
      if (pick.getAttribute('aria-expanded') === 'true') closeRunPop()
      text.textContent = progressOf(state.run)
      progress.title = [state.run.run_message, 'Show live run progress'].filter(Boolean).join('\n')
      stop.disabled = busy.has(id)
    } else if (!cap.hidden) {
      const head = atHead(d), local = Boolean(state.local) && !hosted() && head
      if (drawn !== target) mount(glyph, target ? targetIcon(target, d) : icon('play'))
      drawn = target
      name.textContent = target ? targetName(target) : 'Nothing to run'
      dot.hidden = !local
      pick.disabled = play.disabled = !target || !canRun()
      pick.title = target ? `${target}\nChoose what to run` : 'No table to run'
      play.title = !target ? 'No table to run' : [`Plan and run ${target} (${RUN_KEYS})`, head ? `On ${d.branch}${local ? ', with your local changes' : ''}` : 'With this version’s code, into another branch',
        d.checkout && cost(planTotals(d.plans))].filter(Boolean).join('\n')
      play.setAttribute('aria-label', target ? `Plan and run ${target}` : 'Run')
    }
    const word = d && !on && ended()
    ending.hidden = !word
    if (word) {
      const failed = word !== 'Cancelled'
      how.textContent = busy.has(id) ? 'Retrying…' : word
      ending.classList.toggle('failed', failed)
      ending.title = state.run.run_message ?? ''
      again.hidden = !failed || !may
      again.disabled = busy.has(id)
    }
    const going = d && watched()
    watching.hidden = !going
    if (going) {
      what.textContent = `Watching ${targetName(going.target)}`
      watching.title = `${going.target} runs on ${going.branch} whenever its inputs or code change, debounce ${going.debounce_ms} ms`
      end.hidden = !may
    }
    const plan = d?.mode === 'plan'
    edits.hidden = !plan || !d.checkout || !d.head
    results.hidden = !plan || Boolean(d.checkout)
    if (!results.hidden) results.title = `Show what this run stored\nRunning its code now: ${cost(planTotals(d.plans))}`
    const warned = d && warningOf(d)
    warning.hidden = !warned
    if (warned) [words.textContent, warning.title] = warned
    // What had the focus may be gone: the capsule's other half takes it.
    if (held && focused.closest('[hidden]')) (on ? progress : pick).focus()
  }
  on(['data', 'run', 'tab', 'table', 'sql', 'sel', 'continuous', 'local', 'branch', 'commit', 'picked'], () => paint())
  // Paused, regaining focus still re-plans once.
  addEventListener('focus', () => {
    if (state.live) follow(true)
    else if (state.data?.mode === 'plan' && state.conn.status === 'ready') load()
  })
  paint()
  return root
}
