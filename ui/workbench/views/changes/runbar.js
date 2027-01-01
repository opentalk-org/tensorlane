// The controls of a Run Plan, at the end of the Changes bar: how to run it, Run, and in their place the active run's
// progress. Below the bar, `notice` says where the results go, what the plan warns of and how the run is doing.
import { h, icon, place } from '../../lib/h.js'
import { replacing, set, state } from '../../lib/store.js'
import { count } from '../../lib/format.js'
import { ownRun, projectName } from '../../host.js'
import { failureRows, live, runStatus } from '../../modes.js'
import { atHead, mayRun, watched } from '../../launch.js'
import { canRun, RUN_KEYS, runHead, runInto, stopContinuous, tryBlocker, tryRows, watch } from '../../shell/runactions.js'
import { MODES, targetIcon } from '../../shell/runpop.js'
import { active, ended, ENDED, idOf, isBusy, onBusy, openDrawer, progressOf, retry, seconds, stopRun } from '../../shell/runs.js'
import { targetName } from '../../shell/runtarget.js'
import { openRun } from '../runs/commits.js'
import { toast } from '../../shell/toast.js'
import { failureList, liveStrip } from './live.js'
import { parentOf } from './model.js'
import { commitChanges } from './page.js'
import { branchNames, newBranch, planCounts } from './plan.js'

let press = () => {}
/** Press the Run of the shown plan (the shortcut's second press). */
export const pressRun = () => press()

const cost = ({ seconds: s, usd }) => [s > 0 && `~${seconds(s)}`, usd > 0 && `~$${usd.toFixed(2)}`].filter(Boolean)
/** What a plan comes to, one label each: `3 recompute`, `8 cached`, `~12 s`. */
export function planSummary(view) {
  const n = planCounts(view)
  const stages = view.summary.stages.length, inStages = `${count(stages)} ${stages === 1 ? 'stage' : 'stages'}`
  return [n.compute > 0 ? h('span.pill.stale', { title: stages > 0 ? `In ${inStages}` : null }, `${count(n.compute)} recompute`) : stages > 0 && h('span.pill.stale', inStages),
    n.cached > 0 && h('span.pill.cached', `${count(n.cached)} cached`), ...cost(n).map(text => h('span.pill', text))]
}
const setMode = mode => {
  const { mode: _, ...changes } = state.changes
  replacing(() => set({ changes: { ...changes, ...(mode !== 'run' ? { mode } : {}) } }))
}
/** How to run: at an earlier version only once, into a new branch. */
const modeOf = data => atHead(data) && state.changes?.mode || 'run'

/**
 * The controls, made once so that their fields keep what was typed. `shown()` is the plan on the page, null while
 * another one loads. `replan()` plans for another branch (`into`), `refresh()` reads everything anew for a plan that
 * the owner refused, `redraw()` shows again what depends on a field, and `pick(id)` shows an operation.
 */
export function runBar({ shown, replan, refresh, redraw, pick }) {
  let data = null, named = '', typed = null, followed = null
  let outcome = null   // how the run ended that was followed here; `over`: the last run of this branch, which came back when one of another branch ended
  const field = (name, label, enter, props) => h('input.run-field', { name, 'aria-label': label, autocomplete: 'off', onKeydown: e => {
    if (e.key === 'Enter' && !e.repeat && !e.isComposing && !e.shiftKey && !e.ctrlKey && !e.metaKey) { e.preventDefault(); enter() }
  }, ...props })
  const number = (name, label, value) => field(name, label, () => start(), { class: 'num', type: 'number', min: '1', max: '3600000', step: '1', value, required: true })
  const rows = number('rows', 'Rows to try', '50'), wait = number('debounce', 'Debounce in milliseconds', '500')
  // The branch is a part of the plan. Another name is planned for first, and only then Run starts exactly that plan.
  const into = field('branch', 'New branch', () => { rename(); into.setCustomValidity(misnamed() ?? ''); into.reportValidity() }, { spellcheck: 'false', onBlur: () => rename(), onInput: () => {
    into.setCustomValidity('')
    clearTimeout(typed)
    typed = setTimeout(rename, 400)
    update(data)
    redraw()
  } })
  const fields = { try: h('label.run-label', 'First', rows, 'rows'), watch: h('label.run-label', 'Debounce', wait, 'ms'), into: h('label.run-label', 'New branch', into) }
  const modes = MODES.map(([id, label, title]) => [id, h('button', { title, onClick: () => setMode(id) }, label), title])
  const seg = h('div.run-seg', { role: 'group', 'aria-label': 'How to run' }, modes.map(([, button]) => button))
  const word = h('span'), go = h('button.btn.primary.plan-go', { onClick: () => start() }, icon('play'), word)
  const stopWatch = h('button.btn.outline', { onClick: () => stopContinuous() }, icon('stop'), 'Stop watching')
  const status = h('div.plan-status'), el = h('div.plan-run', status, seg, Object.values(fields), stopWatch, go)

  const target = () => state.changes?.target
  /** The branch the results go to. */
  const destination = () => !atHead(data) ? into.value.trim() || 'a new branch' : modeOf(data) === 'try' ? `try/${data.branch}` : data.branch
  /** Why an earlier version cannot run into the typed branch, or null. */
  function misnamed() {
    const name = into.value.trim()
    return !name ? 'Name the branch to publish to' : branchNames(data).has(name) ? `Branch ${name} already exists. Pick a new branch name` : null
  }
  /** Plan for the typed branch. The last name that can be stays planned for until then. */
  function rename() {
    clearTimeout(typed)
    if (!data || atHead(data) || misnamed() || into.value.trim() === named) return
    named = into.value.trim()
    replan()
  }
  /** Why Run cannot be pressed, or null. */
  function blocker() {
    const view = shown()
    if (!canRun()) return 'This version is still loading'
    if (!atHead(data) && misnamed()) return misnamed()
    if (!view || !atHead(data) && into.value.trim() !== view.into) return 'Planning…'
    if (view.error) return 'Planning failed'
    if (view.summary.refused) return view.summary.refused
    return modeOf(data) === 'try' ? tryBlocker(target(), data) : null
  }
  function valid() {
    const mode = modeOf(data), used = mode === 'try' ? rows : mode === 'watch' ? wait : null
    return !used || used.reportValidity()
  }
  async function start() {
    if (!data || el.hidden || active() || blocker() || modeOf(data) === 'watch' && watched() || !valid()) return
    const view = shown(), mode = modeOf(data), plan = view.summary.plan_hash
    // The press is for what is shown now, however long the owner takes.
    const page = { still: () => shown() === view && (atHead(data) || into.value.trim() === view.into), stale: refresh }
    if (!atHead(data)) await runInto(target(), data.commit, view.into, plan, page)
    // A try has a plan of its own, of the first rows, and the owner refuses another one's hash for it.
    else if (mode === 'try') await tryRows(target(), Number(rows.value))
    else if (mode === 'watch') await watch(target(), Number(wait.value))
    else await runHead(target(), plan, page)
  }

  /** Follow the shown branch's active run to its end, also when the page then shows another one. */
  function track() {
    const id = idOf(state.run)
    if (!id || !ownRun()) return strip.update(null)
    strip.update(active() ? state.run : null, data?.branch)
    if (live(state.run)) { followed = { id, branch: state.run.branch }; outcome = null }
    else if (id === followed?.id) { outcome = { id, run: { ...state.run, branch: state.run.branch ?? followed.branch }, status: runStatus(state.run.progress) }; followed = null }
    else if (outcome && id !== outcome.id) {
      // Any run that is neither ended after it.
      if (outcome.run.branch !== state.branch && [undefined, id].includes(outcome.over)) outcome.over = id
      else outcome = null
    }
  }
  /** `{ word, failed, run }` of a run that ended here, or of the branch's last one that did not get all its results. */
  const ending = () => {
    const last = outcome && ownRun(outcome.run) ? outcome : null, run = last?.run ?? state.run
    const word = last ? ENDED[last.status] ?? (last.status === 'succeeded' ? 'Done' : null) : ended()
    return word ? { word, failed: word !== 'Cancelled' && word !== 'Done', run } : null
  }
  const act = (label, title, onClick, props = {}) => h('button.run-act', { title, onClick, ...props }, label)
  // A try and a run of an earlier version publish to a branch of their own. The buttons outlive the run they were drawn for.
  const madeBy = run => run.progress?.state?.Succeeded ?? null
  const repeat = end => end.failed && mayRun() && act('Retry', 'Retry failed work with the same code and data (tl retry)', () => { const { run } = ending(); retry(idOf(run), run.branch) }, { disabled: isBusy(idOf(end.run)) })
  const showResults = run => openRun({ branch: run.branch ?? data.branch, commit: madeBy(run) }, false, Boolean(madeBy(run)))
  /** What the version that a run made has over the one before it, on the branch that has it. */
  async function showChanges(run) {
    const commit = madeBy(run), branch = run.branch ?? data.branch, page = () => [projectName(), state.branch, state.commit, state.view, state.changes], from = page()
    try {
      const parent = await parentOf(commit, branch)
      if (page().some((part, i) => part !== from[i])) return   // the page has gone on
      if (branch !== state.branch) openRun({ branch, commit })
      commitChanges({ commit, parent })
    } catch (error) { toast(error.message, 'error') }
  }
  const errors = () => act('Errors', 'View errors', () => {
    const { run: { branch } } = ending()
    if (branch && branch !== state.branch) openRun({ branch, commit: null })
    openDrawer('errors')
  })
  const stop = () => act('Stop', 'Stop this run (tl cancel)', () => stopRun(), { class: 'stop' })
  // Progress comes every second or so: only its words change, so that a press on a button beside them is never lost.
  const said = h('span.run-text'), halt = stop(), running = [h('i.dot.running'), said, halt], strip = liveStrip(stop()), failures = failureList(pick)

  function drawProgress() {
    said.textContent = progressOf(state.run)
    said.title = state.run.run_message ?? ''
    halt.hidden = !mayRun()
    halt.disabled = isBusy(idOf(state.run))
  }
  function update(next) {
    if (!next) { go.disabled = true; return }   // another branch is on its way
    // A pinned head becomes an earlier version when a run lands: from then on it needs a branch.
    if (next.commit !== data?.commit || next.branch !== data?.branch || atHead(next) !== atHead(data)) into.value = named = atHead(next) ? '' : newBranch(next)
    data = next
    const on = active(), may = mayRun() && !on, mode = modeOf(data), head = atHead(data), going = mode === 'watch' && watched(), end = !on && ending()
    strip.update(on ? state.run : null, data.branch)
    if (on) drawProgress()
    place(status, on ? running : end ? [h('span.plan-end', { class: end.failed ? 'failed' : '' }, !end.failed && end.word === 'Done' && icon('check'), end.word), repeat(end),
        end.word === 'Done' ? act('Pipeline', `Show the results on ${end.run.branch ?? data.branch}`, () => showResults(ending().run)) : end.failed && errors()] : [])
    seg.hidden = !may || !head
    for (const [id, button, title] of modes) {
      const why = id === 'try' && !data.head ? 'Try needs a first run' : null
      button.setAttribute('aria-pressed', String(id === mode))
      button.disabled = Boolean(why)
      button.title = why ?? title
    }
    fields.into.hidden = !may || head
    fields.try.hidden = !may || mode !== 'try'
    fields.watch.hidden = !may || mode !== 'watch' || Boolean(going)
    stopWatch.hidden = !may || !going
    if (going) stopWatch.title = `${going.target} runs on ${going.branch}, debounce ${going.debounce_ms} ms`
    go.hidden = !may || Boolean(going)
    const why = blocker()
    go.disabled = Boolean(why)
    go.title = why ?? (mode === 'try' ? `Recompute the first rows into ${destination()} (${RUN_KEYS})` : mode === 'watch' ? `Run on ${data.branch} whenever inputs or code change (${RUN_KEYS})` : `Run exactly this plan (${RUN_KEYS})`)
    word.textContent = MODES.find(([id]) => id === mode)[1]
  }

  /** What stands above the plan; above a graph only what needs attention does. */
  function notice(view, graph) {
    const { summary } = view, on = active(), end = on ? null : ending()
    const why = end?.failed && failureRows(end.run)[0]?.message, ran = end && (end.run.run_message || end.run.progress.run.slice(0, 8)), rows = end?.run.progress.completed_rows ?? 0
    const amounts = end && [`${count(rows)} ${rows === 1 ? 'row' : 'rows'}`, end.run.leases > 0 && `${count(end.run.leases)} ${end.run.leases === 1 ? 'lease' : 'leases'}`, end.run.cached > 0 && `${count(end.run.cached)} cached`].filter(Boolean).join(', ')
    const blocked = !on && modeOf(data) === 'try' && tryBlocker(target(), data)
    const strips = [
      summary?.refused && h('div.plan-strip.failed', { role: 'alert' }, icon('alert'), h('span', summary.refused)),
      ...(summary?.warnings ?? []).map(text => h('div.plan-strip.warned', { role: 'status' }, icon('alert'), h('span', text))),
      blocked && h('div.plan-strip.warned', { role: 'status' }, icon('alert'), h('span', blocked)),
      on && strip.el,
      end?.failed && h('div.plan-strip.failed', icon('alert'), h('span', end.word, why && `: ${why}`), h('span.faint', ran), h('span.grow'), repeat(end), errors()),
      end?.word === 'Done' && h('div.plan-strip.done', { role: 'status' }, icon('check'), h('strong', 'Run finished'), h('span', amounts), h('span.faint', ran), h('span.grow'),
        madeBy(end.run) && act('View changes', 'What this run changed: its files, calls and rows', () => showChanges(ending().run)), act('Open in Pipeline', `Show the results on ${end.run.branch ?? data.branch}`, () => showResults(ending().run))),
      end?.word === 'Cancelled' && h('div.plan-strip.cancelled', { role: 'status' }, icon('stop'), h('strong', 'Cancelled'), h('span.faint', ran)),
      (on || end?.failed) && failures.update(on ? state.run : end.run, view) && failures.el].filter(Boolean)
    const head = !(graph && !strips.length) && h('div.plan-what', targetIcon(target(), data), h('strong', { title: target() }, targetName(target())), h('span.plan-to', '→ ', h('span', destination())))
    return [head, ...strips].filter(Boolean)
  }

  press = start
  track()
  const off = onBusy(() => { if (data) { update(data); redraw() } })
  return { el, update, notice, track, get into() { return named }, forget() { outcome = followed = null; track() }, dispose() { off(); clearTimeout(typed); strip.update(null); if (press === start) press = () => {} } }
}
