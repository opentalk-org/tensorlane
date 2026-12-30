// The controls of a Run Plan, at the end of the Changes bar: how to run it, Run, and in their place the active run's
// progress. Below the bar, `notice` says where the results go, what the plan warns of and how the run is doing.
import { h, icon, mount } from '../../lib/h.js'
import { replacing, set, state } from '../../lib/store.js'
import { compact, count } from '../../lib/format.js'
import { ownRun } from '../../host.js'
import { failedAssignments, live, runFailures, runStatus } from '../../modes.js'
import { atHead, mayRun, watched } from '../../launch.js'
import { canRun, RUN_KEYS, runHead, runInto, stopContinuous, tryBlocker, tryRows, watch } from '../../shell/runactions.js'
import { MODES, targetIcon } from '../../shell/runpop.js'
import { active, ended, ENDED, idOf, openDrawer, progressOf, retry, seconds, stopRun } from '../../shell/runs.js'
import { targetName } from '../../shell/runtarget.js'
import { openRun } from '../runs/commits.js'
import { branchNames, newBranch, planCounts } from './plan.js'

let press = () => {}
/** Press the Run of the shown plan (the shortcut's second press). */
export const pressRun = () => press()

const cost = ({ seconds: s, usd }) => [s > 0 && `~${seconds(s)}`, usd > 0 && `+$${usd.toFixed(2)}`].filter(Boolean)
/** `3 recompute · 8 cached · ~12 s`, or `All 11 cached`. */
export function planSummary(view) {
  const n = planCounts(view)
  return [...n.compute || view.summary.stages.length ? [n.compute ? `${count(n.compute)} recompute` : `${count(view.summary.stages.length)} stages`, `${count(n.cached)} cached`] : [`All ${count(n.cached)} cached`], ...cost(n)].join(' · ')
}
/** Show `nodes` in `el`. What already reads so stays, with its focus and a press that is under way. */
export function place(el, nodes) {
  const next = nodes.filter(Boolean), now = [...el.childNodes]
  if (next.length !== now.length || next.some((node, i) => node !== now[i] && !node.isEqualNode(now[i]))) mount(el, next)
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
 * the owner refused, and `redraw()` shows again what depends on a field.
 */
export function runBar({ shown, replan, refresh, redraw }) {
  let data = null, named = '', typed = null, followed = null, outcome = null   // outcome: how the run ended that was followed here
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
    return !name ? 'Name the branch to publish to' : branchNames(data).has(name) ? `Branch ${name} already exists — pick a new branch name` : null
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
    if (view.error) return 'It could not be planned'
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
    if (!id || !ownRun()) return
    if (live(state.run)) { followed = id; outcome = null }
    else if (id === followed) { outcome = { id, run: state.run, status: runStatus(state.run.progress) }; followed = null }
  }
  /** `{ word, failed, run }` of a run that ended here, or of the branch's last one that did not get all its results. */
  const ending = () => {
    const last = outcome && ownRun(outcome.run) ? outcome : null
    const run = ended() ? state.run : last?.run, word = ended() || last && (ENDED[last.status] ?? (last.status === 'succeeded' ? 'Done' : null))
    return word ? { word, failed: word !== 'Cancelled' && word !== 'Done', run } : null
  }
  const act = (label, title, onClick, props = {}) => h('button.run-act', { title, onClick, ...props }, label)
  const repeat = end => end.failed && mayRun() && idOf(end.run) === idOf(state.run) && act('Retry', 'Repeat what failed, with the code and data of that run (tl retry)', () => retry())
  const logs = () => act('Logs', 'Show the logs', () => openDrawer('logs'))
  /** A try and a run of an earlier version published to a branch of their own. */
  const showResults = ({ branch, progress }) => branch && branch !== data.branch ? openRun({ branch, commit: progress?.state?.Succeeded ?? null }) : set({ view: 'run' })
  const errors = () => act('Errors', 'What stopped this run', () => openDrawer('errors'))
  const stop = () => act('Stop', 'Stop this run (tl cancel)', () => stopRun(), { class: 'stop' })
  // Progress comes every second or so: only its words change, so that a press on a button beside them is never lost.
  const said = h('span.run-text'), told = h('span'), aside = h('span.faint'), done = h('i'), progress = h('div.plan-progress', { role: 'progressbar', 'aria-valuemin': '0' }, done)
  const running = [h('i.dot.running'), said, logs(), stop()], strip = h('div.plan-strip.live', h('i.dot.running'), h('span', told, aside), h('span.grow'), logs(), errors(), stop(), progress)

  function drawProgress() {
    const { progress: { completed_rows: rows }, live: at, branch, run_message } = state.run, stages = at ? at.completed_stages + at.pending_stages : 0
    said.textContent = progressOf(state.run)
    said.title = run_message ?? ''
    told.textContent = [progressOf(state.run), stages > 0 && rows > 0 && `${count(rows)} rows`].filter(Boolean).join(' · ')
    aside.textContent = branch && branch !== data.branch ? ` → ${branch}` : ''
    progress.setAttribute('aria-valuemax', String(stages))
    progress.setAttribute('aria-valuenow', String(at?.completed_stages ?? 0))
    done.style.width = `${stages ? 100 * at.completed_stages / stages : 0}%`
    for (const button of [running[3], strip.querySelector('.stop')]) button.hidden = !mayRun()
  }
  function update(next) {
    if (!next) { go.disabled = true; return }   // another branch is on its way
    // A pinned head becomes an earlier version when a run lands: from then on it needs a branch.
    if (next.commit !== data?.commit || next.branch !== data?.branch || atHead(next) !== atHead(data)) into.value = named = atHead(next) ? '' : newBranch(next)
    data = next
    const on = active(), may = mayRun() && !on, mode = modeOf(data), head = atHead(data), going = mode === 'watch' && watched(), end = !on && ending()
    if (on) drawProgress()
    place(status, on ? running : end ? [h('span.plan-end', { class: end.failed ? 'failed' : '' }, !end.failed && end.word === 'Done' && icon('check'), end.word), repeat(end),
        end.word === 'Done' ? act('Pipeline', `Show the results on ${end.run.branch ?? data.branch}`, () => showResults(ending().run)) : errors()] : [])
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
    const { summary } = view, on = active(), end = !on && ending(), { compute, cached, ...rest } = summary ? planCounts(view) : { compute: 0, cached: 0, seconds: 0, usd: 0 }
    const why = end?.failed && (runFailures(end.run)[0]?.message ?? failedAssignments(end.run)[0]?.rows[0]?.[1])
    const blocked = !on && modeOf(data) === 'try' && tryBlocker(target(), data)
    const strips = [
      summary?.refused && h('div.plan-strip.failed', { role: 'alert' }, icon('alert'), h('span', summary.refused)),
      ...(summary?.warnings ?? []).map(text => h('div.plan-strip.warned', { role: 'status' }, icon('alert'), h('span', text))),
      blocked && h('div.plan-strip.warned', { role: 'status' }, icon('alert'), h('span', blocked)),
      on && strip,
      end?.failed && h('div.plan-strip.failed', icon('alert'), h('span', end.word, why && `: ${why}`, h('span.faint', ` · ${end.run.run_message || end.run.progress.run.slice(0, 8)}`)), h('span.grow'), repeat(end), errors())].filter(Boolean)
    const head = !(graph && !strips.length) && h('div.plan-what', targetIcon(target(), data), h('strong', { title: target() }, targetName(target())), h('span.plan-to', '→ ', h('span', destination())),
      summary && h('span.faint', [compute ? `${compact(compute)} to compute` : !summary.stages.length && 'Nothing to compute', summary.stages.length > 0 && `${count(summary.stages.length)} ${summary.stages.length === 1 ? 'stage' : 'stages'}`, `${compact(cached)} cached`, ...cost(rest)].filter(Boolean).join(' · ')))
    return [head, ...strips].filter(Boolean)
  }

  press = start
  track()
  return { el, update, notice, track, get into() { return named }, forget() { outcome = followed = null; track() }, dispose() { clearTimeout(typed); if (press === start) press = () => {} } }
}
