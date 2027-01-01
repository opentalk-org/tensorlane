// The active run in words: the strip above its Run Plan, what failed in it so far, and the way to that page from
// everywhere else. All of it is the owner's live answer (`state.run`): the system tables tell of a run once it ended.
import { h, icon, mount, place } from '../../lib/h.js'
import { on, set, state } from '../../lib/store.js'
import { count, fileOf, short, tableName } from '../../lib/format.js'
import { ownRun, projectName } from '../../host.js'
import { failureRows, nodeIds } from '../../modes.js'
import { mayRun } from '../../launch.js'
import { idOf, isBusy, seconds } from '../../shell/runs.js'
import { defaultTarget, targets } from '../../shell/runtarget.js'
import { openRun } from '../runs/commits.js'
import { namedBy, openRunPlan } from './plan.js'

const WORKERS = 6, FAILURES = 100   // shown at once; the rest is counted

/** What `run` is of: what its message names, else what it has reached so far, else what Run stands for. */
function targetOf(run, data) {
  const { files, tables } = targets(data), idOf = nodeIds(data?.tables), ops = run?.live?.ops ?? {}, reaches = target => Object.hasOwn(ops, idOf(target))
  const named = namedBy(run, data), usual = defaultTarget(data)
  if (named.length) return named.find(reaches) ?? named[0]
  const reached = tables.filter(reaches), first = reached[0]
  if (!first || reached.some(target => [target, fileOf(target)].includes(usual))) return usual
  return files.find(file => file === fileOf(first)) ?? first
}

/** Show the active run: the Run Plan of its target, which follows it from its plan to its results. */
export function openLiveRun() {
  // An earlier version has no part in it. Before the first run there is only the checkout to show.
  if (state.commit && state.data?.head) set({ commit: null })
  openRunPlan(targetOf(state.run, state.data))
}
let opening = () => {}   // stops waiting for another branch
/** Show the active run of a History row, on its branch unless this page follows it anyway. */
export function openActive(row) {
  opening()
  if (ownRun()) return openLiveRun()
  openRun(row)
  // Until its branch is here, what is loaded is another one's. Whoever goes elsewhere meanwhile stays there.
  const { view, tab, commit, changes } = state, project = projectName()
  const off = on(['data', 'conn', 'branch', 'commit', 'view', 'tab', 'changes'], () => {
    const left = state.branch !== row.branch || state.view !== view || state.tab !== tab || state.commit !== commit || state.changes !== changes || projectName() !== project
    if (left || state.conn.status === 'error') return opening()
    if (state.data?.branch !== row.branch) return
    opening()
    // It may have ended meanwhile, and another one gone on.
    if (!row.run_id || idOf(state.run) === row.run_id) openLiveRun()
  })
  opening = () => { off(); opening = () => {} }
}

let clock = { run: null, live: null, began: 0 }
/** How long `run` has taken by now. The owner tells it with every answer, and in between the time goes on here.
 * @param {import("../../lib/types.js").RunObservation} run */
export function lasted({ progress, live }) {
  if (live?.elapsed_ms == null) return null
  if (clock.live !== live) {
    const began = performance.now() - live.elapsed_ms
    // An answer that took long never sets the clock back.
    clock = { run: progress.run, live, began: clock.run === progress.run ? Math.min(clock.began, began) : began }
  }
  const s = Math.floor(Math.max(0, performance.now() - clock.began) / 1000), two = n => String(n).padStart(2, '0')
  return s < 60 ? `${s} s` : s < 3600 ? `${Math.floor(s / 60)} min ${two(s % 60)} s` : `${Math.floor(s / 3600)} h ${two(Math.floor(s / 60) % 60)} min`
}
on(['run'], ({ run }) => { if (run) lasted(run) })   // when it arrives, also while nothing shows it

const some = (n, one, many = one + 's') => `${count(n)} ${n === 1 ? one : many}`

/** What an active run says of itself, in words; what it does not know is null. */
export function vitals(run) {
  const { progress, live: at, leases = 0 } = run, done = at?.completed_stages ?? 0, stages = done + (at?.pending_stages ?? 0)
  const workers = Object.entries(run.workers ?? {}).filter(([, units]) => units > 0), rate = at?.rows_per_s_5m ?? 0
  return { done, total: stages, stalled: Boolean(at?.stalled), workers,
    status: at?.stalled ? 'Stalled' : progress.state === 'Queued' ? 'Queued' : 'Running',
    stages: stages > 0 ? `${count(done)}/${count(stages)} stages` : null,
    eta: at?.stage_eta_s > 0 ? `~${seconds(at.stage_eta_s)} left` : null,
    elapsed: lasted(run),
    rows: progress.completed_rows > 0 ? some(progress.completed_rows, 'row') : null,
    rate: rate > 0 ? `${rate < 10 ? +rate.toFixed(1) || '<0.1' : count(Math.round(rate))} rows/s` : null,
    failed: progress.failed_rows > 0 ? `${count(progress.failed_rows)} failed` : null,
    held: [workers.length > 0 && some(workers.length, 'worker'), leases > 0 && some(leases, 'lease')].filter(Boolean).join(', ') || null }
}

/**
 * The strip of an active run. Progress comes every second or so: only its words change, so that a press on Stop is
 * never lost. `update(run)` shows an answer, null once there is none, and the clock runs in between while a Run Plan is on
 * the page.
 */
export function liveStrip(stop) {
  const word = h('strong.plan-word'), aside = h('span.faint'), told = Object.fromEntries(['stages', 'eta', 'elapsed', 'rows', 'rate', 'failed', 'held'].map(key => [key, h('span.plan-' + key)]))
  const badges = h('span.plan-workers'), dot = h('i.dot.running'), alarm = icon('alert'), done = h('i')
  const progress = h('div.plan-progress', { role: 'progressbar', 'aria-label': 'Stages', 'aria-valuemin': '0' }, done)
  const el = h('div.plan-strip.live', dot, alarm, word, Object.values(told), badges, aside, h('span.grow'), stop, progress)
  let timer = null, run = null
  function update(next, branch = null) {
    run = next
    if (!run || state.view !== 'compare' || !state.changes?.target) { clearInterval(timer); timer = null; return }
    timer ??= setInterval(() => { told.elapsed.textContent = lasted(run) ?? '' }, 500)   // no second is skipped
    const now = vitals(run)
    el.classList.toggle('stalled', now.stalled)
    word.textContent = now.status
    el.title = now.stalled ? 'No progress for a minute' : run.run_message ?? ''
    for (const [key, span] of Object.entries(told)) span.textContent = now[key] ?? ''
    place(badges, [...now.workers.slice(0, WORKERS).map(([name, units]) => h('span.plan-worker', { title: `${name} has ${some(units, 'unit')} of work` }, h('span', name), `: ${count(units)}`)),
      now.workers.length > WORKERS && h('span.faint', `+${count(now.workers.length - WORKERS)}`)])
    aside.textContent = branch && run.branch && run.branch !== branch ? `→ ${run.branch}` : ''
    progress.classList.toggle('unknown', !now.total)
    if (now.total) { progress.setAttribute('aria-valuemax', String(now.total)); progress.setAttribute('aria-valuenow', String(now.done)) }
    else for (const name of ['aria-valuemax', 'aria-valuenow']) progress.removeAttribute(name)
    done.style.width = now.total ? `${100 * now.done / now.total}%` : ''
    stop.hidden = !mayRun()
    stop.disabled = isBusy(idOf(run))
  }
  return { el, update }
}

/** What failed in a run, under its strip. It stays as it was opened or folded, and is drawn again only for another failure. `pick(id)` shows an operation. */
export function failureList(pick) {
  const title = h('summary'), list = h('div.plan-fails-list'), el = h('details.plan-fails', { open: true }, title, list)
  let drawn = ''
  /** Show what failed in `run`, and answer whether anything did. */
  function update(run, view) {
    const rows = failureRows(run), idOf = nodeIds(view.after?.tables), names = new Map((view.ops ?? []).map(op => [op.id, op.name]))
    const shown = rows.slice(0, FAILURES).map(f => ({ ...f, id: [f.call?.split('/')[1], f.op && idOf(f.op)].find(id => names.has(id)) }))
    const key = JSON.stringify([rows.length, shown])
    if (key !== drawn) {
      drawn = key
      mount(title, icon('chevron', 'small'), some(rows.length, 'failure'))
      mount(list, shown.map(f => h('div.plan-fail',
        f.id ? h('button.chg-link', { title: 'Show this operation', onClick: () => pick(f.id) }, names.get(f.id)) : h('span', f.op ? tableName(f.op) : f.error_type),
        h('span.plan-fault', { title: f.message }, f.message),
        h('span.faint', [f._id && `row ${short(f._id)}`, f.worker, f.attempts != null && some(f.attempts, 'try', 'tries')].filter(Boolean).join(', ')))),
      rows.length > FAILURES && h('p.faint', `and ${count(rows.length - FAILURES)} more`))
    }
    return rows.length > 0
  }
  return { el, update }
}
