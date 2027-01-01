// Run info in the drawer: the selected run's commit record, or what the active run says of itself.
import { h, icon } from '../lib/h.js'
import { state } from '../lib/store.js'
import { runStatus, revisionOf, LOCAL } from '../host.js'
import { ended, idOf } from '../shell/runs.js'
import { count, short, when } from '../lib/format.js'
import { model } from '../graph/model.js'
import { rows as runs } from './runs/commits.js'
import { openLiveRun, vitals } from './changes/live.js'

const grid = rows => h('div.meta-grid', rows.filter(([, v]) => v !== undefined && v !== null && v !== '' && v !== false).map(([k, v]) => h('div.meta-row', h('div.mk', k), h('div.mv', String(v)))))
export const openLive = () => h('button.btn.outline.small', { title: 'Show live run progress', onClick: () => openLiveRun() }, icon('play'), 'Open Live Run')

/** The active run, which has no commit yet. */
export function liveInfo(run) {
  const now = vitals(run)
  return [h('div.meta-live', openLive()), h('div.meta-wrap', grid([
    ['Run ID', run.progress.run], ['Message', run.run_message], ['Status', now.status], ['Stalled', now.stalled && 'No progress for a minute'],
    ['Elapsed', now.elapsed], ['Stages', now.stages], ['ETA', now.eta], ['Rows completed', count(run.progress.completed_rows ?? 0)], ['Throughput', now.rate],
    ['Failed rows', run.progress.failed_rows > 0 && count(run.progress.failed_rows)], ['Workers', now.workers.map(([name, units]) => `${name}: ${units}`).join(', ')],
    ['Leases', run.leases != null && count(run.leases)], ['Cached', run.cached != null && count(run.cached)], ['Branch', run.branch], ['Plan', run.plan_hash]]))]
}

const fault = run => run?.error && h('div.err-box', typeof run.error === 'string' ? run.error : JSON.stringify(run.error, null, 2))
/** What is known of a run beside its commit record. */
const outcomeOf = run => [['Plan', run?.plan_hash], ['Cached', run?.cached != null && count(run.cached)], ['Failed rows', run?.progress?.failed_rows > 0 && count(run.progress.failed_rows)]]

/** The branch's last run, which ended without a version of its own. The one that is shown is of the run before it. */
function endedInfo(run, d) {
  const last = runs().find(c => c.commit === d.commit)
  return h('div.meta-wrap', fault(run), grid([
    ['Run ID', idOf(run)], ['Message', run.run_message], ['Status', runStatus(run.progress)], ['Branch', run.branch ?? d.branch],
    ['Rows completed', count(run.progress.completed_rows ?? 0)], ['Leases', run.leases != null && count(run.leases)], ...outcomeOf(run),
    ['Last committed', d.commit && [last?.title, short(d.commit)].filter(Boolean).join(', ')]]))
}

export function runInfo() {
  const d = state.data
  if (!d) return null
  // One that got only a part of its results did make the version that is shown.
  if (ended() && idOf(state.run) !== d.run_id) return endedInfo(state.run, d)
  // Local changes have no run record: they are the checkout, planned against the head.
  const local = revisionOf(d) === LOCAL
  const c = local ? {} : runs().find(x => x.commit === d.commit) || {}
  // A picked version shows what it stored, and only its own run adds to that.
  const run = !state.commit && !local && idOf(state.run) === d.run_id ? state.run : null
  const names = new Map(model(d).cards.flatMap(x => [[x.op?.id, x.title], [x.row?.node, x.title]]).filter(([k]) => k))
  const targets = (c.targets || []).map(t => names.get(t) || names.get(t.split('.')[0]) || t)
  const rows = [
    ['Run ID', c.run_id], ['Message', c.run_message], ['Status', run ? runStatus(run.progress) : c.status],
    ['Created', c.created_at && when(c.created_at)], ['Branch', d.branch], ['Commit', local ? 'none (Local changes)' : d.commit],
    ['Planned against', local && d.head], ['Parent', c.parent],
    ['Git commit', !local && d.git_sha], ['Rows completed', c.completed_rows != null && count(c.completed_rows)],
    ['Leases', c.leases != null && count(c.leases)], ['Targets', targets.join(', ')],
    ['Keeps', c.keeps && Object.keys(c.keeps).length ? JSON.stringify(c.keeps) : ''],
    ...outcomeOf(run),
    ['Head', local ? '' : d.commit === d.head ? 'yes' : 'no (historical, read-only)'],
  ]
  return h('div.meta-wrap',
    fault(run),
    grid(rows))
}
