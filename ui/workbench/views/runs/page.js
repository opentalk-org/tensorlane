// History: the data branches, then every run of the project as one commit
// graph (Git Graph style). Click opens a run in the workspace; ticking two
// (or Ctrl/⌘-clicking them) offers to compare them. An earlier commit of the
// selected branch offers moving that branch back to it (`tl reset`).
import { h, icon, mount, loading } from '../../lib/h.js'
import { state } from '../../lib/store.js'
import { scope } from '../../lib/life.js'
import { count, short, when, ago } from '../../lib/format.js'
import { subscribe, rows, status, more, openRun, shownRow } from './commits.js'
import { lanesSvg, statusOf } from './graph.js'
import { openChanges, commitChanges } from '../changes/page.js'
import { isBusy, onBusy, runControls, stopRun } from '../../shell/runs.js'
import { mayRun } from '../../launch.js'
import { live } from '../../modes.js'
import { openActive, vitals } from '../changes/live.js'
import { db } from '../../host.js'
import { codeOnly } from '../storage/evicted.js'
import { describes } from '../../lib/screen.js'
import { branchList, branchInfo, changeBranch, columns, confirmInline, rowAction, subscribeBranches } from './branches.js'

const ROW = 32

/** How a run ended, as an icon; the graph's dashed dot already marks Local changes. */
function statusMark(c) {
  if (c.local) return null
  const status = statusOf(c)
  return h('span.hist-status.' + status, { title: c.status, role: 'img', 'aria-label': c.status },
    status === 'succeeded' ? icon('check') : status === 'running' ? h('i.dot.running') : icon(status === 'cancelled' ? 'stop' : 'alert'))
}

export function render(_tab, root) {
  const sc = scope()
  const filter = h('input.search', { placeholder: 'Filter by message, table, git commit, branch, status…', spellcheck: 'false' })
  const marked = h('span.hist-mark')
  const body = h('div.hist-body')
  let listed = []  // the rows on screen
  let picks = []   // commits ticked for comparison, at most two; a third replaces the first
  const toggle = commit => { picks = picks.includes(commit) ? picks.filter(x => x !== commit) : [...picks, commit].slice(-2); paint() }
  const going = h('span.hist-going'), sofar = h('span')   // what the active run's row says, in place with each answer
  let halt = null   // its Stop
  const follow = () => {
    if (halt) halt.disabled = isBusy(state.run?.progress?.run)
    const now = live(state.run) ? vitals(state.run) : null
    going.textContent = now ? now.stalled ? 'Stalled' : now.stages ?? '' : ''
    going.title = now ? [now.status, now.stages, now.eta, now.elapsed].filter(Boolean).join(', ') : ''
    sofar.textContent = now?.rows ? count(state.run.progress.completed_rows) : ''
  }
  const branches = branchList()
  const controls = runControls()
  mount(root, h('div.viewbar', controls.el, h('span.grow'), marked, h('div.hist-filter', filter)), branches.el, body)

  /** Strict ancestors of the selected head among the loaded runs. */
  function earlier(all) {
    const byId = new Map(all.map(c => [c.commit, c]))
    const found = new Set()
    let at = byId.get(branchInfo(state.branch)?.head.commit)?.parent
    while (at && byId.has(at) && !found.has(at)) { found.add(at); at = byId.get(at).parent }
    return found
  }
  function resetLink(c) {
    const branch = state.branch
    return rowAction('history', `Move ${branch} back here`, `tl reset ${short(c.commit)} --branch ${branch}`,
      button => confirmInline(button, `Move ${branch} back to ${short(c.commit)}?`, 'Move back', () => changeBranch(branch, 'reset', c.commit)))
  }

  let drawn = null   // the loaded version that the list is of
  function paint() {
    drawn = state.data
    const active = mayRun() && live(state.run) && state.run.progress.run
    halt = active ? rowAction('stop', 'Stop', `tl cancel ${short(active)}`, () => stopRun(active), 'danger') : null
    follow()
    const st = status()
    const all = rows()
    const q = filter.value.trim().toLowerCase()
    const shown = q ? all.filter(c => [c.title, c.git_sha, c.commit, c.status, c.branch, c.run_id].some(x => x?.toLowerCase().includes(q))) : all
    listed = shown
    // The list is newest first, so the lower picked row is the "before".
    const [after, before] = all.filter(c => picks.includes(c.commit))
    mount(marked, after && [before
      ? h('button.btn.primary.small', { title: `${before.title} → ${after.title}`, onClick: () => openChanges(before.commit, after.commit) }, icon('diff'), 'Compare')
      : h('span.faint', 'Tick one more to compare'),
    h('button.btn.ghost.icon', { title: 'Clear', 'aria-label': 'Clear the ticked runs', onClick: () => { picks = []; paint() } }, icon('x'))])
    if (st.failed) return mount(body, h('div.empty.err', 'Run history failed to load: ' + st.failed.message))
    if (!all.length) return mount(body, st.busy ? loading('Reading run history…') : h('div.empty', 'No runs yet. Run a target to create the first commit.'))
    const current = shownRow(state.data)
    const resettable = branchInfo(state.branch)?.protected === false ? earlier(all) : new Set()
    mount(body, h('table.hist', columns(),
      h('thead', h('tr', h('th', 'Run'), h('th', 'Status'), h('th.num', 'Rows'), h('th', 'Date'), h('th', 'Git'), h('th.acts', 'Actions'))),
      h('tbody', shown.map(c => h('tr', {
        class: [c.commit === current && 'current', picks.includes(c.commit) && 'marked'].filter(Boolean).join(' '), 'data-commit': c.commit, 'aria-current': c.commit === current ? 'true' : null,
        title: c.local ? 'The checkout differs from the head: planned against it, not run' : c.active ? `Running now: show its progress\nrun ${c.run_id}` : `${c.title}\ncommit ${c.commit}\nrun ${c.run_id}`,
        onClick: e => { if ((e.metaKey || e.ctrlKey) && !c.active) toggle(c.commit)
          else if (c.active) openActive(c)
          else openRun(c) },
      },
      h('td.desc', h('div.hist-name',
        h('input.hist-pick', { type: 'checkbox', checked: picks.includes(c.commit), disabled: Boolean(c.active), title: 'Tick two runs to compare them', 'aria-label': `Compare ${c.title}`,
          onClick: e => { e.stopPropagation(); toggle(c.commit) } }),
        q ? h('i.dot.' + statusOf(c)) : lanesSvg(c.lanes, statusOf(c), ROW), h('span.t', c.title),
        c.heads.map(b => h('span.ref-pill', { class: b === state.branch ? 'current' : '' }, icon('branch'), b)),
        c.commit === current && !c.local && !c.active && codeOnly() && h('span.pill', { title: 'Garbage collection removed the stored outputs of this run. You can still browse its code and graph.' }, 'code only'))),
      h('td', statusMark(c), c.active && going), h('td.num', c.active ? sofar : c.local ? '' : count(c.completed_rows)),
      h('td.when', { title: c.created_at ? when(c.created_at) : '' }, ago(c.created_at)), h('td.mono', short(c.git_sha)),
      h('td.acts',
        c.active && halt,
        !c.active && rowAction('diff', 'Changes', c.local ? 'Local changes against the head: files and what a run would recompute' : 'Files this run changed and what it recomputed', () => commitChanges(c)),
        !c.local && !c.active && rowAction('refresh', 'Plan this again', 'See what running this code on ' + c.branch + ' would recompute now', () => openRun(c, true)),
        resettable.has(c.commit) && resetLink(c)))))),
    st.more && h('button.btn.ghost.small.more', { disabled: st.busy, onClick: () => more() }, st.busy ? 'Loading…' : 'Load older runs'),
    released && h('p.faint.hist-released', released))
  }
  // Failed runs GC released (keep_failed) leave the list; say so once.
  let released = null
  db().storage.usage().then(r => {
    const gone = r.collections.filter(c => c.expired_failures > 0)
    if (!gone.length) return
    const n = gone.reduce((sum, c) => sum + c.expired_failures, 0)
    released = `${count(n)} failed ${n === 1 ? 'run was' : 'runs were'} released by GC (keep_failed), most recently ${ago(gone[0].at)}. They no longer appear here.`
    paint()
  }).catch(e => { released = 'The GC log could not be read: ' + e.message; paint() })
  sc.add(describes('history', { describe: full => {
    const all = rows(), named = c => `${c.title}, ${c.commit}`
    return { filter: filter.value.trim() || null, ticked: all.filter(c => picks.includes(c.commit)).map(named), listed: `${listed.length} runs${status().more ? ', older ones not loaded' : ''}`,
      rows: listed.slice(0, full ? 200 : 10).map(c => ({ commit: c.commit, run: c.run_id, message: c.title, branch: c.branch, status: c.status, rows: c.completed_rows, at: c.created_at, git: c.git_sha })),
      loading: status().busy }
  }, open: ask => { filter.value = ask.filter; paint() } }))
  sc.listen(filter, 'input', paint)
  sc.add(subscribe(paint))
  sc.add(subscribeBranches(paint))
  sc.on(['run'], follow)
  sc.add(onBusy(follow))
  // Each answer of an active run marks the same version again, which changes nothing here.
  sc.on(['data'], ({ data }) => { if (!data || !drawn || data.branches !== drawn.branches || data.mode !== drawn.mode || data.can_run !== drawn.can_run) paint() })
  sc.add(branches.close)
  sc.add(controls.close)
  paint()
  return sc.dispose
}
