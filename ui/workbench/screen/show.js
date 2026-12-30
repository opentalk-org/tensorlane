// Carry out `tl ui show` in this tab. Another project and the project list
// are other addresses: the request waits in session storage and
// the page that opens there finishes it, so the answer is what is on screen.
import { state, set, go } from '../lib/store.js'
import { partOf, clip, redacted } from '../lib/screen.js'
import { load, catchUp, LOCAL } from '../host.js'
import { rows, refresh, more, openRun, status } from '../views/runs/commits.js'
import { describe, ERROR, keyOf, busy, blocked, names, project, siteOf } from './state.js'
import { runsApps, openApp } from '../views/apps/run.js'
import { target } from './target.js'
import { tick } from './port.js'

const PENDING = 'tensorlane.show', PATIENCE = 20000

/** Start showing `ask`; answers when it is on screen, or null when another page will. */
export async function show(id, ask, mode) {
  const url = address(ask, mode)
  if (url) {
    sessionStorage.setItem(PENDING, JSON.stringify({ id, ask, at: Date.now() }))
    location.assign(url)
    return null
  }
  return perform(ask)
}
/** The request this page load has to finish, if any. */
export function pending() {
  const kept = sessionStorage.getItem(PENDING)
  sessionStorage.removeItem(PENDING)
  const request = kept && JSON.parse(kept)
  return request && Date.now() - request.at < 60000 ? request : null
}

/** The page to load first, or null when this one can show it. */
function address(ask, mode) {
  if (!mode.projects && (ask.page === 'projects' || ask.project && ask.project !== project()))
    throw Error('this window shows one project; `tl ui --scan` serves several')
  if (ask.page === 'projects') return siteOf() === 'projects' ? null : '/?projects'
  const query = new URLSearchParams(), here = siteOf() === 'projects' ? null : project(), name = ask.project ?? here
  const branch = ask.branch ?? (name === here ? new URLSearchParams(location.search).get('branch') : null)
  if (mode.projects) {
    if (!name) throw Error('the tab shows the project list; name a project with --project')
    query.set('project', name)
  }
  if (siteOf() === 'workbench' && (!mode.projects || name === new URLSearchParams(location.search).get('project'))) return null
  if (branch) query.set('branch', branch)
  return '/' + (query.size ? '?' + query : '')
}

/** Show `ask` in the page as loaded, then describe the outcome. */
export async function perform(ask) {
  if (siteOf() === 'workbench') {
    await until(() => state.conn.status === 'ready' && state.data)
    await catchUp()
    if (ask.branch && ask.branch !== state.branch) await revise({ branch: ask.branch, commit: null })
    if (ask.run) await openRevision(ask.run)
    await open(ask)
  }
  await settled()
  // The drawer opens under whatever page is shown; only its own failure counts.
  const answer = await describe(), below = ['errors', 'logs'].includes(ask.page)
  const error = blocked(below) ?? (below ? null : answer.missing)
  // The list of errors holds the start of a long one.
  return error ? redacted({ ...answer, error, errors: answer.errors.filter(e => e !== clip(error, ERROR)) }) : answer
}

async function until(done) {
  for (const end = Date.now() + PATIENCE; !done();) {
    if (state.conn.status === 'error') throw Error(state.conn.error?.message || 'the project did not load')
    if (Date.now() > end) throw Error('the page is still loading')
    await tick(40)
  }
}
/** Wait until the page on screen has loaded; one that takes longer says so itself. */
async function settled() {
  const end = Date.now() + PATIENCE
  // Two looks in a row: a page starts loading its next part as one ends.
  for (let calm = 0; calm < 2 && Date.now() < end;) {
    await tick(40)
    calm = await busy() ? 0 : calm + 1
  }
}

async function revise(change) {
  // A commit change loads by itself (begin.js); anything else must ask.
  const loads = change.commit !== state.commit
  set({ ...change, view: 'run', sel: change.branch !== state.branch ? {} : state.sel })
  if (!loads) await load()
  await until(() => state.conn.status === 'ready')
}
/** A run by run or commit id (or the start of one), or a word for one. */
async function runNamed(name) {
  if (name === 'latest') return { commit: state.data.head, latest: true, branch: state.branch }
  if (name === LOCAL) {
    if (!state.local) throw Error('there are no local changes: the checkout matches the latest run')
    return { commit: LOCAL, branch: state.branch }
  }
  await refresh()
  await until(() => !status().busy)
  for (;;) {
    const hits = rows().filter(c => c.commit === name || c.run_id === name || name.length >= 6 && [c.commit, c.run_id, c.git_sha].some(x => x?.startsWith(name)))
    if (hits.length === 1 || hits[0]?.commit === name) return hits[0]
    if (hits.length) throw Error(`${name} matches several runs: ${hits.map(c => c.commit).join(', ')}`)
    if (!status().more || status().failed) throw Error(`no run ${name} in this project's history`)
    await more()
  }
}
async function openRevision(name) {
  const run = await runNamed(name)
  if (run.latest) { if (state.commit) await revise({ branch: state.branch, commit: null }) } else openRun(run)
  await until(() => state.conn.status === 'ready' && state.data)
  await tick(0)
  await until(() => state.conn.status === 'ready')
}
/** One side of a comparison: a run, or a branch's latest. */
async function side(name) {
  const branch = (state.data.branches || []).find(b => typeof b !== 'string' && b.name === name)
  return typeof branch === 'object' ? branch.commit : (await runNamed(name)).commit
}

async function open(ask) {
  if (ask.html != null) return go.page(`page:${ask.html}/${ask.title}`)
  if (ask.page === 'app') return app(ask.app)
  const at = ask.target ? target(ask.target, names()) : null
  if (ask.page === 'changes') return changes(ask, at)
  if (ask.page === 'errors' || ask.page === 'logs') return set({ view: 'run', layout: { ...state.layout, bottomOpen: true, drawer: ask.page } })
  if (['history', 'fleet', 'storage'].includes(ask.page)) return set({ view: ask.page })
  if (ask.page === 'sql') return go.sql(ask.sql)
  if (ask.page === 'graph') {
    if (at?.kind === 'code') throw Error('the graph shows tables and operations, not files')
    return at ? graph({ table: at.kind === 'table' ? at.table : undefined, node: at.node, column: at.kind === 'table' ? at.column : undefined }, ask.target) : go.lineage()
  }
  if (at?.kind === 'operation') return graph({ node: at.node }, ask.target)
  if (at?.kind === 'code') {
    go.source(at.path, at.from != null ? at.from - 1 : null)
    if (at.from != null) set({ flash: { path: at.path, line: at.from - 1, end: at.to - 1 } })
    return
  }
  if (at) return table(ask, at)
}

async function app(name) {
  if (!runsApps()) throw Error(`this window does not run apps; use \`tl app run ${name}\` or \`tl ui --scan\``)
  openApp(name)
}

async function graph(sel, name) {
  go.lineage(sel)
  await tick(0)
  await settled()
  partOf('lineage')?.open?.(name)
}

async function table(ask, at) {
  const stored = state.data.tables.find(t => t.name === at.table)
  if (!stored?.stored && stored?.rows == null) throw Error(`${at.table} has no stored rows in this run; \`--graph\` shows it in the pipeline`)
  if (state.sel.open) set({ sel: {} })
  go.data(at.table)
  await tick(0)
  await settled()
  await partOf('data')?.open?.({ table: at.table, column: at.column, where: ask.where ?? '', sort: ask.sort ?? null, desc: Boolean(ask.desc), row: ask.row })
}

async function changes(ask, at) {
  const [a, b] = await Promise.all(ask.changes.map(side))
  if (a === b) throw Error('both names are the same run')
  set({ view: 'compare', changes: { a, b, file: at?.kind === 'code' ? at.path : null } })
  if (!at || at.kind === 'code') return
  await tick(0)
  await settled()
  await partOf('compare')?.open?.(at)
}
