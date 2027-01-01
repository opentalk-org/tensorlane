// Open what `tl ui show` asks for in the loaded project: a page or target, and
// the drawer below the pipeline.
import { state, set, go } from '../lib/store.js'
import { someOf } from '../lib/format.js'
import { partOf } from '../lib/screen.js'
import { codeOf, db } from '../host.js'
import { atHead } from '../launch.js'
import { defaultTarget, targetNamed } from '../shell/runtarget.js'
import { openRunPlan } from '../views/changes/plan.js'
import { runsApps, openApp } from '../views/apps/run.js'
import { blocked, keyOf, names } from './state.js'
import { comparison } from './revisions.js'
import { target } from './target.js'
import { settled, within } from './wait.js'

const DRAWERS = ['info', 'logs', 'errors', 'calls']
/** Pages that take the place of the pipeline and its drawer. */
const WHOLE = ['changes', 'plan', 'history', 'fleet', 'storage']

/** The tab of the drawer that `ask` opens, or null. Scripts also name two of them as pages. */
export const drawerOf = ask => ask.drawer ?? (['errors', 'logs'].includes(ask.page) ? ask.page : null)
/** The page of `ask`, or null: a tab of the drawer is none. */
const pageOf = ask => !ask.page || DRAWERS.includes(ask.page) ? null : ask.page
/** Whether `ask` names more than the drawer. */
export const hasPage = ask => Boolean(pageOf(ask) || ask.target) || ask.html != null

export async function open(ask) {
  const drawer = drawerOf(ask)
  if (drawer && !DRAWERS.includes(drawer)) throw Error(`no drawer ${drawer}, it has ${DRAWERS.join(', ')}`)
  if (drawer && WHOLE.includes(ask.page)) throw Error(`the drawer is below the pipeline, which the ${ask.page} page does not show`)
  const at = hasPage(ask) ? await page({ ...ask, page: pageOf(ask) }) : undefined
  if (!drawer) return
  set({ view: 'run', layout: { ...state.layout, bottomOpen: true, drawer } })
  const op = ask.op ?? (drawer !== 'info' && at && at.kind === 'operation' ? at.node : undefined)
  await within('drawer', { op, stream: ask.stream, filter: ask.filter }, { below: true })
}

/** Open a page or target; answers what the target names, where the shown run says it.
    @returns {Promise<ReturnType<typeof target> | void>} */
async function page(ask) {
  if (ask.html != null) return void go.page(`page:${ask.html}/${ask.title}`)
  switch (ask.page) {
    case 'app': return app(ask.app)
    case 'apps': case 'views': return void set({ view: 'run', tab: ask.page })
    case 'view': return view(ask.view)
    case 'sql': return void go.sql(ask.sql)
    case 'changes': return changes(ask)
    case 'plan': return plan(ask)
    case 'fleet': return void set({ view: 'fleet' })
    case 'history':
      set({ view: 'history' })
      return within('history', { filter: ask.filter ?? '' })
    case 'storage':
      set({ view: 'storage' })
      return ask.target ? within('storage', ask.target) : undefined
  }
  if (ask.page && ask.page !== 'graph') throw Error(`no page ${ask.page}`)
  const at = ask.target ? target(ask.target, names()) : null
  if (at && at.kind !== 'table' && (ask.where != null || ask.sort != null || ask.desc || ask.row != null || ask.trace))
    throw Error(`${ask.target} has no rows: omit --where, --sort, --desc, --row and --trace`)
  if (ask.page === 'graph') await (at ? graph(at, ask.target) : go.lineage())
  else if (at?.kind === 'operation') await graph(at, ask.target)
  else if (at?.kind === 'code') {
    go.source(at.path, at.from != null ? at.from - 1 : null)
    if (at.from != null) set({ flash: { path: at.path, line: at.from - 1, end: at.to - 1 } })
  } else await table(ask, at)
  return at
}

async function app(name) {
  if (!name) throw Error('name an app')
  if (!runsApps()) throw Error(`this window does not run apps. Use \`tl app run ${name}\` or \`tl ui --scan\``)
  openApp(name)
}

async function view(name) {
  if (!name) throw Error('name a view')
  const path = name.startsWith('views/') ? name : 'views/' + name
  const views = await db().apps.views({ at: codeOf(state.data) })
  if (!views.includes(path)) throw Error(`no view ${name} in the shown run${views.length ? `, it has ${someOf(views)}` : ', it has none'}`)
  go.page('view:' + path)
}

async function graph(at, name) {
  if (at.kind === 'code' && (at.from != null || !at.path.endsWith('.tlane')))
    throw Error('the graph shows tables, operations and .tlane files, not source lines or non-.tlane files')
  go.lineage(at.kind === 'code' ? {} : at.kind === 'table' ? { table: at.table, node: at.node, column: at.column } : { node: at.node })
  await within('lineage', at.kind === 'code' ? { file: at.path } : { name })
}

async function table(ask, at) {
  const stored = state.data.tables.find(t => t.name === at.table)
  if (!stored?.stored && stored?.rows == null) throw Error(`${at.table} has no stored rows in this run. \`--graph\` shows it in the pipeline`)
  if (ask.trace && ask.row == null) throw Error('a trace starts from one row: name it with --row')
  if (state.sel.open) set({ sel: {} })
  // A filter that failed here before is no reason to refuse the next one.
  const anew = keyOf() === 'data' && !state.sql && state.table === at.table && blocked(false) != null
  go.data(at.table)
  await within('data', { table: at.table, column: at.column, where: ask.where ?? '', sort: ask.sort ?? null, desc: Boolean(ask.desc), row: ask.row, trace: Boolean(ask.trace) }, { anew })
  if (!ask.trace) return
  await settled()
  const { lineage } = await partOf('data')?.describe(false) ?? {}
  if (lineage?.error) throw Error(`the row could not be traced: ${lineage.error}`)
}

/** What to open in a comparison or plan. */
function inChanges({ target = undefined, all_files, layout }) {
  if (target && all_files) throw Error('show one target or all files, not both')
  if (layout != null && !['list', 'graph'].includes(layout)) throw Error(`no layout ${layout}, expected list or graph`)
  return { target, all_files: Boolean(all_files), layout }
}
async function changes(ask) {
  // Either side may have the target, so the comparison resolves it.
  const inside = inChanges(ask), pair = await comparison(ask.changes ?? [])
  set({ view: 'compare', changes: { ...pair, file: null } })
  await within('compare', inside)
}
async function plan({ target: name, plan_mode: mode = 'run', all_files, layout }) {
  const inside = inChanges({ all_files, layout })
  if (!['run', 'try', 'watch'].includes(mode)) throw Error(`no plan mode ${mode}, expected run, try or watch`)
  if (mode !== 'run' && !atHead(state.data)) throw Error(`only the latest run's code can be planned to ${mode}`)
  // The target is what to plan, so all files can be asked for beside it.
  const runs = name ? targetNamed(name, state.data) : defaultTarget(state.data)
  if (!runs) throw Error('there is nothing to run in the shown version')
  openRunPlan(runs, { mode: /** @type {'run' | 'try' | 'watch'} */ (mode) })
  await within('compare', inside)
}
