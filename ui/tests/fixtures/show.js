// What `tl ui show` opens beyond tables and code, asked through the SDK in one tab of screen.js:
// named versions, comparisons, plans, the drawer, storage, history, files in the graph, views, SQL and traces.
import { strict as assert } from 'node:assert'
import { once } from 'node:events'
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { server } from '../../../sdks/js/index.js'

const OPS = `import sys
def double(x: int) -> int:
    print("told", x)
    print("warned", x, file=sys.stderr)
    return x * 2
def half(x: int) -> int:
    return x // 2
`
const HEAD = 'from "ops/flow.py" import double, half\nlet seed = [1, 2]\n'

/** @param {{ page: any, tab: string, origin: string, orchard: string, tl: (cwd: string, ...args: string[]) => string,
 *   start: (...args: string[]) => import('node:child_process').ChildProcess }} given `start` runs `tl` in `orchard` beside the test */
export async function shows({ page, tab, origin, orchard, tl, start }) {
  const window = server(origin), project = window.project('orchard')
  const show = (target, options = {}) => window.screen.show(target, { tab, ...options })
  const refused = (words, target, options) => assert.rejects(show(target, options), words)
  const run = (text, ...options) => {
    writeFileSync(join(orchard, 'flow.tlane'), HEAD + text)
    return JSON.parse(tl(orchard, '--json', 'run', 'flow.tlane', ...options))
  }
  writeFileSync(join(orchard, 'ops/flow.py'), OPS)
  mkdirSync(join(orchard, 'views'))
  writeFileSync(join(orchard, 'views/board.html'), '<!doctype html><title>Board</title><p>my board</p>')
  writeFileSync(join(orchard, 'flow.tlane'), HEAD)
  tl(orchard, 'check', '--update-lock')
  const old = run('let gone = double(seed.value)\n')
  const now = run('let made = double(seed.value)\nlet less = half(made.value)\n')
  const side = run('let made = double(seed.value)\nlet aside = half(seed.value)\n', '--branch', 'side')
  const lone = run('let lone = half(seed.value)\n', '--branch', 'brief')
  await project.changeTag('v1', old.commit, { Create: { run: old.run_id } })
  await project.changeTag('kept', lone.commit, { Create: { run: lone.run_id } })
  tl(orchard, 'branch', '-d', 'brief')
  writeFileSync(join(orchard, 'flow.tlane'), HEAD + 'let made = double(seed.value)\nlet less = half(made.value)\n')

  await versions({ show, refused, page, old, now, side, lone })
  await comparisons({ show, refused, old, now, side })
  await plans({ show, refused, orchard, now })
  await drawers({ show, refused, page })
  await pages({ show, refused, page, old, now })
  await tables({ show, refused, page })
  await branches({ show, refused, orchard })
  await active({ show, refused, project, orchard, tl, start, now })
}

async function versions({ show, refused, page, old, now, side, lone }) {
  const commit = async run => (await show({ page: 'graph' }, { run })).run.commit
  assert.equal(await commit('latest'), now.commit)
  assert.equal(await commit('parent'), old.commit)
  assert.equal(await commit('v1'), old.commit)
  assert.equal(await commit(now.commit.slice(0, 10)), now.commit)
  // Runs made one after the other start alike, and one that is over is no active one.
  await refused(/matches several runs/, { page: 'graph' }, { run: now.run_id.slice(0, 6) })
  // A commit, tag or run stays what is shown when the branch moves on, also as its newest. A branch does not.
  const pinned = () => page.evaluate(async () => (await import(/** @type {any} */ ('/workbench/lib/store.js'))).state.commit)
  for (const [run, kept] of [[now.commit, now.commit], [now.run_id, now.commit], ['main', null], ['latest', null]]) {
    await show({ page: 'graph' }, { run })
    assert.equal(await pinned(), kept, run)
  }
  const other = await show({ page: 'graph' }, { run: 'side' })
  assert.deepEqual([other.branch, other.run.commit], ['side', side.commit])
  // A commit that only a tag keeps, on a branch that is gone.
  for (const name of ['kept', lone.commit]) {
    const alone = await show({ page: 'sql', sql: 'SELECT value FROM "flow.tlane:lone"' }, { run: name })
    assert.deepEqual([alone.run.commit, alone.reads], [lone.commit, 'the shown commit'])
    assert.match(alone.result, /^2 rows,/)
  }
  await refused(/no run, branch or tag nothing/, { page: 'graph' }, { run: 'nothing' })
  await refused(/./, { page: 'graph' }, { run: '0'.repeat(64) })
  // A query reads the named commit, also coming from another one.
  await show({ page: 'graph', branch: 'main' })
  const query = { page: 'sql', sql: 'SELECT value FROM "flow.tlane:gone"' }
  const past = await show(query, { run: 'v1' })
  assert.deepEqual([past.loading, past.reads, past.run.commit], [false, 'the shown commit', old.commit])
  assert.match(past.result, /^2 rows,/)
  await refused(/gone/, query, { run: 'latest' })
}

async function comparisons({ show, refused, old, now, side }) {
  const changes = (names, options) => show({ page: 'changes', changes: names }, options)
  const sides = answer => [answer.before, answer.after].map(x => x.split(', ').at(-1))
  await show({ page: 'graph' }, { run: 'latest' })
  assert.deepEqual(sides(await changes([])), [old.commit, now.commit], 'the shown run')
  assert.deepEqual(sides(await changes(['side'])), ['Before the first run', side.commit], 'the first run of a branch')
  assert.deepEqual(sides(await changes(['parent', 'v1'])).at(1), old.commit)
  assert.deepEqual(sides(await changes(['none', 'v1'])), ['Before the first run', old.commit])
  assert.deepEqual(sides(await changes(['v1', 'side'])), [old.commit, side.commit])
  await refused(/same run/, { page: 'changes', changes: ['v1', old.commit] })

  // A target of either side, whichever run was open.
  const both = ['v1', now.commit]
  for (const run of ['v1', 'latest']) {
    await show({ page: 'graph' }, { run })
    assert.equal((await changes(both, { target: 'gone' })).selected.table, 'flow.tlane:gone')
    assert.equal((await changes(both, { target: 'flow.tlane:less' })).selected.table, 'flow.tlane:less')
  }
  assert.equal((await changes(both, { target: 'half' })).selected.operation, 'half')
  assert.equal((await changes(both, { target: 'flow.tlane:3' })).selected.file, 'flow.tlane')
  assert.equal((await changes(both)).selected ?? null, null, 'nothing stays selected from before')
  await refused(/either of these runs/, { page: 'changes', changes: both }, { target: 'nope' })
  await refused(/not among the changed files/, { page: 'changes', changes: both }, { target: 'ops/notes.py' })
  assert.equal((await changes(both, { all_files: true })).view, 'full diff')
  for (const layout of ['list', 'graph']) assert.equal((await changes(both, { layout })).view, layout)
  await refused(/no layout/, { page: 'changes', changes: both }, { layout: 'pie' })
}

async function plans({ show, refused, orchard, now }) {
  await show({ page: 'graph' }, { run: 'latest' })
  const plan = (target, options) => show({ page: 'plan', target }, options)
  const made = await plan('made')
  assert.deepEqual([made.page, made.run_plan, made.mode], ['changes', 'flow.tlane:made', 'run'])
  assert.equal((await plan('flow.tlane', { plan_mode: 'watch', layout: 'graph' })).view, 'graph')
  const tried = await plan('made', { plan_mode: 'try', layout: 'list' })
  assert.deepEqual([tried.mode, tried.view], ['try', 'list'])
  assert((await show({ page: 'plan' })).run_plan)
  await refused(/nothing the shown version can run/, { page: 'plan', target: 'nope' })
  await refused(/no changed files/, { page: 'plan', target: 'made' }, { all_files: true })
  await refused(/only the latest run/, { page: 'plan', plan_mode: 'try' }, { run: 'v1' })

  // An edit not run yet: local changes are what there is to compare.
  await show({ page: 'graph' }, { run: 'latest' })
  const text = HEAD + 'let made = double(seed.value)\nlet less = half(made.value)\n'
  writeFileSync(join(orchard, 'flow.tlane'), text + 'let more = half(seed.value)\n')
  for (const names of [[], ['local'], ['latest', 'local']]) {
    const local = await show({ page: 'changes', changes: names })
    assert(local.before.endsWith(now.commit) && local.after === 'Local changes, local', `${names}: ${local.before} to ${local.after}`)
  }
  assert.equal((await show({ page: 'plan', target: 'made' }, { all_files: true })).view, 'full diff')
  writeFileSync(join(orchard, 'flow.tlane'), text)
}

async function drawers({ show, refused, page }) {
  await show({ page: 'graph' }, { run: 'v1' })
  const logs = await show({ drawer: 'logs', op: 'double', stream: 'stderr', filter: 'warned 2' })
  assert.deepEqual([logs.drawer.tab, logs.drawer.operation, logs.drawer.stream, logs.drawer.listed], ['logs', 'double', 'stderr', 1])
  assert.match(logs.drawer.rows[0].line, /warned 2/)
  const all = await show({ drawer: 'logs' })
  assert.deepEqual([all.drawer.filter, all.drawer.operation, all.drawer.listed], [null, null, 4])
  // Beside a page or a target; an operation also narrows the drawer.
  const beside = await show('double', { drawer: 'calls' })
  assert.deepEqual([beside.page, beside.drawer.tab, beside.drawer.operation], ['graph', 'calls', 'double'])
  const rows = await show('gone', { drawer: 'logs' })
  assert.deepEqual([rows.page, rows.table, rows.drawer.operation], ['table', 'flow.tlane:gone', null])
  assert.equal((await show({ drawer: 'logs', op: 'gone' })).drawer.operation, 'double', 'by the table it writes')
  const info = await show({ page: 'graph', target: 'double' }, { drawer: 'info' })
  assert.deepEqual([info.page, info.drawer.tab], ['graph', 'info'])
  assert.equal((await show({ page: 'errors' })).drawer.tab, 'errors')
  await refused(/no operation nope in this run, it has .*double/, { drawer: 'logs', op: 'nope' })
  await refused(/drawer is below the pipeline/, { page: 'history', drawer: 'logs' })
  await page.locator('#drawer').getByTitle('Close').click()
}

async function pages({ show, refused, page, old, now }) {
  await show({ page: 'graph' }, { run: 'latest' })
  const flow = await show({ page: 'graph', target: 'flow.tlane' })
  assert(['flow.tlane:seed', 'flow.tlane:made', 'flow.tlane:less'].every(name => flow.cards.includes(name)), flow.cards.join())
  const seen = await page.evaluate(() => {
    const view = document.querySelector('.viewport').getBoundingClientRect()
    return ['seed', 'made', 'less'].map(name => document.querySelector(`.card[data-card="t:flow.tlane:${name}"]`).getBoundingClientRect())
      .every(r => r.left >= view.left && r.right <= view.right && r.top >= view.top && r.bottom <= view.bottom)
  })
  assert(seen, 'every card of the file is in view')
  for (const target of ['flow.tlane:2', 'ops/flow.py']) await refused(/not source lines or non-\.tlane files/, { page: 'graph', target })
  await refused(/no cards in this run's graph/, { page: 'graph', target: 'ops/none.tlane' })

  const store = await show({ page: 'storage', target: 'made' })
  assert.equal(store.page, 'storage')
  assert(store.open_tables.length > 0)
  assert.match(await page.evaluate(() => /** @type {HTMLElement} */ (document.activeElement).innerText), /^made/)
  await refused(/there is no unused data/, { page: 'storage', target: 'Unused' })
  await refused(/no stored table nope, there are .*flow\.tlane:made/, { page: 'storage', target: 'nope' })
  const history = await show({ page: 'history', filter: now.run_id })
  assert.deepEqual([history.filter, history.rows.map(r => r.commit)], [now.run_id, [now.commit]])
  await show({ page: 'history', filter: '' })

  for (const name of ['apps', 'views']) assert.equal((await show({ page: name })).page, name)
  for (const view of ['board.html', 'views/board.html']) assert.equal((await show({ page: 'view', view })).text, 'my board')
  await refused(/no view nope\.html .*views\/board\.html/, { page: 'view', view: 'nope.html' })

  const traced = await show('less', { row: '1', trace: true })
  assert.equal(traced.open_row._pos, 1)
  assert.deepEqual([traced.loading, traced.lineage.map(step => step.table)], [false, ['flow.tlane:seed', 'flow.tlane:made', 'flow.tlane:less']])
  assert.equal(await page.locator('.peek .rec-step').count(), 3)
  assert(!('lineage' in await show('less', { row: '1' })), 'only when asked')
  await refused(/--row/, 'less', { trace: true })
  assert.equal((await show('gone', { run: old.commit })).run.commit, old.commit)
  await show({ page: 'graph' }, { run: 'latest' })
}

async function tables({ show, refused, page }) {
  for (const options of [{ row: '1', trace: true }, { sort: 'value' }, { desc: true }]) await refused(/double has no rows: omit --where/, 'double', options)
  await refused(/ops\/notes\.py has no rows: omit --where/, 'ops/notes.py', { where: 'false' })
  await refused(/name an app/, { page: 'app' })
  // A filter that failed leaves the table open to the next one.
  await refused(/nope/, 'less', { where: 'nope = 1' })
  assert.equal((await show('less', { where: 'value > 1' })).filter, 'value > 1')
  await show({ page: 'history', filter: 'nothing' })
  assert.equal((await show({ page: 'history' })).filter, null)

  // A row opened from one query is not one of the next.
  await show({ page: 'sql', sql: 'SELECT _id, _pos, value FROM "flow.tlane:less"' })
  await page.locator('.dgrid:visible .tr[data-i="0"] .td[data-j="2"]').dblclick()
  await page.locator('.peek').waitFor()
  const next = await show({ page: 'sql', sql: 'SELECT 7 AS seven' })
  assert.deepEqual([next.open_row, await page.locator('.peek').isVisible()], [null, false])

  // What never ends is no success. The page's clock goes past its patience at once.
  const asked = Promise.withResolvers(), over = Promise.withResolvers(), rest = route => route.fallback()
  const held = async route => {
    if (!route.request().postData()?.includes('AS held')) return rest(route)
    asked.resolve()
    await over.promise
    await rest(route).catch(() => {})   // the page may have left the query
  }
  await page.route('**/v1/**', held)
  const slow = refused(/still loading/, { page: 'sql', sql: 'SELECT 1 AS held' })
  await asked.promise
  await page.evaluate(() => { const now = Date.now; Object.assign(window, { realNow: now }); Date.now = () => now() + 60000 })
  await slow
  await page.evaluate(() => { Date.now = /** @type {any} */ (window).realNow })
  over.resolve()
  await page.unroute('**/v1/**', held)
}

/** The checkout is as `side` has it, which only main differs from. */
async function branches({ show, refused, orchard }) {
  const file = join(orchard, 'flow.tlane'), text = readFileSync(file, 'utf8')
  writeFileSync(file, HEAD + 'let made = double(seed.value)\nlet aside = half(seed.value)\n')
  assert.equal((await show({ page: 'graph', branch: 'main' }, { run: 'local' })).run.commit, 'local')
  await refused(/no local changes/, { page: 'graph', branch: 'side' }, { run: 'local' })
  writeFileSync(file, text)
  await show({ page: 'graph', branch: 'main' }, { run: 'latest' })
}

/** An active run is one of those that the start of an ID can mean. */
async function active({ show, refused, project, orchard, tl, start, now }) {
  const gate = join(orchard, '../hold')
  writeFileSync(join(orchard, 'ops/hold.py'), `import os, time\ndef hold(x: int) -> int:\n    while not os.path.exists(${JSON.stringify(gate)}): time.sleep(0.05)\n    return x\n`)
  writeFileSync(join(orchard, 'hold.tlane'), 'from "ops/hold.py" import hold\nlet seed = [1]\nlet kept = hold(seed.value)\n')
  tl(orchard, 'check', '--update-lock')
  const child = start('run', 'hold.tlane'), ended = once(child, 'exit')
  try {
    let id
    for (const end = Date.now() + 20000; !id; await new Promise(done => setTimeout(done, 50))) {
      const { info } = await project.runs.latest()
      if (info.progress.state === 'Running') id = info.progress.run
      assert(Date.now() < end, 'the run starts')
    }
    await refused(/matches several runs/, { page: 'graph' }, { run: id.slice(0, 6) })
    for (const run of [id, id.slice(0, 16)]) assert.equal((await show({ page: 'graph' }, { run })).run.active, id)
    assert.equal((await show({ page: 'graph' }, { run: now.run_id })).run.commit, now.commit)
  } finally { writeFileSync(gate, 'go'); await ended }
  await show({ page: 'graph' }, { run: 'latest' })
}
