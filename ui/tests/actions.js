// Which operations Keep and Try take, and how the page starts runs: the Run
// capsule, its launcher, the Explorer, a card and the shortcut, each through
// the target's Run Plan.
// Run: node ui/tests/actions.js
import { chromium } from 'playwright-core'
import { execFileSync, spawn } from 'node:child_process'
import { appendFileSync, mkdtempSync, writeFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { createInterface } from 'node:readline'
import { locateChromium, until } from './workbench.js'
import assert from 'node:assert/strict'
import { actionBlocker } from '../editor.js'

const op = { kind: 'Compute', shape: 'Map1To1', tables: ['main.tlane:x'], keep: 'ops.py:f' }
for (const shape of ['Once', 'Source', 'Map1To1', 'Expand1ToN', 'ManyToMany']) {
  assert.equal(actionBlocker({ ...op, shape }, 'keep', false), null)
}
for (const change of [{ kind: 'Sql' }, { kind: 'Loop' }, { kind: 'Union' }, { kind: 'Input' },
  { shape: 'Reduce' }, { shape: undefined }, { keep: null }]) {
  const node = { ...op, ...change }
  assert.ok(actionBlocker(node, 'keep', false))
  assert.equal(actionBlocker(node, 'slice', false), null)
}
for (const action of ['keep', 'slice']) {
  assert.ok(actionBlocker(op, action, true))
  assert.ok(actionBlocker({ ...op, tables: [] }, action, false))
}

const binary = resolve(process.env.TL_BIN || 'target/debug/tl')
const root = mkdtempSync(join(tmpdir(), 'tl-actions-')), cwd = join(root, 'orchard')
const env = { ...process.env, HOME: root, XDG_CONFIG_HOME: join(root, '.config') }
for (const name of ['TL_STORE', 'TL_BRANCH', 'TL_AUTH_TOKEN', 'TL_SERVER']) delete env[name]
let browser, session
try {
  execFileSync('git', ['init', '-q', cwd], { env })
  execFileSync(binary, ['init'], { cwd, env })
  writeFileSync(join(cwd, 'pipeline.tlane'), 'let nums = [1, 2]\nlet more = [1]\n')
  writeFileSync(join(cwd, 'extra.tlane'), 'let five = [5]\n')
  writeFileSync(join(cwd, 'kinds.tlane'), 'type Kind { name: str }\n')
  appendFileSync(join(cwd, 'tl.toml'), '\n[run.daily]\ntargets = ["pipeline.tlane:nums"]\n')
  execFileSync(binary, ['check', '--codegen'], { cwd, env })
  session = spawn(binary, ['ui', '--port', '0', '--json'], { cwd, env, stdio: ['ignore', 'pipe', 'inherit'] })
  const answer = await createInterface({ input: session.stdout })[Symbol.asyncIterator]().next()
  assert(!answer.done, 'No Workbench URL')
  const { origin } = new URL(JSON.parse(answer.value).url)
  browser = await chromium.launch({ executablePath: locateChromium(env), headless: true, args: ['--disable-dev-shm-usage'] })
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } }), errors = []
  page.setDefaultTimeout(10000)
  page.on('pageerror', e => errors.push(e.message))

  // Run is what the shown page stands for. It opens the Run Plan, also for the first run, and that starts it.
  const play = page.locator('.run-play'), pick = page.locator('.run-pick'), pop = page.locator('.run-pop')
  const store = (fn, arg) => page.evaluate(`(async () => (${fn})(await import('/workbench/lib/store.js'), ${JSON.stringify(arg ?? null)}))()`)
  const names = name => pick.locator('.run-name').filter({ hasText: new RegExp(`^${name}$`) }).waitFor()
  const option = target => pop.locator(`[role=option][data-target="${target}"]`), lit = () => pop.locator('[role=option].on').getAttribute('data-target')
  const headOf = () => store(({ state }) => state.data?.head)
  const press = page.locator('.plan-go'), notice = page.locator('.plan-notice'), planOf = () => store(({ state }) => [state.view, state.changes?.target ?? null, state.changes?.mode ?? 'run'])
  const segment = name => pop.locator('.run-seg').getByRole('button', { name, exact: true })
  /** Do `start` and wait for the run it starts to end, which `moves` the head unless it runs elsewhere or repeats the last one. */
  const ran = async (start, moves = true) => {
    await page.evaluate(() => document.getElementById('toasts').replaceChildren())
    const before = await headOf(), asked = page.waitForRequest(r => r.url().endsWith('/Run'))
    await start()
    const request = JSON.parse((await asked).postData())
    await page.locator('.toast').first().waitFor()
    assert.match(await page.locator('.toast').first().innerText(), /^Running /)
    await until(page, async ([before, moves]) => {
      const { state } = await import('/workbench/lib/store.js')
      return state.conn.status === 'ready' && state.data?.mode === 'history' && document.querySelector('.run-progress').hidden && (!moves || state.data.head !== before)
    }, [before, moves])
    return request
  }
  /** Do `open`, which shows a Run Plan and starts nothing, then press its Run. */
  const planned = async (open, moves) => {
    let asked = 0; const count = r => { if (r.url().endsWith('/Run')) asked++ }
    page.on('request', count)
    await open()
    await page.locator('.plan-go:enabled').waitFor()
    page.off('request', count)
    assert.deepEqual([asked, (await planOf())[0]], [0, 'compare'], 'nothing runs before its plan was seen')
    const request = await ran(() => press.click(), moves)
    assert.match(request.expected_plan_hash, /^[0-9a-f]{64}$/, 'exactly the shown plan runs')
    return request
  }
  await page.goto(origin + '/')
  await names('daily')   // a preset of tl.toml comes before the files
  await store(({ go }) => go.source('extra.tlane'))
  await names('extra.tlane')
  await pick.click()
  assert.equal(await segment('Try').isDisabled(), true, 'nothing is stored to try from')
  await page.keyboard.press('Escape')
  const firstRun = await planned(() => play.click())
  assert.deepEqual([firstRun.plan.selection.target, firstRun.message], [{ File: { path: 'extra.tlane', names: [] } }, 'run extra.tlane'])
  await page.locator('.plan-status').getByText('Done').waitFor()
  await page.locator('.plan-same').getByText('1 operation is cached - nothing will recompute').waitFor(); assert.deepEqual([await page.locator('.chg-sum .pill').allInnerTexts(), await page.locator('.plan-fold').innerText(), await page.locator('.plan-what > .faint').count()], [['1 cached'], 'Cached\n(1)', 0], 'said once each')
  // What is reused is folded away, and opens with the keyboard.
  assert.equal(await page.locator('.chg-table').count(), 0)
  await page.locator('.plan-fold').press('Enter')
  assert.equal(await page.locator('.plan-cached .chg-table tbody tr').count(), 1)
  await page.locator('.plan-cached tbody tr').click()
  await page.locator('.chg-aside').getByText('its stored result is reused').waitFor()
  await page.locator('.plan-status').getByText('Pipeline').click()
  assert.deepEqual(await store(({ state }) => [state.view, state.tab]), ['run', 'src:extra.tlane'])
  await store(({ go }) => go.data('pipeline.tlane:nums'))
  await names('nums')
  await store(({ go }) => go.lineage({})); await names('daily')
  const preset = await planned(() => play.click())
  assert.deepEqual(preset.plan.selection.target, { Preset: 'daily' })

  // Another target is planned in place. Its tables wait behind one heading until they are asked for.
  const target = name => page.locator(`.plan-target[data-target="${name}"]`), targets = () => page.locator('.plan-target').evaluateAll(all => all.map(e => e.dataset.target))
  assert.deepEqual(await targets(), ['daily', 'pipeline.tlane', 'extra.tlane'])
  await page.locator('[name=plan-filter]').fill('more')
  assert.deepEqual(await targets(), ['pipeline.tlane:more'])
  await page.keyboard.press('Enter')
  await page.locator('.chg-pane h3').getByText('Will compute').waitFor()
  assert.deepEqual(await page.locator('.chg-sum .pill').allInnerTexts(), ['1 recompute'])
  assert.deepEqual(await planOf(), ['compare', 'pipeline.tlane:more', 'run'])
  assert.equal(await target('pipeline.tlane:more').getAttribute('aria-current'), 'true')
  assert.match(await page.evaluate(() => location.hash), /ct=pipeline\.tlane%3Amore/)
  await page.reload(); await page.locator('.plan-go:enabled').waitFor()
  assert.deepEqual(await planOf(), ['compare', 'pipeline.tlane:more', 'run'], 'the link keeps the plan')
  // In the graph what the target does not need steps back; a try of a file says why it cannot be.
  await page.getByLabel('Show as graph').click()
  await page.locator('.chg-graph .card').first().waitFor()
  assert.deepEqual(await page.locator('.chg-graph .card:not(.same)').evaluateAll(all => all.map(e => e.querySelector('.name').textContent)), ['more'])
  await target('pipeline.tlane').click()
  await page.locator('.plan-run .run-seg').getByText('Try').click()
  assert.deepEqual([await planOf(), await press.isDisabled()], [['compare', 'pipeline.tlane', 'try'], true])
  await notice.getByText('Tables only').waitFor()
  await target('daily').click(); await page.getByLabel('Show as list').click()
  await store(({ go }) => go.lineage({})); await page.evaluate(() => sessionStorage.clear()); await names('daily')

  // The launcher lists presets, files and tables. It closes on Escape, which returns the focus, on a second press and on one elsewhere.
  await pick.click()
  assert.deepEqual([await pick.getAttribute('aria-expanded'), await pick.getAttribute('aria-haspopup')], ['true', 'dialog'])
  assert.equal(await page.locator('#tabsbar select, .run-pop select').count(), 0)
  assert.deepEqual(await pop.locator('[role=group][aria-label]:has([role=option])').evaluateAll(all => all.map(g => [g.getAttribute('aria-label'), [...g.querySelectorAll('[role=option]')].map(o => o.dataset.target)])),
    [['Presets', ['daily']], ['Files', ['pipeline.tlane', 'extra.tlane']], ['Tables', ['pipeline.tlane:nums', 'pipeline.tlane:more', 'extra.tlane:five']]])
  assert.match(await option('pipeline.tlane').innerText(), /2 tables/)
  assert.match(await option('pipeline.tlane:nums').innerText(), /pipeline\.tlane\s+2 rows/)
  await page.keyboard.press('Escape')
  assert.equal(await pop.count(), 0)
  assert.equal(await page.evaluate(() => document.activeElement.className), 'run-pick')
  await pick.click(); await pick.click()
  assert.equal(await pop.count(), 0, 'a second press closes the launcher')
  await pick.click(); await page.mouse.click(700, 850)
  assert.equal(await pop.count(), 0)
  // One thing is open at a time, whichever opens first.
  await pick.click()
  await page.keyboard.press('Control+k')
  assert.deepEqual([await pop.count(), await page.locator('.palette-wrap').count()], [0, 1])
  await page.keyboard.press('Escape')
  await page.locator('#switch-run').click(); await page.locator('.run-switch').waitFor()
  await page.evaluate(async () => (await import('/workbench/shell/runpop.js')).openRunPop())
  assert.deepEqual([await pop.count(), await page.locator('.run-switch').count()], [1, 0])

  await page.keyboard.press('Escape')
  // The launcher drops from the capsule's right edge. From another page it comes with Pipeline, where the capsule is.
  await store(({ set }) => set({ view: 'history' }))
  await page.keyboard.press('Control+k'); await page.keyboard.type('Run options'); await page.keyboard.press('Enter')
  await pop.waitFor()
  assert.equal(await store(({ state }) => state.view), 'run')
  const [box, cap] = await Promise.all([pop.boundingBox(), page.locator('.run-cap').boundingBox()])
  assert.deepEqual([Math.round(box.x + box.width), box.y >= cap.y + cap.height], [Math.round(cap.x + cap.width), true])

  // The keys stay in the filter. Try skips what it cannot run, and a press there does nothing.
  await page.keyboard.type('pipe')
  assert.equal(await lit(), 'pipeline.tlane')
  await page.keyboard.press('ArrowDown')
  assert.equal(await lit(), 'pipeline.tlane:nums')
  await page.keyboard.press('ArrowUp')
  await segment('Try').click()
  assert.deepEqual([await option('pipeline.tlane').getAttribute('aria-disabled'), await lit()], ['true', 'pipeline.tlane:nums'])
  assert.match(await option('pipeline.tlane').innerText(), /Tables only/)
  await option('pipeline.tlane').click({ force: true })
  assert.equal(await pop.count(), 1)
  await page.keyboard.press('ArrowDown'); await page.keyboard.press('ArrowDown')
  assert.equal(await lit(), 'pipeline.tlane:nums', 'the arrows go round the tables')
  await page.keyboard.press('Enter')
  await page.locator('.plan-go:enabled').waitFor()
  assert.deepEqual(await planOf(), ['compare', 'pipeline.tlane:nums', 'try'])
  await notice.getByText('try/main').waitFor()
  const first = page.locator('.plan-run [name=rows]')
  await first.fill('')
  await press.click()
  assert.equal(await page.locator('.toast.error').count(), 0, 'a try needs its number of rows')
  await first.fill('1')
  // The planner tries only what an operation computes, and what it says is shown.
  const tried = page.waitForRequest(r => r.url().endsWith('/Run'))
  await page.keyboard.press('Enter')
  const { plan, trial, expected_plan_hash } = JSON.parse((await tried).postData())
  assert.deepEqual([plan.selection.target, trial, expected_plan_hash], [{ File: { path: 'pipeline.tlane', names: ['nums'] } }, { rows: 1 }, null], 'a try has a plan of its own')
  await page.locator('.toast.error').waitFor()

  // A row is what Run stands for until something else is shown.
  await store(({ go }) => go.lineage()); await pick.click()
  const picked = await planned(() => option('pipeline.tlane:more').click())
  assert.deepEqual(picked.plan.selection.target, { File: { path: 'pipeline.tlane', names: ['more'] } })
  await store(({ go }) => go.lineage({}))
  await names('more')
  await page.locator('.graph .card:visible').filter({ hasText: 'five' }).click()
  await names('five')
  await store(({ go }) => go.tab('apps'))
  await names('more')   // the project's last pick, where nothing runnable is shown

  // A card's menu selects the card and runs it, and so does its own button. The Explorer has the same for files and tables.
  await store(({ go }) => go.lineage())
  const card = page.locator('.graph .card:visible').filter({ hasText: 'nums' }), items = page.locator('.menu').getByRole('menuitem'), labels = () => items.locator('.grow').allInnerTexts()
  await card.click({ button: 'right' })
  assert.deepEqual(await labels(), ['Open Rows', 'Open in .tlane', 'Plan & Run nums', 'Run nums now', 'Try 50 rows', 'Watch'])
  await names('nums')
  const own = await ran(() => items.nth(3).click(), false)
  assert.deepEqual([own.plan.selection.target, own.plan.source], [{ File: { path: 'pipeline.tlane', names: ['nums'] } }, undefined])
  assert.equal(await store(({ state }) => state.view), 'run', '"now" runs without the plan')
  for (const [label, mode] of [['Plan & Run nums', 'run'], ['Try 50 rows', 'try'], ['Watch', 'watch']]) {
    await card.click({ button: 'right' })
    await items.getByText(label, { exact: true }).click()
    assert.deepEqual(await planOf(), ['compare', 'pipeline.tlane:nums', mode])
    await store(({ go }) => go.lineage())
  }
  await page.mouse.move(700, 850)
  assert.equal(await card.locator('.card-run').evaluate(e => getComputedStyle(e).opacity), '0')
  await card.hover()
  assert.equal(await card.locator('.card-run').evaluate(e => getComputedStyle(e).opacity), '1')
  assert.deepEqual((await planned(() => card.locator('.card-run').click(), false)).plan.selection.target, { File: { path: 'pipeline.tlane', names: ['nums'] } })
  await store(({ go }) => go.lineage())
  const file = page.locator('.tree .group[title="extra.tlane"]')
  await file.hover()
  assert.deepEqual((await planned(() => file.locator('.tree-run').click(), false)).plan.selection.target, { File: { path: 'extra.tlane', names: [] } })
  assert.equal(await store(({ state }) => state.tab), 'lineage', 'the button does not open the file')
  await store(({ go }) => go.lineage())
  await file.click({ button: 'right' })
  assert.deepEqual(await labels(), ['Open in .tlane', 'Show in Lineage', 'Plan & Run extra.tlane', 'Run extra.tlane now', 'Watch'])
  await page.keyboard.press('Escape'); await file.locator('.twisty').click()
  const row = page.locator('.tree .item').filter({ hasText: 'five' })
  await row.click({ button: 'right' })
  assert.deepEqual(await labels(), ['Open Rows', 'Open in .tlane', 'Show in Lineage', 'Plan & Run five', 'Run five now', 'Try 50 rows', 'Watch'])
  await page.keyboard.press('Escape')

  // History opens the same launcher, and its button stays the same element when the target changes.
  await store(({ set }) => set({ view: 'history' }))
  const once = page.locator('.run-controls').getByRole('button', { name: 'Run', exact: true })
  const held = await once.elementHandle()
  await once.click(); assert.equal(await pop.count(), 1)
  await page.evaluate(async () => (await import('/workbench/shell/runtarget.js')).pickTarget('extra.tlane'))
  assert.equal(await held.evaluate(e => e.isConnected && e.getAttribute('aria-expanded')), 'true')
  await page.keyboard.press('Escape')
  assert.equal(await held.evaluate(e => e === document.activeElement), true)
  await store(({ go }) => go.lineage())

  // An earlier version runs into a new branch, and nothing there tries or watches.
  const [older] = await page.evaluate(async () => (await (await import('/workbench/host.js')).db().log({ limit: 20 })).map(c => c.commit).slice(-1))
  await page.evaluate(async older => (await import('/workbench/host.js')).show(older), older)
  await until(page, async older => { const { data, conn } = (await import('/workbench/lib/store.js')).state; return conn.status === 'ready' && data?.commit === older }, older)
  await play.click()
  await page.locator('.plan-go:enabled').waitFor()
  let sent = 0; page.on('request', r => { if (r.url().endsWith('/Run')) sent++ })
  const into = page.locator('.plan-run [name=branch]')
  assert.equal(await into.inputValue(), `main-${older.slice(0, 8)}`)
  assert.equal(await page.locator('.plan-run .run-seg').isVisible(), false)
  // The hash of a plan names its branch too: another name is planned for, and only a press of Run then starts exactly that plan.
  const plans = []; await page.route('**/Plan', async route => {
    const response = await route.fetch(), body = await response.text()
    plans.push([JSON.parse(route.request().postData()).branch, body.match(/"plan_hash":"(\w+)"/)?.[1]])
    await route.fulfill({ response, body }).catch(() => {})   // the page may be past it
  })
  for (const name of [' ', 'main']) {
    await into.fill(name)
    await page.keyboard.press('Enter')
    assert.deepEqual([sent, plans, await press.isDisabled()], [0, [], true], `"${name}" is no new branch`)
  }
  for (const [name, leave] of [['typed', () => {}], ['left', () => into.blur()], ['aside', () => page.keyboard.press('Enter')]]) {
    await into.fill(name)
    assert.equal(await press.isDisabled(), true, 'the shown plan is for another branch')
    await leave()
    await page.locator('.plan-go:enabled').waitFor()
    assert.deepEqual([plans.at(-1)[0], sent], [name, 0])
  }
  await notice.getByText('aside').waitFor()
  // A press is for what is shown: another target meanwhile, and nothing starts.
  let list; const listed = new Promise(done => { list = done }), branches = page.waitForRequest('**/Branches')
  await page.route('**/Branches', async route => { await listed; await route.continue() })
  await press.click(); await branches; await target('pipeline.tlane').click(); list()
  await page.locator('.toast.error').getByText('Not started').waitFor(); await page.unroute('**/Branches')
  await target('extra.tlane').click(); await page.locator('.plan-go:enabled').waitFor(); assert.equal(sent, 0)
  const kept = await headOf(), [, hash] = plans.at(-1), aside = await ran(() => press.click(), false)
  assert.deepEqual([aside.plan.source, aside.plan.branch, aside.expected_plan_hash], [{ Recorded: older }, 'aside', hash]); await page.unroute('**/Plan')
  assert.equal(await headOf(), kept, 'the branch keeps its head')
  const again = await page.evaluate(async ([commit, to]) => (await import('/workbench/launch.js')).startRun({ target: 'extra.tlane', commit, to }).catch(e => e.message), [older, 'aside'])
  assert.equal(again, 'Branch aside already exists. Pick a new branch name')

  // The shortcut plans what Run says and there runs it, but not where no Run is shown, nor from under a dialog, a menu or a field.
  await store(({ set }) => set({ view: 'storage' }))
  sent = 0
  await page.evaluate(async () => (await import('/workbench/shell/dialog.js')).dialog('Open', 'body'))
  await page.keyboard.press('Control+Shift+Enter'); await page.keyboard.press('Escape'); await store(({ go }) => go.lineage())
  await page.locator('.side-filter input').press('Control+Shift+Enter')
  await card.click({ button: 'right' }); await page.keyboard.press('Control+Shift+Enter'); await page.keyboard.press('Escape')
  await store(({ set }) => set({ view: 'storage' })); await page.keyboard.press('Control+Shift+Enter')
  await page.waitForTimeout(200)
  assert.equal(sent, 0)
  await store(({ go }) => go.lineage())
  await planned(() => page.keyboard.press('Control+Shift+Enter'), false)
  await page.locator('.plan-go:enabled').waitFor()
  await page.locator('[name=plan-filter]').press('Control+Shift+Enter'); await page.waitForTimeout(100)
  assert.equal(sent, 1, 'a field keeps the shortcut')
  await ran(() => page.locator('.plan-target[aria-current]').press('Control+Shift+Enter'), false)
  assert.equal(sent, 2, 'the second press runs')
  await store(({ go }) => go.lineage())

  // Wherever the bars get narrow, each of their controls stays whole and on top, whatever Run has to say.
  await store(({ state, set }) => set({ local: { fingerprint: 'f', head: state.data.head }, continuous: { [`${state.data.project}\0main`]: { project: state.data.project, branch: 'main', run_id: 'w', target: 'pipeline.tlane:nums', debounce_ms: 500, started_at: 0 } } }))
  for (const failed of [false, true]) for (const width of [1440, 1280, 1024, 960, 720, 390]) {
    await store(({ set }, failed) => set({ run: failed ? { branch: 'main', progress: { run: 'r0', state: { Failed: {} } } } : null }), failed)
    await page.setViewportSize({ width, height: 900 })
    assert.deepEqual(await page.evaluate(() => [...document.querySelectorAll('.run-dock > *, .run-dock button' + (innerWidth < 720 ? '' : ', #top button'))].filter(e => {
      const r = e.getBoundingClientRect(), hits = [r.x + 3, r.right - 3].map(x => document.elementFromPoint(x, r.y + r.height / 2))
      return r.width && !(/** @type {any} */ (e).disabled) && (r.left < 0 || r.right > innerWidth || hits.some(hit => !hit || !e.contains(hit) && !hit.contains(e)))
    }).map(e => e.title || e.className)), [], `at ${width}px`)
    // The target is its icon alone where the tabs have less than 680 px, as beside the Explorer in a window of 960.
    assert.equal(await pick.locator('.run-name').isVisible(), await page.locator('#tabsbar').evaluate(e => e.clientWidth > 680))
    if (width === 960) assert.equal(await pick.locator('.run-name').isVisible(), false)
    assert.ok(await play.isVisible())
  }
  await store(({ set }) => set({ local: null, continuous: {}, run: null }))
  await page.setViewportSize({ width: 1440, height: 900 })

  // Run becomes the run's progress and Stop in place, and the keyboard stays there through each new answer.
  const running = { branch: 'main', progress: { run: 'r1', state: 'Running', completed_rows: 1200 } }
  await play.focus()
  await page.evaluate(run => import('/workbench/lib/store.js').then(({ set }) => set({ run })), running)
  assert.equal(await page.locator('.run-progress').innerText(), 'Running (1,200 rows)')
  assert.deepEqual([await pick.isVisible(), await page.evaluate(() => document.activeElement.className)], [false, 'run-progress'])
  await page.locator('.run-cap .run-stop').focus()
  await page.evaluate(run => import('/workbench/lib/store.js').then(({ set }) => set({ run: { ...run, live: { completed_stages: 4, pending_stages: 8 } } })), running)
  assert.equal(await page.locator('.run-progress').innerText(), 'Running (4/12)')
  assert.equal(await page.evaluate(() => document.activeElement.className), 'run-stop')
  await page.locator('.run-progress').click()
  assert.deepEqual(await store(({ state }) => [state.view, Boolean(state.changes?.target)]), ['compare', true], 'the progress leads to the live Run Plan')
  await page.locator('.plan-strip.live').getByText('4/12 stages').waitFor()
  await page.evaluate(run => import('/workbench/lib/store.js').then(({ set }) => set({ view: 'run', changes: null, run: { ...run, progress: { ...run.progress, state: { Failed: {} } } } })), running)
  assert.equal((await page.locator('.run-ended').innerText()).replace(/\s+/g, ' '), 'Failed Retry Errors')
  await page.locator('.run-ended').getByText('Errors').click()
  assert.equal(await store(({ state }) => state.layout.drawer), 'errors')
  // A table's hover card runs, tries and keeps old results, each with its icon.
  const offered = () => page.evaluate(async () => {
    const { runActions } = await import('/workbench/views/code/actions.js')
    const op = { keep: 'ops.py:f', plan: { reasons: ['OpCodeChanged'] } }
    return runActions({ key: 'pipeline.tlane:nums' }, op).map(b => [b.textContent, b.querySelectorAll('svg.i').length])
  })
  const head = await page.evaluate(async () => { const { show } = await import('/workbench/host.js'); show(null); return (await import('/workbench/lib/store.js')).state.data.head })
  await until(page, async head => { const { data, conn } = (await import('/workbench/lib/store.js')).state; return conn.status === 'ready' && data?.commit === head }, head)
  // While another branch or version loads, nothing starts from what is still shown.
  assert.deepEqual(await page.evaluate(async () => {
    const { state, set } = await import('/workbench/lib/store.js'), { canRun } = await import('/workbench/shell/runactions.js'), { startRun } = await import('/workbench/launch.js')
    const { data, branch, commit } = state, seen = [canRun()]
    for (const other of [{ data: { ...data, branch: 'dev' } }, { data: { ...data, commit: 'old' } }]) {
      set(other)
      seen.push(canRun(), await startRun({ target: 'extra.tlane' }).catch(e => e.message))
    }
    set({ data, branch, commit })
    return seen
  }), [true, false, 'main is still loading. Try again in a moment', false, 'main is still loading. Try again in a moment'])
  // Many rows share one look at the program.
  assert.equal(await page.evaluate(async () => (await import('/workbench/shell/runpop.js')).targetIcon('a.tlane:b', null, new Map([['a.tlane:b', 'sql']])) instanceof Element), true)
  assert.deepEqual(await offered(), [['Run', 1], ['Try', 1], ['Keep old results', 1]])

  // A token that may not run sees no way to.
  await store(({ state, set }) => set({ data: { ...state.data, can_run: false } }))
  await page.locator('.run-cap').waitFor({ state: 'hidden' })
  assert.equal(await page.locator('.tree-run, .card-run').count(), 0)
  assert.deepEqual(await offered(), [])
  await card.click({ button: 'right' })
  assert.deepEqual(await labels(), ['Open Rows', 'Open in .tlane'])
  await page.keyboard.press('Escape')
  await page.keyboard.press('Control+Shift+Enter')
  await page.evaluate(async () => { const { runHead, watch, tryRows } = await import('/workbench/shell/runactions.js'); await Promise.all([runHead('extra.tlane'), watch('extra.tlane'), tryRows('extra.tlane:five', 1)]) })
  assert.equal(sent, 2)
  // Neither do Storage and Fleet offer one, nor does a call that comes anyway reach the server.
  assert.deepEqual(await page.evaluate(async () => {
    const { state, set } = await import('/workbench/lib/store.js'), { evictedPanel } = await import('/workbench/views/storage/evicted.js')
    const { tablesView } = await import('/workbench/views/storage/tables.js'), { activeRun } = await import('/workbench/views/fleet/summary.js'), launch = await import('/workbench/launch.js')
    const gone = { key: 'k', name: 'extra.tlane:five', columns: [], evicted: true, in_code: true, versions: [{ rows: 1, seen_at: 0, keep: [] }], bytes: 0 }
    const offers = () => [evictedPanel('extra.tlane:five', {}).textContent.includes('Rebuild'), Boolean(tablesView({ answer: { tables: [gone], stored: 1 }, open: new Set() }).querySelector('[aria-label^=Rebuild]')), Boolean(activeRun({}).querySelector('#cancel-run'))]
    set({ run: { branch: 'main', progress: { run: 'r3', state: 'Running', completed_rows: 0 } } })
    const none = offers(), refused = await Promise.all([launch.startRun({ target: 'extra.tlane' }), launch.retryRun('r3'), launch.cancelRun('r3'), launch.startContinuousRun({ target: 'extra.tlane' })].map(p => p.then(() => 'sent', () => 'refused')))
    set({ data: { ...state.data, can_run: true } })
    return [none, refused, offers()]
  }), [[false, false, false], Array(4).fill('refused'), [true, true, true]])

  assert.deepEqual(errors, [])
  console.log('Workbench run actions passed')
} finally {
  await browser?.close()
  session?.kill()
  rmSync(root, { recursive: true, force: true })
}
