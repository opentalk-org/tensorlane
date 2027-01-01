// What happens while a page is open: following a table, running continuously
// and stopping that, copying the schema, moving branches, and starting runs
// from a table's card.
// Run: node ui/tests/live.js
import { chromium } from 'playwright-core'
import { execFileSync, spawn } from 'node:child_process'
import { strict as assert } from 'node:assert'
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { createInterface } from 'node:readline'
import { connect } from '../../sdks/js/index.js'
import { locateChromium, openTable, until } from './workbench.js'

const binary = resolve(process.env.TL_BIN || 'target/debug/tl')
const root = mkdtempSync(join(tmpdir(), 'tl-live-')), cwd = join(root, 'orchard')
const env = { ...process.env, HOME: root, XDG_CONFIG_HOME: join(root, '.config') }
for (const name of ['TL_STORE', 'TL_BRANCH', 'TL_AUTH_TOKEN', 'TL_SERVER']) delete env[name]
const tl = (...args) => execFileSync(binary, args, { cwd, env, encoding: 'utf8', timeout: 30000 })
let browser, session

try {
  execFileSync('git', ['init', '-q', cwd], { env })
  tl('init')
  writeFileSync(join(cwd, 'pipeline.tlane'), 'external notes: { key id: int, text: str }\nlet loud = sql`SELECT id, upper(text) AS text FROM ${notes}`\n')
  writeFileSync(join(cwd, 'numbers.tlane'), 'from "ops.py" import plus\nlet given = [1, 2, 3]\nlet sums = plus(given.value)\n')
  const adding = n => writeFileSync(join(cwd, 'ops.py'), `from collections.abc import Iterator\ndef plus(x: int) -> Iterator[int]:\n    yield x + ${n}\n`)
  adding(1)
  tl('check', '--update-lock')
  session = spawn(binary, ['ui', '--port', '0', '--json'], { cwd, env, stdio: ['ignore', 'pipe', 'inherit'] })
  const line = await createInterface({ input: session.stdout })[Symbol.asyncIterator]().next()
  const { url } = JSON.parse(line.value)
  const { project } = await (await fetch(url + 'mode.json')).json()
  const db = connect(url + project, { branch: 'main' }), notes = db.table('pipeline.tlane:notes')
  await notes.append({ id: 1, text: 'one' })
  await (await db.run('pipeline.tlane:loud')).wait()

  browser = await chromium.launch({ executablePath: locateChromium(env), headless: true, args: ['--disable-dev-shm-usage'] })
  const context = await browser.newContext({ viewport: { width: 1300, height: 900 }, permissions: ['clipboard-read', 'clipboard-write'] })
  const page = await context.newPage(), errors = []
  page.setDefaultTimeout(15000)
  page.on('pageerror', e => errors.push(e.message))
  await page.goto(url)

  // Bytes show as what they are. A small file is read from its row and a stored one by its address.
  assert.deepEqual(await page.evaluate(async () => {
    const { mimeOf, shown } = await import('/workbench/inspect.js'), { FileRef } = await import('/workbench/sdk/index.js')
    const bytes = hex => Uint8Array.from(hex.match(/../g), pair => parseInt(pair, 16)), png = bytes('89504e470d0a1a0a00')
    const { small, raw, big, list: [stored] } = shown({ small: png, raw: bytes('00ff'), big: 9007199254740993n,
      list: [new FileRef(bytes('ab'.repeat(44) + '7011010000000000'))] })
    return [...['ffd8ffe0', '524946460000000057415645', '0000001866747970', '00ff'].map(hex => mimeOf(bytes(hex))),
      small.mime, small.length, small.file.length, raw, big, stored.mime, stored.length]
  }), ['image/jpeg', 'audio/wav', 'video/mp4', null, 'image/png', 9, 9, '00ff', '9007199254740993', null, 70000])

  // Every commit made while following arrives, not only the first.
  await openTable(page, 'pipeline.tlane:notes')
  await page.getByRole('button', { name: 'Follow live' }).click()
  await page.getByRole('button', { name: /^Following/ }).waitFor()
  await page.waitForTimeout(500)
  for (const [id, text] of [[2, 'two'], [3, 'three']]) {
    await notes.append({ id, text })
    await page.getByRole('button', { name: `Following (+${id - 1})` }).waitFor()
    await page.locator('.dgrid').getByText(text, { exact: true }).waitFor()
  }
  await page.getByRole('button', { name: /^Following/ }).click()
  await page.getByRole('button', { name: 'Follow live' }).waitFor()

  await page.locator('.grid-host:visible, .exp-wrap').first().getByTitle('Export').click()
  await page.getByText('Copy project schema (JSON)').click()
  await until(page, async () => (await navigator.clipboard.readText()).startsWith('{'))
  const schema = JSON.parse(await page.evaluate(() => navigator.clipboard.readText()))
  assert.deepEqual(schema.tables.map(t => t.target).sort(), ['numbers.tlane:given', 'numbers.tlane:sums', 'pipeline.tlane:loud', 'pipeline.tlane:notes'])

  // A run is followed from its plan to its results, and the drawer never shows an earlier run's records for it.
  const store = (change, arg) => page.evaluate(`import('/workbench/lib/store.js').then(s => (${change})(s, ${JSON.stringify(arg ?? null)}))`)
  const slowly = body => writeFileSync(join(cwd, 'slow.py'), `import time\ndef slow(n: int) -> int:\n    ${body}\n`)
  const strip = page.locator('.plan-strip.live'), body = page.locator('#drawer .drawer-body')
  const tab = name => page.locator('#drawer .dtab').filter({ hasText: name }).click()
  const start = async () => {
    await page.evaluate(async () => (await import('/workbench/views/changes/plan.js')).openRunPlan('slow.tlane:waits'))
    await page.locator('.plan-go:enabled').click()
    await strip.getByText('Running', { exact: true }).waitFor()
  }
  slowly('print("earlier"); return n')
  writeFileSync(join(cwd, 'slow.tlane'), 'from "slow.py" import slow\nlet two = [1, 2]\nlet waits = slow(two.value)\n')
  tl('check', '--update-lock')
  tl('run', 'slow.tlane:waits')
  slowly('time.sleep(3); print("later"); return n + 1')
  await page.reload()
  await until(page, async () => (await import('/workbench/lib/store.js')).state.conn.status === 'ready')
  await start()
  await page.locator('.plan-state.running').waitFor()
  await page.locator('.plan-worker').first().waitFor()
  const elapsed = () => page.locator('.plan-elapsed').innerText(), since = await elapsed()
  await until(page, since => document.querySelector('.plan-elapsed').textContent !== since, since)
  await store("s => s.set({ view: 'run', layout: { ...s.state.layout, bottomOpen: true, drawer: 'info' } })")
  await body.locator('.meta-row').filter({ hasText: 'Stages' }).waitFor()
  await tab('Calls')
  await body.getByText('CPU and RAM stats appear once the run finishes').waitFor()
  await tab('Logs')
  await body.getByText(/^Run in progress/).waitFor()
  assert.equal(await body.getByText('earlier').count(), 0)
  await body.getByRole('button', { name: 'Open Live Run' }).click()
  await strip.waitFor()
  await page.locator('[data-view="history"]').click()
  const row = page.locator('tr').filter({ has: page.locator('.hist-going') })
  await row.getByRole('button', { name: 'Stop' }).waitFor()
  await row.click()
  await page.locator('.plan-strip.done').getByText('Run finished').waitFor()
  await page.locator('.plan-strip.done').getByText('View changes').click()
  await until(page, async () => { const { changes, data } = (await import('/workbench/lib/store.js')).state; return changes?.b === data.head && !changes.target })
  await store("s => s.set({ view: 'run' })")
  await body.getByText('later').first().waitFor()
  assert.equal(await body.getByText('earlier').count(), 0)
  // One that fails says what failed, and its own logs show, not those of the version before it.
  slowly('time.sleep(1); print("failing"); raise ValueError("no speech")')
  await start()
  await page.locator('.plan-fail').getByText(/no speech/).first().waitFor()
  await page.locator('.plan-strip.failed').getByText('Errors').click()
  await body.getByText('no speech').first().waitFor()
  await tab('Logs')
  await body.getByText('failing').first().waitFor()
  assert.equal(await body.getByText('later').count(), 0)
  // Rows that failed alike are each told, and once: by the run until its records are read.
  await tab('Errors')
  await store(`s => { const run = structuredClone(s.state.run); Object.values(run.failures)[0][0].rows.push(['another', 'ValueError: no speech']); s.set({ run }) }`)
  await body.getByText('row another').waitFor()
  assert.equal(await body.locator('.emeta').filter({ hasText: 'row ' }).count(), 3)
  slowly('time.sleep(3); print("later"); return n + 1')
  await until(page, async () => (await import('/workbench/lib/store.js')).state.local === null)
  // What the owner says is told as it is: a run that stands still, one without stages, and what failed so far.
  await store(`s => s.set({ view: 'compare', changes: { target: 'slow.tlane:waits' }, run: { branch: 'main', run_message: 'nightly', leases: 5, workers: { a: 3, b: 2 },
    progress: { run: 'x', state: 'Running', completed_rows: 1240, failed_rows: 1 }, live: { completed_stages: 4, pending_stages: 8, stalled: true, stage_eta_s: 18, rows_per_s_5m: 34, elapsed_ms: 65000,
      ops: Object.fromEntries(s.state.data.tables.filter(t => /slow/.test(t.name)).map(t => [t.row.node, { state: /two/.test(t.name) ? 'Done' : 'Failed', calls: 1, rows_sealed: 2 }])) } } })`)
  for (const text of ['Stalled', '4/12 stages', '~18 s left', '1,240 rows', '34 rows/s', '1 failed', '2 workers, 5 leases']) await strip.getByText(text, { exact: true }).waitFor()
  assert.match(await elapsed(), /^1 min 0\d s$/)
  await page.locator('.plan-fail').getByText('Errors appear when the run finishes').waitFor()
  await page.locator('.chg-table .plan-state.failed').waitFor()
  assert.deepEqual(await page.locator('.chg-table .plan-state').allInnerTexts().then(texts => texts.map(text => text.trim())), ['failed', 'done'], 'what failed comes first, also in a run with another message')
  await store("s => s.set({ run: { ...s.state.run, live: undefined, progress: { run: 'x', state: 'Running' } } })")
  await page.locator('.plan-progress.unknown').waitFor()
  await store("s => s.set({ run: { ...s.state.run, progress: { run: 'x', state: 'Cancelled' } } })")
  await page.locator('.plan-strip.cancelled').getByText('Cancelled').waitFor()
  await page.locator('.plan-go:enabled').waitFor()
  // The clock runs only while a Run Plan is on the page, and never backwards.
  const lasting = ms => store(`s => s.set({ run: { ...s.state.run, live: { elapsed_ms: ${ms}, ops: {} }, progress: { run: 'clock', state: 'Running' } } })`)
  const clocks = () => page.evaluate(() => /** @type {any} */ (globalThis).clocks.size)
  await page.evaluate(() => {
    const ids = new Set(), set = globalThis.setInterval, clear = globalThis.clearInterval
    Object.assign(globalThis, { clocks: ids, setInterval: (fn, ms) => { const id = set(fn, ms); if (ms === 500) ids.add(id); return id }, clearInterval: id => { ids.delete(id); clear(id) } })
  })
  await lasting(-5000)
  await strip.getByText('0 s', { exact: true }).waitFor()
  assert.equal(await clocks(), 1)
  await store("s => s.set({ view: 'history' })")
  assert.equal(await clocks(), 0)
  await store("s => s.set({ view: 'compare' })")
  assert.equal(await clocks(), 1)
  // The keyboard stays with an operation when another one becomes more urgent.
  const states = (waits, two) => store(`s => s.set({ run: { branch: 'main', run_message: 'run fast', progress: { run: 'y', state: 'Running' }, live: { elapsed_ms: 1, ops:
    Object.fromEntries(s.state.data.tables.filter(t => /slow/.test(t.name)).map(t => [t.row.node, { state: /two/.test(t.name) ? '${two}' : '${waits}', calls: 1, rows_sealed: 2 }])) } } })`)
  const top = page.locator('.chg-pane tr[data-op]').first(), focused = () => page.evaluate(() => /** @type {HTMLElement} */ (document.activeElement.closest('[data-op]'))?.dataset.op)
  await states('Running', 'Done')
  await top.locator('.plan-state.running').waitFor()
  await top.locator('.chg-fn').focus()
  const held = await focused()
  assert.ok(held)
  await states('Done', 'Running')
  await page.locator(`.chg-pane tr[data-op="${held}"] .plan-state.done`).waitFor()
  assert.deepEqual([await focused(), await top.getAttribute('data-op') === held], [held, false])
  // Stop waits for its answer wherever it is.
  let answer; const answered = new Promise(done => { answer = done })
  await page.route('**/CancelRun', async route => { await answered; await route.continue().catch(() => {}) })
  await strip.getByText('Stop').click()
  await page.locator('.plan-strip.live .stop:disabled').and(strip.locator('button')).waitFor()
  await page.locator('[data-view="history"]').click()
  await row.getByRole('button', { name: 'Stop', disabled: true }).waitFor()
  answer()
  await row.getByRole('button', { name: 'Stop', disabled: false }).waitFor()
  await page.unroute('**/CancelRun')

  // Each answer leaves the drawer's filter alone.
  await store("s => s.set({ view: 'run', layout: { ...s.state.layout, bottomOpen: true, drawer: 'calls' } })")
  const find = page.locator('#drawer input')
  await find.pressSequentially('sl')
  for (const [a, b] of [['Running', 'Done'], ['Done', 'Done'], ['Failed', 'Running']]) {
    await states(a, b)
    assert.equal(await find.evaluate(e => e === document.activeElement), true)
  }
  await find.fill('')
  // Info is of the run whose logs show: one that failed, not the version before it, which shows once it is picked.
  const info = async () => Object.fromEntries((await body.locator('.meta-row').allInnerTexts()).map(text => text.split(/\n/)))
  const { head, last } = await store('s => ({ head: s.state.data.head, last: s.state.data.run_id })')
  const failing = "s => s.set({ run: { branch: 'main', run_message: 'broken', plan_hash: 'p1', error: { Call: 'it broke' }, progress: { run: 'bad', state: { Failed: {} }, completed_rows: 3, failed_rows: 2 } } })"
  await tab('Info')
  // One that got a part of its results made this version, and says so beside what failed.
  await store("s => s.set({ run: { branch: 'main', error: { Call: 'partly' }, progress: { run: s.state.data.run_id, state: { Partial: s.state.data.head }, failed_rows: 2 } } })")
  await body.getByText('partly').waitFor()
  const part = await info()
  assert.deepEqual([part['Run ID'], part.Commit, part.Status, part['Failed rows']], [last, head, 'partial', '2'])
  assert.ok(part.Parent && part.Created && part['Git commit'] && !part['Last committed'])
  await store(failing)
  await body.getByText('it broke').waitFor()
  const bad = await info()
  assert.deepEqual([bad['Run ID'], bad.Message, bad.Status, bad.Plan, bad['Rows completed'], bad['Failed rows']], ['bad', 'broken', 'failed', 'p1', '3', '2'])
  assert.ok(bad['Last committed'].includes(head.slice(0, 7)) && !bad.Commit)
  // While another version is on its way nothing is asked for the one before it.
  const asked = [], holds = []
  let hold = true
  page.on('request', r => { if (/FROM (logs|errors|calls) WHERE job/.test(r.postData() ?? '')) asked.push(r.postData()) })
  await page.route('**/Log', async route => { if (hold) await new Promise(done => holds.push(done)); await route.continue().catch(() => {}) })
  const release = () => { hold = false; for (const done of holds.splice(0)) done() }
  const { commit: older } = (await db.log({ limit: 5 })).at(-1)
  await store('(s, commit) => s.set({ commit })', older)
  await page.waitForTimeout(300)
  assert.deepEqual(asked, [])
  release()
  await until(page, async older => (await import('/workbench/lib/store.js')).state.data.commit === older, older)
  await until(page, () => document.querySelector('#drawer .meta-row') !== null)
  await tab('Logs')
  await until(page, async () => !document.querySelector('#drawer .drawer-body .spin'))
  assert.ok(asked.length > 0 && asked.every(text => !text.includes(last)))
  await store('(s, commit) => s.set({ commit })', head)
  await until(page, async head => (await import('/workbench/lib/store.js')).state.data.commit === head, head)
  await store(failing)
  await tab('Info')
  await body.locator('.meta-row').filter({ hasText: last }).waitFor()
  assert.equal(await body.getByText('it broke').count(), 0)

  // The results of a run are those of its own version, whatever has become the head since.
  const plan = () => store("async s => { s.set({ commit: null }); (await import('/workbench/views/changes/plan.js')).openRunPlan('slow.tlane:waits') }")
  const ready = () => until(page, async () => { const { state } = await import('/workbench/lib/store.js'); return state.conn.status === 'ready' && state.data?.branch === state.branch && !state.commit })
  for (const commit of [older, head]) {
    await store('s => s.set({ run: null })')
    await plan(); await ready()
    await page.locator('.plan-go:enabled').waitFor()
    for (const state of ['Running', { Succeeded: commit }]) await store('(s, state) => s.set({ run: { branch: "main", progress: { run: "past", state } } })', state)
    await page.locator('.plan-strip.done').getByText('Open in Pipeline').click()
    assert.deepEqual(await store('s => [s.state.view, s.state.commit]'), ['run', commit])
  }

  // The active run of another branch opens once that branch is here, unless the page has gone elsewhere by then.
  // Nor does it when that run is no longer the branch's last one.
  const side = await db.run('slow.tlane:two', { branch: 'side', from: 'main', message: 'run two' })
  await side.wait()
  for (const [leaves, id] of [[true, side.id], [false, 'gone'], [false, side.id]]) {
    await store("s => s.set({ commit: null, branch: 'main', view: 'history', changes: null })")
    await store("async s => (await import('/workbench/host.js')).load()")
    await store("(s, run) => s.set({ run: { branch: 'side', run_message: 'run waits', progress: { run, state: 'Running' } } })", id)
    hold = true
    await store("async () => { const { rows } = await import('/workbench/views/runs/commits.js'); (await import('/workbench/views/changes/live.js')).openActive(rows().find(c => c.active)) }")
    assert.deepEqual(await store('s => [s.state.branch, s.state.view, s.state.changes, s.state.data.branch]'), ['side', 'run', null, 'main'])
    if (leaves) await store("s => s.set({ view: 'storage' })")
    release()
    await ready()
    assert.deepEqual(await store('s => [s.state.view, s.state.changes?.target ?? null]'), leaves ? ['storage', null] : id === 'gone' ? ['run', null] : ['compare', 'slow.tlane:two'])
  }
  await page.unroute('**/Log')

  // A try goes to a branch of its own. That it worked is told, not that the head's last run failed before it.
  await store("async s => { s.set({ commit: null, branch: 'main', view: 'run', changes: null }); await (await import('/workbench/host.js')).load() }")
  const tried = async body => {
    slowly(body)
    await store("async () => (await import('/workbench/views/changes/plan.js')).openRunPlan('slow.tlane:waits', { mode: 'try' })")
    await page.locator('.plan-go:enabled').filter({ hasText: 'Try' }).click()
    await strip.waitFor()
  }
  assert.equal(await store("async () => (await import('/workbench/shell/runs.js')).ended()"), 'Failed')
  await tried('time.sleep(1); return n + 5')
  await page.locator('.plan-strip.done').getByText('Run finished').waitFor()
  await ready()
  await page.locator('.plan-go:enabled').waitFor()
  assert.deepEqual([await page.locator('.plan-strip.failed').count(), await page.locator('.plan-status').innerText().then(text => /Done/.test(text))], [0, true])
  await page.locator('.plan-strip.done').getByText('View changes').click()
  await until(page, async () => (await import('/workbench/lib/store.js')).state.data?.branch === 'try/main')
  const [made] = await connect(url + project, { branch: 'try/main' }).log({ limit: 1 })
  assert.deepEqual(await store('s => [s.state.view, s.state.changes.b, s.state.changes.a]'), ['compare', made.commit, made.parent])
  // One that fails there can be repeated from here, and its errors are on that branch.
  await store("async s => { s.set({ commit: null, branch: 'main', view: 'run', changes: null }); await (await import('/workbench/host.js')).load() }")
  await tried('time.sleep(1); raise ValueError("no try")')
  await page.locator('.plan-strip.failed').getByText(/no try/).waitFor()
  await ready()
  await page.locator('.plan-go:enabled').waitFor()
  const broken = (await connect(url + project, { branch: 'try/main' }).runs.latest()).info.progress.run
  assert.notEqual(await store('s => s.state.run?.progress.run'), broken, 'the page is back at the last run of its own branch')
  const repeated = page.waitForRequest('**/Retry')
  await page.locator('.plan-strip.failed').getByText('Retry').click()
  const request = JSON.parse((await repeated).postData())
  assert.deepEqual([request.branch, request.run], ['try/main', broken])
  await page.locator('.plan-strip.failed').getByText(/no try/).waitFor()
  await page.locator('.plan-strip.failed').getByText('Errors').click()
  await body.getByText('no try').first().waitFor()
  assert.deepEqual(await store('s => [s.state.branch, s.state.view, s.state.layout.drawer]'), ['try/main', 'run', 'errors'])
  await store("async s => { s.set({ commit: null, branch: 'main', view: 'run', changes: null, run: null, layout: { ...s.state.layout, bottomOpen: false } }); await (await import('/workbench/host.js')).load() }")
  for (const file of ['slow.tlane', 'slow.py']) rmSync(join(cwd, file))
  tl('check', '--update-lock')
  assert.deepEqual(errors, [])

  // A continuous run picks an edit up. Stopping it in the page ends it.
  await page.locator('[data-view="history"]').click()
  await page.getByRole('button', { name: 'Run continuously' }).click()
  await page.locator('.run-pop').getByRole('button', { name: 'Watch', pressed: true }).waitFor()
  await page.locator('.run-pop [role=option][data-target="pipeline.tlane:loud"]').click()
  // The launcher shows its plan, which starts it, and the plan has the way to stop it too.
  await page.locator('.plan-go:enabled').filter({ hasText: 'Watch' }).click()
  await page.getByRole('button', { name: 'Stop watching' }).and(page.locator('.plan-run button')).waitFor()
  await page.locator('[data-view="history"]').click()
  const stop = page.getByRole('button', { name: 'Stop continuous run' })
  await stop.waitFor()
  await page.locator('.run-watch:not([hidden])').getByText('Watching loud').waitFor({ state: 'attached' })
  const id = await page.evaluate(async () => (await import('/workbench/launch.js')).watched().run_id)
  const run = await db.runs.get(id), loud = () => db.sql('SELECT count(*) AS n FROM "pipeline.tlane:loud"').all().then(rows => rows[0].n,
    // An edit leaves what depends on it without rows until the next run.
    error => { assert.equal(error.code, 'PlanStale'); return null })
  assert.equal(run.info.state, 'running')
  await notes.append({ id: 4, text: 'four' })
  for (let tries = 0; await loud() !== 4; tries++) {
    assert(tries < 60, 'the continuous run did not pick the edit up')
    await new Promise(done => setTimeout(done, 250))
  }
  await stop.click()
  await page.getByRole('button', { name: 'Run continuously' }).waitFor()
  await page.locator('.run-watch[hidden]').waitFor({ state: 'attached' })
  await notes.append({ id: 5, text: 'five' })
  await new Promise(done => setTimeout(done, 2000))
  assert.equal(await loud(), null, 'a stopped run goes on')

  // Branches: compared with the shown one, moved forward and deleted.
  await (await db.run('pipeline.tlane:loud', { branch: 'dev', from: 'main' })).wait()
  await page.reload()
  const dev = page.locator('.hist-branches tbody tr').filter({ hasText: 'dev' })
  await dev.waitFor()
  assert.match(await dev.innerText(), /↑ [1-9]\d*\s+↓ 0/)
  const heads = async () => Object.fromEntries((await db.branches()).map(b => [b.name, b.commit]))
  await dev.getByRole('button', { name: 'Fast-forward main to dev' }).click()
  await page.getByText(/^main now at /).waitFor()
  const moved = await heads()
  assert.equal(moved.main, moved.dev)
  // The list is drawn again with the new head, which ends an open question.
  await dev.filter({ hasText: /↑ 0\s+↓ 0/ }).waitFor()
  await dev.getByRole('button', { name: 'Delete dev' }).click()
  await dev.getByRole('button', { name: 'Delete', exact: true }).click()
  await page.getByText('Deleted dev').waitFor()
  assert.deepEqual(Object.keys(await heads()), ['main'])

  // A table's card runs it, tries its first rows and keeps old results. An
  // earlier version runs with its own code into a branch that is asked for.
  await (await db.run('numbers.tlane:sums')).wait()
  const sums = async branch => (await db.sql('SELECT value FROM "numbers.tlane:sums" ORDER BY _pos', null, { at: branch }).all()).map(row => row.value)
  const first = (await db.log({ limit: 1 }))[0].commit
  adding(100)
  await page.goto(url)
  const shownRun = () => page.evaluate(async () => (await import('/workbench/lib/store.js')).state.run?.progress.run)
  const act = async (name, fill) => {
    await until(page, async () => (await import('/workbench/lib/store.js')).state.conn.status === 'ready')
    const before = await shownRun()
    await page.locator('[data-view="run"]').click()
    await page.locator('#side .group').filter({ hasText: 'numbers.tlane' }).first().click()
    const actions = page.locator('.hover.float:not([hidden]) .hc-actions'), button = actions.getByRole('button', { name, exact: true })
    await page.mouse.move(5, 5)   // ends the card of the previous action
    await actions.waitFor({ state: 'detached' })
    // A view drawn again under a resting pointer opens no card until the pointer moves.
    for (let tries = 0; !await button.isVisible(); tries++) {
      assert(tries < 8, `no card offers ${name}`)
      await page.mouse.move(5, 5)
      await page.locator('.sourceview:visible .ln').filter({ hasText: 'let sums' }).getByText('sums').first().hover()
      await button.waitFor({ timeout: 2000 }).catch(() => {})
    }
    await button.click()
    if (fill) await actions.locator('.lens-name').fill(fill)
    if (fill) await actions.locator('.lens-name').press('Enter')
    await until(page, async before => (await import('/workbench/lib/store.js')).state.run?.progress.run !== before, before)
    return (await db.runs.get(await shownRun())).wait()
  }
  assert.equal((await act('Try', '2')).branch, 'try/main')
  assert.deepEqual([await sums('try/main'), await sums('main')], [[101, 102, 4], [2, 3, 4]])
  // Only the plan of the local changes knows that the function changed.
  await page.evaluate(async () => (await import('/workbench/host.js')).show('local'))
  await until(page, async () => (await import('/workbench/lib/store.js')).state.data?.mode === 'plan')
  await act('Keep old results')
  assert.deepEqual(await sums('main'), [2, 3, 4])
  // The kept results now belong to that code, so only another change computes them again.
  adding(200)
  await act('Run')
  assert.deepEqual(await sums('main'), [201, 202, 203])
  await page.evaluate(async commit => (await import('/workbench/host.js')).show(commit), first)
  await until(page, async commit => (await import('/workbench/lib/store.js')).state.data?.commit === commit, first)
  assert.equal((await act('Run', 'exp/first')).branch, 'exp/first')
  assert.deepEqual([await sums('exp/first'), await sums('main')], [[2, 3, 4], [201, 202, 203]])

  assert.deepEqual(errors, [])
  console.log('Workbench following, continuous runs, schema, branches and runs passed')
} finally {
  await browser?.close()
  session?.kill()
  rmSync(root, { recursive: true, force: true })
}
