// Unit tests for the Workbench lifecycle helper (ui/workbench/lib/life.js), and
// for how the page follows a run from its start (ui/workbench/host.js `followRun`).
// Run: node ui/tests/life.js
import assert from 'node:assert/strict'
import { execFileSync, spawn } from 'node:child_process'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { registerHooks } from 'node:module'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { createInterface } from 'node:readline'
import { chromium } from 'playwright-core'
import { useFetch } from '../session.js'
import { locateChromium } from './workbench.js'
import { scope, isAbort } from '../workbench/lib/life.js'
import { expand } from '../workbench/graph/loops.js'
import { applyLive, applyPlan } from '../workbench/modes.js'

// In a plan and in a run what a loop returns goes with the loop. What it does not return is stored nowhere.
{
  const made = (id, name, port, exports) => ({ name: `a.tlane:(out).${name}`, local: name, port, exports, row: { node: id, port: '' }, columns: {} })
  const node = (id, inputs = []) => ({ id, name: id, inputs }), body = { tables: [made('step', 'next', '0', ['a.tlane:out']), made('join', 'seen', '1', [])], nodes: [node('step'), node('join')] }
  const data = { tables: [{ name: 'a.tlane:out', row: { node: 'loop', port: '0' }, producers: {}, stored: true, rows: 3 }], nodes: [{ ...node('loop'), body }] }
  const marks = () => expand({ ...data }).nodes.map(n => [n.name, n.status])
  applyPlan(data, [{ summary: { nodes: [{ name: 'a.tlane:out', outputs: [], state: 'Stale', reasons: ['OpCodeChanged'] }] } }])
  assert.deepEqual(marks(), [['step', 'recompute'], ['join', 'unstored']])
  applyLive(data, { ops: { loop: { state: 'Running', calls: 1, rows_sealed: 2 } } })
  assert.deepEqual(marks(), [['step', 'running'], ['join', 'unstored']])
  assert.equal(body.nodes[0].status, undefined, 'the body belongs to every load of the program')
}

// 1. Latest-wins aborts previous in-flight run and marks it inactive.
{
  const sc = scope()
  const events = []
  let resolveFirst, resolveSecond
  const run = sc.latest(async ({ signal, active }, tag) => {
    signal.addEventListener('abort', () => events.push('abort:' + tag))
    const val = await new Promise(r => { if (tag === 'first') resolveFirst = r; else resolveSecond = r })
    events.push(`done:${tag}:${active()}:${val}`)
    return val
  })
  const p1 = run('first')
  const p2 = run('second')
  resolveFirst('A')
  resolveSecond('B')
  await Promise.all([p1, p2])
  assert.deepEqual(events, ['abort:first', 'done:first:false:A', 'done:second:true:B'])
  sc.dispose()
}

// 2. Dispose aborts in-flight work, clears timers, removes listeners, and is idempotent.
{
  const sc = scope()
  let fired = 0, cleaned = 0, aborted = false
  const target = new EventTarget()
  sc.listen(target, 'ping', () => fired++)
  sc.add(() => cleaned++)
  let timerFired = false
  sc.timeout(() => { timerFired = true }, 20)
  const task = sc.latest(async ({ signal }) => {
    signal.addEventListener('abort', () => { aborted = true })
    await new Promise(r => setTimeout(r, 50))
  })
  target.dispatchEvent(new Event('ping'))
  assert.equal(fired, 1)
  const pending = task()
  sc.dispose()
  sc.dispose() // idempotent
  target.dispatchEvent(new Event('ping'))
  await pending
  await new Promise(r => setTimeout(r, 35))
  assert.equal(fired, 1, 'listener must be removed on dispose')
  assert.equal(cleaned, 1, 'cleanup must run exactly once')
  assert.equal(aborted, true, 'in-flight latest() must abort on dispose')
  assert.equal(timerFired, false, 'scheduled timeout must be cleared on dispose')
  assert.equal(sc.disposed, true)
  assert.equal(await task(), undefined, 'disposed scope refuses new runs')
}

// 3. isAbort detects DOMException/Error with name AbortError.
{
  const ctrl = new AbortController()
  ctrl.abort()
  assert.equal(isAbort(ctrl.signal.reason), true)
  assert.equal(isAbort(new Error('other')), false)
  assert.equal(isAbort(null), false)
}

// 4. A started run is followed at once with what the owner says of it, and no load holds that up or takes it back.
{
  registerHooks({ resolve: (spec, context, next) => next(spec.endsWith('/sdk/index.js') ? new URL('../../sdks/js/index.js', import.meta.url).href : spec, context) })
  Object.assign(globalThis, { document: { hidden: false, addEventListener() {}, documentElement: { dataset: {} } }, location: { href: 'http://localhost/', search: '', hash: '', pathname: '/' },
    localStorage: { getItem: () => null, setItem() {} }, history: { replaceState() {} } })
  const { connect, load } = await import('../workbench/host.js'), { startRun } = await import('../workbench/launch.js')
  const { set, state, on } = await import('../workbench/lib/store.js')
  const until = async (done, what) => { for (let i = 0; !done(); i++) { assert.ok(i < 600, what); await new Promise(r => setTimeout(r, 5)) } }
  const gate = () => { let open; const shut = new Promise(done => { open = done }); return { shut, open } }
  const graph = { tables: [], nodes: ['a', 'b'].map(id => ({ id, kind: 'Compute', name: id, inputs: [], source: null })) }
  const editor = { initialize: { capabilities: { semanticTokensProvider: { legend: { tokenTypes: [] } } } }, 'tensorlane/files': ['a.tlane'], 'tensorlane/source': '', 'tensorlane/graph': graph }
  const told = (rows, progress = 'Running', op = 'Running') => ({ branch: 'main', plan_hash: 'p', progress: { run: 'r1', state: progress, completed_rows: rows }, live: { ops: { a: { state: op, calls: 1, rows_sealed: rows } } } })
  let calls, started, latest, polled, plans, reads, polls, lost, head
  useFetch(async (url, init) => {
    const operation = url.split('/').at(-1), body = init?.body ? JSON.parse(init.body) : null, poll = operation === 'Observe' && body.run
    calls.push(poll ? 'poll' : operation)
    if (lost) throw Error('the server is gone')
    if (operation === 'PlanFiles') await plans.shut
    if (operation === 'Inspect') await reads.shut
    const answer = poll && polled
    if (poll) await polls.shut
    if (operation === 'Plan') return new Response(JSON.stringify({ Failed: { code: 'PlanStale', message: 'stale' } }) + '\n')
    const lines = { Run: [{ Run: started }], RunContinuous: [{ Run: { ...told(0), progress: { run: 'c', state: 'Running' } } }], CancelRun: [{ Cancelled: true }], PlanFingerprint: [{ PlanFingerprint: { local: false, head, fingerprint: 'f' } }], Observe: [{ Run: answer || latest }], Log: [{ History: { commit: head } }], Branches: [{ Branch: { name: 'main', commit: head } }],
      Permissions: [{ Permissions: ['run'] }], Resources: [{ Resources: {} }], Storage: [{ Storage: { evicted: [] } }], Sql: [{ Columns: [] }], Inspect: [{ Columns: [] }], PlanFiles: [{ PlanFiles: { source: { frozen: 1 }, fingerprint: 'f', plans: [] } }],
      Editor: [{ Editor: body?.requests?.map(r => ({ result: structuredClone(editor[r.method]) })) }] }[operation] ?? []
    return new Response([...lines, 'Done'].map(line => JSON.stringify(line)).join('\n') + '\n')
  })
  const fresh = (more = {}) => {
    connect(null, 'demo')
    calls = []; head = 'h'.repeat(64)
    started = told(0); latest = told(0); polled = told(5)
    plans = gate(); reads = gate(); polls = gate(); reads.open(); polls.open(); lost = false
    set({ branch: 'main', commit: null, live: false, local: null, run: null, conn: { status: 'ready', error: null },
      data: { branch: 'main', commit: head, head, mode: 'history', tables: [], nodes: [{ id: 'a', status: 'stored' }, { id: 'b', status: 'stored' }] }, ...more })
  }
  const node = id => state.data.nodes.find(n => n.id === id)

  // The loaded head is what runs: it turns live as it is, and nothing is planned again.
  fresh()
  await startRun({ target: 'a.tlane' })
  assert.deepEqual([state.run.progress.state, state.run.run_message, state.run.plan_hash], ['Running', 'run a.tlane', 'p'], 'the first state is the answer’s own')
  assert.deepEqual([state.data.mode, node('a').status, node('b').status], ['live', 'running', null])
  await until(() => state.run.progress.completed_rows === 5, 'the run is asked for at once')
  assert.equal(node('a').rows, 5)
  assert.deepEqual(calls, ['Run', 'poll'])

  // With local edits the project is planned, and the run goes on meanwhile. The plan never takes back what was heard of it.
  fresh({ local: { fingerprint: 'f', head: 'h' } })
  await startRun({ target: 'a.tlane' })
  await until(() => calls.includes('PlanFiles') && state.run.progress.completed_rows === 5, 'progress waits for no plan')
  assert.equal(state.data.mode, 'history')
  plans.open()
  await until(() => state.data.mode === 'live', 'the plan is shown')
  assert.deepEqual([state.run.progress.completed_rows, node('a').rows, node('a').status], [5, 5, 'running'])
  assert.equal(calls.filter(call => call === 'poll').length, 1, 'a load leaves the next turn as it was')

  // A run that starts during a load of the head is not lost to it.
  fresh()
  reads = gate()
  latest = { branch: 'main', progress: { run: 'r0', state: { Succeeded: head }, completed_rows: 1 } }
  const loading = load()
  await until(() => calls.includes('Inspect'), 'the head is being read')
  await startRun({ target: 'a.tlane' })
  reads.open()
  await loading
  assert.deepEqual([state.conn.error, state.data.mode, state.run.progress.run, calls.includes('PlanFiles')], [null, 'live', 'r1', false])

  // What had nothing to compute is over with the answer: its version loads at once, and pages see it begin and end.
  fresh()
  started = latest = { ...told(3, { Succeeded: 'n'.repeat(64) }), live: undefined }
  head = 'n'.repeat(64)
  const seen = [], off = on(['run'], () => seen.push(typeof state.run.progress.state === 'string' ? state.run.progress.state : 'Succeeded'))
  await startRun({ target: 'a.tlane' })
  off()
  assert.deepEqual(seen, ['Running', 'Succeeded'])
  await until(() => state.data.commit === head, 'the new version is loaded')
  assert.deepEqual([state.data.mode, calls.includes('PlanFiles'), calls.includes('poll')], ['history', false, false])

  // An answer that took longer than a whole load takes nothing back, and the run is asked for again.
  fresh()
  polls = gate()
  const slow = polls
  await startRun({ target: 'a.tlane' })
  await until(() => calls.includes('poll'), 'the run is asked for')
  latest = told(10)
  plans.open()
  await load()
  assert.deepEqual([state.run.progress.completed_rows, node('a').rows], [10, 10])
  slow.open()
  await new Promise(done => setTimeout(done, 30))
  assert.deepEqual([state.run.progress.completed_rows, node('a').rows], [10, 10], 'the late answer is dropped')
  polls = gate(); polls.open(); polled = told(12)
  await until(() => state.run.progress.completed_rows === 12, 'polling goes on')
  // One that comes in while the load still works is older than what the load was told.
  fresh({ local: { fingerprint: 'f', head: 'h' } })
  latest = told(10)
  await startRun({ target: 'a.tlane' })
  await until(() => calls.includes('PlanFiles') && state.run.progress.completed_rows === 5, 'the poll answers first')
  plans.open()
  await until(() => state.data.mode === 'live', 'the plan is shown')
  assert.deepEqual([state.run.progress.completed_rows, node('a').rows], [10, 10])

  // Another project, or another branch even if it cannot be loaded, ends the questions about the run: those to come and the one under way.
  const asks = () => calls.filter(call => call === 'poll').length
  const leave = { project: () => connect(null, 'other'), branch: async () => { lost = true; set({ branch: 'dev' }); await load(); assert.equal(state.conn.status, 'error'); lost = false } }
  for (const [what, go] of Object.entries(leave)) for (const underWay of [false, true]) {
    fresh()
    if (underWay) polls = gate()
    await startRun({ target: 'a.tlane' })
    await until(() => underWay ? asks() : state.run.progress.completed_rows === 5, 'the run is followed')
    const before = state.run, asked = asks()
    await go()
    polls.open()
    await new Promise(done => setTimeout(done, 1600))   // past the next turn
    assert.deepEqual([asks(), state.run === before], [asked, true], `${what}, ${underWay ? 'under way' : 'to come'}`)
  }

  // A watched branch is asked for its newest run only. The checkout is read once there is one to follow.
  const { startContinuousRun, stopContinuousRun } = await import('../workbench/launch.js')
  fresh()
  polled = told(0)
  latest = { branch: 'main', progress: { run: 'r0', state: { Succeeded: head }, completed_rows: 1 } }
  await startContinuousRun({ target: 'a.tlane' })
  await until(() => state.conn.status === 'ready' && asks(), 'the branch is watched')
  await new Promise(done => setTimeout(done, 30))
  assert.equal(calls.includes('PlanFingerprint'), false)
  latest = told(1)
  await until(() => state.run?.progress.run === 'r1', 'its run is followed')
  assert.equal(calls.filter(call => call === 'PlanFingerprint').length, 1)
  await stopContinuousRun()

  // The owner has no plan while it publishes, and is asked again only as long as somebody waits for that plan.
  const { askPlan } = await import('../workbench/views/changes/plan.js'), { PlanStale } = await import('../../sdks/js/index.js')
  fresh()
  const asked = () => calls.filter(call => call === 'Plan').length, view = { a: null, b: null, target: 'a.tlane' }
  const over = new AbortController(), given = askPlan(view, state.data, over.signal)
  await until(() => asked() === 2, 'a stale plan is asked for again')
  over.abort()
  await assert.rejects(given, isAbort)
  await assert.rejects(askPlan(view, state.data, over.signal), isAbort)
  await new Promise(done => setTimeout(done, 800))   // past the next turn
  assert.equal(asked(), 2)
  await assert.rejects(askPlan(view, state.data, new AbortController().signal), PlanStale)
  assert.equal(asked(), 7, 'it is not asked for ever')
  connect(null, 'other')
  set({ run: null })
}

// 5. A run of an earlier version that is over with the answer: the page leaves that version, and still says how it ended.
{
  const binary = resolve(process.env.TL_BIN || 'target/debug/tl'), root = mkdtempSync(join(tmpdir(), 'tl-life-')), cwd = join(root, 'orchard')
  const env = { ...process.env, HOME: root, XDG_CONFIG_HOME: join(root, '.config') }
  for (const name of ['TL_STORE', 'TL_BRANCH', 'TL_AUTH_TOKEN', 'TL_SERVER']) delete env[name]
  const tl = (...args) => execFileSync(binary, args, { cwd, env, encoding: 'utf8', timeout: 30000 })
  const run = nums => { writeFileSync(join(cwd, 'pipeline.tlane'), `let nums = [${nums}]\n`); return JSON.parse(tl('--json', 'run', 'pipeline.tlane:nums')).commit }
  let browser, session
  try {
    execFileSync('git', ['init', '-q', cwd], { env })
    tl('init')
    const older = run('1, 2, 3')
    run('1, 2')
    session = spawn(binary, ['ui', '--port', '0', '--json'], { cwd, env, stdio: ['ignore', 'pipe', 'inherit'] })
    const answer = await createInterface({ input: session.stdout })[Symbol.asyncIterator]().next()
    assert(!answer.done, 'No Workbench URL')
    browser = await chromium.launch({ executablePath: locateChromium(env), headless: true, args: ['--disable-dev-shm-usage'] })
    const page = await browser.newPage()
    page.setDefaultTimeout(10000)
    await page.goto(`${JSON.parse(answer.value).url}#c=${older}&v=compare&ct=pipeline.tlane:nums`)
    await page.locator('.plan-go:enabled').waitFor()
    let reply = ''
    await page.route('**/Run', async route => { const response = await route.fetch(); reply = await response.text(); await route.fulfill({ response, body: reply }) })
    await page.locator('.plan-go').click()
    const done = page.locator('.plan-strip.done')
    await page.waitForFunction(async () => { const { state } = await import('/workbench/lib/store.js'); return !state.commit && state.conn.status === 'ready' && state.data.commit === state.data.head })
    for (const text of ['Run finished', 'View changes', 'Open in Pipeline']) await done.getByText(text).waitFor()
    assert.match(await page.locator('.plan-status').innerText(), /Done/)
    assert.match(reply, /"Succeeded"/, 'nothing was left to compute')

    // The plan of local edits is asked for while the changed files are still being read, and needs no plan of every file.
    const asked = [], errors = [], held = []
    page.on('pageerror', error => errors.push(error.message))
    await page.route('**/{Plan,PlanFiles}', route => { asked.push([new URL(route.request().url()).pathname.split('/').at(-1), route.request().postData()]); return route.continue() })
    await page.route('**/Changes', route => { held.push(route) })
    writeFileSync(join(cwd, 'pipeline.tlane'), 'let nums = [1, 2, 3, 4]\n')
    const settled = async (done, what) => { for (let i = 0; !done(); i++) { assert.ok(i < 200, what); await page.waitForTimeout(50) } }
    // The page may plan the head before it hears of the edits. Their own plan comes after they were frozen.
    const planned = () => { const names = asked.map(([operation]) => operation); return names.includes('PlanFiles') && names.lastIndexOf('Plan') > names.indexOf('PlanFiles') }
    await page.goto('about:blank')
    await page.goto(`${JSON.parse(answer.value).url}#v=compare&ct=pipeline.tlane:nums`)
    await settled(() => held.length && planned(), 'the plan waits for the files')
    // Files that cannot be read are said to be so, and the plan that nobody waits for is no error of the page.
    await held.shift().fulfill({ status: 404, body: '' })
    await page.getByText('The changed files could not be read').first().waitFor()
    await page.unroute('**/Changes')
    // Opening a file paints the page again and leaves the plan under way. Another target ends it.
    const plans = [], ended = []
    page.on('requestfailed', request => { if (request.url().endsWith('/Plan')) ended.push(request) })
    await page.route('**/Plan', route => { plans.push(route) })
    await page.reload()
    // The page may plan the head before it hears of the edits. With their files their own plan is under way.
    await page.locator('[data-key="page:all"]').waitFor()
    const before = [plans.length, ended.length], current = plans.at(-1).request()
    await page.locator('[data-key="page:all"]').click()
    await page.waitForTimeout(200)
    assert.deepEqual([plans.length, ended.length], before)
    await page.evaluate(async () => { const { set } = await import('/workbench/lib/store.js'); set({ changes: { target: 'pipeline.tlane' } }) })
    await settled(() => plans.length > before[0] && ended.includes(current), 'only the newest plan is waited for')
    assert.equal(ended.includes(plans.at(-1).request()), false)
    await page.unroute('**/Plan')
    await page.reload()
    await page.locator('.plan-go:enabled').waitFor()
    assert.ok(asked.some(([operation]) => operation === 'PlanFiles'))
    for (const [operation, body] of asked) if (operation === 'PlanFiles') assert.equal(JSON.parse(body).source_only, true, body)
    assert.deepEqual(errors, [])
  } finally {
    await browser?.close()
    session?.kill()
    rmSync(root, { recursive: true, force: true })
  }
}

console.log('Workbench lifecycle and followed run tests passed')
