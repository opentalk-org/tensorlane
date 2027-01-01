// The full diff of Changes: every kind of changed file in one feed, read a few
// at a time as they come near the view, and nothing more once it is left. Then
// the Run Plan of local edits: their diffs, its warnings, and how its run does.
// Run: node ui/tests/changes.js
import { chromium } from 'playwright-core'
import { execFileSync, spawn } from 'node:child_process'
import { strict as assert } from 'node:assert'
import { mkdtempSync, mkdirSync, renameSync, writeFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { createInterface } from 'node:readline'
import { locateChromium, until } from './workbench.js'
import { failureRows } from '../workbench/modes.js'

// What an operation failed with is told once, though the run ends with the same words. An error of the run's own stays.
const lost = 'the worker call timed out', failing = (error, failures = { Actor: [{ sequence: 1, rows: [['a', lost]] }] }) => failureRows({ error, failures }).map(f => [f.op ?? f.error_type, f.message])
assert.deepEqual(failing({ Call: lost }), [['Actor', lost]])
assert.deepEqual(failing({ Storage: 'the disk is full' }), [['Storage failed', 'the disk is full'], ['Actor', lost]])
assert.deepEqual(failing({ Call: lost }, {}), [['Run failed (Call)', lost]])
assert.deepEqual(failing({ Storage: '' }, { Actor: [{ sequence: 1, rows: [['a', '']] }] }), [['Storage failed', ''], ['Actor', '']], 'no words are not the same words')

const binary = resolve(process.env.TL_BIN || 'target/debug/tl')
const root = mkdtempSync(join(tmpdir(), 'tl-changes-')), cwd = join(root, 'orchard')
const env = { ...process.env, HOME: root, XDG_CONFIG_HOME: join(root, '.config') }
for (const name of ['TL_STORE', 'TL_BRANCH', 'TL_AUTH_TOKEN', 'TL_SERVER']) delete env[name]
const tl = (...args) => execFileSync(binary, args, { cwd, env, encoding: 'utf8', timeout: 30000 })
const write = (name, text) => writeFileSync(join(cwd, name), text)
const lines = (n, word = 'line') => Array.from({ length: n }, (_, i) => `${word} ${i}\n`).join('')
const MANY = 30
let browser, session
try {
  mkdirSync(cwd)
  execFileSync('git', ['init', '-q', cwd], { env })
  tl('init')
  write('pipeline.tlane', 'let nums = [1, 2, 3]\n')
  write('edited.txt', lines(40))
  write('gone.txt', lines(3))
  write('old.txt', lines(20, 'kept'))
  const { commit } = JSON.parse(tl('--json', 'run', 'pipeline.tlane:nums'))
  write('edited.txt', lines(40).replace('line 20\n', 'line twenty\n'))
  rmSync(join(cwd, 'gone.txt'))
  renameSync(join(cwd, 'old.txt'), join(cwd, 'renamed.txt'))
  write('image.bin', Buffer.from([0, 1, 2, 0, 255]))
  write('nothing.txt', '')
  write('zlong.txt', lines(4500))   // three pages
  for (let i = 0; i < MANY; i++) write(`z${String(i).padStart(2, '0')}.txt`, lines(60, 'file ' + i))

  session = spawn(binary, ['ui', '--port', '0', '--json'], { cwd, env, stdio: ['ignore', 'pipe', 'inherit'] })
  const answer = await createInterface({ input: session.stdout })[Symbol.asyncIterator]().next()
  assert(!answer.done, 'No Workbench URL')
  browser = await chromium.launch({ executablePath: locateChromium(env), headless: true, args: ['--disable-dev-shm-usage'] })
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } })
  page.setDefaultTimeout(5000)
  const errors = []
  page.on('pageerror', e => errors.push(e.message))
  page.on('console', e => { if (e.type() === 'error') errors.push(e.text()) })
  // One file's hunks are asked for by path. Hold those requests to count them.
  let held = null, asked = 0, now = 0, most = 0
  await page.route('**/*', async route => {
    if (!/"(old_?path|path)":"[^"]+\.(txt|bin)"/i.test(route.request().postData() ?? '')) return route.continue()
    asked++
    most = Math.max(most, ++now)
    await held
    await route.continue().catch(() => {})
    now--
  })
  // No read is open, nor follows the last one.
  const settled = async () => {
    for (let quiet = 0, tries = 0; quiet < 4; quiet = now ? 0 : quiet + 1) {
      assert.ok(tries++ < 100, 'reads never settle')
      await page.waitForTimeout(75)
    }
  }
  await page.goto(JSON.parse(answer.value).url + '#c=local&v=compare')

  const full = page.locator('.chg-home[data-key="page:all"]'), cards = page.locator('.chg-card')
  const card = name => page.locator(`.chg-card[aria-label="${name}"]`)
  const reach = async name => { await card(name).scrollIntoViewIfNeeded(); await card(name).locator('.chg-row').first().waitFor(); return card(name) }
  const total = MANY + 6
  await full.filter({ hasText: String(total) }).locator('svg').waitFor()
  await page.locator('.chg-home[data-key="page:overview"]').waitFor()

  // Leaving while files load asks for no more of them.
  let release
  held = new Promise(done => { release = done })
  await full.focus()
  await page.keyboard.press('Enter')
  await until(page, async () => document.querySelectorAll('.chg-card').length > 0)
  for (let i = 0; i < 50 && now < 4; i++) await page.waitForTimeout(50)
  assert.equal(now, 4, 'four files are read at once')
  await page.locator('.chg-home[data-key="page:overview"]').click()
  await page.locator('.chg-feed').waitFor({ state: 'detached' })
  release()
  held = null
  await page.locator('.chg-split').waitFor()
  await settled()
  assert.equal(asked, 4, 'nothing is read after the full diff is left')

  await full.click()
  await page.locator('.chg-home.active[data-key="page:all"]').waitFor()
  assert.equal(await cards.count(), total)
  assert.equal(await page.locator('.chg-ebar strong').innerText(), `${total} files changed`)
  assert.deepEqual(await cards.evaluateAll(all => all.map(c => c.ariaLabel)),
    await page.locator('.chg-file').evaluateAll(all => all.map(f => f.title.split('\n')[0].split(' → ').pop())), 'the feed follows the file list')
  await card('edited.txt').locator('.chg-row').first().waitFor()
  await settled()
  assert.equal(await card(`z${MANY - 1}.txt`).locator('.chg-row').count(), 0, 'a file far below is not read')

  // Each kind of change says what it is.
  const edited = await reach('edited.txt')
  assert.equal(await edited.locator('.chg-half.del').innerText().then(t => t.replace(/\s+/g, ' ')), '21 − line 20')
  const folds = edited.locator('button.fold')
  assert.equal(await folds.count(), 2)
  await folds.first().focus()
  await page.keyboard.press('Enter')
  await edited.locator('.chg-row').first().filter({ hasText: 'line 0' }).waitFor()
  assert.equal(await folds.count(), 1)
  assert.ok(await folds.first().evaluate(e => e === document.activeElement), 'the keyboard goes on from the next fold')
  await page.keyboard.press('Space')
  await edited.locator('.chg-row').last().filter({ hasText: 'line 39' }).waitFor()
  assert.ok(await page.locator('.chg-feed').evaluate(e => e === document.activeElement))
  assert.equal(await (await reach('gone.txt')).locator('.chg-half.del').count(), 3)
  assert.match(await (await reach('renamed.txt')).innerText(), /old\.txt →[^]*Only renamed/)
  assert.match(await (await reach('image.bin')).innerText(), /Binary file/)
  assert.match(await (await reach('nothing.txt')).innerText(), /Empty file/)
  await reach(`z${MANY - 1}.txt`)
  assert.ok(most <= 4, `${most} files were read at once`)

  // Only files near the view are held, at the height they had; one that comes back is as it was left.
  const drawn = await page.locator('.chg-card:has(.chg-row)').count()
  assert.ok(drawn < 15, `${drawn} files are drawn`)
  assert.equal(await card('edited.txt').locator('.chg-row').count(), 0)
  assert.ok(await card('edited.txt').evaluate(e => e.offsetHeight) > 40 * 20)
  await reach('edited.txt')
  assert.equal(await card('edited.txt').locator('.fold').count(), 0)

  // A page on its way survives a change of mode, and lands once.
  const long = await reach('zlong.txt'), more = long.locator('.more button'), added = () => long.locator('.add').count()
  assert.equal(await added(), 2000)
  held = new Promise(done => { release = done })
  await more.click()
  await more.click({ force: true })
  await page.getByRole('button', { name: 'Inline' }).click()
  await long.locator('.chg-row.inl').first().waitFor({ state: 'attached' })
  assert.equal(await more.innerText(), 'Loading…')
  release()
  held = null
  await until(page, () => document.querySelectorAll('.chg-card[aria-label="zlong.txt"] .add').length > 2000)
  await settled()
  assert.equal(await added(), 4000)
  assert.equal(await long.locator('.no').evaluateAll(all => new Set(all.map(n => n.textContent).filter(Boolean)).size), 4000, 'no line twice')
  assert.ok(await page.getByRole('button', { name: 'Inline' }).evaluate(e => e.isConnected && e.getAttribute('aria-pressed') === 'true'))

  // The mode is the single-file editor's own; each file and all of them collapse.
  await reach('edited.txt')
  await card('edited.txt').locator('.chg-row.inl').first().waitFor()
  assert.equal(await card('edited.txt').locator('.chg-row.pair').count(), 0)
  assert.equal(await card('edited.txt').locator('.chg-row.inl.del, .chg-row.inl.add').count(), 2)
  await card('edited.txt').getByRole('button', { name: 'Collapse edited.txt' }).click()
  assert.equal(await card('edited.txt').locator('.chg-cbody').isVisible(), false)
  await page.getByRole('button', { name: 'Collapse all' }).click()
  assert.equal(await page.locator('.chg-row').count(), 0, 'a collapsed file is not held')
  assert.equal(await page.evaluate(() => document.activeElement.textContent), 'Expand all')
  assert.equal(await page.locator('.chg-cbody:visible').count(), 0)
  await page.getByRole('button', { name: 'Expand all' }).click()
  assert.equal(await page.locator('.chg-cbody:visible').count(), total)
  const described = await page.evaluate(async () => (await import('/workbench/lib/screen.js')).partOf('compare').describe(false))
  assert.deepEqual([described.view, described.selected], ['full diff', { files: 'all' }])

  // A path opens that file alone, in the same mode; Back and a reload keep the full diff.
  await card('edited.txt').locator('.chg-link').click()
  await page.locator('.chg-ebody .chg-row.inl.add').waitFor()
  await page.goBack()
  await cards.first().waitFor()
  await page.reload()
  await cards.first().waitFor()

  // The file list takes the keyboard too.
  await page.locator('.chg-file[title^="edited.txt"]').focus()
  await page.keyboard.press('Enter')
  await page.locator('.chg-ebody .chg-row').first().waitFor()
  assert.equal(await page.evaluate(() => /** @type {HTMLElement} */ (document.activeElement).dataset.key), 'file:edited.txt')

  // A comparison without changed files has no full diff: a link to it shows What changes.
  await page.goto(page.url().split('#')[0] + `#v=compare&ca=${commit}&cb=${commit}&cf=/`)
  await page.reload()
  await page.locator('.chg-home.active[data-key="page:overview"]').waitFor()
  assert.equal(await full.count(), 0)
  assert.equal(await page.locator('.chg-feed').count(), 0)

  // The graph and list switch works while a comparison loads.
  let answered
  const waits = new Promise(done => { answered = done })
  await page.route('**/*', async route => {
    const request = route.request()
    if (request.method() === 'POST' && /changes/i.test(request.url() + request.postData())) await waits
    await route.fallback().catch(() => {})
  })
  await page.goto(page.url().split('#')[0] + '#c=local&v=compare&cf=/')
  await page.reload()
  await page.getByText('Comparing…').waitFor()
  await page.getByRole('button', { name: 'Show as list' }).click()
  await page.getByRole('button', { name: 'Show as graph' }).waitFor()
  answered()
  await cards.first().waitFor()

  // The same page plans a run: the edits keep their diffs, beside what running them computes and why.
  const store = (fn, arg) => page.evaluate(`(async () => (${fn})(await import('/workbench/lib/store.js'), ${JSON.stringify(arg ?? null)}))()`)
  const go = page.locator('.plan-go'), notice = page.locator('.plan-notice')
  const settle = () => page.waitForFunction(() => document.querySelector('.chg-pane h3, .plan-same') && !document.querySelector('.plan-wait') && !document.querySelector('.chg-sum').textContent.includes('Planning'))
  await page.locator('.plan-open').click()
  await page.locator('.plan-go:enabled').waitFor()
  await page.locator('.plan-same').waitFor()   // no edit so far is of code
  assert.equal(await page.locator('#stage .chg-side:visible, #side:visible').count(), 1, 'one sidebar')
  await full.filter({ hasText: String(total) }).click()
  await cards.first().waitFor()
  await page.locator('.chg-home[data-key="page:overview"]').filter({ hasText: 'Execution plan' }).click()
  await page.locator('.plan-same').waitFor()
  // Its sidebar has the pages, then the targets, then the files, and says nothing of what there is none of. All of it scrolls as one.
  const heads = () => page.locator('.chg-side .chg-sec').evaluateAll(all => all.map(e => e.firstChild.nodeName === 'svg' ? e.childNodes[1].textContent : e.firstChild.textContent))
  assert.deepEqual(await heads(), ['Files', 'Tables', 'Files'])
  assert.deepEqual(await page.locator('.chg-side').evaluate(side => [side.querySelector('.chg-home').getBoundingClientRect().top < side.querySelector('.plan-pick').getBoundingClientRect().top,
    [...side.querySelectorAll('*')].filter(e => ['auto', 'scroll'].includes(getComputedStyle(e).overflowY)).length, getComputedStyle(side.querySelector('.plan-pick')).position]), [true, 0, 'static'])
  // The owner's warnings and its refusal are above the plan, which then cannot run.
  await page.route('**/Plan', async route => {
    const response = await route.fetch(), told = (await response.text()).replace(/"refused":(null|"[^"]*"),?/, '').replace(/"warnings":\[\]/, '"warnings":["reads a lot"],"refused":"too expensive"')
    await route.fulfill({ response, body: told })
  })
  write('pipeline.tlane', 'let nums = [1, 2, 3, 4]\n')
  await notice.getByText('too expensive').waitFor({ timeout: 15000 })
  await notice.getByText('reads a lot').waitFor()
  assert.deepEqual([await go.isDisabled(), await go.getAttribute('title')], [true, 'too expensive'])
  await page.unroute('**/Plan')
  await page.locator('.plan-target[data-target="pipeline.tlane:nums"]').or(page.locator('.plan-more')).first().click()
  if (!await page.locator('.plan-target[data-target="pipeline.tlane:nums"][aria-current]').count()) await page.locator('.plan-target[data-target="pipeline.tlane:nums"]').click()
  await page.locator('.plan-go:enabled').waitFor()
  await page.locator('.chg-pane h3').getByText('Will compute').waitFor()
  assert.deepEqual(await heads(), ['Files', 'Tables', 'Files', 'Will compute', 'Affected tables'])
  await page.locator('.chg-table .chg-link').getByText('pipeline.tlane').click()
  await page.locator('.chg-ebody .chg-row').first().waitFor()
  assert.deepEqual(await store(({ state }) => [state.changes.target, state.changes.file]), ['pipeline.tlane:nums', 'pipeline.tlane'], 'a diff is a part of the plan')
  await page.locator('.chg-home[data-key="page:overview"]').click()

  // An active run marks its operations in the list and the graph as it goes, and leaves the buttons in place.
  const op = await page.evaluate(async () => (await import('/workbench/lib/store.js')).state.data.tables.find(t => t.name === 'pipeline.tlane:nums').row.node)
  const doing = (state, rows, more = {}) => store(({ set }, run) => set({ run }), { branch: 'main', progress: { run: 'r2', state: 'Running', completed_rows: rows }, live: { completed_stages: 1, pending_stages: 2, ops: { [op]: { state, calls: 3, rows_sealed: rows } } }, ...more })
  await doing('Running', 7)
  const strip = page.locator('.plan-strip.live'), says = (...texts) => Promise.all(texts.map(text => strip.getByText(text, { exact: true }).waitFor()))
  await says('Running', '1/3 stages', '7 rows')
  assert.equal(await go.isVisible(), false)
  await page.locator('.plan-state.running').waitFor()
  const halt = await page.locator('.plan-strip.live').getByText('Stop').elementHandle()
  await page.getByLabel('Show as graph').click()
  await page.locator('.chg-graph .card').getByText('running, 7').waitFor()
  await doing('Done', 9)
  await page.locator('.chg-graph .card').getByText('done, 9').waitFor()
  assert.equal(await halt.evaluate(e => e.isConnected), true)
  await page.getByLabel('Show as list').click()
  // In the list too a new answer leaves the focus where it is.
  await halt.focus()
  await doing('Running', 10)
  await says('10 rows')
  assert.equal(await halt.evaluate(e => e === document.activeElement), true)
  // A run of another branch, of none that is known or of another target marks nothing, though it names the same operation;
  // neither does what failed in an operation that has changed since.
  const failure = call => ({ progress: { run: 'r2', state: { Failed: {} } }, failures: { 'pipeline.tlane:nums': [{ sequence: 1, ...(call ? { call } : {}), rows: [['a', 'no such clip']] }] } })
  const marked = page.locator('.plan-state, .chg-graph .card:is(.mark-running, .mark-failed)')
  for (const shape of ['Show as graph', 'Show as list']) {
    await page.getByLabel(shape).click()
    for (const more of [{ branch: 'dev' }, { branch: undefined }, { branch: 'try/main' }, { run_message: 'run pipeline.tlane' }, { run_message: 'continuous pipeline.tlane' },
      { ...failure(`r2/${op}/0`), run_message: 'run pipeline.tlane' }, failure('r2/before/0'), failure(null)]) {
      await doing('Running', 7, more)
      await page.waitForFunction(() => !document.querySelector('.plan-wait'))   // a run that ended is planned after
      assert.equal(await marked.count(), 0, `${shape}: ${JSON.stringify(more)}`)
      // Words that name no target of the project are somebody's own.
      for (const run_message of ['run nums', 'run fast']) {
        await doing('Running', 7, { run_message })
        await marked.first().waitFor()
      }
    }
    await doing('Failed', 7, failure(`r2/${op}/0`))
    await marked.first().waitFor()
  }
  // What stopped it stays said, and marked, with the ways on.
  await doing('Running', 9)
  await doing('Failed', 9, failure(`r2/${op}/0`))
  await page.locator('.plan-strip.failed').getByText(/^Failed: no such clip/).waitFor()
  assert.deepEqual(await page.locator('.plan-status button').allInnerTexts(), ['Retry', 'Errors'])
  await page.locator('.plan-state.failed').waitFor()
  // How it ended is of this branch: another one's run is not followed here, and going there and back forgets it.
  await store(({ set }) => set({ run: null }))
  await page.locator('.plan-status').getByText('Failed').waitFor()
  await store(({ state, set }) => { const { data } = state; set({ branch: 'dev', data: { ...data, branch: 'dev' } }); set({ branch: 'main', data }) })
  await go.waitFor()
  for (const state of ['Running', { Succeeded: 'c' }]) await doing('Done', 9, { branch: 'dev', progress: { run: 'r3', state } })
  await store(({ set }) => set({ run: null }))
  await settle()
  assert.equal(await page.locator('.plan-status').innerText(), '')
  // Nor can it be stopped or repeated from here, and it does not keep this branch from running.
  for (const state of ['Running', { Failed: {} }]) for (const branch of ['dev', undefined]) {
    await doing('Running', 9, { branch, progress: { run: 'r4', state } })
    await settle()
    await page.locator('.plan-go:enabled').waitFor()
    assert.deepEqual([await page.locator('.plan-status button, .plan-strip:is(.live, .failed)').count(), await page.evaluate(() => /** @type {any} */ (document.querySelector('.run-cap .run-stop')).hidden && /** @type {any} */ (document.querySelector('.run-ended')).hidden)], [0, true])
  }
  await store(({ set }) => set({ run: null }))
  await settle()
  // An earlier version's plan has no part in what runs at the head.
  assert.deepEqual(await page.evaluate(async () => {
    const { markLive } = await import('/workbench/views/changes/plan.js'), says = (data, state) => {
      const op = { id: 'n', inPlan: true, reasons: [] }
      markLive({ target: 'a.tlane', ops: [op], plan: { nodes: [{ id: 'n' }] }, after: { tables: [] }, summary: { plan_hash: 'p' } },
        { branch: 'main', plan_hash: 'p', progress: { run: 'r', state }, live: { ops: { n: { state: 'Running' } } }, failures: state === 'Running' ? {} : { x: [{ call: 'r/n/0' }] } }, { branch: 'main', head: 'h', ...data })
      return /** @type {any} */ (op).live?.status ?? null
    }
    return ['h', 'old'].flatMap(commit => ['Running', { Failed: {} }].map(state => says({ commit }, state)))
  }), ['running', 'failed', null, null])
  // A run that lands makes a pinned head an earlier version: the branch it then needs has a name at once.
  const names = await store(({ state, set }) => {
    const { data } = state, field = /** @type {any} */ (document.querySelector('.plan-run [name=branch]')), seen = [field.value]
    set({ data: { ...data, head: 'f'.repeat(64) } }); seen.push(field.value === `main-${data.commit.slice(0, 8)}`)
    set({ data }); seen.push(field.value)
    return seen
  })
  assert.deepEqual(names, ['', true, ''])

  // Changed files that could not be read are no "no local edits": nothing runs until they are.
  await page.route('**/*', route => /changes/i.test(new URL(route.request().url()).pathname.split('/').at(-1)) ? route.fulfill({ status: 404, body: '' }) : route.fallback())
  write('pipeline.tlane', 'let nums = [1, 2, 3, 4, 4]\n')
  await page.locator('#stage .state.error').getByText('The changed files could not be read').waitFor({ timeout: 15000 })
  assert.deepEqual([await go.isDisabled(), await page.locator('.chg-side .chg-file').count()], [true, 0])
  await page.locator('.plan-target[data-target="pipeline.tlane"]').click()
  await page.locator('#stage .state.error').getByText('The changed files could not be read').waitFor()
  assert.equal(await go.isDisabled(), true, 'nor is the failure kept as an empty list for the next target')
  await page.unroute('**/*')
  await page.locator('.plan-target[data-target="pipeline.tlane:nums"]').click()
  await page.locator('.plan-go:enabled').waitFor()
  assert.equal(await page.locator('.chg-file[title^="pipeline.tlane"]').count(), 1)

  // An edit that the shown plan does not know: the owner refuses, and the page shows the new plan instead.
  await store(({ set }) => set({ live: false }))
  await page.waitForTimeout(300)
  write('pipeline.tlane', 'let nums = [1, 2, 3, 4, 5]\n')
  let hash = null
  await page.route('**/Plan', async route => {
    const response = await route.fetch(), body = await response.text()
    hash = body.match(/"plan_hash":"(\w+)"/)?.[1]
    await route.fulfill({ response, body }).catch(() => {})   // the page may be past it
  })
  // The refusal may come while the page has no data, as during a switch: it still ends in the new plan.
  let refuse; const holds = new Promise(done => { refuse = done })
  await page.route('**/Run', async route => { await holds; await route.continue() })
  const refused = page.waitForResponse('**/Run'), pressed = page.waitForRequest('**/Run')
  await go.click()
  await pressed
  await page.evaluate(async () => { const { state, set } = await import('/workbench/lib/store.js'); Object.assign(globalThis, { kept: state.data }); set({ data: null }) })
  refuse()
  await page.locator('.toast.error').getByText('The plan has changed').waitFor()
  assert.ok((await refused).status() >= 400)
  await page.unroute('**/Run')
  await page.evaluate(async () => (await import('/workbench/lib/store.js')).set({ data: /** @type {any} */ (globalThis).kept }))
  // Auto-refresh is paused, and yet the diff, the program and the plan are all of the edit.
  await page.locator('.plan-go:enabled').waitFor()
  await page.locator('.chg-file[title^="pipeline.tlane"]').click()
  await page.locator('.chg-ebody .chg-row').getByText('[1, 2, 3, 4, 5]').first().waitFor()
  // A checkout that cannot be read anew says so and runs nothing, for no target, until it can.
  await page.route('**/PlanFingerprint', route => route.fulfill({ status: 404, body: '' }))
  write('pipeline.tlane', 'let nums = [1, 2, 3, 4, 5, 6]\n')
  await go.click()
  const unread = page.locator('#stage .state.error')
  for (const target of ['pipeline.tlane', 'pipeline.tlane:nums']) {
    await unread.getByText('The changed files could not be read').waitFor()
    assert.deepEqual([await go.isDisabled(), await page.locator('.chg-side .chg-file').count()], [true, 0])
    await page.locator(`.plan-target[data-target="${target}"]`).click()
  }
  await page.unroute('**/PlanFingerprint')
  await unread.getByRole('button', { name: 'Retry' }).click()
  await page.locator('.plan-go:enabled').waitFor()
  await page.locator('.chg-file[title^="pipeline.tlane"]').click()
  await page.locator('.chg-ebody .chg-row').getByText('[1, 2, 3, 4, 5, 6]').first().waitFor()
  const again = page.waitForRequest('**/Run')
  await go.click()
  assert.equal(JSON.parse((await again).postData()).expected_plan_hash, hash)
  await page.locator('.plan-status').getByText('Done').waitFor({ timeout: 15000 })
  const nodeOf = async () => page.evaluate(async () => (await import('/workbench/lib/store.js')).state.data.tables.find(t => t.name === 'pipeline.tlane:nums').row.node)
  await until(page, async () => (await import('/workbench/lib/store.js')).state.conn.status === 'ready')
  assert.notEqual(await nodeOf(), op, 'an edited operation has another ID, so what failed before the edit is not taken for it')
  await store(({ set }) => set({ live: true }))
  assert.deepEqual(errors.filter(text => !/status of 4\d\d/.test(text)), [])
  console.log('Full diff and Run Plan passed')
} finally {
  await browser?.close()
  session?.kill()
  rmSync(root, { recursive: true, force: true })
}
