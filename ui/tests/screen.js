// `tl ui tabs|state|show|link`: what people have open, and controlling it.
// Anna uses two tabs on this machine, Bob one from the network address, where
// plain http has no clipboard or random UUIDs; his browser has no shared workers.
// Run: node ui/tests/screen.js
import { chromium } from 'playwright-core'
import { execFile, execFileSync, spawn } from 'node:child_process'
import { strict as assert } from 'node:assert'
import { appendFileSync, copyFileSync, mkdtempSync, writeFileSync, rmSync, mkdirSync } from 'node:fs'
import { networkInterfaces, tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { createInterface } from 'node:readline'
import { locateChromium, until } from './workbench.js'
import { server } from '../../sdks/js/index.js'
import { shows } from './fixtures/show.js'

const binary = resolve(process.env.TL_BIN || 'target/debug/tl')
const root = mkdtempSync(join(tmpdir(), 'tl-screen-')), orchard = join(root, 'orchard'), meadow = join(root, 'plots/meadow')
const env = { ...process.env, HOME: root, XDG_CONFIG_HOME: join(root, '.config') }
for (const name of ['TL_STORE', 'TL_BRANCH', 'TL_AUTH_TOKEN', 'TL_SERVER', 'TL_UI_AS']) delete env[name]
const tl = (cwd, ...args) => execFileSync(binary, args, { cwd, env, encoding: 'utf8', timeout: 30000 })

/** Run `tl ui …`; never throws, so a refusal can be checked. */
const ui = (args, { cwd = root, more = {} } = {}) => new Promise(done => execFile(binary, ['ui', ...args], { cwd, env: { ...env, ...more }, timeout: 60000 },
  (error, stdout, stderr) => done({ code: error ? error.code : 0, text: stdout + stderr })))
const answer = async (args, options) => {
  const { code, text } = await ui([...args, '--json'], options)
  assert.equal(code, 0, `tl ui ${args.join(' ')}: ${text}`)
  return JSON.parse(text)
}
const refused = async (args, words, options) => {
  const { code, text } = await ui(args, options)
  assert.notEqual(code, 0, `tl ui ${args.join(' ')} should fail: ${text}`)
  assert.match(text, words)
}

let browser, session
/** An app opens in a tab, works there unchanged and reaches nothing of the Workbench. */
async function apps(page, show, on, refused) {
  const opened = await show('--app', 'rate', '--project', 'orchard')
  assert.deepEqual([opened.page, opened.app, opened.status], ['app', 'rate', 'running'])
  const inside = () => page.frames().find(f => f.url() === opened.address)
  const found = await inside().evaluate(async home => {
    const attempt = async work => { try { return await work() } catch { return 'refused' } }
    localStorage.setItem('kept', 'yes')
    return {
      own: await (await fetch('/echo', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: 'typed' })).text(),
      kept: localStorage.getItem('kept'),
      read: await attempt(async () => (await fetch(home + '/mode.json')).status),
      write: await attempt(async () => (await fetch(home + '/v1/orchard/Program', { method: 'POST', body: JSON.stringify({ branch: 'main', name: 'rate', change: 'Stop' }) })).status),
      page: await attempt(() => parent.document.title),
      leave: await attempt(() => { top.location.href = 'about:blank'; return 'left' }),
    }
  }, new URL(page.url()).origin)
  assert.deepEqual(found, { own: 'typed', kept: 'yes', read: 'refused', write: 403, page: 'refused', leave: 'refused' })

  // It keeps what was typed while another tab is shown; `×` closes only the tab.
  await inside().locator('textarea').fill('my answer')
  await show('nums')
  await page.getByRole('tab', { name: 'rate' }).click()
  assert.equal(await inside().locator('textarea').inputValue(), 'my answer')
  await page.getByRole('tab', { name: 'rate' }).getByTitle('Close').click()
  assert.equal(await page.locator('.app-frame').count(), 0)
  assert.equal((await show('--app', 'rate')).address, opened.address)
  await page.getByRole('button', { name: 'Stop' }).click()
  await page.getByText('rate is not running').waitFor()
  // Loading its address again shows the tab, but never starts a program.
  await page.reload()
  await page.getByRole('button', { name: 'Start' }).waitFor()
  await refused(['show', '--app', 'broken', ...on], /stopped while starting/)
  assert.match(await page.locator('.app-output').innerText(), /no model file/)
  await refused(['show', '--app', 'nope', ...on], /stopped while starting/)
  await page.locator('.side-nav [data-open="apps"]').click()
  await page.locator('.apps-card').first().waitFor()
  assert.deepEqual(await page.locator('.apps-card-head strong').allInnerTexts(), ['broken', 'rate'])
  assert.equal(await page.getByRole('button', { name: 'Open', exact: true }).count(), 2)
}

/** The same window from a script, through the SDK. */
async function sdk(origin, tab) {
  const window = server(origin)
  const all = await window.projects()
  assert.deepEqual(all.map(p => p.name).sort(), ['orchard', 'plots/meadow'])
  let found
  do found = await window.search('hay'); while (found.pending)
  assert.deepEqual(found.results.filter(r => r.kind === 'table').map(r => [r.project, r.name]), [['plots/meadow', 'pipeline.tlane:hay']])
  assert.deepEqual((await window.dependencies()).edges, [])
  assert.deepEqual((await window.impact('orchard')).projects, [])
  await assert.rejects(window.impact('nope'), { name: 'NotFound' })
  assert((await window.screen.tabs()).some(t => t.tab === tab))
  assert.equal((await window.screen.show('nums', { tab, project: 'orchard' })).table, 'pipeline.tlane:nums')
  assert((await window.screen.state({ tab, full: true })).rows.length > 0)
  await assert.rejects(window.screen.show('num', { tab }), /no table, operation or file num/)
  const { apps } = window.project('orchard')
  const port = await apps.start('rate')
  assert.equal(await apps.status('rate'), port)
  await apps.stop('rate')
  assert.equal(await apps.status('rate'), null)
  await assert.rejects(apps.start('broken'), e => /no model file/.test(String(/** @type {any} */ (e).output)))
}

/** The page removes a project's data only once its name is typed. */
async function removal(page, origin) {
  await page.goto(origin + '/?projects')
  const hay = page.locator('.pj-row').filter({ hasText: 'meadow' })
  await page.getByLabel('More actions for plots/meadow').click()
  await page.getByText('Remove data…').click()
  const go = page.locator('dialog, .dialog').getByRole('button', { name: 'Remove data' })
  await page.getByPlaceholder('plots/meadow').fill('meadow')
  assert(await go.isDisabled())
  await page.getByPlaceholder('plots/meadow').fill('plots/meadow')
  await go.click()
  await page.getByText('Removed the Tensorlane data of plots/meadow').waitFor()
  await hay.filter({ hasText: 'never' }).waitFor()
  assert.deepEqual((await server(origin).projects()).map(p => [p.name, p.state]), [['orchard', 'open'], ['plots/meadow', 'empty']])
  assert.equal((await server(origin).project('orchard').table('pipeline.tlane:nums').rows()).rows.length, 4)
}

/** Anna's pages: only the one she used last has the focus, as in a window; headless ones all claim it. */
function focusOne() {
  document.hasFocus = () => sessionStorage.getItem('test.focus') === '1'
}
/** Shown lines are all in view, scrolled to once and marked until a click; then the reader's place is kept. */
async function codeMarks(page, show, rerun) {
  const range = answer => answer.lines.match(/\d+/g).map(Number)
  const [from, to] = range(await show('ops/notes.py:115-140'))
  assert(from < 115 && to > 140, `115-140 in the middle of ${from}-${to}`)
  const tall = range(await show('ops/notes.py:20-150'))[0]
  assert(tall >= 18 && tall <= 20, `a long range starts at its first line, not ${tall}`)
  const box = page.locator('.codewrap:visible'), place = () => box.evaluate(el => el.scrollTop)
  const put = y => box.evaluate((el, y) => new Promise(done => { el.addEventListener('scroll', () => done(null), { once: true }); el.scrollTop = y }), y)
  const visit = async () => {
    await page.evaluate(() => { location.hash = '#tab=lineage' })
    await page.locator('.graph').waitFor()
    await page.goBack()
    await box.waitFor()
  }
  // Opening the tab again does not scroll back to what was shown.
  await put(100)
  await visit()
  assert.equal(await place(), 100)
  await show('ops/notes.py:20-150')
  assert.equal(await page.locator('.ln.sel').count(), 131)
  await put(100)
  await page.mouse.click(1200, 500)
  assert.equal(await page.locator('.ln.sel').count(), 0)
  assert.equal(await place(), 100)
  await visit()
  assert.deepEqual([await page.locator('.ln.sel').count(), await place()], [0, 100])
  // A new run redraws the file.
  for (const more of [2, 1]) { rerun(more); await show('ops/notes.py') }
  assert.deepEqual([await page.locator('.ln.sel').count(), await place()], [0, 100])
  // The same lines can be shown again.
  assert.equal((await show('ops/notes.py:115-140')).marked, '115-140')
}
async function serve(port) {
  session = spawn(binary, ['ui', '--scan', root, '--host', '0.0.0.0', '--port', String(port), '--json'], { cwd: root, env, stdio: ['ignore', 'pipe', 'inherit'] })
  const line = await createInterface({ input: session.stdout })[Symbol.asyncIterator]().next()
  assert(!line.done, 'No Workbench URL')
  return Number(new URL(JSON.parse(line.value).url).port)
}
const listed = async () => (await answer(['tabs', '--all'])).tabs
async function untilTabs(test, what) {
  for (const end = Date.now() + 15000; ;) {
    const { code, text } = await ui(['tabs', '--all', '--json']), tabs = code === 0 ? JSON.parse(text).tabs : []
    if (test(tabs)) return tabs
    assert(Date.now() < end, `${what}: ${JSON.stringify(tabs)}`)
    await new Promise(r => setTimeout(r, 100))
  }
}

try {
  execFileSync('git', ['init', '-q', root], { env })
  for (const dir of [orchard, meadow]) { mkdirSync(dir, { recursive: true }); tl(dir, 'init') }
  mkdirSync(join(orchard, 'ops'))
  writeFileSync(join(orchard, 'ops/notes.py'), Array.from({ length: 200 }, (_, i) => `x${i + 1} = ${i}`).join('\n'))
  for (const name of ['rate', 'broken']) {
    copyFileSync(new URL('./fixtures/app.py', import.meta.url), join(orchard, name + '.py'))
    appendFileSync(join(orchard, 'tl.toml'), `\n[app.${name}]\nentry = "${name}.py"\n`)
  }
  const run = (dir, text, ...tables) => { writeFileSync(join(dir, 'pipeline.tlane'), text); return JSON.parse(tl(dir, '--json', 'run', ...tables.map(t => 'pipeline.tlane:' + t))) }
  const first = run(orchard, 'let nums = [1, 2]\nlet more = [1]\n', 'nums', 'more')
  run(orchard, 'let nums = [5, 3, 9]\nlet more = [1]\n', 'nums', 'more')
  run(meadow, 'let hay = [7]\n', 'hay')

  await refused(['state'], /no `tl ui` is running/)
  const port = await serve(0), origin = `http://127.0.0.1:${port}`
  const lan = Object.values(networkInterfaces()).flat().find(a => a && a.family === 'IPv4' && !a.internal)?.address
  const away = lan ? `http://${lan}:${port}` : origin
  browser = await chromium.launch({ executablePath: locateChromium(env), headless: true, args: ['--disable-dev-shm-usage'] })
  const annas = await browser.newContext({ viewport: { width: 1440, height: 900 } }), bobs = await browser.newContext({ viewport: { width: 1440, height: 900 } })
  await bobs.addInitScript(() => { delete (/** @type {any} */ (globalThis)).SharedWorker })
  await annas.addInitScript(focusOne)
  const errors = []
  const open = async (context, url) => {
    const page = await context.newPage()
    page.setDefaultTimeout(10000)
    page.on('pageerror', e => errors.push(e.message))
    await page.goto(url)
    return page
  }
  /** Click into one of Anna's pages: the others lose the focus. */
  const use = async page => {
    for (const other of annas.pages()) if (other !== page) await other.evaluate(() => {
      const had = sessionStorage.getItem('test.focus') === '1'
      sessionStorage.setItem('test.focus', '0')
      if (had) dispatchEvent(new Event('blur'))
    })
    await page.evaluate(() => { sessionStorage.setItem('test.focus', '1'); dispatchEvent(new Event('focus')) })
  }
  const idOf = page => page.evaluate(() => sessionStorage.getItem('tensorlane.tab'))

  // With no tab open the answer is a link that opens the target.
  const none = await ui(['show', 'nums', '--where', 'value > 4'], { cwd: orchard })
  assert.notEqual(none.code, 0)
  const link = /http:\S+/.exec(none.text)?.[0]
  assert(link?.includes('project=orchard'), none.text)
  const one = await open(annas, link.replace(/\/\/[^/]+/, `//127.0.0.1:${port}`))
  await one.locator('.dgrid .tr').first().waitFor()
  await until(one, () => /** @type {any} */ (document.querySelector('.where'))?.value === 'value > 4')

  // One person: nothing has to be named.
  const alone = await answer(['state'])
  assert.equal(alone.table, 'pipeline.tlane:nums')
  assert.equal(alone.filter, 'value > 4')
  assert.equal(alone.project, 'orchard')
  assert(!('rows' in alone), 'rows only with --full')
  const full = await answer(['state', '--full'])
  assert.deepEqual(full.rows.map(r => r.value), [5, 9])

  // Names are given in the page and shared by the browser's tabs.
  const name = async (page, value) => {
    await page.locator('[data-tool=agent]').click()
    await page.getByLabel('Your name').fill(value)
    const command = await page.getByLabel('On this server').inputValue()
    await page.locator('#dismiss').click()
    return command
  }
  assert.equal(await name(one, 'anna'), 'tl ui link anna')
  const two = await open(annas, `${origin}/?project=orchard`)
  const bob = await open(bobs, `${away}/?project=plots%2Fmeadow`)
  assert.equal(await name(bob, "bob o'neil"), "tl ui link 'bob o'\\''neil'")
  const tabs = await untilTabs(t => t.length === 3 && t.every(x => x.project) && t.some(x => x.person.startsWith('bob')), 'three named tabs')
  assert.deepEqual(tabs.map(t => t.person).sort(), ['anna', 'anna', "bob o'neil"])
  assert.equal(new Set(tabs.map(t => t.tab)).size, 3)

  // Two people: an unclear command names them and touches nobody's screen.
  const before = await bob.evaluate(() => location.href)
  await refused(['show', '--history'], /several people.*anna.*bob o'neil/)
  await refused(['show', '--history', '--as', 'carol'], /carol has no open Workbench tab/)
  assert.equal(await bob.evaluate(() => location.href), before)

  // A linked person's last used tab is the one that moves.
  await answer(['link', 'Anna'])
  await use(two)
  const used = await idOf(two)
  await untilTabs(t => t.find(x => x.person === 'anna').tab === used, 'the used tab first')
  const shown = await answer(['show', 'ops/notes.py:115-140'])
  assert.equal(shown.tab, used)
  assert.equal(shown.marked, '115-140')
  assert.equal(await two.locator('.ln.sel').count(), 26)
  await codeMarks(two, target => answer(['show', target, '--tab', used]), more => run(orchard, `let nums = [5, 3, 9]\nlet more = [${more}]\n`, 'nums', 'more'))
  assert.equal((await answer(['tabs'])).tabs.length, 2)
  // Leaving for the terminal keeps it; a tab that only opened, or that was moved from here, does not take over.
  await two.evaluate(() => { sessionStorage.setItem('test.focus', '0'); dispatchEvent(new Event('blur')) })
  await answer(['show', '--project', 'plots/meadow', '--tab', await idOf(one)])
  const third = await open(annas, `${origin}/?project=orchard`)
  await untilTabs(t => t.length === 4 && t.every(x => x.project), 'a tab in the background')
  assert.equal((await answer(['show', 'ops/notes.py:115-140'])).tab, used)
  await third.close()
  await answer(['show', 'nums', '--where', 'value > 4', '--project', 'orchard', '--tab', await idOf(one)])
  await untilTabs(t => t.length === 3, 'three tabs again')
  await two.goBack()
  await two.locator('.graph').waitFor()
  await use(two)

  // Overrides: a name, the environment, a tab, everyone.
  assert.equal((await answer(['state', '--as', "bob o'neil"])).project, 'plots/meadow')
  assert.equal((await answer(['state'], { more: { TL_UI_AS: "Bob O'Neil" } })).project, 'plots/meadow')
  assert.equal((await answer(['state', '--tab', await idOf(one)])).table, 'pipeline.tlane:nums')
  const all = await answer(['show', '--history', '--all'])
  assert.deepEqual(all.tabs.map(t => [t.person, t.page]), [['anna', 'history'], ["bob o'neil", 'history']])

  // Tables: filter and sort, a column, one row; refusals say what exists.
  const onTwo = ['--tab', await idOf(two)]
  const show = (...args) => answer(['show', ...args, ...onTwo])
  const sorted = await show('nums', '--sort', 'value', '--desc')
  assert.equal(sorted.sort, 'value desc')
  assert.deepEqual((await answer(['state', '--full', ...onTwo])).rows.map(r => r.value), [9, 5, 3])
  assert.equal((await show('nums.value')).cell.column, 'value')
  const row = await show('pipeline.tlane:nums', '--row', '2')
  assert.equal(row.open_row.value, 9)
  // The rows above it stay in the grid.
  assert.equal((await answer(['state', '--full', ...onTwo])).rows[0]._pos, 0)
  assert.equal((await show('nums', '--row', row.open_row._id)).open_row._pos, 2)
  await refused(['show', 'num', ...onTwo], /no table, operation or file num.*pipeline\.tlane:nums/)
  await refused(['show', 'nums', '--sort', 'nope', ...onTwo], /no column nope, it has .*value/)
  await refused(['show', 'ops/notes.py:900', ...onTwo], /has 200 lines/)

  // Graph, SQL, the drawer, runs and comparisons.
  const card = await show('nums', '--graph')
  assert.equal(card.selected.card, 'pipeline.tlane:nums')
  const query = await show('--sql', 'SELECT value FROM "pipeline.tlane:nums" WHERE value < 4')
  assert.match(query.result, /^1 row,/)
  await refused(['show', '--sql', 'SELEC 1', ...onTwo], /parser error/)
  assert.equal((await show('--errors')).drawer.tab, 'errors')
  const older = await show('nums', '--run', first.commit)
  assert.equal(older.run.commit, first.commit)
  assert.match(older.in_view, /of 2 rows/)
  const changes = await show('--changes', first.commit, 'latest', 'pipeline.tlane')
  assert.deepEqual(changes.files, ['pipeline.tlane +1 -1'])
  assert.equal((await show('--changes', first.commit, 'latest', 'nums')).selected.table, 'pipeline.tlane:nums')
  // An active run started outside the tab can be opened by full ID or prefix, even while pinned to an earlier commit.
  const gate = join(root, 'gate')
  writeFileSync(join(orchard, 'ops/wait.py'), `import os, time\ndef wait(x: int) -> int:\n    while not os.path.exists(${JSON.stringify(gate)}): time.sleep(0.05)\n    return x\n`)
  writeFileSync(join(orchard, 'wait.tlane'), 'from "ops/wait.py" import wait\nlet seed = [1]\nlet held = wait(seed.value)\n')
  tl(orchard, 'check', '--update-lock')
  const going = await server(origin).project('orchard').run('wait.tlane:held')
  try {
    await show('nums', '--run', first.commit)
    const liveView = await show('--run', going.id)
    assert.deepEqual([liveView.page, liveView.run.showing, liveView.run.active], ['changes', 'the active run', going.id])
    await show('nums', '--run', first.commit)
    const byPrefix = await show('--run', going.id.slice(0, 8), '--graph')
    assert.deepEqual([byPrefix.page, byPrefix.run.showing, byPrefix.run.active], ['graph', 'the active run', going.id])
    await refused(['show', '--changes', going.id, 'latest', ...onTwo], /still running/)
  } finally { writeFileSync(gate, 'go'); await going.wait() }
  await shows({ page: two, tab: onTwo[1], origin, orchard, tl, start: (...args) => spawn(binary, args, { cwd: orchard, env, stdio: 'ignore' }) })
  for (const page of ['storage', 'fleet', 'projects']) assert.equal((await show('--' + page)).page, page)

  // Another project, by name or from the working directory; a run made since is included.
  assert.equal((await show('hay', '--project', 'plots/meadow')).table, 'pipeline.tlane:hay')
  // A hidden tab does not follow the project by itself.
  await one.evaluate(() => { Object.defineProperty(document, 'hidden', { get: () => true }); document.dispatchEvent(new Event('visibilitychange')) })
  run(orchard, 'let nums = [5, 3, 9, 11]\nlet more = [1]\n', 'nums', 'more')
  const newest = await answer(['show', 'nums', '--tab', await idOf(one)], { cwd: orchard })
  assert.match(newest.in_view, /of 4 rows/)
  const file = await answer(['show', join(orchard, 'ops/notes.py') + ':7', ...onTwo])   // two shows the meadow
  assert.deepEqual([file.project, file.file, file.marked], ['orchard', 'ops/notes.py', '7'])

  // An HTML page reads tables, describes itself and says what was blocked.
  writeFileSync(join(root, 'report.html'), `<!doctype html><title>Report</title><p id="n"></p><script src="https://cdn.invalid/x.js"></script>
    <script>tl.connect().sql('SELECT count(*) AS n FROM "pipeline.tlane:nums"').first().then(r => { document.getElementById('n').textContent = r.n + ' numbers' }); tl.describe(() => ({ picked: 3 }))</script>`)
  const report = await answer(['show', join(root, 'report.html'), '--project', 'orchard', ...onTwo])
  assert.equal(report.text, '4 numbers')
  assert.equal(report.picked, 3)
  assert.match(report.errors.join(), /cdn\.invalid.*self-contained/)
  await refused(['show', '/screen/none.html', ...onTwo], /cannot read/)

  await apps(two, show, onTwo, refused)
  await sdk(origin, await idOf(two))

  // A duplicated tab copies the session, but not the tab's ID.
  const [copy] = await Promise.all([annas.waitForEvent('page'), one.evaluate(() => { open(location.href) })])
  await untilTabs(t => t.length === 4 && new Set(t.map(x => x.tab)).size === 4, 'a tab of its own')
  await copy.close()
  const closed = await untilTabs(t => t.length === 3, 'the closed tab gone')
  assert(closed.some(t => t.tab === onTwo[1]))

  // Waiting tabs leave room for pages that load.
  const post = (route, body, signal) => fetch(`${origin}/screen/${route}`, { method: 'POST', body: JSON.stringify(body), signal })
  const stop = new AbortController()
  for (let i = 0; i < 40; i++) {
    await post('report', { client: 'c' + i, browser: 'b', tabs: [] })
    post('poll', { client: 'c' + i }, stop.signal).catch(() => {})
  }
  const started = Date.now()
  await Promise.all(Array.from({ length: 16 }, () => fetch(origin + '/mode.json').then(r => r.json())))
  assert(Date.now() - started < 5000, 'requests waited for idle tabs')
  stop.abort()

  // The tabs find a restarted server by themselves.
  // It is killed, so the record of its address stays, and focus changes meanwhile are reported before any poll.
  session.kill('SIGKILL')
  await new Promise(done => session.once('exit', done))
  await refused(['state'], /no `tl ui` is running/)
  assert.equal(await serve(port), port)
  const back = await untilTabs(t => t.length === 3, 'the tabs back after a restart')
  assert.deepEqual(back.map(t => t.tab).sort(), closed.map(t => t.tab).sort())
  for (const page of [one, two]) await use(page)
  assert.equal((await answer(['state'])).tab, used)
  await answer(['show', '--history', '--all'])
  assert.deepEqual(errors, [])
  assert.equal((await listed()).length, 3)
  await removal(two, origin)
  assert.deepEqual(errors, [])
  console.log('Screen commands: people, tabs, tables, code, graph, SQL, runs, changes, projects, pages, the SDK, restart and removal passed')
} finally {
  await browser?.close()
  session?.kill('SIGINT')
  rmSync(root, { recursive: true, force: true })
}
