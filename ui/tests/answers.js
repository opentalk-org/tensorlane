// The Workbench over a real server, where its answers were once misread: tables
// whose columns have producers of their own, times from SQL, commits while a
// table is followed, branch heads, a cleanup and a secret on screen.
// Run: node ui/tests/answers.js
import { chromium } from 'playwright-core'
import { execFileSync, spawn } from 'node:child_process'
import { strict as assert } from 'node:assert'
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { createInterface } from 'node:readline'
import { locateChromium, openTable, switchBranch, until } from './workbench.js'

const binary = resolve(process.env.TL_BIN || 'target/debug/tl')
const root = mkdtempSync(join(tmpdir(), 'tl-answers-')), cwd = join(root, 'orchard')
const env = { ...process.env, HOME: root, XDG_CONFIG_HOME: join(root, '.config') }
for (const name of ['TL_STORE', 'TL_BRANCH', 'TL_AUTH_TOKEN', 'TL_SERVER']) delete env[name]
const tl = (...args) => execFileSync(binary, args, { cwd, env, encoding: 'utf8', timeout: 45000 })
const flow = values => writeFileSync(join(cwd, 'flow.tlane'), `from "ops.py" import double, negate
let rows = [${values}]
let made = rows extend {
    twice = double(rows.value)
    less = negate(rows.value)
}
`)
let browser, session
try {
  execFileSync('git', ['init', '-q', cwd], { env })
  tl('init')
  writeFileSync(join(cwd, 'ops.py'), `def double(x: int) -> int:
    print("doubling")
    return x * 2
def negate(x: int) -> int:
    return -x
`)
  flow([1, 2, 3])
  tl('check', '--update-lock')
  tl('run', 'flow.tlane:made', '-m', 'Three')
  flow([1, 2, 3, 4])
  tl('run', 'flow.tlane:made', '-m', 'Four', '--branch', 'dev', '--from', 'main')
  session = spawn(binary, ['ui', '--port', '0', '--json'], { cwd, env, stdio: ['ignore', 'pipe', 'inherit'] })
  const line = await createInterface({ input: session.stdout })[Symbol.asyncIterator]().next()
  assert(!line.done, 'No Workbench URL')
  browser = await chromium.launch({ executablePath: locateChromium(env), headless: true, args: ['--disable-dev-shm-usage'] })
  const page = await browser.newPage({ viewport: { width: 1400, height: 900 } }), errors = []
  page.setDefaultTimeout(10000)
  page.on('pageerror', e => errors.push(e.message))
  await page.goto(JSON.parse(line.value).url)
  await page.locator('.card').first().waitFor()

  // Every operation that writes a column of a stored table is stored.
  const statuses = await page.evaluate(async () => (await import('/workbench/lib/store.js')).state.data.nodes.map(n => [n.name, n.status]))
  assert.deepEqual(statuses.filter(([name]) => /double|negate/.test(name)).map(([, status]) => status), ['stored', 'stored'], JSON.stringify(statuses))
  assert.deepEqual(statuses.filter(([, status]) => status === 'unstored'), [])

  // The drawer reads the times and operation names of SQL. A new server needs a moment for what an earlier process measured.
  await until(page, async () => (await (await import('/workbench/host.js')).db().sql('SELECT op FROM calls').all()).length >= 3)
  await page.locator('[data-tool="panel"]').click()
  const drawer = page.locator('#drawer')
  for (const [name, text] of [['Calls', /double/], ['Logs', /doubling/]]) {
    await drawer.locator('.dtab').filter({ hasText: name }).click()
    await drawer.locator('.drawer-body').filter({ hasText: text }).waitFor()
    assert.doesNotMatch(await drawer.innerText(), /Invalid Date|NaN/)
  }
  await page.locator('[data-tool="panel"]').click()

  // A followed table shows the rows of the commit that changed it. Its history is moved forward here too.
  await openTable(page, 'flow.tlane:made')
  const shown = page.locator('.page:not([hidden]) .dgrid .tr')
  await shown.nth(2).waitFor()
  const before = await shown.count()
  const watched = branch => page.waitForRequest(r => /\/(Watch|Subscribe)$/.test(r.url()) && r.postData()?.includes(`"${branch}"`))
  const watching = watched('main')
  await page.getByRole('button', { name: 'Follow live' }).click()
  await watching
  await page.evaluate(async () => {
    const { db } = await import('/workbench/host.js')
    await db().branch('main').fastForward((await db().branches()).find(b => b.name === 'dev').commit)
  })
  await shown.nth(before).waitFor()
  assert.equal(await shown.count(), before + 1)
  // Following goes on where the page goes: on another branch it hears of that one.
  const moved = watched('dev')
  await switchBranch(page, 'dev')
  await moved
  const back = watched('main')
  await switchBranch(page, 'main')
  await back
  await page.getByRole('button', { name: /^Following/ }).click()

  // A branch that is behind moves forward to a run that succeeded.
  flow([1, 2, 3, 4, 5])
  tl('run', 'flow.tlane:made', '-m', 'Five')
  await page.reload()
  await page.locator('[data-view="history"]').click()
  const dev = page.locator('.hist-branches tbody tr').filter({ hasText: 'dev' })
  await dev.getByRole('button', { name: 'Fast-forward dev to main' }).click()
  await page.getByText(/^dev now at /).waitFor()

  // The next page of rows belongs to the version of the first. It is given up once the table moves on.
  const many = Array.from({ length: 300 }, (_, i) => i)
  flow(many)
  tl('run', 'flow.tlane:made', '-m', 'Many')
  await page.reload()
  await openTable(page, 'flow.tlane:made')
  const loaded = text => page.locator('.page:not([hidden]) .tfoot').filter({ hasText: text }).waitFor()
  await loaded('250 of 300 rows loaded')
  let hold, held = new Promise(resolve => { hold = resolve })
  await page.route('**/Inspect', route => hold ? (hold(route), hold = null) : route.continue())
  await page.locator('.page:not([hidden]) .dgrid').hover()
  await page.mouse.wheel(0, 1e5)
  const stale = await held, ended = page.waitForEvent('requestfailed', request => request === stale.request())
  flow([...many, 300])
  tl('run', 'flow.tlane:made', '-m', 'One more')
  await ended
  await loaded('250 of 301 rows loaded')
  await page.unrouteAll({ behavior: 'ignoreErrors' })

  // Following moves the rows past the loaded version. Picking that version shows it again, and ends following.
  const first = await page.evaluate(async () => {
    const { set, state } = await import('/workbench/lib/store.js')
    set({ live: false })
    return state.data.commit
  })
  const again = watched('main')
  await page.getByRole('button', { name: 'Follow live' }).click()
  await again
  flow([...many, 300, 301])
  tl('run', 'flow.tlane:made', '-m', 'Another')
  await loaded(/of 302 rows loaded/)
  assert.equal(await page.evaluate(async () => (await import('/workbench/lib/store.js')).state.data.commit), first)
  await page.evaluate(async first => (await import('/workbench/host.js')).show(first), first)
  await loaded(/of 301 rows loaded/)
  await page.getByRole('button', { name: 'Follow live' }).waitFor()
  await page.evaluate(async () => { (await import('/workbench/lib/store.js')).set({ live: true, commit: null }) })

  // What a cleanup shows and must match is one dry run, whatever the page had read before. The answer says what went.
  const asked = []
  let stamp = 7, deleted = 2048, ttl = 30 * 86400
  await page.route('**/Storage', async route => {
    if (!route.request().postDataJSON().Usage) return route.continue()
    const { Storage: usage } = JSON.parse((await (await route.fetch()).text()).split('\n')[0])
    Object.assign(usage, { can_delete: true, auto: true, free: { bytes: 9216, failed_runs: null, stamp: 1 } })
    Object.assign(usage.policy, { mode: 'ttl', ttl: 30 * 86400 })
    await route.fulfill({ body: `${JSON.stringify({ Storage: usage })}\n"Done"\n` })
  })
  await page.route('**/Maintenance', route => {
    const { Gc: gc } = route.request().postDataJSON(), said = changes => route.fulfill({ body: [...changes.map(Change => ({ Change })), 'Done'].map(line => JSON.stringify(line) + '\n').join('') })
    if (!gc) return said([{ Policy: { mode: 'ttl', ttl } }])
    asked.push([gc.dry_run, gc.stamp ?? null])
    const candidate = { execution: 'e'.repeat(64), bytes: 4096, rebuild_usd: null, break_even_days: null, reason: '', eligible_at: 1 }
    said([{ Collection: { reclaimable_bytes: 4096, deleted_bytes: gc.dry_run ? 0 : deleted, stamp } },
      ...gc.dry_run ? [{ Candidate: { ...candidate, port: 'gone', selected: true } }, { Candidate: { ...candidate, port: 'stays', selected: false } }] : []])
  })
  await page.locator('[data-view="storage"]').click()
  assert.match(await page.locator('.fleet-strip').filter({ hasText: 'Runs' }).innerText(), /every day/)
  const cleanUp = () => page.locator('.viewbar').getByRole('button', { name: 'Free up 9 KiB' }).click()
  const confirmed = page.locator('dialog').getByRole('button', { name: 'Free up 4 KiB' })
  await cleanUp()
  await confirmed.waitFor()
  assert.match(await page.locator('dialog').innerText(), /versions older than 30 days[\s\S]*gone/)
  assert.doesNotMatch(await page.locator('dialog').innerText(), /stays/)
  await confirmed.click()
  await page.getByText('Freed 2 KiB').waitFor()
  assert.deepEqual(asked, [[true, null], [false, 7]])
  // Nothing went: what could have gone is not what went.
  deleted = 0
  await cleanUp()
  await confirmed.click()
  await page.getByText('Freed 0 B').waitFor()
  // A rule that changed since the dialog opened might take more than it shows.
  await cleanUp()
  await confirmed.waitFor()
  ttl = 86400
  await confirmed.click()
  await page.getByText(/The cleanup rule has changed/).waitFor()
  await page.evaluate(() => /** @type {HTMLDialogElement} */ (document.querySelector('dialog.modal[open]')).close())
  assert.equal(asked.filter(([dry]) => !dry).length, 2)
  // Without a stamp nothing holds the cleanup to what was shown.
  stamp = null
  await cleanUp()
  await page.getByText(/space cannot be freed safely/).waitFor()
  assert.equal(await page.locator('dialog.modal[open]').count(), 0)
  assert.equal(asked.filter(([dry]) => !dry).length, 2)

  await page.unrouteAll({ behavior: 'ignoreErrors' })

  // What another reads of this screen has no secret, wherever it stands.
  const secret = 'tl_' + 'k'.repeat(40)
  const seen = await page.evaluate(async secret => {
    const { dialog } = await import('/workbench/shell/dialog.js'), { h } = await import('/workbench/lib/h.js')
    const { describe } = await import('/workbench/screen/state.js')
    const marked = h('pre', { 'data-secret': '' }, 'plain-secret')
    dialog('Token', h('div', h('p', 'Copy it: ' + secret), marked))
    getSelection().selectAllChildren(marked)
    return describe(true)
  }, secret)
  assert.match(seen.dialog.text, /Copy it: \(hidden\)/)
  assert.equal(seen.highlighted, '(hidden)')
  assert.doesNotMatch(JSON.stringify(seen), /plain-secret|tl_k/)

  const field = await page.evaluate(async secret => {
    const { dialog } = await import('/workbench/shell/dialog.js'), { h } = await import('/workbench/lib/h.js'), { toast } = await import('/workbench/shell/toast.js')
    const { describe, summary } = await import('/workbench/screen/state.js'), { perform } = await import('/workbench/screen/show.js')
    document.querySelectorAll('dialog').forEach(one => one.remove())
    // A field inside a secret, an error that quotes one, and a token where the text is cut.
    const input = h('input', { value: 'typed-secret' })
    dialog(secret, h('div', h('p', 'x'.repeat(19990) + ' ' + secret), h('div', { 'data-secret': '' }, 'plain-secret', input)))
    toast('Refused plain-secret and ' + secret, 'error')
    input.focus()
    input.select()
    const full = await describe(true), { redacted } = await import('/workbench/lib/screen.js')
    document.getElementById('stagewrap').append(h('div.state.error', h('p', 'No table ' + secret)))
    const failed = await perform({ page: 'history' })
    document.querySelector('#stagewrap > .state.error').remove()
    return { full, failed, summary: summary(), prefixed: redacted('prefix_' + secret) }
  }, secret)
  assert.equal(field.prefixed, 'prefix_(hidden)')
  assert.equal(field.full.highlighted, '(hidden)')
  assert.equal(field.full.dialog.title, '(hidden)')
  assert.equal(field.failed.error, 'No table (hidden)')
  assert.doesNotMatch(JSON.stringify(field), /plain-secret|typed-secret|tl_/)
  // The same as `tl ui` hears it: what a command failed with, and the line about the tab.
  const heard = (...args) => { try { return tl('ui', ...args) } catch (error) { return error.stdout + error.stderr } }
  assert.match(heard('show', secret), /no table, operation or file \(hidden\)/)
  await page.evaluate(async secret => (await import('/workbench/lib/store.js')).go.page(`page:9/${secret}`), secret)
  await page.evaluate(async secret => (await import('/workbench/screen/port.js')).rename('Ann ' + secret), secret)
  let tabs
  for (const end = Date.now() + 10000; !(tabs = heard('tabs', '--json')).includes('Ann (hidden)');) assert(Date.now() < end, tabs)
  assert.doesNotMatch(tabs, /tl_k/)

  assert.deepEqual(errors, [])
  console.log('Server answers passed')
} finally {
  await browser?.close()
  session?.kill('SIGTERM')
  await new Promise(done => session ? session.once('exit', done) : done())
  rmSync(root, { recursive: true, force: true })
}
