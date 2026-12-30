// The Storage page over a real store: tables with their versions, the cleanup
// rule and deleting one table. Data must be an hour old before a rule frees
// it, so the one free action is tried on an answer changed to have some.
// Run: node ui/tests/storage.js
import { chromium } from 'playwright-core'
import { execFileSync, spawn } from 'node:child_process'
import { strict as assert } from 'node:assert'
import { mkdirSync, mkdtempSync, writeFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { createInterface } from 'node:readline'
import { locateChromium } from './workbench.js'

const binary = resolve(process.env.TL_BIN || 'target/debug/tl')
const root = mkdtempSync(join(tmpdir(), 'tl-storage-')), cwd = join(root, 'orchard')
const env = { ...process.env, HOME: root, XDG_CONFIG_HOME: join(root, '.config') }
for (const name of ['TL_STORE', 'TL_BRANCH', 'TL_AUTH_TOKEN', 'TL_SERVER']) delete env[name]
const tl = (...args) => execFileSync(binary, args, { cwd, env, encoding: 'utf8', timeout: 30000 })
const flow = (factor, more = '') => writeFileSync(join(cwd, 'flow.tlane'),
  `let rows = [1, 2, 3]\nlet scaled = sql\`SELECT value * ${factor} AS n FROM \${rows}\`\n${more}`)
const captures = process.env.TL_SCREENSHOTS
let browser, session

try {
  execFileSync('git', ['init', '-q', cwd], { env })
  tl('init')
  flow(2, 'let old = sql`SELECT value + 9 AS m FROM ${rows}`\n')
  tl('run', 'flow.tlane', '-m', 'First try')
  tl('pin', 'flow.tlane:old')
  flow(3)
  tl('run', 'flow.tlane', '-m', 'Triple it')
  session = spawn(binary, ['ui', '--port', '0', '--json'], { cwd, env, stdio: ['ignore', 'pipe', 'inherit'] })
  const line = await createInterface({ input: session.stdout })[Symbol.asyncIterator]().next()
  assert(!line.done, 'No Workbench URL')
  browser = await chromium.launch({ executablePath: locateChromium(env), headless: true, args: ['--disable-dev-shm-usage'] })
  const page = await browser.newPage({ viewport: { width: 1400, height: 720 } })
  const errors = []
  page.setDefaultTimeout(10000)
  page.on('pageerror', e => errors.push(e.message))
  const shot = async name => {
    if (!captures) return
    mkdirSync(captures, { recursive: true })
    await page.screenshot({ path: join(captures, `storage-${name}.png`) })
  }
  await page.goto(JSON.parse(line.value).url)
  await page.locator('[data-view="storage"]').click()
  const row = name => page.locator('.sto-row').filter({ hasText: name })
  const cells = r => r.locator('td').allInnerTexts()
  await row('scaled').waitFor()

  // Without a rule: one button that sets one, and nothing to free.
  assert.deepEqual((await page.locator('.viewbar button').allInnerTexts()).map(t => t.trim()), ['Set a cleanup rule'])
  assert.match(await page.locator('.fleet-strip').innerText(), /Rule\s*none/)
  assert.equal(await page.locator('.sto-free').count(), 0)

  // What belongs to no table is told by its kind, and opens like a table. All that the cache has here is in tables.
  const commits = page.locator('.sto-version').filter({ hasText: 'Commits & manifests' })
  assert.equal(await commits.count(), 0)
  await row('Metadata & overhead').click()
  assert.match((await cells(commits))[1], /^[\d.]+ KiB$/)
  await shot('metadata')
  await row('Metadata & overhead').click()
  assert.equal(await commits.count(), 0)
  for (const name of ['Cache & intermediates', 'Intermediate results', 'Loop']) assert.equal(await row(name).count(), 0, name)
  assert.equal(await row('Everything else').count(), 0)

  // The keyboard opens rows too, and stays on them. Only tables count as open tables.
  for (const [name, key] of [['Metadata & overhead', 'Enter'], ['scaled', ' ']]) {
    const focused = () => row(name).evaluate(el => document.activeElement === el)
    await row(name).focus()
    for (const open of ['true', 'false', 'true']) {
      await page.keyboard.press(key)
      assert.equal(await row(name).getAttribute('aria-expanded'), open)
      assert(await focused(), `${name} keeps the focus`)
    }
  }
  const described = () => page.evaluate(async () => (await import('/workbench/lib/screen.js')).partOf('storage').describe(false).open_tables)
  assert.deepEqual(await described(), [await row('scaled').getAttribute('data-row')])
  // A key on a button in the row is not for the row.
  await row('scaled').getByRole('button', { name: /^Delete scaled/ }).focus()
  await page.keyboard.press('Enter')
  await page.locator('dialog.modal').waitFor()
  assert.equal(await row('scaled').getAttribute('aria-expanded'), 'true')
  await page.keyboard.press('Escape')
  await page.locator('dialog.modal').waitFor({ state: 'detached' })
  await row('scaled').click()
  await row('Metadata & overhead').click()

  // A table keeps its versions across a code edit, newest first.
  await row('scaled').click()
  const versions = page.locator('.sto-version')
  assert.deepEqual(await versions.locator('.fleet-run-open').allInnerTexts(), ['Triple it', 'First try'])
  assert.equal((await cells(versions.first()))[5], 'main')
  assert.equal((await cells(versions.nth(1)))[5], '', 'main does not keep what its code no longer has')
  await row('scaled').click()
  // A table the code no longer has says so, and its pin can be removed here.
  await row('old (not in current code)').click()
  assert.equal((await cells(versions.first()))[5], 'pin old')
  await versions.first().getByRole('button', { name: /^Remove pin old/ }).click()
  await versions.first().locator('.confirm button').first().click()
  await page.waitForFunction(() => !document.querySelector('.sto')?.textContent.includes('pin old'))
  await shot('tables')
  await row('old').click()

  // The rule form keeps focus while typing, previews, and saves.
  await page.getByRole('button', { name: 'Set a cleanup rule' }).click()
  const form = page.locator('.sto-form'), field = name => form.locator('.sto-field').filter({ hasText: name }).locator('input, select')
  assert.equal(await field('Free old versions').inputValue(), 'ttl')
  await field('Older than').click()
  await field('Older than').fill('')
  await page.keyboard.type('30')
  assert.equal(await field('Older than').evaluate(el => document.activeElement === el), true, 'typing keeps focus')
  assert.equal(await field('Every day').inputValue(), 'daily')
  await page.locator('.sto-result').filter({ hasText: 'Would free' }).waitFor()
  await shot('rule')
  await page.getByRole('button', { name: 'Save rule' }).click()
  await page.locator('.fleet-strip').filter({ hasText: 'versions older than 30 days' }).waitFor()
  assert.match(await page.locator('.fleet-strip').innerText(), /every day, next in 1 day|every day, next in 24 hours/)
  assert.deepEqual((await page.locator('.viewbar button').allInnerTexts()).map(t => t.trim()), ['Nothing to free', 'Cleanup rule'])
  const [{ Policy: policy }] = JSON.parse(tl('--json', 'gc', '--config', 'get'))
  assert.deepEqual([policy.mode, policy.ttl, policy.auto], ['ttl', 30 * 86400, true], 'tl gc sees the same rule')
  await row('scaled').click()
  assert.match((await cells(versions.nth(1)))[5], /^too new, (30|29\.9|29\.\d) days left$/)

  // Deleting one table: sized first, then marked, logged and offered again.
  await row('scaled').getByRole('button', { name: /^Delete scaled/ }).click()
  const dialog = page.locator('dialog.modal')
  assert.match(await dialog.innerText(), /Frees\s*\d+ B[\s\S]*the one on main, 3 rows/)
  await shot('delete')
  await dialog.getByRole('button', { name: /^Delete/ }).click()
  await row('scaled').getByRole('button', { name: /^Rebuild scaled/ }).waitFor()
  assert.match(await page.locator('.sto > .sto-grid').innerText(), /Deleted scaled[\s\S]*uid:|Deleted scaled/)
  assert.equal(await row('scaled').getByRole('button', { name: /^Rebuild scaled/ }).count(), 1)
  await shot('deleted')

  // Results without a name are under the code that made them: a table, a loop, an operation or the cache.
  await page.route('**/Storage', async route => {
    if (!route.request().postDataJSON().Usage) return route.continue()
    const [line, end] = (await (await route.fetch()).text()).split('\n'), { Storage: answer } = JSON.parse(line)
    answer.tables.find(t => t.name.endsWith('scaled')).intermediates = [{ label: 'make_wav_bytes', count: 1, bytes: 2048 }, { label: 'vad', count: 3, bytes: 1024 }]
    Object.assign(answer.other, {
      loops: [{ key: 'l1', label: 'Loop (rollouts, ckpts)', bytes: 5120, items: [{ label: 'samples', count: 4, bytes: 4096 }, { label: 'until', count: 1, bytes: 1024 }] }],
      intermediates: [{ label: 'vad_segment', count: 2, bytes: 3072 }], intermediates_bytes: 8192,
      unit_cache_ops: [{ label: 'scrape_audio', count: 1, bytes: 1024 }], unit_cache_bytes: 1024 })
    await route.fulfill({ body: `${JSON.stringify({ Storage: answer })}\n${end}\n` })
  })
  await page.locator('[data-view="history"]').click()
  await page.locator('[data-view="storage"]').click()
  for (const [name, size, parts] of [
    ['Loop (rollouts, ckpts)', '5 KiB', [['samples (4×)', '4 KiB'], ['until', '1 KiB']]],
    ['Intermediate results', '3 KiB', [['vad_segment (2×)', '3 KiB']]],
    ['Unit cache', '1 KiB', [['scrape_audio', '1 KiB']]]]) {
    await row(name).waitFor()
    assert.equal((await cells(row(name)))[1], size)
    await row(name).focus()
    await page.keyboard.press('Enter')
    assert.deepEqual(await Promise.all((await versions.all()).map(async r => (await cells(r)).slice(0, 2))), parts)
    assert(await row(name).evaluate(el => document.activeElement === el), `${name} keeps the focus`)
    assert.deepEqual(await described(), [], 'only tables count as open tables')
    await page.keyboard.press(' ')
    assert.equal(await versions.count(), 0)
  }
  await row('scaled').click()
  const folded = await versions.filter({ hasText: 'intermediate)' }).all()
  assert.deepEqual(await Promise.all(folded.map(async r => (await cells(r)).slice(0, 2))),
    [['make_wav_bytes (intermediate)', '2 KiB'], ['vad (3×, intermediate)', '1 KiB']])
  await shot('parts')
  await row('scaled').click()
  await page.unroute('**/Storage')

  // Freeing under the rule runs only on the catalog the page shows.
  let sent = null
  await page.route('**/Storage', async route => {
    if (!route.request().postDataJSON().Usage) return route.continue()
    const [line, end] = (await (await route.fetch()).text()).split('\n'), { Storage: answer } = JSON.parse(line)
    const table = answer.tables.find(t => t.name.endsWith('scaled')), old = table.versions.at(-1)
    old.free_bytes = table.free_bytes = old.own_bytes
    answer.free.bytes = old.own_bytes
    await route.fulfill({ body: `${JSON.stringify({ Storage: answer })}\n${end}\n` })
  })
  // The usage carries no stamp: a look at what would go gives it, and the answer says what went.
  const looked = []
  await page.route('**/Maintenance', route => {
    if (!route.request().postDataJSON().Gc) return route.continue()
    sent = route.request().postDataJSON().Gc
    looked.push(sent.dry_run)
    const change = { reclaimable_bytes: 4096, deleted_bytes: sent.dry_run ? 0 : 2048, stamp: 7 }
    const candidate = { Change: { Candidate: { execution: 'e'.repeat(64), port: 'flow.tlane:scaled', bytes: 4096, rebuild_usd: null, selected: true } } }
    return route.fulfill({ body: `${JSON.stringify({ Change: { Collection: change } })}\n${sent.dry_run ? JSON.stringify(candidate) + '\n' : ''}"Done"\n` }) })
  await page.locator('[data-view="history"]').click()
  await page.locator('[data-view="storage"]').click()
  await page.locator('.viewbar').getByRole('button', { name: /^Free up/ }).click()
  assert.match(await dialog.innerText(), /versions older than 30 days[\s\S]*scaled\s+eeeeeeee\s+4 KiB/)
  await shot('free')
  await dialog.getByRole('button', { name: /^Free up/ }).click()
  await dialog.waitFor({ state: 'detached' })
  assert.deepEqual([looked, sent.drop, sent.stamp], [[true, false], null, 7])
  await page.getByText(/^Freed 2 KiB/).waitFor()

  assert.deepEqual(errors, [])
  console.log('Storage page passed')
} finally {
  await browser?.close()
  session?.kill('SIGTERM')
  await new Promise(done => session ? session.once('exit', done) : done())
  rmSync(root, { recursive: true, force: true })
}
