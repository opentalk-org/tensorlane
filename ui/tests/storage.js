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
const GIB = 1024 ** 3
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
  // One step in the page: a repaint between finding the row and asking for the focus would replace it.
  const focused = name => page.evaluate(name => Boolean(document.activeElement?.matches('.sto-row') && document.activeElement.textContent.includes(name)), name)
  for (const [name, key] of [['Metadata & overhead', 'Enter'], ['scaled', ' ']]) {
    await row(name).focus()
    for (const open of ['true', 'false', 'true']) {
      await page.keyboard.press(key)
      assert.equal(await row(name).getAttribute('aria-expanded'), open)
      assert(await focused(name), `${name} keeps the focus`)
    }
  }
  // So does a new commit, which paints the whole page again.
  await page.evaluate(async () => {
    const { state, set } = await import('/workbench/lib/store.js'), old = document.activeElement, { data } = state
    const painted = new Promise(done => new MutationObserver((_, seen) => { if (!old.isConnected) { seen.disconnect(); done(null) } }).observe(document.querySelector('.sto'), { childList: true }))
    set({ data: { ...data, head: 'another' } })
    await painted
    set({ data })
  })
  assert(await focused('scaled'), 'a repaint keeps the focus')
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
  assert.equal((await cells(versions.nth(1)))[5], 'pin old', 'a pin keeps the whole version that it names')
  await row('scaled').click()
  // A table the code no longer has says so, and its pin can be removed here.
  await row('old (not in current code)').click()
  assert.equal((await cells(versions.first()))[5], 'pin old')
  await versions.first().getByRole('button', { name: /^Remove pin old/ }).click()
  await versions.first().locator('.confirm button').first().click()
  await page.waitForFunction(() => !document.querySelector('.sto')?.textContent.includes('pin old'))
  await shot('tables')
  await row('old').click()
  await row('scaled').click()
  assert.deepEqual(await versions.locator('.fleet-run-open').allInnerTexts(), ['Triple it', 'First try'])
  assert.doesNotMatch((await cells(versions.nth(1)))[5], /pin old/, 'nothing pins it any more')
  await row('scaled').click()

  // The rule form keeps focus while typing, previews, and saves.
  await page.getByRole('button', { name: 'Set a cleanup rule' }).click()
  const form = page.locator('.sto-form'), field = name => form.locator('.sto-field').filter({ hasText: name }).locator('input, select')
  assert.equal(await field('Free old versions').inputValue(), 'ttl')
  await field('Older than').click()
  await field('Older than').fill('')
  await page.keyboard.type('30')
  assert.equal(await field('Older than').evaluate(el => document.activeElement === el), true, 'typing keeps focus')
  assert.doesNotMatch(await form.innerText(), /Every day/, 'no schedule on a server without one')
  await page.locator('.sto-result').filter({ hasText: 'Would free' }).waitFor()
  await shot('rule')
  // An answer about an earlier draft says nothing of this one.
  const save = page.getByRole('button', { name: 'Save rule' }), checks = []
  await page.route('**/Maintenance', route => { checks.push(route) })
  const asks = async n => { for (const end = Date.now() + 10000; checks.length < n;) { assert(Date.now() < end, 'no dry run'); await page.waitForTimeout(20) } }
  await field('Older than').fill('31')
  await asks(1)
  await field('Older than').fill('30')
  const early = page.waitForResponse('**/Maintenance')
  await checks[0].continue()
  await (await early).finished()
  await page.evaluate(() => new Promise(requestAnimationFrame))
  assert.equal(await save.isDisabled(), true, 'only a rule that was tried can be saved')
  await asks(2)
  await checks[1].continue()
  await page.locator('.sto-result').filter({ hasText: 'Would free' }).waitFor()
  await page.unroute('**/Maintenance')
  await save.click()
  await page.locator('.fleet-strip').filter({ hasText: 'versions older than 30 days' }).waitFor()
  assert.doesNotMatch(await page.locator('.fleet-strip').innerText(), /Runs/)
  assert.deepEqual((await page.locator('.viewbar button').allInnerTexts()).map(t => t.trim()), ['Nothing to free', 'Cleanup rule'])
  const [{ Policy: policy }] = JSON.parse(tl('--json', 'gc', '--config', 'get'))
  assert.deepEqual([policy.mode, policy.ttl, policy.auto], ['ttl', 30 * 86400, false], 'tl gc sees the same rule')
  await row('scaled').click()
  assert.match((await cells(versions.nth(1)))[5], /^too new, (30|29\.9|29\.\d) days left$/)
  await row('scaled').click()

  // Deleting one table: sized first, then marked and offered again. Only a later cleanup frees its files.
  await row('scaled').getByRole('button', { name: /^Delete scaled/ }).click()
  const dialog = page.locator('dialog.modal')
  assert.match(await dialog.innerText(), /Frees\s*\d+ B[\s\S]*the one on main, 3 rows/)
  await shot('delete')
  await dialog.getByRole('button', { name: /^Delete/ }).click()
  await row('scaled').getByRole('button', { name: /^Rebuild scaled/ }).waitFor()
  await page.getByText(/^Deleted\. A cleanup can now free \d+ B$/).waitFor()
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
    assert(await focused(name), `${name} keeps the focus`)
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

  // Unused files are a row of their own, all sizes fall from the top, and without a rule they can still be freed.
  let more = {}
  await page.route('**/Storage', async route => {
    if (!route.request().postDataJSON().Usage) return route.continue()
    const [line, end] = (await (await route.fetch()).text()).split('\n'), { Storage: answer } = JSON.parse(line)
    Object.assign(answer, { stored: 2 * GIB, auto: null, policy: { mode: 'manual' }, free: { bytes: 1.75 * GIB, failed_runs: 0, stamp: 1 } })
    Object.assign(answer.other, { unused_bytes: 1.75 * GIB, unused_objects: 12, unit_cache_bytes: 1024, unit_cache_ops: null })
    const [first, ...others] = answer.tables
    Object.assign(first, { bytes: 1024 ** 2, shared_bytes: 2048 })
    // Not in order, as an older server says it.
    answer.tables = [...others, first]
    answer.collections = [['manual'], ['auto'], ['compact', 3], ['full'], ['ttl'], ['unknown']].map(([mode, compacted_packs = 0]) => ({
      target: null, mode, deleted_bytes: 1024, reclaimable_bytes: 0, selected: 2, expired_failures: 0, compacted_packs, principal: 'ada', at: 1, error: null }))
    answer.collections.push({ ...answer.collections[0], target: 'flow.tlane:scaled', deleted_bytes: 0, reclaimable_bytes: 2048 })
    Object.assign(answer.collections[2], { deleted_objects: 2325 })
    Object.assign(answer, more)
    await route.fulfill({ body: `${JSON.stringify({ Storage: answer })}\n${end}\n` })
  })
  await page.locator('[data-view="history"]').click()
  await page.locator('[data-view="storage"]').click()
  await row('Unused data').waitFor()
  assert.deepEqual((await page.locator('.viewbar button:visible').allInnerTexts()).map(t => t.trim()), ['Free up 1.8 GiB', 'Set a cleanup rule'])
  assert.deepEqual(await page.locator('.viewbar button.primary:visible').allInnerTexts().then(all => all.map(t => t.trim())), ['Free up 1.8 GiB'], 'one main action')
  assert.match(await page.locator('.fleet-strip').innerText(), /Always keeps\s*branch heads, pins, tags$/)
  const all = await Promise.all((await page.locator('.sto-row').all()).map(cells))
  assert.deepEqual(all[0].slice(0, 6).map(t => t.trim()), ['Unused data', '1.8 GiB', '1.8 GiB', '', '', 'nothing'])
  const UNITS = { B: 1, KiB: 1024, MiB: 1024 ** 2, GiB: GIB }, size = text => text === 'deleted' ? 0 : parseFloat(text) * UNITS[text.split(' ')[1]]
  const sizes = all.map(r => size(r[1]))
  assert.deepEqual(sizes, sizes.toSorted((a, b) => b - a), 'largest first')
  assert(all.some(r => r[0].includes('Metadata & overhead')) && all.some(r => r[0].includes('Unit cache') && r[5] === 'cache'))
  assert.equal(await page.locator('.sto-row').nth(1).locator('td').nth(1).getAttribute('title'), '1 MiB unique, 2 KiB shared with other tables')
  await row('Unused data').click()
  assert.deepEqual((await cells(versions.first())).slice(0, 3), ['Unreferenced files (12×)', '1.8 GiB', '1.8 GiB'])
  assert.equal(await page.locator('.sto-version .sto-free').count(), 1)
  assert.deepEqual(await page.locator('.sto > .sto-grid tbody tr td:first-child').allInnerTexts(),
    ['Cleanup', 'Rule cleanup', 'Compaction (3 packs compacted)', 'Full cleanup', 'Rule, by age', 'Cleanup', 'Deleted scaled'])
  assert.equal(await page.locator('.sto > .sto-grid tbody tr').last().locator('td').nth(2).innerText(), '2 KiB can go')
  assert.equal(await page.locator('.sto > .sto-grid tbody tr').nth(2).locator('td').nth(3).getAttribute('title'), '2,325 files, 3 compacted packs')
  await shot('unused')
  await row('Unused data').click()
  // `tl ui show --storage unused` opens the same row.
  assert.deepEqual(await page.evaluate(async () => {
    const storage = (await import('/workbench/lib/screen.js')).partOf('storage')
    storage.open('Unused')
    return storage.describe(false).open_groups
  }), ['unused'])
  await row('Unused data').click()
  // What stands in the way is said without a rule too.
  for (const [change, note] of [[{ free: null }, 'A run is active'], [{ can_delete: false }, 'No permission to free space']]) {
    more = change
    await page.locator('[data-view="history"]').click()
    await page.locator('[data-view="storage"]').click()
    await page.locator('.viewbar .sto-note').getByText(note).waitFor()
  }
  await page.unroute('**/Storage')

  // Freeing under the rule runs only on the catalog the page shows.
  let sent = null
  await page.route('**/Storage', async route => {
    if (!route.request().postDataJSON().Usage) return route.continue()
    const [line, end] = (await (await route.fetch()).text()).split('\n'), { Storage: answer } = JSON.parse(line)
    const table = answer.tables.find(t => t.name.endsWith('scaled')), old = table.versions.at(-1)
    old.free_bytes = table.free_bytes = old.own_bytes
    answer.free.bytes = old.own_bytes
    answer.auto = false
    await route.fulfill({ body: `${JSON.stringify({ Storage: answer })}\n${end}\n` })
  })
  // The usage carries no stamp: a look at what would go gives it, and the answer says what went.
  const looked = []
  const stamp = 7
  let hold = null, own = null, refuse = false, packed = false
  await page.route('**/Maintenance', async route => {
    if (!route.request().postDataJSON().Gc) return own ? route.fulfill({ body: `${JSON.stringify({ Change: { Policy: own } })}\n"Done"\n` }) : route.continue()
    sent = route.request().postDataJSON().Gc
    const full = sent.mode === 'full', change = { reclaimable_bytes: full ? 8192 : 4096, deleted_bytes: sent.dry_run ? 0 : 2048, selected: 5, stamp: full ? stamp + 1 : stamp,
      evicted_commits: 1, evicted_bytes: 4096, compacted_packs: full ? 2 : 0, expired_failures: 0,
      ...packed && full && { reclaimable_bytes: 0, deleted_bytes: 0 } }
    looked.push([sent.dry_run, sent.mode])
    const candidate = { Change: { Candidate: { execution: 'e'.repeat(64), port: 'flow.tlane:scaled', bytes: 4096, rebuild_usd: null, selected: true } } }
    if (full) await hold
    if (full && refuse) return route.fulfill({ status: 404, body: '' })
    return route.fulfill({ body: `${JSON.stringify({ Change: { Collection: change } })}\n${sent.dry_run ? JSON.stringify(candidate) + '\n' : ''}"Done"\n` }) })
  await page.locator('[data-view="history"]').click()
  await page.locator('[data-view="storage"]').click()
  const freeUp = page.locator('.viewbar').getByRole('button', { name: /^Free up/ }), confirmed = size => dialog.getByRole('button', { name: `Free up ${size}` })
  await freeUp.click()
  assert.match(await dialog.innerText(), /versions older than 30 days[\s\S]*Files to delete\s*5\s*Evicted history\s*1 version \(4 KiB\)[\s\S]*scaled\s+eeeeeeee\s+4 KiB/)
  assert.doesNotMatch(await dialog.innerText(), /Compacted packs/)
  await shot('free')
  await confirmed('4 KiB').click()
  await dialog.waitFor({ state: 'detached' })
  assert.deepEqual([looked, sent.drop, sent.stamp], [[[true, 'auto'], [false, 'auto']], null, 7])
  await page.getByText(/^Freed 2 KiB/).waitFor()

  // Compaction and old cache entries are asked for in the same dialog, which looks again. A late answer to an earlier choice changes nothing.
  looked.length = 0
  await freeUp.click()
  const option = dialog.getByRole('checkbox', { name: 'Also compact packs and expire old unit cache' })
  let release
  hold = new Promise(done => { release = done })
  await option.check()
  assert.equal(await dialog.locator('.sto-actions button').isDisabled(), true, 'nothing goes before it is sized')
  await option.uncheck()
  await dialog.locator('.sto-actions button:enabled').waitFor()
  const late = page.waitForResponse('**/Maintenance')
  release()
  await (await late).finished()
  await page.evaluate(() => new Promise(requestAnimationFrame))
  assert.equal(await confirmed('4 KiB').count(), 1)
  await option.check()
  await confirmed('8 KiB').waitFor()
  assert.match(await dialog.innerText(), /Compacted packs\s*2/)
  await shot('free-full')
  await confirmed('8 KiB').click()
  await dialog.waitFor({ state: 'detached' })
  assert.deepEqual([looked, sent.stamp], [[[true, 'auto'], [true, 'full'], [true, 'auto'], [true, 'full'], [false, 'full']], 8])

  // Without a rule only unused files go. A second look that fails leaves the first as it was, to be confirmed.
  looked.length = 0
  own = { mode: 'manual' }
  refuse = true
  await freeUp.click()
  await confirmed('4 KiB').waitFor()
  await option.click()
  await dialog.locator('.sto-actions .bad').waitFor()
  assert.equal(await option.isChecked(), false)
  assert.match(await dialog.innerText(), /none \(unused files only\)[\s\S]*Evicted history\s*1 version/)
  await confirmed('4 KiB').click()
  await dialog.waitFor({ state: 'detached' })
  assert.deepEqual([looked, sent.stamp], [[[true, 'manual'], [true, 'full'], [false, 'manual']], 7])

  // Packs can be compacted with nothing to free yet.
  refuse = false
  packed = true
  await freeUp.click()
  await option.check()
  await dialog.getByRole('button', { name: 'Compact & clean up' }).click()
  await page.getByText('Compacted 2 packs').waitFor()
  assert.deepEqual([sent.dry_run, sent.mode, sent.stamp], [false, 'full', 8])

  // A server that can run the rule by itself lets one turn that on again. A form that is closed asks nothing.
  looked.length = 0
  await page.getByRole('button', { name: 'Cleanup rule' }).click()
  assert.equal(await field('Every day').inputValue(), 'hand')
  await page.keyboard.press('Escape')
  await page.waitForTimeout(600)
  assert.deepEqual(looked, [])

  assert.deepEqual(errors, [])
  console.log('Storage page passed')
} finally {
  await browser?.close()
  // One that is gone already tells of no exit any more.
  if (session && session.exitCode === null && session.signalCode === null) {
    const gone = new Promise(done => session.once('exit', done))
    session.kill('SIGTERM')
    await gone
  }
  rmSync(root, { recursive: true, force: true })
}
