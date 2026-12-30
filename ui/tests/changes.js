// The full diff of Changes: every kind of changed file in one feed, read a few
// at a time as they come near the view, and nothing more once it is left.
// Run: node ui/tests/changes.js
import { chromium } from 'playwright-core'
import { execFileSync, spawn } from 'node:child_process'
import { strict as assert } from 'node:assert'
import { mkdtempSync, mkdirSync, renameSync, writeFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { createInterface } from 'node:readline'
import { locateChromium, until } from './workbench.js'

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
  assert.deepEqual(errors, [])
  console.log('Full diff passed')
} finally {
  await browser?.close()
  session?.kill()
  rmSync(root, { recursive: true, force: true })
}
