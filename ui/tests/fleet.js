// The Fleet page with a busy fleet: what each node adds to its row, services,
// and how the page fits. The server's answers are real, extended with states a
// single local node cannot reach.
// Run: node ui/tests/fleet.js
import { chromium } from 'playwright-core'
import { execFileSync, spawn } from 'node:child_process'
import { strict as assert } from 'node:assert'
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { createInterface } from 'node:readline'
import { locateChromium } from './workbench.js'

const binary = resolve(process.env.TL_BIN || 'target/debug/tl')
const root = mkdtempSync(join(tmpdir(), 'tl-fleet-')), cwd = join(root, 'orchard')
const env = { ...process.env, HOME: root, XDG_CONFIG_HOME: join(root, '.config') }
for (const name of ['TL_STORE', 'TL_BRANCH', 'TL_AUTH_TOKEN', 'TL_SERVER']) delete env[name]
const tl = (...args) => execFileSync(binary, args, { cwd, env, encoding: 'utf8', timeout: 30000 })
const GPU = 'gpu-worker-eu-central-1a-8xh100-spot-0f3a9c1be77d4215', GONE = 'deadbeef'.repeat(4)
const BAD = 'Import a word as a number'
const TITLE = 'Nightly embedding refresh over the full multilingual corpus with new filters'
let browser, session, services = [], queries = 0, lookups = {}, samples = 0

/** A full GPU node beside the real one: throttled, with a counter this page does not know. */
function gpuNode(real) {
  samples++
  return { ...real, health: 'busy', slots: 32, available: 0, gpu_millis: 8000, gpus: 8, vram_bytes: 640 * 2 ** 30,
    usage: { ...real.usage, throttled_us: samples * 5e6, cpu_time_us: samples * 1e6, queued_uploads: 14, future_bytes: 2048,
      build_cache: { binaries: 14, bytes: 4096, invalid_references: 1, orphaned: 0, orphaned_bytes: 0, missing_binaries: 0, complete: false } } }
}
/** The owner's answer with one more record before its end. */
const answer = async (route, record) => {
  const lines = (await (await route.fetch()).text()).trim().split('\n')
  await route.fulfill({ body: [...lines.slice(0, -1), JSON.stringify(record), lines.at(-1), ''].join('\n') })
}

try {
  execFileSync('git', ['init', '-q', cwd], { env })
  tl('init')
  writeFileSync(join(cwd, 'pipeline.tlane'), 'let nums = [1, 2]\n')
  tl('run', 'pipeline.tlane:nums', '-m', TITLE)
  writeFileSync(join(cwd, 'bad.tlane'), 'let words = ["x"]\nlet bad = sql`SELECT CAST(value AS BIGINT) AS n FROM ${words}`\n')
  assert.throws(() => tl('run', 'bad.tlane:bad', '-m', BAD))
  session = spawn(binary, ['ui', '--port', '0', '--json'], { cwd, env, stdio: ['ignore', 'pipe', 'inherit'] })
  const line = await createInterface({ input: session.stdout })[Symbol.asyncIterator]().next()
  assert(!line.done, 'No Workbench URL')
  browser = await chromium.launch({ executablePath: locateChromium(env), headless: true, args: ['--disable-dev-shm-usage'] })
  const page = await browser.newPage({ viewport: { width: 820, height: 900 } })
  const errors = []
  page.setDefaultTimeout(10000)
  page.on('pageerror', e => errors.push(e.message))
  await page.route('**/Resources', async route => {
    const [line, end] = (await (await route.fetch()).text()).split('\n'), { Resources } = JSON.parse(line)
    Resources.nodes[GPU] = gpuNode(Object.values(Resources.nodes)[0])
    Resources.health.active_queries = queries
    await route.fulfill({ body: `${JSON.stringify({ Resources })}\n${end}\n` })
  })
  await page.route('**/OnlineServices', route => route.fulfill({ body: `${JSON.stringify({ OnlineServices: services })}\n"Done"\n` }))
  await page.route('**/Telemetry', async route => {
    const [line, end] = (await (await route.fetch()).text()).split('\n'), { Telemetry } = JSON.parse(line)
    await route.fulfill({ body: `${JSON.stringify({ Telemetry: { ...Telemetry, cache_hits: 0, cache_misses: 0, ...lookups } })}\n${end}\n` })
  })
  await page.route('**/Sql', route => /FROM calls/.test(route.request().postData())
    ? answer(route, { Rows: [{ id: GPU, leases: 9, run_id: GONE, status: 'partial', git_sha: 'abc', run_message: '', commit: 'c', started: 1000, finished: 1075 }] }) : route.continue())
  await page.goto(JSON.parse(line.value).url)
  await page.locator('[data-view="fleet"]').click()
  const local = page.locator('.fleet-node[data-node="local"]'), gpu = page.locator(`.fleet-node[data-node="${GPU}"]`)
  await gpu.waitFor()

  // An idle fleet: the summary leaves out what does not exist or has not happened.
  const strip = page.locator('.fleet-strip'), queryFact = strip.locator('.fleet-fact').filter({ hasText: 'Active queries' })
  const idle = await strip.innerText()
  assert.match(idle, /Active runs\s*0/)
  assert.match(idle, /Store\s*[0-9a-f]{8}/)
  assert.doesNotMatch(idle, /Online services|Cache hits|Coordinator|Worker slots|Execution slots|term 0|0 of 0/)
  assert.match(await queryFact.innerText(), /^Active queries\s*0$/)
  assert.equal(await queryFact.locator('.fleet-meter').count(), 0)
  assert.equal(await page.locator('.fleet-services').count(), 0)
  const columns = await page.locator('.fleet-nodes th').allTextContents()
  assert.ok(columns.includes('CPU') && !columns.includes('Slots'), `node columns: ${columns}`)

  // A node opens to its runs, newest first, each with its own result.
  const detail = page.locator('.fleet-more'), jobs = detail.locator('.fleet-runs tbody tr')
  const readings = name => detail.locator('.fleet-readings').filter({ has: page.locator('h4', { hasText: name }) })
  const value = (name, label) => readings(name).locator('dt').filter({ hasText: label }).locator('xpath=following-sibling::dd[1]')
  await local.click()
  assert.deepEqual(await detail.locator('.fleet-runs th').allInnerTexts(), ['Run', 'Status', 'Branch', 'Commit', 'Started', 'Took', 'Leases'])
  const good = jobs.filter({ hasText: 'Nightly' }), failed = jobs.filter({ hasText: BAD })
  assert.match(await good.innerText(), /succeeded\s+main/)
  assert.ok((await good.locator('td').first().getAttribute('title')).startsWith(TITLE + '\nrun '), 'a cut title reads in full on hover')
  const [title, status] = await good.evaluate(row => [row.querySelector('button'), row.querySelector('.dot')].map(e => e.getBoundingClientRect().toJSON()))
  assert.ok(title.right < status.left, 'a long title is cut before the next column')
  assert.match(await failed.innerText(), /failed\s+main/)
  assert.equal(await local.locator('.fleet-name').getAttribute('title'), 'local')
  await failed.getByRole('button').click()
  await page.locator('[data-view="fleet"]').click()
  assert.match(await page.evaluate(async () => (await import('/workbench/lib/store.js')).state.commit), /^[0-9a-f]{64}$/, 'a failed run opens')
  await local.click()

  await gpu.click()
  assert.equal(await jobs.count(), 1)
  assert.match(await jobs.innerText(), /Run deadbeef\s+partial\s+main\s+abc\s[\s\S]*1m 15s\s+9$/)
  assert.doesNotMatch(await readings('Usage').innerText(), /node id|payload|pending|queued|available|free|slots|vram/i, 'only what the row leaves out')
  assert.equal(await value('Usage', 'Future bytes').innerText(), '2 KiB')
  assert.equal(await value('Build cache', 'Scan').innerText(), 'partial')
  assert.equal(await readings('Build cache').locator('.bad').innerText(), '1')
  await page.locator('#fleet-reload').click()
  await value('Usage', 'CPU throttled').locator('.warn').waitFor()   // throttled since the last sample

  // The node table scrolls sideways; everything around it keeps the page's width.
  const fits = async selector => {
    const { left, right } = await page.locator(selector).evaluate(e => e.getBoundingClientRect().toJSON())
    assert.ok(left >= 0 && right <= 820, `${selector} spans ${left} to ${right}`)
  }
  await page.locator('.fleet-body').evaluate(e => { e.scrollLeft = 300 })
  assert.equal(await page.locator('.fleet-body').evaluate(e => e.scrollLeft), 300)
  for (const selector of ['.fleet-strip', '.fleet-more']) await fits(selector)

  // Services: bounded queues as meters, dropped shadow rows marked, actions in reach.
  services = [{ name: 'ranker', pool_label: 'gpu', replicas: 8, qps: 41.2, p50_ms: 8, p99_ms: 47, in_flight: 63, retained_bytes: 1 << 20,
    shadow_target: 'logs.tlane:shadow', shadow_flushed: 90, shadow_dropped: 17 }]
  queries = 2
  lookups = { cache_hits: 17, cache_misses: 3 }
  await page.locator('#fleet-reload').click()
  const service = page.locator('.fleet-services tbody tr')
  await service.waitFor()
  assert.match(await strip.innerText(), /Online services\s*1/)
  assert.match(await strip.innerText(), /Cache hits\s*85%\s*17 of 20/)
  assert.match(await queryFact.innerText(), /^Active queries\s*2\s*\/\s*\d+$/)
  assert.equal(await queryFact.locator('.fleet-meter').count(), 1)
  assert.equal(await service.locator('.fleet-meter.fail').count(), 1)
  assert.match(await service.locator('.bad').innerText(), /dropped 17/)
  await fits('.fleet-svc-actions')
  assert.deepEqual(errors, [])
  console.log('Workbench Fleet passed')
} finally {
  await browser?.close()
  session?.kill()
  rmSync(root, { recursive: true, force: true })
}
