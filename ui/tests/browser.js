// End-to-end local + hosted Workbench Chromium acceptance test. `--views` checks
// only views and apps, and only local ones, which need no server with workers.
import { chromium } from 'playwright-core'
import { execFileSync, spawn } from 'node:child_process'
import { readFileSync, mkdtempSync, writeFileSync, rmSync, mkdirSync } from 'node:fs'
import { createInterface } from 'node:readline'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { strict as assert } from 'node:assert'
import { seedViews, inspectViews } from './views.js'
import { pin } from './tls.js'
import { locateChromium, workbenchData, openTab, openTable, runSql, expectSqlValue, olderRun, latestRun } from './workbench.js'

const only = process.argv.includes('--views')
if (!only && !process.argv.includes('--fixture')) {
  const script = fileURLToPath(new URL('server.py', import.meta.url))
  execFileSync('uv', ['run', '--python', '3.13', '--script', script, '--acceptance'], { stdio: 'inherit' })
  process.exit(0)
}
const { ca, token } = only ? {} : JSON.parse(readFileSync(0, 'utf8'))
const binary = process.env.TL_BIN || fileURLToPath(new URL('../../target/debug/tl', import.meta.url))
const scratch = mkdtempSync(join(tmpdir(), 'tl-workbench-'))
const cwd = join(scratch, 'orchard')
mkdirSync(cwd)
const env = { ...process.env }
for (const name of ['TL_STORE', 'TL_BRANCH', 'TL_AUTH_TOKEN', 'TL_SERVER']) delete env[name]
const command = (cmd, ...args) => execFileSync(cmd, args, { cwd, env, encoding: 'utf8', timeout: 45000 })
const tl = (...args) => JSON.parse(command(binary, '--json', ...args))
const children = []

async function launch(...args) {
  const cmd = spawn(binary, ['ui', '--port', '0', '--json', ...args], { cwd, env, stdio: ['ignore', 'pipe', 'inherit'] })
  children.push(cmd)
  const lines = createInterface({ input: cmd.stdout })
  const timer = setTimeout(() => cmd.kill('SIGTERM'), 15000)
  try {
    for await (const line of lines) {
      const url = new URL(JSON.parse(line).url)
      assert.equal(url.protocol, 'http:')
      assert.equal(url.href, url.origin + '/')
      return url.href
    }
    throw Error('Workbench failed to start')
  } finally { clearTimeout(timer) }
}

let browser
const errors = []
const captures = process.env.TL_SCREENSHOTS
async function shot(page, name) {
  if (captures) {
    mkdirSync(captures, { recursive: true })
    await page.screenshot({ path: join(captures, name + '.png'), fullPage: true })
  }
}

async function inspect(url, hosted, checkViews = false, scan = false) {
  const page = await browser.newPage({ viewport: { width: 1440, height: 910 } })
  page.setDefaultTimeout(10000)
  page.on('pageerror', e => errors.push(e.message))
  page.on('console', e => { if (e.type() === 'error' && !e.text().includes('404')) errors.push(e.text()) })
  // The console names no request, so record which one was refused.
  page.on('response', async r => {
    if (r.status() < 400 || r.status() === 404) return
    const body = await r.text().catch(() => '')
    errors.push([r.status(), r.url(), r.request().postData(), body].join(' '))
  })
  try {
    if (!hosted) page.on('request', r => {
      if (r.headers().authorization) errors.push('Local request included authorization')
    })
    await page.goto(url)
    if (hosted) {
      await page.fill('form.login [name=project]', 'orchard')
      await page.fill('form.login [name=token]', token)
      await page.click('form.login button[type=submit]')
    }
    // A scan opens on its projects.
    if (scan) await page.locator('.pj-row').filter({ hasText: 'orchard' }).click()
    await page.locator('.graph .card').first().waitFor({ state: 'visible' })
    if (checkViews) {
      if (scan) await page.locator('.proj-crumb').filter({ hasText: 'orchard' }).waitFor()
      await inspectViews(page, hosted, scan)
      assert.deepEqual(errors, [])
      console.log(`Workbench ${hosted ? 'hosted' : scan ? 'scan' : 'local'} view links, snapshots and apps passed`)
      return
    }
    const meta = await workbenchData(page)
    assert.equal(meta.project, 'orchard')
    assert(meta.nodes.some(n => n.runtime === 'Rust'))
    assert(meta.nodes.some(n => n.runtime === 'Python'))
    assert(meta.nodes.some(n => n.kind === 'Sql'))
    await shot(page, hosted ? 'hosted' : 'graph')

    // Data tab: jump, record peek & lineage, block stats, WHERE filter, audio range playback.
    await openTable(page, 'pipeline.tlane:nums')
    await page.locator('.tbar input.jump').fill('120')
    await page.locator('.tbar input.jump').press('Enter')
    await page.waitForFunction(() => document.querySelector('.dgrid .tr[data-i="0"] .td[data-j="2"]')?.textContent.trim() === '121')
    await page.locator('.dgrid .tr[data-i="0"] .td[data-j="2"]').dblclick()
    await page.locator('.peek .rec-link').click()
    await page.locator('.peek .rec-step').first().waitFor({ state: 'visible' })
    await page.keyboard.press('Escape')
    await page.locator('#stats').click()
    await page.locator('#dialog #columns tbody tr td').first().waitFor()
    await page.locator('#dismiss').click()
    await page.locator('.tbar input.where').fill('value > 125')
    await page.locator('.tbar input.where').press('Enter')
    await page.waitForFunction(() => document.querySelector('.dgrid .tr[data-i="0"] .td[data-j="2"]')?.textContent.trim() === '126')
    assert.equal(await page.locator('.dgrid .tr').count(), 3)

    // A stored clip is read in ranges
    await openTable(page, 'pipeline.tlane:sounds')
    const audio = page.waitForResponse(r => r.url().includes('/File/') && r.status() === 206)
    await page.locator('.dgrid .tr[data-i="0"] .td[data-j="3"]').dblclick()
    assert((await audio).headers()['content-range'].startsWith('bytes 0-'))
    await page.keyboard.press('Escape')

    // Code view & Tree-sitter syntax modules
    await page.locator('#side .group').filter({ hasText: 'pipeline.tlane' }).first().click()
    await page.locator('.sourceview .code .ln').first().waitFor({ state: 'visible' })
    const syntax = await page.evaluate(async () => (await import('/syntax.js')).syntax('let notes = [1,2]'))
    assert(syntax.some(t => t.kind === 'keyword' && t.length === 3))
    const python = await page.evaluate(async () => (await import('/syntax.js')).syntax('def f(x): return x and None', 'python'))
    assert(python.some(t => t.kind === 'keyword' && t.length === 3) && python.some(t => t.kind === 'function' && t.length === 1))
    const rust = await page.evaluate(async () => (await import('/syntax.js')).syntax('fn f() -> u8 { 1 }', 'rust'))
    assert(rust.some(t => t.kind === 'keyword' && t.length === 2) && rust.some(t => t.kind === 'number'))
    await shot(page, 'code')

    // SQL Console
    await runSql(page, 'SELECT sum(doubled) AS total FROM "pipeline.tlane:converted"')
    await expectSqlValue(page, '16768')
    await shot(page, 'sql')

    // Fleet, Storage, Compare, History
    await page.locator('[data-view="fleet"]').click()
    await page.locator('.fleet-body').waitFor({ state: 'visible' })
    await page.locator('[data-view="storage"]').click()
    await page.locator('.sto-grid .sto-row').first().waitFor({ state: 'visible' })
    await page.locator('[data-view="compare"]').click()
    await page.locator('.chg-view .chg-side').waitFor({ state: 'visible' })
    await page.locator('[data-view="history"]').click()
    await page.locator('.hist-body tr[data-commit]').filter({ hasText: 'Initial conversion' }).click()
    await olderRun(page)
    await latestRun(page)

    // Mobile viewport check
    await openTab(page, 'lineage')
    await page.setViewportSize({ width: 390, height: 850 })
    await shot(page, hosted ? 'hosted-mobile' : 'mobile')
    assert.deepEqual(errors, [])
  } catch (e) {
    await shot(page, 'failure')
    console.error(errors, (await page.locator('body').innerText()).slice(-900))
    throw e
  } finally { await page.close() }
}

async function local() {
  seedViews(cwd, tl)
  browser = await chromium.launch({ executablePath: locateChromium(env), headless: true, args: ['--disable-dev-shm-usage'] })
  await inspect(await launch(), false, true)
  await inspect(await launch('--scan', scratch), false, true, true)
  // Its pages open and list while the pipelines beside them do not compile.
  writeFileSync(join(cwd, 'report.tlane'), 'let version = \n')
  const page = await browser.newPage()
  await page.goto(await launch() + '?branch=exp%2Fviews&local=1&view=' + encodeURIComponent('views/report #1.html'))
  await page.frameLocator('.view-document').getByText('View 3').waitFor()
}

try {
  command('git', 'init', '-q')
  tl('init')
  if (only) await local()
  else await everything()
} finally {
  if (browser) await browser.close()
  for (const child of children) child.kill()
  rmSync(scratch, { recursive: true, force: true })
}

async function everything() {
  const write = (path, value) => writeFileSync(join(cwd, path), value)
  write('ops.py', 'def plus(v:int)->int:\n    return v+1\n')
  write('sounds.py', `import wave, io
def audio(n:int)->bytes:
    buf = io.BytesIO()
    with wave.open(buf,'wb') as f:
        f.setnchannels(1); f.setsampwidth(2); f.setframerate(16000); f.writeframes(bytes(96000))
    return buf.getvalue()
`)
  write('ops.rs', 'pub fn twice(v:i64)->i64 {v*2}\n')
  write('pipeline.tlane', [
    'from "ops.py" import plus',
    'from "ops.rs" import twice',
    'from "sounds.py" import audio',
    'let tones = [1]',
    'let sounds = tones extend { audio = audio(tones.value)}',
    'let nums = [' + Array.from({ length: 128 }, (_, i) => i + 1).join(',') + ']',
    'let converted = nums extend { inc = plus(nums.value) doubled = twice(converted.inc) }',
    'let filtered = sql`SELECT value, doubled FROM ${converted} WHERE doubled > 4`', '',
  ].join('\n'))
  tl('check', '--codegen', '--update-lock')
  const store = 'origin:orchard', branch = 'exp/browser'
  const remote = ['--store', store, '--branch', branch]
  assert.equal(Object.keys(tl(...remote, 'doctor').resources.nodes).length, 1)
  for (const selection of [['pipeline.tlane', 'converted', 'sounds', '-m', 'Initial conversion'],
    ['pipeline.tlane:filtered', '-m', 'Filter small values']]) {
    tl('run', ...selection)
    const result = tl(...remote, 'run', ...selection)
    const source = tl('fetch', store, branch)
    assert.equal(source.commit, result.commit)
    const pushed = tl('push', store + '/' + branch, '--to', store, '--branch', 'browser')
    assert.equal(pushed.commit, result.commit)
  }
  seedViews(cwd, tl, store)
  const server = tl('--store', store, '--branch', 'browser', 'ui').url
  write('ops.py', 'def plus(v:int)->int:\n    return v+2\n')
  const url = await launch()
  browser = await chromium.launch({ executablePath: locateChromium(env), headless: true, args: ['--disable-dev-shm-usage', pin(ca)] })
  await inspect(url, false, true)
  await inspect(server, true, true)
  await inspect(await launch('--scan', scratch), false, true, true)
  await inspect(url, false)
  await inspect(server, true)
  console.log('Workbench local and hosted Chromium checks passed')
}
