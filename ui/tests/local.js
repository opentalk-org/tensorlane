// Run a real Chromium browser against an isolated checkout and its local Workbench (`tl ui`).
import { chromium } from 'playwright-core'
import { execFileSync, spawn } from 'node:child_process'
import { strict as assert } from 'node:assert'
import { mkdtempSync, readFileSync, writeFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { basename, join, resolve } from 'node:path'
import { createInterface } from 'node:readline'
import { locateChromium, workbenchData, startRun, openTab, openTable, runSql, expectSqlValue, olderRun, latestRun, until } from './workbench.js'

const binary = resolve(process.env.TL_BIN || 'target/debug/tl')
const cwd = mkdtempSync(join(tmpdir(), 'tl-workbench-'))
const env = { ...process.env, HOME: cwd, XDG_CONFIG_HOME: join(cwd, '.config') }
for (const name of ['TL_STORE', 'TL_BRANCH', 'TL_AUTH_TOKEN', 'TL_SERVER']) delete env[name]
const tl = (...args) => execFileSync(binary, args, { cwd, env, encoding: 'utf8', timeout: 30000 })
let browser, session

try {
  execFileSync('git', ['init', '-q'], { cwd, env })
  tl('init')
  function run(n) {
    const values = Array.from({ length: 128 }, (_, i) => i + n)
    writeFileSync(join(cwd, 'pipeline.tlane'), 'let nums = [' + values.join(', ') + ']\n')
    return JSON.parse(tl('--json', 'run', 'pipeline.tlane:nums'))
  }
  const first = run(0), last = run(1)
  const doctor = JSON.parse(tl('--json', 'doctor'))
  const { nodes, recovery } = doctor.resources
  const checks = new Set(doctor.checks.map(c => c.name))
  for (const name of ['catalog', 'protected_git', 'replication', 'backup', 'stale_commits', 'disk_headroom', 'cgroup_limits', 'payload_access', 'orphaned_caches'])
    assert(checks.has(name), 'doctor omitted ' + name)
  assert(doctor.ok && doctor.checks.every(c => c.status !== 'fail'))
  assert.equal(recovery.stalled_runs, 0)
  const [worker] = Object.keys(nodes)
  assert.equal(nodes[worker].usage.build_cache.orphaned, 0)
  assert(nodes[worker].cpu_millis > 0 && nodes[worker].ram_bytes > 0 && nodes[worker].disk_bytes > 0)

  session = spawn(binary, ['ui', '--port', '0', '--json'], { cwd, env, stdio: ['ignore', 'pipe', 'inherit'] })
  const lines = createInterface({ input: session.stdout })
  const answer = await lines[Symbol.asyncIterator]().next()
  assert(!answer.done, 'No Workbench URL')
  const url = new URL(JSON.parse(answer.value).url)
  assert.equal(url.href, url.origin + '/')
  assert.equal(url.protocol, 'http:')
  const stateUrl = new URL(`/v1/${basename(cwd)}/Permissions`, url)
  const request = { method: 'POST' }
  assert.equal((await fetch(stateUrl, request)).status, 200)
  assert.equal((await fetch(stateUrl, { ...request, headers: { Origin: 'https://other.invalid' } })).status, 403)

  browser = await chromium.launch({ executablePath: locateChromium(env), headless: true, args: ['--disable-dev-shm-usage'] })
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } })
  const errors = []
  page.setDefaultTimeout(10000)
  page.on('pageerror', e => errors.push(e.message))
  await page.goto(url.href)

  // Graph loads without a login or session token.
  await page.locator('.graph .card').first().waitFor({ state: 'visible' })
  assert(!new URL(page.url()).hash.includes('token='))
  assert.equal(await page.evaluate(() => sessionStorage.getItem('tensorlane.token')), null)

  // Data tab: virtualized grid, jump, filter, record peek & lineage, block stats.
  await openTable(page, 'pipeline.tlane:nums')
  const firstCell = async n =>
    page.waitForFunction(v => document.querySelector('.dgrid .tr[data-i="0"] .td[data-j="2"]')?.textContent.trim() === String(v), n)
  await firstCell(1)

  if (process.argv.includes('--details')) {
    await page.locator('#stats').click()
    await page.locator('#dialog #columns tbody tr').last().waitFor()
    const stats = await page.locator('#dialog #columns tbody tr').last().locator('td').allTextContents()
    assert.deepEqual(stats.slice(-3), ['1', '128', '0'])
    await page.locator('#dismiss').click()
    await page.locator('[data-view="fleet"]').click()
    await page.locator(`.fleet-node[data-node="${worker}"]`).waitFor({ state: 'visible' })
    await openTable(page, 'pipeline.tlane:nums')
  }

  // Jump to _pos = 120
  await page.locator('.tbar input.jump').fill('120')
  await page.locator('.tbar input.jump').press('Enter')
  await firstCell(121)

  // Open record peek dialog (double click row 0) and inspect lineage
  await page.locator('.dgrid .tr[data-i="0"] .td[data-j="2"]').dblclick()
  await page.locator('.peek .rec-head').waitFor({ state: 'visible' })
  await page.locator('.peek .rec-link').click()
  await page.locator('.peek .rec-step').first().waitFor({ state: 'visible' })
  await page.keyboard.press('Escape')

  // WHERE filter
  await page.locator('.tbar input.where').fill('value > 125')
  await page.locator('.tbar input.where').press('Enter')
  await firstCell(126)
  assert.equal(await page.locator('.dgrid .tr').count(), 3)
  await page.locator('.tbar input.where').press('Escape')
  await firstCell(1)

  // Code view: open pipeline.tlane from Explorer
  await page.locator('#side .group').filter({ hasText: 'pipeline.tlane' }).first().click()
  await page.locator('.sourceview .code .ln').first().waitFor({ state: 'visible' })

  // A card opens where the pointer rests, never after it has moved on.
  const badge = page.locator('.sourceview .eol-item').first(), card = page.locator('.hover.float:visible')
  await badge.hover()
  await page.waitForTimeout(350)
  assert.equal(await card.count(), 0, 'The hover card opened under a passing pointer')
  await page.locator('#top .crumb').hover()
  await page.waitForTimeout(900)
  assert.equal(await card.count(), 0, 'The hover card opened after the pointer left')
  await badge.hover()
  await card.waitFor()
  // Every column names what produces it and where.
  assert.deepEqual(await card.locator('.hc-op').allTextContents(), ['input pipeline.tlane:1'])
  await page.locator('#top .crumb').hover()
  await card.waitFor({ state: 'hidden' })

  // History view: switch to earlier commit, verify read-only banner & value 0, return to head
  await page.locator('[data-view="history"]').click()
  await page.locator(`table.hist tr[data-commit="${first.commit}"]`).click()
  await olderRun(page)
  await openTable(page, 'pipeline.tlane:nums')
  await firstCell(0)
  await latestRun(page)
  await firstCell(1)

  // SQL Console: query + cancellation + bigint/truncation
  await runSql(page, 'SELECT sum(value) AS total FROM "pipeline.tlane:nums"')
  await expectSqlValue(page, '8256')
  const meta = await workbenchData(page)
  assert.equal(meta.commit, last.commit)

  if (process.argv.includes('--details')) {
    await runSql(page, 'SELECT * FROM errors LIMIT 50', { latest: true })
    await page.locator('.sqlres .sql-info').filter({ hasText: /0 rows/ }).waitFor()
    await runSql(page, "SELECT CAST('9223372036854775807' AS BIGINT) AS edge")
    await expectSqlValue(page, '9223372036854775807')
    await runSql(page, 'SELECT a.value AS v FROM "pipeline.tlane:nums" a CROSS JOIN "pipeline.tlane:nums" b')
    await page.locator('.sqlres .sql-notice').filter({ hasText: /Preview: first 500 rows/ }).waitFor()
  }

  // Compare view
  await page.locator('[data-view="compare"]').click()
  await page.locator('.chg-view .chg-side').getByText('pipeline.tlane').waitFor({ state: 'visible' })

  // Storage: the rule form previews a rule and keeps focus while typing
  await page.locator('[data-view="storage"]').click()
  await page.locator('.sto-grid .sto-row').first().waitFor()
  await page.getByRole('button', { name: /leanup rule/ }).click()
  const ttlInput = page.locator('.sto-field').filter({ hasText: 'Older than' }).locator('input')
  await ttlInput.focus()
  await ttlInput.fill('12345')
  assert.equal(await ttlInput.evaluate(el => document.activeElement === el), true, 'an input must preserve focus while typing')
  await page.locator('.sto-result').filter({ hasText: 'Would free' }).waitFor()
  await page.keyboard.press('Escape')

  // Apps view (Preact)
  await openTab(page, 'apps')
  await page.locator('.apps-body').waitFor({ state: 'visible' })

  // Earlier-commit run without a destination branch is rejected
  const stale = await startRun(page, { commit: first.commit, target: 'pipeline.tlane:nums' })
  assert.match(stale, /An earlier version needs a new branch to run into/)

  // Optional worker audio & media playback checks
  if (process.argv.includes('--worker')) {
    writeFileSync(join(cwd, 'tones.py'), `import wave, io
def sound(n:int)->bytes:
    buf = io.BytesIO()
    with wave.open(buf,'wb') as f:
        f.setnchannels(1); f.setsampwidth(2); f.setframerate(16000); f.writeframes(bytes(32000 * n))
    return buf.getvalue()
`)
    writeFileSync(join(cwd, 'audio.tlane'), 'from "tones.py" import sound\nlet tones = [1,2]\nlet sounds = sound(tones.value)\nlet long = [3]\nlet large = sound(long.value)\n')
    tl('check', '--codegen', '--update-lock')
    const audio = JSON.parse(tl('--json', 'run', 'audio.tlane'))
    await page.locator('[data-tool="reload"]').click()
    await until(page, async c => (await import('/workbench/lib/store.js')).state.data?.commit === c, audio.commit)
    // A small clip came with its row and plays from it. A large one is stored apart and read through its link.
    const response = page.waitForResponse(r => r.url().includes('/File/') && r.status() === 206)
    await openTable(page, 'audio.tlane:sounds')
    await page.locator('.dgrid .tr[data-i="0"] .td[data-j="2"]').dblclick()
    await page.waitForFunction(() => /0:01\.00/.test(document.querySelector('.peek [data-audio]')?.textContent ?? ''))
    await page.keyboard.press('Escape')
    await openTable(page, 'audio.tlane:large')
    await page.locator('.dgrid .tr[data-i="0"] .td[data-j="2"]').dblclick()
    assert.match((await response).headers()['content-range'], /^bytes 0-\d+\/96044$/)
    await page.locator('.peek .hex-row').first().waitFor()
    await page.keyboard.press('Escape')
    // A run in progress is what the page shows; its head stays one pick away, and the end shows results.
    writeFileSync(join(cwd, 'slow.py'), 'import time\ndef slow(n:int)->int:\n    time.sleep(6)\n    return n\n')
    writeFileSync(join(cwd, 'slow.tlane'), 'from "slow.py" import slow\nlet ones = [1]\nlet waits = slow(ones.value)\n')
    tl('check', '--codegen', '--update-lock')
    const mode = want => until(page, async want => (await import('/workbench/lib/store.js')).state.data?.mode === want, want)
    await startRun(page, { target: 'slow.tlane:waits' })
    await mode('live')
    await page.locator('.run-progress').filter({ hasText: /Running/ }).waitFor()
    await page.locator('#switch-run').click()
    await page.locator('.run-switch .rs-item.current').filter({ hasText: 'waits' }).waitFor()
    await page.locator(`.run-switch .rs-list .rs-item`).filter({ hasText: 'main' }).first().click()
    await mode('history')
    await page.locator('#latest').click()
    await mode('live')
    await mode('history')
    // The head picked during a run stays when the run ends, and the new run is one click away.
    writeFileSync(join(cwd, 'slow.py'), 'import time\ndef slow(n:int)->int:\n    time.sleep(5)\n    return n + 1\n')
    const held = (await workbenchData(page)).commit
    await startRun(page, { target: 'slow.tlane:waits' })
    await mode('live')
    await page.locator('#switch-run').click()
    await page.locator('.run-switch .rs-list .rs-item').filter({ hasText: 'main' }).first().click()
    await mode('history')
    await until(page, async held => { const { data } = (await import('/workbench/lib/store.js')).state; return data.commit === held && data.head !== held }, held)
    await page.locator('#latest').click()
    await until(page, async held => (await import('/workbench/lib/store.js')).state.data.commit !== held, held)
    assert.equal(await page.locator('#latest').count(), 0)
    assert((await workbenchData(page)).tables.some(t => t.name === 'slow.tlane:waits' && t.stored))
    // A failed run leaves the head's results and says so; edits that do not compile do not hide a running one.
    const slow = join(cwd, 'slow.tlane'), good = readFileSync(slow, 'utf8')
    const start = body => { writeFileSync(join(cwd, 'slow.py'), `import time\ndef slow(n:int)->int:\n    ${body}\n`)
      return startRun(page, { target: 'slow.tlane:waits' }) }
    await start('raise ValueError("boom")')
    await page.locator('.run-ended').getByText(/^(Failed|Partly failed)$/).waitFor()
    await page.locator('.run-ended').getByText('Errors').click()
    await page.locator('.drawer-body').getByText('boom').first().waitFor()
    await start('time.sleep(6)\n    return n + 2')
    await mode('live')
    writeFileSync(slow, good + 'let let = (\n')
    await page.reload()
    await page.locator('.run-warn[title^="Local changes do not compile"]').waitFor()
    writeFileSync(slow, good)
    await mode('history')
    const denied = await startRun(page, { target: 'pipeline.tlane:nums', keep: 'tones.py:sound' })
    assert.match(String(denied), /no match inside selected targets/)
  }

  assert.deepEqual(errors, [])
  console.log('Workbench auth, graph, grid, code, history, SQL, compare, storage, apps and stale denial passed')
} finally {
  await browser?.close()
  session?.kill()
  rmSync(cwd, { recursive: true, force: true })
}
