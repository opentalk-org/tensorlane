// Hosted Workbench Chromium test against an isolated loopback TLS server.
import { chromium } from 'playwright-core'
import { readFileSync } from 'node:fs'
import { pin } from './tls.js'
import { strict as assert } from 'node:assert'
import { locateChromium, startRun, openTable, switchBranch, runSql, expectSqlValue, olderRun, latestRun } from './workbench.js'

const { token, ca, url } = JSON.parse(readFileSync(0, 'utf8'))
const browser = await chromium.launch({ executablePath: locateChromium(), headless: true, args: ['--disable-dev-shm-usage', pin(ca)] })
try {
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } })
  const errors = []
  page.setDefaultTimeout(10000)
  page.on('pageerror', e => errors.push(e.message))
  await page.goto(url)

  // Denied token returns to login with error message, then valid token connects.
  assert.equal(await page.inputValue('form.login [name=project]'), 'demo')
  await page.fill('form.login [name=token]', 'denied')
  await page.click('form.login button[type=submit]')
  await page.locator('form.login .err').filter({ hasText: /denied/i }).waitFor()
  await page.fill('form.login [name=token]', token)
  await page.click('form.login button[type=submit]')
  await page.locator('.graph .card').first().waitFor({ state: 'visible' })
  assert.match(await page.locator('#switch-run .mo-branch').textContent(), /exp\/hosted/)

  // Data tab rows & record lineage
  await openTable(page, 'flow.tlane:input')
  await page.locator('.dgrid .tr[data-i="3"]').waitFor({ state: 'visible' })
  const rows = (await page.locator('.dgrid .tr .td[data-j="2"]').allTextContents())
    .map(s => Number(s.replace(/[\s\u2009]/g, '').replace('−', '-')))
  assert.deepEqual(rows, [3, 7, -4, 12])
  await page.locator('.dgrid .tr[data-i="1"] .td[data-j="2"]').dblclick()
  await page.locator('.peek .rec-link').click()
  await page.locator('.peek .rec-step').first().waitFor({ state: 'visible' })
  await page.keyboard.press('Escape')

  // SQL Console
  await runSql(page, 'SELECT sum(value) AS total FROM "flow.tlane:input"')
  await expectSqlValue(page, '18')

  // Historical commit is read-only & rejects stale run submissions
  await page.locator('[data-view="history"]').click()
  await page.locator('.hist-body tr[data-commit]:not(:has(.ref-pill))').first().click()
  await olderRun(page)
  const stale = await startRun(page, { target: 'flow.tlane:input' })
  assert.match(String(stale), /An earlier version needs a new branch to run into/)
  await latestRun(page)

  // Branch switch, and a clip that plays from its row
  await switchBranch(page, 'exp/media')
  await openTable(page, 'media.tlane:sounds')
  await page.locator('.dgrid .tr[data-i="0"] .td[data-j="2"]').dblclick()
  await page.locator('.peek .rec-head').waitFor()
  await page.locator('.peek [data-audio]').waitFor()
  const denied = await page.evaluate(async () => {
    const { projectName } = await import('/workbench/host.js')
    const asked = { branch: 'exp/media', query: { statement: 'SELECT 1', parameters: { positional: [], named: {} } } }
    return (await fetch(`/v1/${encodeURIComponent(projectName())}/Sql`,
      { method: 'POST', headers: { Authorization: 'Bearer denied' }, body: JSON.stringify(asked) })).status
  })
  assert.equal(denied, 403)
  await page.keyboard.press('Escape')

  // Storage & GC dry-run
  await switchBranch(page, 'exp/hosted')
  await page.locator('[data-view="storage"]').click()
  await page.locator('.sto-grid .sto-row').first().waitFor()
  await page.getByRole('button', { name: /leanup rule/ }).click()
  await page.locator('.sto-result').filter({ hasText: 'Would free' }).waitFor()
  await page.keyboard.press('Escape')

  // Submit a cached run on head via Workbench host API and return its run_id
  const run_id = await startRun(page, { target: 'flow.tlane:input' })
  assert.deepEqual(errors, [])
  console.log(run_id)
} finally {
  await browser.close()
}
