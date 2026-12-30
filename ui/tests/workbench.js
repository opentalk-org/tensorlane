// Shared Playwright helpers for the `ui/workbench/` browser suites.
import { strict as assert } from 'node:assert'
import { existsSync, readdirSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { chromium } from 'playwright-core'

/** Find a usable Chromium binary (env, PATH, Nix store, or Playwright cache). */
export function locateChromium(env = process.env) {
  if (env.CHROMIUM) return resolve(env.CHROMIUM)
  for (const name of ['chromium', 'chromium-browser', 'google-chrome']) {
    const hit = (env.PATH || '').split(':').map(p => join(p, name)).find(p => existsSync(p))
    if (hit) return hit
  }
  const bundled = chromium.executablePath()
  if (bundled && existsSync(bundled)) return bundled
  if (existsSync('/nix/store')) {
    for (const entry of readdirSync('/nix/store')) {
      if (!entry.includes('-chromium-')) continue
      const candidate = join('/nix/store', entry, 'bin/chromium')
      if (existsSync(candidate)) return candidate
    }
  }
  return bundled
}

/** Read the current Workbench `state.data` snapshot from the live module. */
export const workbenchData = page =>
  page.evaluate(async () => (await import('/workbench/lib/store.js')).state.data)

/** Start a run as the page's buttons do: its ID, or why it was refused. */
export const startRun = (page, given) => page.evaluate(async given =>
  (await import('/workbench/launch.js')).startRun(given).catch(error => error.message), given)

/** Show `lineage`, `views` or `apps` from the links under the Explorer. */
export async function openTab(page, tab) {
  await page.locator('[data-view="run"]').click()
  await page.locator(`.side-nav [data-open="${tab}"]`).click()
}

/** An Explorer row by table name; the filter opens the files that hold a match. */
export async function explorerTable(page, name) {
  const short = name.split(':').at(-1)
  await page.locator('[data-view="run"]').click()
  await page.locator('.side-filter input').fill(short)
  const row = page.locator('#side .tree .item').filter({ has: page.getByText(short, { exact: true }) }).first()
  await row.hover()
  return row
}

/** Open a table's rows in its own tab, by its short or full name. */
export async function openTable(page, name) {
  const row = await explorerTable(page, name)
  await row.getByTitle('Open rows').click()
  await page.locator('.side-filter input').fill('')
  await page.locator('.dgrid .tr:visible').first().waitFor()
}

/** Open the shown table's own query from its toolbar. */
export const tableSql = page => page.locator('.data-bar:visible button').filter({ hasText: /^SQL$/ }).click()

/** Switch to a data branch in the top bar's run picker. */
export async function switchBranch(page, name) {
  await page.locator('#switch-run').click()
  await page.locator('.run-switch .rs-branch').filter({ hasText: name }).first().click()
  await page.locator('#switch-run .mo-branch').filter({ hasText: name }).waitFor()
}

/** Show a run of the top bar's picker by its title. */
export async function pickRun(page, title) {
  await page.locator('#switch-run').click()
  await page.locator('.run-switch .rs-list .rs-item').filter({ hasText: title }).first().click()
}

/** Plan a run's code again, from its row in History. */
export async function planAgain(page, commit) {
  await page.locator('[data-view="history"]').click()
  const row = page.locator(`.hist-body tr[data-commit="${commit}"]`)
  await row.hover()
  await row.getByLabel('Plan this again').click()
}

/** An older run is shown and offers the way back to the latest one. */
export const olderRun = page => page.locator('#latest').waitFor()

/** Return from an older run to the latest. */
export async function latestRun(page) {
  await page.locator('#latest').click()
  await page.locator('#latest').waitFor({ state: 'detached' })
}

/** Run a query in the last query tab (3 opens it) and wait for results to settle. */
export async function runSql(page, statement, { latest = false } = {}) {
  await page.evaluate(() => /** @type {HTMLElement} */ (document.activeElement)?.blur())
  await page.keyboard.press('3')
  const view = page.locator('.sqlview:visible')
  await view.locator('.sql-scope button').nth(latest ? 1 : 0).click()
  await view.locator('textarea.sqlin').fill(statement)
  await view.locator('.sql-bar .btn.primary').click()
  await view.locator('.sqlres:not(.busy) .sql-info').waitFor({ state: 'visible' })
}

/** Normalize Workbench numeric cell formatting (thin-space grouping & unicode minus). */
export const formatDigits = n => String(n).replace(/^-/, '−').replace(/\B(?=(\d{3})+(?!\d))/g, '\u2009')

/** Wait until a SQL results grid cell matches `expected` (handles grouped integers). */
export async function expectSqlValue(page, expected) {
  const want = String(expected).replace(/[\s\u2009]/g, '').replace('−', '-')
  await page.waitForFunction(target => {
    for (const td of document.querySelectorAll('.sqlres .dgrid .td')) {
      const norm = (td.textContent || '').replace(/[\s\u2009]/g, '').replace('−', '-')
      if (norm === target) return true
    }
    return false
  }, want)
}

/**
 * Wait until `fn(arg)`, which may be async, answers truthy in the page.
 * `page.waitForFunction` takes an async function's promise for a truthy answer.
 */
export async function until(page, fn, arg, timeout = 15000) {
  for (const end = Date.now() + timeout; ;) {
    if (await page.evaluate(fn, arg)) return
    if (Date.now() > end) throw Error(`Still false after ${timeout} ms: ${fn}`)
    await page.waitForTimeout(50)
  }
}

// Chromium may discard network bodies once a playback worker controls
// the page. Assert the transport status and read the run ID from Workbench state.
export async function submitted(page, response) {
  if (response.status() !== 200) {
    const text = await response.text().catch(() => `HTTP ${response.status()}`)
    assert.fail(text)
  }
  const run = await page.waitForFunction(async () => {
    const { state } = await import('/workbench/lib/store.js')
    return state.run?.progress?.run || null
  })
  const id = await run.jsonValue()
  assert.match(id, /^[0-9a-f]{32}$/)
  return id
}
