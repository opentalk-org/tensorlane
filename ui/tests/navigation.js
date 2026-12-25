// Back and Forward step through the Workbench pages a user opened.
// Run: node ui/tests/navigation.js
import { chromium } from 'playwright-core'
import { execFileSync, spawn } from 'node:child_process'
import { strict as assert } from 'node:assert'
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { createInterface } from 'node:readline'
import { locateChromium, openTab, openTable, tableSql, planAgain, switchBranch, until } from './workbench.js'

const binary = resolve(process.env.TL_BIN || 'target/debug/tl')
const root = mkdtempSync(join(tmpdir(), 'tl-navigation-')), cwd = join(root, 'orchard')
const env = { ...process.env, HOME: root, XDG_CONFIG_HOME: join(root, '.config') }
for (const name of ['TL_STORE', 'TL_BRANCH', 'TL_AUTH_TOKEN', 'TL_SERVER']) delete env[name]
const tl = (...args) => execFileSync(binary, args, { cwd, env, encoding: 'utf8', timeout: 30000 })
let browser, session

try {
  execFileSync('git', ['init', '-q', cwd], { env })
  tl('init')
  const run = (n, ...branch) => {
    writeFileSync(join(cwd, 'pipeline.tlane'), `let nums = [${n}, 2]\nlet more = [${n}]\n`)
    return JSON.parse(tl('--json', ...branch, 'run', 'pipeline.tlane:nums', 'pipeline.tlane:more'))
  }
  const first = run(1)
  run(3)
  run(4, '--branch', 'exp/side')
  run(3)

  session = spawn(binary, ['ui', '--scan', root, '--port', '0', '--json'], { cwd: root, env, stdio: ['ignore', 'pipe', 'inherit'] })
  const answer = await createInterface({ input: session.stdout })[Symbol.asyncIterator]().next()
  assert(!answer.done, 'No Workbench URL')
  const { origin } = new URL(JSON.parse(answer.value).url)
  browser = await chromium.launch({ executablePath: locateChromium(env), headless: true, args: ['--disable-dev-shm-usage'] })
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } })
  const errors = []
  page.setDefaultTimeout(10000)
  page.on('pageerror', e => errors.push(e.message))

  const entries = () => page.evaluate(() => history.length)
  /** Wait until the loaded state shows `want`. */
  const shows = async want => {
    try {
      await until(page, async want => {
        const { state } = await import('/workbench/lib/store.js')
        const now = { view: state.view, tab: state.tab, table: state.table, branch: state.branch, commit: state.commit,
          mode: state.data?.mode, file: state.changes?.file ?? null, loaded: state.data?.commit, dataBranch: state.data?.branch }
        return state.conn.status === 'ready' && Object.entries(want).every(([k, v]) => now[k] === v)
      }, want)
    } catch (error) { throw Error(`Expected ${JSON.stringify(want)} at ${page.url()}`, { cause: error }) }
  }
  const shown = id => page.locator(`#tabsbar [data-tab="${id}"][aria-selected=true]`).waitFor()
  const back = async want => { await page.goBack(); await shows(want) }

  // A search result opens once: starting there adds no entry and Back returns to the results.
  await page.goto(origin + '/?projects')
  await page.locator('.ovw-search').fill('nums')
  await page.locator('.ovw-hit').filter({ hasText: 'table' }).first().click()
  await shows({ view: 'run', tab: 'data', table: 'pipeline.tlane:nums' })
  assert.equal(await entries(), 3)   // about:blank, the overview, the project
  await page.goBack()
  await page.locator('.ovw-hit').first().waitFor()
  assert.equal(await page.locator('.ovw-search').inputValue(), 'nums')
  await page.goForward()
  await shows({ tab: 'data', table: 'pipeline.tlane:nums' })

  // A tab picked while a table link still loads is kept.
  const early = await browser.newPage()
  let release
  const held = new Promise(resolve => { release = resolve })
  await early.route('**/Resources', async route => { await held; await route.continue() })
  await early.goto(origin + '/?project=orchard&table=pipeline.tlane%3Anums')
  await early.locator('[data-tab="lineage"]').click()
  release()
  await early.locator('.graph .card').first().waitFor()
  await early.close()

  // An operation's result opens its source at the definition.
  const definition = await browser.newPage()
  await definition.goto(origin + '/?project=orchard&source=pipeline.tlane&line=1')
  await definition.locator('.sourceview .ln.sel[data-line="1"]').waitFor()
  await definition.close()

  // Selecting cards changes the current entry only.
  await openTab(page, 'lineage')
  await page.locator('.graph .card').first().waitFor()
  const before = await entries()
  for (const n of [0, 1, 0]) await page.locator('.graph .card').nth(n).click()
  assert.equal(await entries(), before)

  // Tabs, tables, views, an older commit, a plan and a branch are pages.
  await openTable(page, 'pipeline.tlane:nums')
  await openTable(page, 'pipeline.tlane:more')
  await page.locator('#side .group').filter({ hasText: 'pipeline.tlane' }).first().click()
  await shows({ tab: 'src:pipeline.tlane' })
  await page.locator('[data-view="history"]').click()
  await page.locator(`tr[data-commit="${first.commit}"]`).click()
  await shows({ view: 'run', commit: first.commit, loaded: first.commit })
  await planAgain(page, first.commit)
  await shows({ mode: 'plan', loaded: first.commit })
  await switchBranch(page, 'exp/side')
  await shows({ branch: 'exp/side', commit: null, dataBranch: 'exp/side' })
  await page.locator('[data-view="history"]').click()
  await page.locator('[data-action="palette"]').click()

  await back({ view: 'run', dataBranch: 'exp/side' })
  assert.equal(await page.locator('.palette-wrap').count(), 0, 'Back left the palette open')
  await back({ branch: 'main', dataBranch: 'main', commit: first.commit, loaded: first.commit, mode: 'plan' })
  await back({ view: 'history', mode: 'history', loaded: first.commit })
  await back({ view: 'run', mode: 'history', loaded: first.commit })
  await back({ view: 'history', commit: null })
  await back({ view: 'run', tab: 'src:pipeline.tlane' })
  await back({ tab: 'data', table: 'pipeline.tlane:more' })
  await shown('tbl:pipeline.tlane:more')
  await back({ tab: 'data', table: 'pipeline.tlane:nums' })
  await shown('tbl:pipeline.tlane:nums')
  await back({ tab: 'lineage' })
  await page.goForward()
  await shows({ tab: 'data', table: 'pipeline.tlane:nums' })

  // A query is a tab, and a page to go Back from; old links to SQL still open one.
  await tableSql(page)
  await page.locator('.sqlview').waitFor()
  await shows({ view: 'run', tab: 'data' })
  assert.match(page.url(), /sql=\d/)
  await back({ tab: 'data', table: 'pipeline.tlane:nums' })
  await page.locator('.dgrid .tr:visible').first().waitFor()
  assert.equal(await page.locator('.sqlview').isVisible(), false)
  const old = await browser.newPage()
  await old.goto(origin + '/?project=orchard#v=sql')
  await old.locator('.sqlview textarea.sqlin').waitFor()
  await old.locator('[data-tab="sql:1"][aria-selected=true]').waitFor()
  await old.close()

  // An open record closes with the page it belongs to.
  await page.locator('.dgrid .tr[data-i="0"] .td[data-j="2"]').dblclick()
  await page.locator('.peek .rec-head').waitFor()
  await back({ tab: 'lineage' })
  await page.locator('.peek-back').waitFor({ state: 'hidden' })

  // A file opened in Compare is a page; Back returns to the overview.
  await page.locator(`[data-view="history"]`).click()
  const row = page.locator(`tr[data-commit="${first.commit}"]`)
  await row.hover()
  await row.getByLabel('Changes').click()
  await shows({ view: 'compare', file: null })
  await page.locator('.chg-side').getByText('pipeline.tlane').first().click()
  await shows({ view: 'compare', file: 'pipeline.tlane' })
  await page.locator('.chg-main .chg-split').waitFor({ state: 'detached' })
  await back({ view: 'compare', file: null })
  await page.locator('.chg-main .chg-split').waitFor()

  // Two ticked runs compare the older with the newer, whichever was ticked first; a third tick replaces the first.
  await page.locator('[data-view="history"]').click()
  const picks = page.locator('.hist-body tr[data-commit]:not([data-commit=local]) .hist-pick')
  const commits = await page.locator('.hist-body tr[data-commit]:not([data-commit=local])').evaluateAll(all => all.map(r => r.dataset.commit))
  assert(commits.length >= 2)
  await picks.nth(0).click()
  await page.getByText('Tick one more to compare').waitFor()
  await picks.nth(1).click()
  if (commits.length > 2) {
    await picks.nth(2).click()
    assert.deepEqual(await picks.evaluateAll(all => all.slice(0, 3).map(p => p.checked)), [false, true, true])
    await picks.nth(2).click()
    await picks.nth(0).click()
  }
  await page.locator('.hist-mark').getByText('Compare', { exact: true }).click()
  await until(page, async ([a, b]) => { const { view, changes } = (await import('/workbench/lib/store.js')).state; return view === 'compare' && changes.a === a && changes.b === b }, [commits[1], commits[0]])

  // A closed file stays closed, and reloading keeps the shown page.
  await page.locator('[data-view="run"]').click()
  await page.locator('#side .group').filter({ hasText: 'pipeline.tlane' }).first().click()
  await shows({ tab: 'src:pipeline.tlane' })
  const opened = await entries()
  await page.locator('[data-tab="src:pipeline.tlane"] .tab-close').click()
  await page.locator('[data-tab="src:pipeline.tlane"]').waitFor({ state: 'detached' })
  assert.equal(await entries(), opened)
  // Its neighbour shows instead; a reload keeps that and every other tab, in order.
  const tabRow = () => page.locator('#tabsbar .tab').evaluateAll(all => all.map(t => [t.dataset.tab, t.ariaSelected]))
  const left = await tabRow()
  assert.equal(left.filter(([, on]) => on === 'true').length, 1)
  await page.reload()
  await page.locator('#tabsbar .tab.active').waitFor()
  await shows({ view: 'run' })
  assert.deepEqual(await tabRow(), left)
  assert.equal(await entries(), opened)
  await back({ view: 'run', tab: 'lineage' })
  assert.equal(await page.locator('[data-tab="src:pipeline.tlane"]').count(), 0)

  // A bare project link gains its branch without a second entry.
  const bare = await browser.newPage()
  await bare.goto(origin + '/?project=orchard')
  await bare.waitForFunction(() => new URL(location.href).searchParams.get('branch') === 'main')
  await bare.locator('.graph .card').first().waitFor()
  assert.equal(await bare.evaluate(() => history.length), 2)   // about:blank and the project
  await bare.close()

  // Projects and Dependencies are two pages of one site; the old overview link is the first.
  await page.goto(origin + '/?projects')
  await page.locator('.pj-row').filter({ hasText: 'orchard' }).waitFor()
  await page.locator('#activity a').filter({ hasText: 'Dependencies' }).click()
  await page.locator('.site-deps .dep-page, .site-deps .state').first().waitFor()
  assert.match(page.url(), /projects=deps$/)
  await page.goBack()
  await page.locator('.pj-row').filter({ hasText: 'orchard' }).waitFor()

  assert.deepEqual(errors, [])
  console.log('Workbench Back, Forward, search return and reload passed')
} finally {
  await browser?.close()
  session?.kill()
  rmSync(root, { recursive: true, force: true })
}
