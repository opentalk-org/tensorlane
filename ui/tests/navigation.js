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

  // A tab's menu closes several tabs in one step.
  const tabs = await browser.newPage({ viewport: { width: 1440, height: 900 } })
  tabs.on('pageerror', e => errors.push(e.message))
  const [lineage, nums, more, src, sql] = ['lineage', 'tbl:pipeline.tlane:nums', 'tbl:pipeline.tlane:more', 'src:pipeline.tlane', 'sql:1']
  const fill = async () => {
    await tabs.evaluate(async () => {
      const { go } = await import('/workbench/lib/store.js')
      go.lineage(); go.data('pipeline.tlane:nums'); go.data('pipeline.tlane:more'); go.source('pipeline.tlane'); go.sql('SELECT 41', false)
    })
    await holds([lineage, nums, more, src, sql], sql)
  }
  const holds = (ids, active) => until(tabs, want => JSON.stringify([...document.querySelectorAll('#tabsbar .tab')].map(t => [t.dataset.tab, t.ariaSelected === 'true'])) === want,
    JSON.stringify(ids.map(id => [id, id === active])))
  const at = id => tabs.locator(`#tabsbar [data-tab="${id}"]`), menu = tabs.locator('.menu')
  const pick = async (id, label) => { await at(id).click({ button: 'right' }); await menu.getByRole('menuitem', { name: label, exact: true }).click(); assert.equal(await menu.count(), 0) }
  const disabled = () => menu.locator('button:disabled').allInnerTexts()
  const focused = () => tabs.evaluate(() => document.activeElement.dataset.tab ?? document.activeElement.textContent)
  await tabs.goto(origin + '/?project=orchard&branch=main')
  await tabs.locator('.graph .card').first().waitFor()

  await at(lineage).click({ button: 'right' })
  assert.deepEqual(await menu.getByRole('menuitem').allInnerTexts(), ['Close', 'Close Others', 'Close to the Right', 'Close to the Left', 'Close All'])
  assert.deepEqual(await disabled(), ['Close Others', 'Close to the Right', 'Close to the Left'])
  await tabs.keyboard.press('Escape')
  await fill()
  await at(lineage).click({ button: 'right' })
  assert.deepEqual(await disabled(), ['Close to the Left'])
  await at(sql).click({ button: 'right' })   // a second menu replaces the first
  assert.equal(await menu.count(), 1)
  assert.deepEqual(await disabled(), ['Close to the Right'])
  // Arrows skip disabled items and wrap; Escape returns the focus to the tab.
  const steps = []
  for (const key of ['ArrowDown', 'ArrowDown', 'ArrowDown', 'ArrowDown', 'ArrowUp', 'Home', 'End']) { await tabs.keyboard.press(key); steps.push(await focused()) }
  assert.deepEqual(steps, ['Close Others', 'Close to the Left', 'Close All', 'Close', 'Close All', 'Close', 'Close All'])
  await tabs.keyboard.press('Escape')
  assert.equal(await menu.count(), 0)
  assert.equal(await focused(), sql)
  for (const key of ['Shift+F10', 'ContextMenu']) {
    await tabs.keyboard.press(key)
    assert.equal(await focused(), 'Close')
    await tabs.keyboard.press('Tab')
    assert.equal(await menu.count(), 0)
    await at(sql).focus()
  }
  // Near the corner the menu stays inside the window; a press elsewhere and a resize close it.
  await tabs.evaluate(async () => (await import('/workbench/shell/menu.js')).contextMenu(innerWidth - 2, innerHeight - 2, [{ label: 'One', run() {} }]))
  const box = await menu.boundingBox()
  assert(box.x + box.width <= 1432 && box.y + box.height <= 892, JSON.stringify(box))
  await tabs.mouse.click(700, 500)
  assert.equal(await menu.count(), 0)
  await at(sql).click({ button: 'right' })
  await tabs.setViewportSize({ width: 1400, height: 900 })
  await menu.waitFor({ state: 'detached' })

  // An item that keeps the menu open changes in place: same element, scroll and focus. Only checkboxes toggle.
  await tabs.evaluate(async () => {
    const { contextMenu } = await import('/workbench/shell/menu.js')
    contextMenu(300, 100, Array.from({ length: 60 }, (_, i) => ({ label: `Item ${i}`, keep: true, run() {}, ...(i === 50 ? { check: false } : {}) })))
  })
  const kept = await menu.elementHandle(), box50 = menu.getByRole('menuitemcheckbox', { name: 'Item 50' })
  await box50.scrollIntoViewIfNeeded()
  const scrolled = await menu.evaluate(el => el.scrollTop)
  assert(scrolled > 0)
  for (const on of [true, false, true]) {
    await box50.click()
    assert.equal(await box50.getAttribute('aria-checked'), String(on))
    assert.equal(await box50.locator('.check svg').count(), Number(on))
  }
  await menu.getByRole('menuitem', { name: 'Item 49' }).click()
  assert.equal(await menu.getByRole('menuitemcheckbox').count(), 1)
  assert.equal(await menu.evaluate((el, was) => el === was, kept), true)
  assert.equal(await menu.evaluate(el => el.scrollTop), scrolled)
  assert.equal(await focused(), 'Item 49')
  await tabs.keyboard.press('Escape')

  // The shown tab gives way to the nearest one that stays: left of it, else right of it.
  await pick(nums, 'Close to the Right')
  await holds([lineage, nums], nums)
  assert.equal(await tabs.evaluate(async () => (await import('/workbench/views/sql/tabs.js')).textOf(1)), undefined)
  await fill()
  await at(more).click()
  await pick(src, 'Close to the Left')
  await holds([src, sql], src)
  await pick(sql, 'Close Others')
  await holds([sql], sql)
  await pick(sql, 'Close')
  await holds([], null)
  assert.equal(await tabs.evaluate(() => document.activeElement.getAttribute('role')), 'tablist')
  // The closed query is gone: a new query tab starts without its text.
  await tabs.evaluate(async () => (await import('/workbench/lib/store.js')).go.sql())
  await holds([sql], sql)
  await tabs.locator('.sqlview:visible textarea.sqlin').waitFor()
  assert.notEqual(await tabs.locator('.sqlview:visible textarea.sqlin').inputValue(), 'SELECT 41')
  assert.equal(await tabs.evaluate(async () => (await import('/workbench/lib/store.js')).state.seed), null)
  await pick(sql, 'Close')
  await fill()
  await at(more).click()
  // Enter and Space choose; the focus goes to the tab as drawn now, or to the shown tab once it closed.
  await at(more).click({ button: 'right' })
  await tabs.evaluate(async () => { const { state, set } = await import('/workbench/lib/store.js'); set({ files: [...state.files] }) })
  await tabs.keyboard.press('Escape')
  assert.equal(await focused(), more)
  await at(lineage).focus()
  await tabs.keyboard.press('Shift+F10')
  await tabs.keyboard.press('Enter')
  await holds([nums, more, src, sql], more)
  assert.equal(await focused(), more)
  await tabs.keyboard.press('Shift+F10')
  for (const key of ['ArrowDown', 'ArrowDown', 'Space']) await tabs.keyboard.press(key)   // past its definition and Lineage
  await holds([nums, src, sql], nums)
  assert.equal(await focused(), nums)
  await tabs.evaluate(async () => { const { state, go } = await import('/workbench/lib/store.js'); go.lineage(); go.data(state.table) })
  await holds([nums, src, sql, lineage], nums)
  // With every tab closed none comes back, not even after a reload, and only the empty page is kept.
  await pick(src, 'Close All')
  await holds([], null)
  await tabs.getByText('Open a file or table from the sidebar').waitFor()
  assert.equal(await tabs.locator('.sourceview, .sqlview, .dgrid').count(), 0)
  assert.equal(await tabs.evaluate(() => sessionStorage.getItem('tensorlane.tabs.orchard')), '[]')
  assert.equal(await tabs.evaluate(async () => (await import('/workbench/lib/store.js')).state.table), null)
  assert.equal(new URLSearchParams(new URL(tabs.url()).hash.slice(1)).has('t'), false)
  await tabs.reload()
  await tabs.getByText('Open a file or table from the sidebar').waitFor()
  await until(tabs, async () => (await import('/workbench/lib/store.js')).state.conn.status === 'ready')
  await holds([], null)
  await tabs.close()

  // Folders start closed in a large project. What the user chose stays through revisions of any size, not in another project.
  const tree = await browser.newPage()
  await tree.goto(origin + '/?project=orchard')
  await tree.locator('.graph .card').first().waitFor()
  /** Show a revision with `count` files in `lib/` and one in `etc/`. */
  const sized = (count, project = 'orchard') => tree.evaluate(async ([count, project]) => {
    const { state, set } = await import('/workbench/lib/store.js')
    const paths = ['etc/one.tlane', ...Array.from({ length: count }, (_, i) => `lib/f${i}.tlane`)]
    set({ data: { ...state.data, project, files: paths.map(path => ({ path, text: '', semantic: [], symbols: [] })) } })
  }, [count, project])
  const folder = name => tree.locator('.tree .folder').filter({ hasText: name })
  const folds = async (etc, lib) => {
    for (const [name, open] of [['etc', etc], ['lib', lib]])
      await tree.locator(`.tree .folder[aria-expanded="${open}"]`).filter({ hasText: name }).waitFor()
  }
  await sized(39)
  await folds(true, true)
  await sized(40)
  await folds(false, false)
  await folder('lib').click()
  await folds(false, true)
  await sized(5)
  await folds(true, true)
  await folder('etc').click()
  await folds(false, true)
  await sized(50)
  await folds(false, true)
  await tree.locator('.side-filter input').fill('one')
  await tree.locator('.tree .folder[aria-expanded="true"]').filter({ hasText: 'etc' }).click()
  await tree.locator('.side-filter input').fill('')
  await folds(false, true)
  await sized(5, 'other')
  await folds(true, true)
  await tree.close()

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

  // Of a long pipeline only what is near the view is in the page: headers zoomed out, columns closer up. Hover and
  // short moves keep the elements there, and the selected card is there wherever it is.
  writeFileSync(join(cwd, 'pipeline.tlane'), Array.from({ length: 120 }, (_, i) => `let t${i} = ${i ? `[...t${i - 1}]` : '[1]'}\n`).join(''))
  tl('--branch', 'exp/long', 'run', 'pipeline.tlane:t0')
  await page.goto(origin + '/?project=orchard&branch=exp%2Flong')
  const cards = page.locator('.graph .card'), count = selector => page.locator('.graph ' + selector).count()
  await cards.first().waitFor()
  assert((await cards.count()) < 60 && !await count('.col'), 'headers near the view only')
  // The pipeline starts below what is shown first, and hovering a card does not scroll to it.
  await page.mouse.move(700, 400); await page.mouse.wheel(0, 500)
  await page.waitForFunction(() => document.querySelectorAll('.graph .card')[2].getBoundingClientRect().bottom < innerHeight - 100)
  await page.evaluate(() => { window.kept = [...document.querySelectorAll('.graph .card, .wires > *')] })
  await cards.nth(2).hover()
  await page.locator('.wire.hot').first().waitFor({ state: 'attached' })
  await page.mouse.wheel(30, 20)
  assert(await page.evaluate(() => new Promise(done => requestAnimationFrame(() => done(window.kept.every(e => e.isConnected))))), 'the same elements')
  await cards.nth(2).click()
  await page.keyboard.press('0')
  await page.waitForFunction(() => document.querySelectorAll('.graph .card.selected .col').length === 1)
  for (let i = 0; i < 12; i++) await page.mouse.wheel(900, 39)
  await page.waitForFunction(() => !document.querySelector('.graph .card[data-card$=":t0"]') && document.querySelector('.graph .card.selected'))
  await page.keyboard.press('Shift+F10')
  await page.locator('.menu').getByText('Open Rows').waitFor()

  assert.deepEqual(errors, [])
  console.log('Workbench Back, Forward, search return, reload and tab menu passed')
} finally {
  await browser?.close()
  session?.kill()
  rmSync(root, { recursive: true, force: true })
}
