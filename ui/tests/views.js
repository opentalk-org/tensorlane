// Exercise the same archived view and app revisions on local and hosted owners.
import { strict as assert } from 'node:assert'
import { mkdirSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { openTab, switchBranch, workbenchData } from './workbench.js'

const branch = 'exp/views'

export function seedViews(cwd, tl, store) {
  mkdirSync(join(cwd, 'views'))
  const write = (file, text) => writeFileSync(join(cwd, file), text)
  for (const n of [1, 2, 3]) {
    write('app.py', '')
    write('tl.toml', `[project]\nbranch = "main"\n[app.report${n}]\nentry = "app.py"\nread = ["report.tlane:version"]\n`)
    write('report.tlane', `let version = [${n}]\n`)
    // Opaque origins in WebKit cannot load external scripts under 'self'.
    // Enforce the same constraint in Chromium without changing the server.
    write('views/report #1.html', `<!doctype html>
      <meta http-equiv="Content-Security-Policy" content="script-src 'unsafe-inline'">
      <body>View ${n}
      <script src="/tl.js${n === 2 ? '?v=2' : ''}"></script>
      <script>
        const db = tl.connect()
        const why = call => call.then(() => 'allowed', error => error.name + ' ' + error.message)
        Promise.all([why(db.secrets.list()), why(db.tokens.create('mine'))${n === 1 ? ", why(db.run('report.tlane:version'))" : ''}])
          .then(answers => { document.body.dataset.refused = answers.join('; ') })
        Promise.all([db.sql('SELECT value FROM "report.tlane:version"').all(), db.schema()])
          .then(([rows, schema]) => document.body.append('Data ' + rows[0].value + ' ' + schema.apps[0].name))
      </script>`)
    if (n === 2) write('views/second.html', '<p>Second view</p>')
    if (n === 3) break // Uncommitted checkout, distinct from both saved versions.
    const run = ['--branch', branch, 'run', 'report.tlane:version', '-m', 'Report ' + n]
    tl(...run)
    if (store) tl('--store', store, ...run)
  }
}

export async function inspectViews(page, hosted, scan = false) {
  const link = page.getByRole('link', { name: 'report #1.html' })
  const frame = page.frameLocator('.view-document')
  // A view opens in a tab of its own; its link opens it as the whole page.
  const said = (source, data = source) => frame.getByText(`View ${source} Data ${data} report${data}`).waitFor()
  const sandboxed = async () => {
    assert.equal(await frame.locator('script[src]').count(), 0)
    assert.equal(await page.locator('.view-document').getAttribute('sandbox'), 'allow-scripts')
  }
  // Its scripts may not use everything that this window may.
  const refused = async source => {
    const answers = ['a view may not use Secrets', 'a view may not use Tokens', ...source === 1 ? ['an older version is read-only'] : []]
    assert.equal(await frame.locator('body[data-refused]').getAttribute('data-refused'), answers.map(why => 'PermissionDenied ' + why).join('; '))
  }
  const report = async (source, data = source) => {
    await said(source, data)
    await refused(source)
    await sandboxed()
    assert.equal(await page.locator('#app, #stage, #activity').count(), 0)
    assert.deepEqual(await page.locator('.view-document').boundingBox(), { x: 0, y: 0, ...page.viewportSize() })
  }
  const tab = name => page.getByRole('tab', { name })
  const close = async name => {
    await tab(name).getByTitle('Close').click()
    assert.equal(await page.locator('iframe').count(), 0)
    await openTab(page, 'views')
    await link.waitFor()
  }
  const back = async () => {
    await page.goBack()
    await link.waitFor()
    assert.equal(await page.locator('iframe').count(), 0)
    assert.equal((await workbenchData(page)).branch, branch)
  }
  const apps = async n => {
    await openTab(page, 'apps')
    await page.locator('.apps-card strong').filter({ hasText: 'report' + n }).waitFor()
    // A folder's window starts the apps its checkout declares (report3), and
    // lists them beside those of the shown version. Elsewhere, and for the
    // others, the page says which command runs one.
    const checkout = scan ? [3] : [], cards = page.locator('.apps-card')
    assert.deepEqual((await cards.locator('strong').allInnerTexts()).sort(), [...new Set([n, ...checkout])].sort().map(app => 'report' + app))
    for (const app of new Set([n, ...checkout])) {
      const card = cards.filter({ hasText: 'report' + app }), starts = checkout.includes(app)
      assert.deepEqual(await card.locator('button').evaluateAll(all => all.map(b => b.title || b.textContent)),
        starts ? ['Open', 'Mint token'] : ['Mint token'])
      assert.deepEqual(await card.locator('.apps-run').allInnerTexts(), starts ? [] : ['tl app run report' + app])
    }
    await openTab(page, 'views')
  }
  const copy = page.locator('.cv-row').filter({ has: link }).getByTitle('Copy link', { exact: true })
  const copyUrl = async () => {
    await page.context().grantPermissions(['clipboard-read', 'clipboard-write'])
    await copy.click()
    const toast = page.locator('.toast').filter({ hasText: 'Link copied' })
    await toast.locator('button').click()
    const url = new URL(await page.evaluate(() => navigator.clipboard.readText()))
    assert.equal(url.href, await link.getAttribute('href'))
    return url
  }

  await switchBranch(page, branch)
  await openTab(page, 'views')
  await link.waitFor()
  assert.equal(await page.locator('iframe').count(), 0)
  await link.click()
  await said(2)
  await sandboxed()
  // It keeps its place while another tab is shown, and `×` closes it.
  await openTab(page, 'views')
  assert.equal(await page.locator('iframe').count(), 1)
  await tab('report #1.html').click()
  await said(2)
  await close('report #1.html')
  await apps(2)
  await page.getByRole('link', { name: 'second.html' }).click()
  await frame.getByText('Second view').waitFor()
  await close('second.html')
  await page.locator('[data-view="history"]').click()
  await page.locator('.hist-body tr[data-commit]').filter({ hasText: 'Report 1' }).click()
  await link.waitFor()
  assert.deepEqual(await page.locator('.cv-link').allTextContents(), ['report #1.html'])
  await apps(1)

  const url = await copyUrl()
  assert.equal(url.searchParams.get('project'), hosted || scan ? 'orchard' : null)
  assert.equal(url.searchParams.get('branch'), branch)
  assert.equal(url.searchParams.get('commit'), (await workbenchData(page)).commit)
  assert.equal(url.searchParams.get('view'), 'views/report #1.html')
  assert.equal(url.hash, '')
  if (!hosted) {
    const fresh = await page.context().browser().newPage()
    try {
      await fresh.goto(url.href)
      await fresh.frameLocator('.view-document').getByText('View 1 Data 1 report1').waitFor({ timeout: 10000 })
      assert.equal(await fresh.evaluate(() => sessionStorage.getItem('tensorlane.token')), null)
    } finally { await fresh.close() }
  }
  await page.goto(url.href)
  await report(1)
  await back()

  await page.context().clearPermissions()
  await page.context().grantPermissions([])
  await copy.click()
  const field = page.getByLabel('View link')
  assert.equal(await field.inputValue(), url.href)
  assert(await field.evaluate(el => el.selectionStart === 0 && el.selectionEnd === el.value.length))
  assert.equal(await page.getByText('Link copied').count(), 0)
  await page.keyboard.press('Escape')

  if (!hosted) {
    await page.locator('[data-view="history"]').click()
    await page.locator('.hist-body tr[data-commit="local"]').click()
    await link.waitFor()
    await apps(3)
    await openTab(page, 'apps')
    await page.locator('.apps-card').filter({ hasText: 'report3' }).getByTitle('Mint token').click()
    const token = await page.locator('.apps-token').textContent()
    const project = await page.evaluate(async () => (await import('/workbench/host.js')).projectName())
    const allowed = await fetch(new URL(`/v1/${project}/Permissions`, page.url()), { method: 'POST', headers: { Authorization: 'Bearer ' + token } })
    assert.equal((await allowed.text()).split('\n')[0], '{"Permissions":["read"]}')
    await page.keyboard.press('Escape')
    await openTab(page, 'views')
    const local = await copyUrl()
    assert.equal(local.searchParams.get('local'), '1')
    assert(!local.searchParams.has('commit'))
    await page.goto(local.href)
    await report(3, 2)
  }
}
