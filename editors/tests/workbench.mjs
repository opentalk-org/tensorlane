// The embedded Workbench in a real VS Code desktop (VS Code or VSCodium) on
// an existing project with stored results: it loads the graph, opens sources
// in the editor, follows the cursor and the theme, and reads media.
// Arguments: /path/to/code /path/to/tl /path/to/project [screenshots]
// The extension runs from this checkout (--extensionDevelopmentPath); run
// `node editors/vscode/prepare.js` first. Needs a display.
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'

const { chromium } = createRequire(new URL('../../ui/package.json', import.meta.url))('playwright-core')
const [code, binary, project, shots] = process.argv.slice(2).map(p => p && resolve(p))
const extension = fileURLToPath(new URL('../vscode/', import.meta.url))
const root = await mkdtemp(join(tmpdir(), 'tensorlane-workbench-'))
const profile = join(root, 'profile')
async function until(get, what, ms = 60000) {
  const end = Date.now() + ms
  for (;;) {
    const value = await get()
    if (value) return value
    if (Date.now() > end) throw Error('Timed out waiting for ' + what)
    await delay(100)
  }
}
const pipeline = (await readFile(join(project, 'pipeline.tlane'), 'utf8').catch(() => null)) === null ? 'data.tlane' : 'pipeline.tlane'
let app, browser
try {
  await mkdir(join(profile, 'User'), { recursive: true })
  await writeFile(join(profile, 'User/settings.json'), JSON.stringify({
    'tensorlane.executable': binary, 'tensorlane.autoPlan': false, 'workbench.startupEditor': 'none', 'git.enabled': false,
    'telemetry.telemetryLevel': 'off', 'extensions.autoUpdate': false, 'update.mode': 'none', 'window.dialogStyle': 'custom',
    'workbench.colorTheme': 'Default Dark Modern', 'workbench.tips.enabled': false, 'chat.disableAIFeatures': true }))
  app = spawn(code, ['--disable-gpu', '--disable-telemetry', '--skip-welcome', '--skip-release-notes', '--disable-workspace-trust',
    '--user-data-dir=' + profile, '--extensions-dir=' + join(root, 'extensions'), '--extensionDevelopmentPath=' + extension,
    '--remote-debugging-port=0', project, join(project, pipeline)], { stdio: 'ignore' })
  const port = await until(async () => {
    assert.equal(app.exitCode, null)
    return (await readFile(join(profile, 'DevToolsActivePort'), 'utf8').catch(() => '')).split('\n')[0]
  }, 'VS Code')
  browser = await chromium.connectOverCDP('http://127.0.0.1:' + port)
  const p = await until(() => browser.contexts()[0]?.pages().find(p => p.url().includes('workbench.html')), 'the window')
  const shot = async label => { if (shots) { await mkdir(shots, { recursive: true }); await p.screenshot({ path: join(shots, label + '.png') }) } }
  const frame = selector => until(async () => {
    for (const f of p.frames()) {
      try { if (!f.isDetached() && await f.locator(selector).count()) return f } catch (e) {
        if (p.isClosed() || !/closed|detached|destroyed/.test(e.message)) throw e
      }
    }
  }, selector, 90000)
  const command = async name => {
    const picker = p.locator('.quick-input-widget:visible')
    await picker.waitFor({ state: 'hidden' })
    await p.keyboard.press('F1')
    const input = picker.locator('input').first()
    await input.waitFor()
    await input.fill('>Tensorlane: ' + name)
    await picker.locator('.monaco-list-row.focused[aria-label^="Tensorlane: ' + name + '"]').waitFor()
    await p.keyboard.press('Enter')
    await picker.waitFor({ state: 'hidden' })
  }
  await p.locator('.monaco-editor .view-line').first().waitFor()
  const started = Date.now()
  await command('Show Pipeline Graph')
  const wb = await frame('.card')
  await until(async () => (await wb.locator('svg.wires path').count()) > 0, 'routed wires')
  console.log(`Embedded Workbench graph: ${await wb.locator('.card').count()} cards in ${Date.now() - started} ms`)
  assert.equal(await wb.evaluate(() => document.documentElement.dataset.theme), 'dark')
  await shot('graph')

  // A card double click opens its definition in VS Code's editor, not a Workbench tab.
  const tabs = () => p.locator('.tabs-container .tab').allInnerTexts()
  const before = await tabs()
  const card = wb.locator('.card').first()
  await card.dblclick()
  await until(async () => (await tabs()).length > before.length || (await tabs()).some(t => /\.(tlane|py)/.test(t)), 'the editor to open a source')
  assert.equal(await wb.locator('.tab[data-tab^="src:"]').count(), 0, 'no Workbench source tab')
  await shot('source')

  // The cursor on a binding in the opened .tlane file selects it in the Workbench.
  const line = p.locator('.editor-instance .view-line').filter({ hasText: /^\s*let[\s\u00a0]+\w+[\s\u00a0]*=/ }).first()
  const name = (await line.innerText()).match(/let[\s\u00a0]+(\w+)/)[1]
  // A table's definition range is its binding name.
  await line.getByText(name, { exact: true }).first().click()
  await until(async () => (await wb.locator('.card.selected').allInnerTexts()).some(t => t.includes(name)), 'the cursor to select ' + name)
  await shot('cursor')

  // The theme follows VS Code.
  const picker = p.locator('.quick-input-widget:visible')
  // The Workbench may hold focus after selecting; the palette opens from the editor.
  await p.locator('.editor-instance .view-line').first().click()
  // Preferences: Color Theme.
  await p.keyboard.press('Control+K')
  await p.keyboard.press('Control+T')
  await picker.locator('input').first().fill('Light Modern')
  await picker.locator('.monaco-list-row.focused[aria-label*="Light Modern"]').waitFor()
  await p.keyboard.press('Enter')
  await until(async () => (await wb.evaluate(() => document.documentElement.dataset.theme)) === 'light', 'the light theme')
  await shot('light')
  console.log('Embedded Workbench in VS Code: graph, editor sources, cursor selection and theme passed')
} catch (error) {
  // Show what the webview displayed: its text names a failed load.
  const page = browser?.contexts()[0]?.pages().find(p => p.url().includes('workbench.html'))
  for (const f of page?.frames() || []) if (f.url().includes('fake.html'))
    console.error('Webview text:', (await f.evaluate(() => document.body.innerText).catch(() => '')).slice(0, 600))
  if (page && shots) await page.screenshot({ path: join(shots, 'failure.png'), timeout: 3000 }).catch(() => {})
  throw error
} finally {
  // The launcher can exit before the editor it started: close the editor itself.
  await browser?.newBrowserCDPSession().then(cdp => cdp.send('Browser.close')).catch(() => {})
  await browser?.close().catch(() => {})
  if (app && app.exitCode === null && !app.signalCode) app.kill()
  await delay(2000)
  await rm(root, { recursive: true, force: true, maxRetries: 5 })
}
