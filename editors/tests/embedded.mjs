// The embedded Workbench in Chromium under the webview's conditions, against
// a real owner. Not a VS Code host: the page is served from one origin and
// the packaged media from another (as vscode-webview:// and
// vscode-resource are), with the extension's exact page, CSP and transport.
// acquireVsCodeApi() is bridged to the extension host's message handler
// (src/workbench.js receive) and owner forwarder (src/owner.js).
// Arguments: [/path/to/tl /path/to/project [/path/to/chromium [table]]]. Without them a
// small project of its own is run with TL_BIN or target/debug/tl.
// Run `node editors/vscode/prepare.js` first (npm test does).
import assert from 'node:assert/strict'
import { createServer } from 'node:http'
import { once } from 'node:events'
import { appendFileSync, mkdtempSync, mkdirSync, rmSync, writeFileSync } from 'node:fs'
import { readFile } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { extname, join, resolve, sep } from 'node:path'
import { fileURLToPath } from 'node:url'
import { execFileSync } from 'node:child_process'
import { locateChromium } from '../../ui/tests/workbench.js'

const require = createRequire(import.meta.url)
const { chromium } = require('../../ui/node_modules/playwright-core')
const { owner } = require('../vscode/src/owner.js')
const { receive, page: workbenchPage } = require('../vscode/src/workbench.js')

const [givenBinary, givenProject, browserPath] = process.argv.slice(2, 5).map(p => p && resolve(p))
// The table the Graph command opens on, as from the button above it.
const opened = process.argv[5] || (givenProject ? null : 'pipeline.tlane:big')
const binary = givenBinary || resolve(process.env.TL_BIN || fileURLToPath(new URL('../../target/debug/tl', import.meta.url)))
const root = givenProject ? null : mkdtempSync(join(tmpdir(), 'tl-embedded-'))
process.on('exit', () => root && rmSync(root, { recursive: true, force: true }))
const project = givenProject || example()

/** A project with one stored table and one read from it. */
function example() {
  const cwd = join(root, 'orchard')
  for (const name of ['TL_STORE', 'TL_BRANCH', 'TL_AUTH_TOKEN', 'TL_SERVER']) delete process.env[name]
  Object.assign(process.env, { HOME: root, XDG_CONFIG_HOME: join(root, '.config') })
  mkdirSync(cwd)
  execFileSync('git', ['init', '-q', cwd])
  const tl = (...args) => execFileSync(binary, args, { cwd, timeout: 30000, stdio: ['ignore', 'pipe', 'inherit'] })
  tl('init')
  mkdirSync(join(cwd, 'views'))
  writeFileSync(join(cwd, 'views/board.html'), '<!doctype html><h1>Board</h1>')
  writeFileSync(join(cwd, 'app.py'), '')
  appendFileSync(join(cwd, 'tl.toml'), '\n[app.rater]\nentry = "app.py"\n')
  writeFileSync(join(cwd, 'pipeline.tlane'), 'let nums = [1, 2, 3]\nlet big = sql`SELECT value FROM ${nums} WHERE value > 1`\n')
  tl('run', 'pipeline.tlane:nums', 'pipeline.tlane:big')
  return cwd
}
const executablePath = browserPath || locateChromium()
const media = fileURLToPath(new URL('../vscode/media/', import.meta.url))
const TYPES = { '.js': 'text/javascript', '.mjs': 'text/javascript', '.css': 'text/css', '.json': 'application/json',
  '.wasm': 'application/wasm', '.scm': 'text/plain', '.svg': 'image/svg+xml' }

async function serve(handler) {
  const server = createServer(handler)
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  return server
}
// Packaged media, cross-origin to the page. VS Code's resource loader answers
// with Access-Control-Allow-Origin: *, which module scripts need.
const assets = await serve(async (req, res) => {
  const file = join(media, decodeURIComponent(new URL(req.url, 'http://x').pathname))
  if (!file.startsWith(media)) return res.writeHead(403).end()
  try {
    const body = await readFile(file)
    res.writeHead(200, { 'content-type': TYPES[extname(file)] || 'application/octet-stream', 'access-control-allow-origin': '*' }).end(body)
  } catch { res.writeHead(404).end() }
})
const assetOrigin = `http://127.0.0.1:${assets.address().port}`
// The page origin: `localhost` differs from 127.0.0.1, so assets are cross-origin.
const web = { cspSource: assetOrigin, asWebviewUri: uri => assetOrigin + '/' + uri.fsPath.slice(media.length).split(sep).join('/') }
const v = { Uri: { joinPath: (base, file) => ({ fsPath: join(base.fsPath, file) }) } }
let html = workbenchPage(v, web, { fsPath: media }, opened ? { tab: 'lineage', table: opened } : {})
const pageServer = await serve((req, res) => res.writeHead(200, { 'content-type': 'text/html' }).end(html))
const pageUrl = `http://localhost:${pageServer.address().port}/index.html`

const forwarder = owner({ binary, cwd: project, args: [] })
const inflight = new Map(), sent = [], forwarded = []
let browser
try {
  browser = await chromium.launch({ executablePath, args: ['--no-sandbox'] })
  const page = await browser.newPage()
  const problems = []
  page.on('console', m => { if (m.type() === 'error') problems.push(m.text()) })
  page.on('pageerror', e => problems.push(e.message))
  await page.addInitScript(() => {
    document.addEventListener('securitypolicyviolation', e => console.error('CSP ' + e.violatedDirective + ' ' + e.blockedURI))
    window.acquireVsCodeApi = () => ({ postMessage: m => window.toHost(m), getState() {}, setState() {} })
    // Playwright passes JSON; VS Code delivers answer bodies as Uint8Array.
    window.fromHost = m => {
      if (m.body64 !== undefined) m.body = Uint8Array.from(atob(m.body64), c => c.charCodeAt(0))
      window.postMessage(m, '*')
    }
    addEventListener('DOMContentLoaded', () => document.body.classList.add('vscode-dark'))
  })
  // Answers still in flight when the test ends have no page to reach.
  const toPage = m => page.evaluate(m => window.fromHost(m), m.body ? { ...m, body: undefined, body64: Buffer.from(m.body).toString('base64') } : m)
    .catch(e => { if (!page.isClosed()) throw e })
  const editor = { open: (path, line) => sent.push({ type: 'open', path, line }), view: async query => sent.push({ type: 'view', url: await forwarder.address(query) }) }
  await page.exposeFunction('toHost', message => {
    if (message.type === 'fetch') forwarded.push(message.url)
    if (['ready', 'failed'].includes(message.type)) sent.push(message)
    return receive(message, { forward: (m, s) => forwarder.forward(m, s).then(a => { forwarded.push(a.status + ' ' + m.url); return a }), inflight, send: toPage, editor })
  })
  const started = Date.now()
  await page.goto(pageUrl)
  const until = async (test, what, ms = 60000) => {
    const end = Date.now() + ms
    for (;;) {
      const value = await test()
      if (value) return value
      if (Date.now() > end) throw Error('Timed out waiting for ' + what + '\n' + problems.join('\n') + '\n' + JSON.stringify(sent))
      await new Promise(r => setTimeout(r, 100))
    }
  }
  await until(() => sent.find(m => m.type === 'ready' || m.type === 'failed'), 'the Workbench to start')
  assert.equal(sent.find(m => m.type === 'failed')?.message, undefined)
  const cards = await until(async () => (await page.locator('.card').count()) || 0, 'graph cards')
  // Layout ran in the ELK worker and wires in the routing worker, both from blobs.
  await until(async () => (await page.locator('svg.wires path').count()) > 0, 'routed wires')
  console.log(`Graph of ${project.split(sep).pop()}: ${cards} cards in ${Date.now() - started} ms`)

  if (opened) await page.waitForFunction(title => {
    const card = document.querySelector('.card.selected')?.getBoundingClientRect()
    return document.querySelector('.card.selected')?.textContent.includes(title) && card.left >= 0 && card.top >= 0 && card.left < innerWidth && card.top < innerHeight
  }, opened.split(':').at(-1), { timeout: 10000 })

  // Theme follows VS Code's body class.
  await page.evaluate(() => { document.body.classList.replace('vscode-dark', 'vscode-light') })
  await until(async () => (await page.evaluate(() => document.documentElement.dataset.theme)) === 'light', 'the light theme')

  // A double click opens the source here, as in a browser; only the VS Code button opens the editor.
  const card = page.locator('.card').first()
  await card.dblclick()
  await page.locator('.page:not([hidden]) .sourceview').waitFor()
  assert.equal(sent.find(m => m.type === 'open'), undefined)
  await page.locator('#tabsbar .in-editor').click()
  const shown = await until(() => sent.find(m => m.type === 'open'), 'the VS Code button')
  assert.match(shown.path, /\.(tlane|py|rs)$/)
  await page.locator('#side .group .in-editor').first().click()
  await until(() => sent.filter(m => m.type === 'open').length === 2, 'the VS Code button of a file')
  assert.equal(sent.filter(m => m.type === 'open')[1].path, await page.locator('#side .group:has(.in-editor)').first().getAttribute('title'))

  // The cursor on a binding selects it in the Workbench.
  const store = assetOrigin + '/dist/workbench/lib/store.js'
  const tables = await page.evaluate(async url => (await import(url)).state.data.tables
    .filter(t => t.range && !t.temp).map(t => ({ name: t.name, file: t.file, range: t.range, stored: t.stored,
      audio: t.schema?.some(c => /bytes|binary|audio/i.test(JSON.stringify(c))) })), store)
  const target = tables.find(t => t.stored && t.audio) || tables.find(t => t.stored)
  await toPage({ type: 'cursor', path: target.file, line: target.range.start.line, character: target.range.start.character + 4 })
  await until(async () => (await page.evaluate(async url => (await import(url)).state.sel.table, store)) === target.name, 'the cursor selection')

  // A command opens a table's rows; media cells read ranges through the same transport.
  await toPage({ type: 'navigate', navigation: { tab: 'data', table: target.name } })
  await until(() => forwarded.some(r => /^200 \/v1\/[^/]+\/(?:Inspect|Sql)$/.test(r)), 'a rows request')
  if (target.audio) {
    await until(() => forwarded.some(r => /^20[06] \/v1\/[^/]+\/File\//.test(r)), 'a media range read')
    console.log('Media range reads went through the transport')
  }
  // Every page loads: its own content, no error and no request the host refuses.
  const run = page.locator('[data-view="run"]'), tab = name => run.click().then(() => page.locator(`.side-nav [data-open="${name}"]`).click())
  const rows = () => run.click().then(() => page.locator(`#tabsbar [data-tab="tbl:${target.name}"]`).click())
  const panel = page.locator('[data-tool="panel"]')
  const PAGES = {
    lineage: [() => tab('lineage'), '.card'], data: [rows, '.dgrid .tr'],
    sql: [() => rows().then(() => page.locator('.data-bar:visible button').filter({ hasText: /^SQL$/ }).click()), '.sqlres .dgrid .tr'],
    views: [() => tab('views'), opened && !givenProject ? '.cv-row' : null], source: [() => run.click().then(() => page.locator('#side .group:has(.in-editor)').first().click()), '.sourceview .ln'],
    ...Object.fromEntries(['Info', 'Errors', 'Logs', 'Calls'].map((name, i) => [name,
      [async () => { await run.click(); if (await panel.getAttribute('aria-pressed') !== 'true') await panel.click(); await page.locator('#drawer .dtab').filter({ hasText: name }).click() }, i ? '.drawer-body > *' : '.drawer-body .meta-row']])),
    history: [() => page.locator('[data-view="history"]').click(), '.hist-body tr[data-commit]'],
    changes: [() => page.locator('[data-view="compare"]').click(), '.chg-main .chg-split'],
    fleet: [() => page.locator('[data-view="fleet"]').click(), '.fleet-body'], storage: [() => page.locator('[data-view="storage"]').click(), '.sto-row'],
    apps: [() => tab('apps'), opened && !givenProject ? '.apps-run' : null],
    plan: [() => page.locator('[data-view="history"]').click().then(() => page.locator('.hist-body tr[data-commit]:not([data-commit=local])').first().hover()).then(() => page.getByLabel('Plan this again').first().click()).then(() => tab('lineage')), '.card'],
  }
  const broken = []
  for (const [name, [open, content]] of Object.entries(PAGES)) {
    const from = problems.length, requests = forwarded.length
    try {
      await open()
      if (content) await page.locator(content).filter({ visible: true }).first().waitFor({ timeout: 10000 })
      await page.waitForFunction(() => ![...document.querySelectorAll('.state.loading, .spinner')].some(e => e.offsetParent), null, { timeout: 10000 })
    } catch (e) { broken.push(`${name}: ${e.message.split('\n')[0]}`) }
    if (process.env.SHOTS) await page.screenshot({ path: join(process.env.SHOTS, `vs-${name}.png`) })
    for (const text of await page.locator('.state.error, .err-box, .apps-err').filter({ visible: true }).allInnerTexts()) broken.push(`${name}: ${text}`)
    broken.push(...problems.slice(from).map(p => `${name}: ${p}`), ...forwarded.slice(requests).filter(r => /^[45]/.test(r)).map(r => `${name}: ${r}`))
  }
  assert.deepEqual(broken, [], 'every page works')
  console.log(`Every page works: ${Object.keys(PAGES).join(', ')}`)

  if (!givenProject) {
    // A view opens in the browser at an address that works there.
    await tab('views')
    await page.locator('.cv-link').first().click()
    const { url } = await until(() => sent.find(m => m.type === 'view'), 'the view link')
    const view = await browser.newPage()
    await view.goto(url)
    await until(async () => (await Promise.all(view.frames().map(f => f.locator('h1').allInnerTexts().catch(() => [])))).flat().includes('Board'), 'the view', 10000)
    // Follow live hears of a run while its request stays open.
    await rows()
    await page.getByText('Follow live').click()
    await until(() => forwarded.some(r => /^200 \/v1\/[^/]+\/Watch$/.test(r)), 'the live subscription', 10000)
    assert.equal(await page.getByText(/Live follow disconnected/).count(), 0)
  }

  const blocked = problems.filter(p => /CSP|Refused|SecurityError/i.test(p))
  assert.deepEqual(blocked, [], 'no CSP or origin violations')
  console.log('Embedded Workbench transport, workers, theme, editor sync and commands passed under the webview CSP')
} finally {
  await browser?.close()
  forwarder.close()
  assets.close()
  pageServer.close()
}
