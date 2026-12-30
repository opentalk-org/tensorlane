// What happens while a page is open: following a table, running continuously
// and stopping that, copying the schema, moving branches, and starting runs
// from a table's card.
// Run: node ui/tests/live.js
import { chromium } from 'playwright-core'
import { execFileSync, spawn } from 'node:child_process'
import { strict as assert } from 'node:assert'
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { createInterface } from 'node:readline'
import { connect } from '../../sdks/js/index.js'
import { locateChromium, openTable, until } from './workbench.js'

const binary = resolve(process.env.TL_BIN || 'target/debug/tl')
const root = mkdtempSync(join(tmpdir(), 'tl-live-')), cwd = join(root, 'orchard')
const env = { ...process.env, HOME: root, XDG_CONFIG_HOME: join(root, '.config') }
for (const name of ['TL_STORE', 'TL_BRANCH', 'TL_AUTH_TOKEN', 'TL_SERVER']) delete env[name]
const tl = (...args) => execFileSync(binary, args, { cwd, env, encoding: 'utf8', timeout: 30000 })
let browser, session

try {
  execFileSync('git', ['init', '-q', cwd], { env })
  tl('init')
  writeFileSync(join(cwd, 'pipeline.tlane'), 'external notes: { key id: int, text: str }\nlet loud = sql`SELECT id, upper(text) AS text FROM ${notes}`\n')
  writeFileSync(join(cwd, 'numbers.tlane'), 'from "ops.py" import plus\nlet given = [1, 2, 3]\nlet sums = plus(given.value)\n')
  const adding = n => writeFileSync(join(cwd, 'ops.py'), `from collections.abc import Iterator\ndef plus(x: int) -> Iterator[int]:\n    yield x + ${n}\n`)
  adding(1)
  tl('check', '--update-lock')
  session = spawn(binary, ['ui', '--port', '0', '--json'], { cwd, env, stdio: ['ignore', 'pipe', 'inherit'] })
  const line = await createInterface({ input: session.stdout })[Symbol.asyncIterator]().next()
  const { url } = JSON.parse(line.value)
  const { project } = await (await fetch(url + 'mode.json')).json()
  const db = connect(url + project, { branch: 'main' }), notes = db.table('pipeline.tlane:notes')
  await notes.append({ id: 1, text: 'one' })
  await (await db.run('pipeline.tlane:loud')).wait()

  browser = await chromium.launch({ executablePath: locateChromium(env), headless: true, args: ['--disable-dev-shm-usage'] })
  const context = await browser.newContext({ viewport: { width: 1300, height: 900 }, permissions: ['clipboard-read', 'clipboard-write'] })
  const page = await context.newPage(), errors = []
  page.setDefaultTimeout(15000)
  page.on('pageerror', e => errors.push(e.message))
  await page.goto(url)

  // Bytes show as what they are. A small file is read from its row and a stored one by its address.
  assert.deepEqual(await page.evaluate(async () => {
    const { mimeOf, shown } = await import('/workbench/inspect.js'), { FileRef } = await import('/workbench/sdk/index.js')
    const bytes = hex => Uint8Array.from(hex.match(/../g), pair => parseInt(pair, 16)), png = bytes('89504e470d0a1a0a00')
    const { small, raw, big, list: [stored] } = shown({ small: png, raw: bytes('00ff'), big: 9007199254740993n,
      list: [new FileRef(bytes('ab'.repeat(44) + '7011010000000000'))] })
    return [...['ffd8ffe0', '524946460000000057415645', '0000001866747970', '00ff'].map(hex => mimeOf(bytes(hex))),
      small.mime, small.length, small.file.length, raw, big, stored.mime, stored.length]
  }), ['image/jpeg', 'audio/wav', 'video/mp4', null, 'image/png', 9, 9, '00ff', '9007199254740993', null, 70000])

  // Every commit made while following arrives, not only the first.
  await openTable(page, 'pipeline.tlane:notes')
  await page.getByRole('button', { name: 'Follow live' }).click()
  await page.getByRole('button', { name: /^Following/ }).waitFor()
  await page.waitForTimeout(500)
  for (const [id, text] of [[2, 'two'], [3, 'three']]) {
    await notes.append({ id, text })
    await page.getByRole('button', { name: `Following (+${id - 1})` }).waitFor()
    await page.locator('.dgrid').getByText(text, { exact: true }).waitFor()
  }
  await page.getByRole('button', { name: /^Following/ }).click()
  await page.getByRole('button', { name: 'Follow live' }).waitFor()

  await page.locator('.grid-host:visible, .exp-wrap').first().getByTitle('Export').click()
  await page.getByText('Copy project schema (JSON)').click()
  await until(page, async () => (await navigator.clipboard.readText()).startsWith('{'))
  const schema = JSON.parse(await page.evaluate(() => navigator.clipboard.readText()))
  assert.deepEqual(schema.tables.map(t => t.target).sort(), ['numbers.tlane:given', 'numbers.tlane:sums', 'pipeline.tlane:loud', 'pipeline.tlane:notes'])

  // A continuous run picks an edit up. Stopping it in the page ends it.
  await page.locator('[data-view="history"]').click()
  await page.getByRole('button', { name: 'Run continuously' }).click()
  await page.locator('.run-pop').getByRole('button', { name: 'Watch', pressed: true }).waitFor()
  await page.locator('.run-pop [role=option][data-target="pipeline.tlane:loud"]').click()
  // The launcher shows its plan, which starts it, and the plan has the way to stop it too.
  await page.locator('.plan-go:enabled').filter({ hasText: 'Watch' }).click()
  await page.getByRole('button', { name: 'Stop watching' }).and(page.locator('.plan-run button')).waitFor()
  await page.locator('[data-view="history"]').click()
  const stop = page.getByRole('button', { name: 'Stop continuous run' })
  await stop.waitFor()
  await page.locator('.run-watch:not([hidden])').getByText('Watching loud').waitFor({ state: 'attached' })
  const id = await page.evaluate(async () => (await import('/workbench/launch.js')).watched().run_id)
  const run = await db.runs.get(id), loud = () => db.sql('SELECT count(*) AS n FROM "pipeline.tlane:loud"').all().then(rows => rows[0].n,
    // An edit leaves what depends on it without rows until the next run.
    error => { assert.equal(error.code, 'PlanStale'); return null })
  assert.equal(run.info.state, 'running')
  await notes.append({ id: 4, text: 'four' })
  for (let tries = 0; await loud() !== 4; tries++) {
    assert(tries < 60, 'the continuous run did not pick the edit up')
    await new Promise(done => setTimeout(done, 250))
  }
  await stop.click()
  await page.getByRole('button', { name: 'Run continuously' }).waitFor()
  await page.locator('.run-watch[hidden]').waitFor({ state: 'attached' })
  await notes.append({ id: 5, text: 'five' })
  await new Promise(done => setTimeout(done, 2000))
  assert.equal(await loud(), null, 'a stopped run goes on')

  // Branches: compared with the shown one, moved forward and deleted.
  await (await db.run('pipeline.tlane:loud', { branch: 'dev', from: 'main' })).wait()
  await page.reload()
  const dev = page.locator('.hist-branches tbody tr').filter({ hasText: 'dev' })
  await dev.waitFor()
  assert.match(await dev.innerText(), /↑ [1-9]\d*\s+↓ 0/)
  const heads = async () => Object.fromEntries((await db.branches()).map(b => [b.name, b.commit]))
  await dev.getByRole('button', { name: 'Fast-forward main to dev' }).click()
  await page.getByText(/^main now at /).waitFor()
  const moved = await heads()
  assert.equal(moved.main, moved.dev)
  // The list is drawn again with the new head, which ends an open question.
  await dev.filter({ hasText: /↑ 0\s+↓ 0/ }).waitFor()
  await dev.getByRole('button', { name: 'Delete dev' }).click()
  await dev.getByRole('button', { name: 'Delete', exact: true }).click()
  await page.getByText('Deleted dev').waitFor()
  assert.deepEqual(Object.keys(await heads()), ['main'])

  // A table's card runs it, tries its first rows and keeps old results. An
  // earlier version runs with its own code into a branch that is asked for.
  await (await db.run('numbers.tlane:sums')).wait()
  const sums = async branch => (await db.sql('SELECT value FROM "numbers.tlane:sums" ORDER BY _pos', null, { at: branch }).all()).map(row => row.value)
  const first = (await db.log({ limit: 1 }))[0].commit
  adding(100)
  await page.goto(url)
  const shownRun = () => page.evaluate(async () => (await import('/workbench/lib/store.js')).state.run?.progress.run)
  const act = async (name, fill) => {
    await until(page, async () => (await import('/workbench/lib/store.js')).state.conn.status === 'ready')
    const before = await shownRun()
    await page.locator('[data-view="run"]').click()
    await page.locator('#side .group').filter({ hasText: 'numbers.tlane' }).first().click()
    const actions = page.locator('.hover.float:not([hidden]) .hc-actions'), button = actions.getByRole('button', { name, exact: true })
    await page.mouse.move(5, 5)   // ends the card of the previous action
    await actions.waitFor({ state: 'detached' })
    // A view drawn again under a resting pointer opens no card until the pointer moves.
    for (let tries = 0; !await button.isVisible(); tries++) {
      assert(tries < 8, `no card offers ${name}`)
      await page.mouse.move(5, 5)
      await page.locator('.sourceview:visible .ln').filter({ hasText: 'let sums' }).getByText('sums').first().hover()
      await button.waitFor({ timeout: 2000 }).catch(() => {})
    }
    await button.click()
    if (fill) await actions.locator('.lens-name').fill(fill)
    if (fill) await actions.locator('.lens-name').press('Enter')
    await until(page, async before => (await import('/workbench/lib/store.js')).state.run?.progress.run !== before, before)
    return (await db.runs.get(await shownRun())).wait()
  }
  assert.equal((await act('Try', '2')).branch, 'try/main')
  assert.deepEqual([await sums('try/main'), await sums('main')], [[101, 102, 4], [2, 3, 4]])
  // Only the plan of the local changes knows that the function changed.
  await page.evaluate(async () => (await import('/workbench/host.js')).show('local'))
  await until(page, async () => (await import('/workbench/lib/store.js')).state.data?.mode === 'plan')
  await act('Keep old results')
  assert.deepEqual(await sums('main'), [2, 3, 4])
  // The kept results now belong to that code, so only another change computes them again.
  adding(200)
  await act('Run')
  assert.deepEqual(await sums('main'), [201, 202, 203])
  await page.evaluate(async commit => (await import('/workbench/host.js')).show(commit), first)
  await until(page, async commit => (await import('/workbench/lib/store.js')).state.data?.commit === commit, first)
  assert.equal((await act('Run', 'exp/first')).branch, 'exp/first')
  assert.deepEqual([await sums('exp/first'), await sums('main')], [[2, 3, 4], [201, 202, 203]])

  assert.deepEqual(errors, [])
  console.log('Workbench following, continuous runs, schema, branches and runs passed')
} finally {
  await browser?.close()
  session?.kill()
  rmSync(root, { recursive: true, force: true })
}
