// What the Workbench pages say and how they fit: row counts, reasons, column
// types, labels, keyboard, contrast and small screens.
// Run: node ui/tests/pages.js
import { chromium } from 'playwright-core'
import { execFileSync, spawn } from 'node:child_process'
import { strict as assert } from 'node:assert'
import { mkdtempSync, mkdirSync, readFileSync, writeFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { createInterface } from 'node:readline'
import { locateChromium, explorerTable, openTab, openTable, planAgain, runSql, pickRun, tableSql, until } from './workbench.js'
import { model } from '../workbench/graph/model.js'
import { rowsOf } from '../workbench/lib/symbols.js'
import { operations, inOrder, isListed, routes } from '../workbench/views/changes/impact.js'

// Tables of one operation with several outputs each keep their own row count.
const table = (name, port, rows) => ({ name: 'a.tlane:' + name, row: { node: 'loop', port }, producers: {}, schema: [], rows })
const looped = live => model({ files: [], tables: [table('steps', '0', 5), table('metrics', '1', 16)],
  nodes: [{ id: 'loop', name: 'Loop', kind: 'Loop', inputs: [], tables: ['a.tlane:steps', 'a.tlane:metrics'], rows: 21, live }] })
  .cards.filter(c => c.type === 'table').map(c => c.rows)
assert.deepEqual(looped(null), [5, 16])
assert.deepEqual(looped({ calls: 1, rows: 21, active: true }), [undefined, undefined], 'an active run shows no older count')

// "An input changed" needs an input that did.
const op = { id: 'x', name: 'x', kind: 'Compute', op_hash: 'h', tables: [], inputs: [{ id: 'up' }] }
const why = (outputs, options, node = op, truncated = false) => operations({ before: { nodes: [op], files: [] }, after: { nodes: [node], files: [] },
  list: { data: { operations: [], outputs, truncated } }, run: { ops: new Map([['x', { rows_out: 1 }]]), options } })[0].reasons
assert.deepEqual(why([{ node: 'up' }], {}), ['an input changed'])
assert.deepEqual(why([], {}, { ...op, id: 'x', inputs: [{ id: 'other' }] }), ['code and inputs unchanged'])
assert.deepEqual(why([], { cache: true }), ['code and inputs unchanged', 'the run used --cache rules'])
assert.deepEqual(why([], {}, op, true), [], 'a cut-off diff names no cause')

// Input data is no operation of its own: only an edit to it or a failure is listed.
const data = (status, edited, tables = ['t']) => ({ status, edited, node: { kind: 'Input', tables } })
assert.deepEqual([data('first run', false), data('first run', true), data('changed', true, []), data('failed', false)].map(isListed), [false, true, false, true])
assert.deepEqual(['1 → N, per row', 'N → 1, global', '1 → 1, per row, vectorized', undefined].map(rowsOf), [['1', 'N'], ['N', '1'], ['1', '1'], null])

// A change is listed where it begins, then as it flows; a route is the shortest way there, and a loop's feedback ends.
const made = (id, inputs, status, edited = false) => ({ id, name: id, status, edited, reasons: edited ? ['operation code changed'] : ['an input changed'], node: { inputs: inputs.map(id => ({ id })) } })
const chain = [made('c', ['b', 'x', 'c'], 'recomputes'), made('b', ['a'], 'recomputes'), made('z', [], 'recomputes', true), made('a', [], 'recomputes', true), made('x', [], 'reused')]
assert.deepEqual(inOrder(chain.filter(op => op.id !== 'x'), chain).map(op => op.id), ['a', 'z', 'b', 'c'])
assert.deepEqual(routes(chain[0], chain).map(way => way.map(op => op.id)), [['a', 'b']])
assert.deepEqual(routes(chain[3], chain), [])

// A kind's colour never doubles as a status: in the dark theme and the light one.
{
  const themes = readFileSync(new URL('../workbench/theme/tokens.css', import.meta.url), 'utf8').split('[data-theme=light]')
  for (const css of themes) {
    const all = [...css.matchAll(/--([\w-]+): (#[0-9a-f]{6})/g)], statuses = new Set(all.filter(m => ['ok', 'stale', 'fail'].includes(m[1])).map(m => m[2]))
    const kinds = all.filter(m => m[1].startsWith('k-'))
    assert.equal(kinds.length, 4)
    assert.deepEqual(kinds.filter(m => statuses.has(m[2])).map(m => m[1]), [])
  }
}

// The quietest text reads on every surface of both themes.
const css = readFileSync(new URL('../workbench/theme/tokens.css', import.meta.url), 'utf8')
const light = hex => [1, 3, 5].map(i => parseInt(hex.slice(i, i + 2), 16) / 255)
  .map(v => v <= .03928 ? v / 12.92 : ((v + .055) / 1.055) ** 2.4).reduce((sum, v, i) => sum + v * [.2126, .7152, .0722][i], 0)
for (const theme of ['dark', 'light']) {
  const block = css.slice(css.indexOf(`[data-theme=${theme}]`)).split('}')[0]
  const color = name => new RegExp(`--${name}: (#[0-9a-f]{6})`).exec(block)[1]
  for (const text of ['fg-2', 'fg-3']) for (const surface of ['bg-0', 'bg-1', 'bg-2', 'bg-3', 'bg-4']) {
    const [a, b] = [light(color(text)), light(color(surface))].sort((x, y) => y - x)
    assert.ok((a + .05) / (b + .05) >= 4.5, `${theme} ${text} on ${surface}`)
  }
}

const binary = resolve(process.env.TL_BIN || 'target/debug/tl')
const root = mkdtempSync(join(tmpdir(), 'tl-pages-')), cwd = join(root, 'orchard')
const env = { ...process.env, HOME: root, XDG_CONFIG_HOME: join(root, '.config') }
for (const name of ['TL_STORE', 'TL_BRANCH', 'TL_AUTH_TOKEN', 'TL_SERVER']) delete env[name]
const tl = (...args) => execFileSync(binary, args, { cwd, env, encoding: 'utf8', timeout: 30000 })
let browser, session, alone
try {
  mkdirSync(cwd)
  execFileSync('git', ['init', '-q', cwd], { env })
  tl('init')
  const source = join(cwd, 'pipeline.tlane'), text = 'let nums = [1, 2, 3]\nlet more = [4]\n'
  writeFileSync(source, text)
  const { commit } = JSON.parse(tl('--json', 'run', 'pipeline.tlane:nums', 'pipeline.tlane:more'))
  writeFileSync(source, text + 'let extra = [5]\n')   // Local changes from here on
  const fresh = join(root, 'fresh')
  mkdirSync(fresh)
  execFileSync('git', ['init', '-q', fresh], { env })
  execFileSync(binary, ['init'], { cwd: fresh, env })
  writeFileSync(join(fresh, 'pipeline.tlane'), 'let nums = [1, 2, 3]\n')
  session = spawn(binary, ['ui', '--scan', root, '--port', '0', '--json'], { cwd: root, env, stdio: ['ignore', 'pipe', 'inherit'] })
  const answer = await createInterface({ input: session.stdout })[Symbol.asyncIterator]().next()
  assert(!answer.done, 'No Workbench URL')
  const { origin } = new URL(JSON.parse(answer.value).url), home = origin + '/?project=orchard'
  browser = await chromium.launch({ executablePath: locateChromium(env), headless: true, args: ['--disable-dev-shm-usage'] })
  const errors = []
  const open = async (url, viewport = { width: 1440, height: 900 }) => {
    const page = await browser.newPage({ viewport })
    page.setDefaultTimeout(10000)
    page.on('pageerror', e => errors.push(e.message))
    await page.goto(url)
    return page
  }
  const ready = page => until(page, async () => {
    const { state } = await import('/workbench/lib/store.js')
    return state.conn.status === 'ready' && state.local
  })

  // Before the first run the page is the plan of the checkout; the first run turns it into results.
  alone = spawn(binary, ['ui', '--port', '0', '--json'], { cwd: fresh, env, stdio: ['ignore', 'pipe', 'inherit'] })
  const own = await createInterface({ input: alone.stdout })[Symbol.asyncIterator]().next()
  assert(!own.done, 'No Workbench URL')
  const start = await open(JSON.parse(own.value).url)
  await start.locator('#switch-run').filter({ hasText: 'Local changes' }).waitFor()
  await start.locator('.graph .card').filter({ hasText: 'first run' }).waitFor()
  await start.locator('.run-play[title^="Plan and run pipeline.tlane"]').click()   // the first run, from its plan
  await start.locator('.chg-table').getByText('first run').first().or(start.locator('.chg-pane').getByText('Will compute')).first().waitFor()
  await start.locator('.plan-go:enabled').click()
  await start.locator('.plan-status').getByText('Done').waitFor({ timeout: 15000 })
  await start.locator('.plan-status').getByText('Pipeline').click()
  await start.locator('.graph .card').filter({ hasText: 'stored' }).waitFor({ timeout: 15000 })
  assert.doesNotMatch(await start.locator('#switch-run').innerText(), /Local changes/)
  // Local changes mark only files that can change results; a view stays with the hidden files.
  mkdirSync(join(fresh, 'views'))
  writeFileSync(join(fresh, 'views', 'board.html'), '<h1>Board</h1>\n')
  writeFileSync(join(fresh, 'pipeline.tlane'), 'let nums = [1, 2, 3, 4]\n')
  await start.locator('.graph .card').first().waitFor()
  await start.waitForTimeout(1500)
  // A second press on the picker's button closes it.
  await start.locator('#switch-run').click()
  await start.locator('.run-switch').waitFor()
  await start.locator('#switch-run').click()
  await start.locator('.run-switch').waitFor({ state: 'detached' })
  await pickRun(start, 'Local changes')
  await start.locator('.tree .group:visible').filter({ hasText: 'pipeline.tlane' }).locator('.chg-st.M').waitFor()
  assert.equal(await start.locator('.tree').getByText('board.html').count(), 0)
  assert.equal(await start.locator('.tree .chg-dir').count(), 0)
  await start.locator('.tree-all').click()
  await start.locator('.tree .group').filter({ hasText: 'board.html' }).locator('.chg-st.A').waitFor()
  await start.locator('.tree .chg-dir').filter({ hasText: 'views' }).waitFor()
  // The Changes button beside Run shows every edit, or the open file's diff; so does a file's letter.
  const shows = file => until(start, async file => { const { view, changes } = (await import('/workbench/lib/store.js')).state; return view === 'compare' && changes.b === 'local' && changes.file === file }, file)
  await start.locator('.run-dock').getByLabel('Changes').click()
  await shows(null)
  // Nothing in the list needs opening: status, exact columns and why, then what computes each table.
  await start.getByLabel('Show as list').click()
  await start.locator('.chg-table').nth(1).waitFor()
  const heads = n => start.locator('.chg-table').nth(n).locator('th').allInnerTexts()
  assert.deepEqual(await heads(0), ['Operation', 'Computes', 'Reason'])
  assert.deepEqual([(await heads(1)).at(0), (await heads(1)).at(-1)], ['Table', 'Computed by'])
  assert.equal(await start.locator('.chg-table .chg-item-of').first().innerText(), 'nums', 'a whole table goes without its columns')
  await start.locator('.chg-side .chg-sec').filter({ hasText: /Operations\s*\(1 / }).waitFor()
  // A table's details say which function computes which column, beside the list.
  await start.locator('.chg-table .chg-link').filter({ hasText: 'nums' }).first().click()
  assert.match(await start.locator('.chg-aside .chg-pairs').innerText(), /value/)
  assert.equal(await start.locator('.chg-table').count(), 2, 'the list stays beside the details')
  // New operations and tables say what they are and why they run: what they read, their code, their columns, and rows or none stored.
  // Details use the same words, never take an output for a reader, and show each whole way a change came. An inline value has a place in the source, yet is no input to name.
  assert.deepEqual(await start.evaluate(async () => {
    const { overview, opDetail, tableDetail } = await import('/workbench/views/changes/data.js'), { operations, tables } = await import('/workbench/views/changes/impact.js')
    const node = (id, inputs, table, line) => ({ id, name: id, kind: 'Compute', op_hash: id, keep: id, inputs: inputs.map(id => ({ id, ordinal: 0 })), tables: [table], source: { file: 'ops.py', line }, status: 'unstored' })
    const table = (name, node, rows) => ({ name, rows, schema: [{ name: 'v', displayType: 'int' }], row: { node }, producers: { v: { node, column: 0 } } })
    const inline = { id: 'i', name: 'Input', kind: 'Input', op_hash: 'i', inputs: [], tables: [], path: 'p.tlane', range: { start: { line: 1 } } }
    const a = { nodes: [node('f', [], 'p.tlane:x', 3)], tables: [table('p.tlane:x', 'f', 4)] }
    const b = { nodes: [...a.nodes, inline, { ...node('g', ['f', 'i'], 'p.tlane:y', 9), args: [{ name: 'lr', value: '0.15' }, { name: 'steps', value: '12' }], constructor: [{ name: 'size', value: '8' }] }], tables: [...a.tables, table('p.tlane:y', 'g', null)] }
    const compare = (before, after, run, side = { before, after, list: {}, local: false }) => ({ ...side, ops: operations({ ...side, run }), tables: tables(side), files: [], pick() {}, openFile() {} })
    const text = (...sides) => [...overview(compare(...sides)).querySelectorAll('tr')].map(tr => [...tr.children].map(c => c.textContent).join(' | '))
    const parts = detail => [...detail.querySelectorAll('.chg-part')].map(p => [...p.children].map(c => c.textContent).join(': ')).filter(t => !/^(Code|Columns)/.test(t))
    const none = { nodes: [], tables: [] }, all = compare(none, b), about = (id, ctx = all) => parts(opDetail(ctx.ops.find(op => op.id === id), ctx))
    const ran = { ops: new Map([['g', { calls: 1, rows_in: 4, rows_out: 0, rows_cached: 0, worker_s: 0, failed: 1, errors: 0 }]]) }
    const made = (id, inputs) => ({ id, name: id, status: 'recomputes', edited: !inputs.length, reasons: [inputs.length ? 'an input changed' : 'operation code changed'],
      sites: { old: [], new: [] }, node: { id, kind: 'Compute', inputs: inputs.map(id => ({ id })) } })
    // In a narrow pane the list scrolls, and no column closes.
    const pane = document.body.appendChild(Object.assign(document.createElement('div'), { className: 'chg-pane', style: 'position:fixed;width:760px' })), gone = compare(b, none)
    pane.append(overview(compare(none, b, ran))); const narrowest = Math.min(...[...pane.querySelectorAll('th')].map(e => e.offsetWidth)); pane.remove()
    const ops = [made('a', []), made('b', []), made('c', ['a', 'b'])]
    return [text(none, b), text(a, b, { ops: new Map() }), text(a, b, ran).at(-1), about('f'), about('g'), parts(tableDetail(all.tables[0], all)), parts(opDetail(ops[2], { ops, tables: [], files: [] })),
      text(b, none).slice(0, 3), about('f', gone), about('f', { ...all, tables: [] }), narrowest]
  }), [['Operation | Reads | Computes | Reason | Code', 'f |  | x | new operation | ops.py:3', 'g | x | y | new operation | ops.py:9', 'Table | Columns | Computed by | Rows', 'x | v | f | 4', 'y | v | g | not stored'],
    ['Operation | Reads | Computes | Reason | Code', 'g | x | y | new operation | ops.py:9', 'Table | Columns | Computed by | Rows', 'y | v | g | not stored'], 'y | v | g | failed',
    ['Reason: new operation', 'Computes: x', 'Read by: g'], ['Reason: new operation', 'Reads: x', 'Constructor: size8', 'Arguments: lr0.15steps12', 'Computes: y'], ['Reason: new table', 'Read by: g'],
    ['Reason: a, b', 'Change started at: a→c: b→c', 'Reads: ab'],
    ['Operation | Computes | Reason', 'f | x | operation removed', 'g | y | operation removed'], ['Reason: operation removed', 'Computes: x'], ['Reason: new operation', 'Read by: g'], 92])
  await start.getByLabel('Show as graph').click()
  await start.locator('.chg-graph').waitFor()
  assert.equal(await start.locator('.chg-view').getByRole('button', { name: /^(Run|Try 50 rows)$/ }).count(), 0, 'Changes only shows changes')
  await start.locator('[data-view="run"]').click()
  await start.locator('.tree .group[title="pipeline.tlane"]').click()
  await start.locator('.run-dock').getByLabel('Changes').click()
  await shows('pipeline.tlane')
  await start.locator('[data-view="run"]').click()
  await start.locator('.tree .group[title="views/board.html"] .chg-st').click()
  await shows('views/board.html')
  await start.close()

  // The page follows the head, even while the checkout has Local changes; picking those shows their plan and a way to run them.
  const live = await open(home)
  await ready(live)
  await live.locator('#switch-run .mo-title').waitFor()
  assert.equal(await live.locator('#latest').count(), 0, 'the head is not an older run')
  assert.doesNotMatch(await live.locator('#switch-run').innerText(), /Local changes/)
  assert.equal((await live.locator('.run-dock').innerText()).trim(), 'pipeline.tlane')
  assert.equal(await live.locator('#top .run-dock').count(), 0, 'the top bar has the path, the pages and its tools')
  await pickRun(live, 'Local changes')
  await live.locator('#switch-run').filter({ hasText: 'Local changes' }).waitFor()
  await live.locator('.run-play[title*="1 stage to compute"]').waitFor()
  // A run's own code can be planned again; its results are one click away.
  await planAgain(live, commit)
  const results = live.locator('.run-dock').getByRole('button', { name: 'Results' })
  await live.locator('.run-dock button[title*="Nothing to recompute"]').waitFor()
  await results.click()
  await results.waitFor({ state: 'hidden' })
  await live.close()

  // The run picker lists Local changes that appear while it is open.
  const early = await browser.newPage()
  let release
  const held = new Promise(r => { release = r })
  await early.route('**/PlanFingerprint', async route => { await held; await route.continue() })
  await early.goto(home)
  await early.locator('#switch-run .mo-title').waitFor()
  await early.locator('#switch-run').click()
  await early.locator('.run-switch .rs-list .rs-item').first().waitFor()
  assert.equal(await early.locator('.run-switch .rs-list').getByText('Local changes').count(), 0)
  release()
  await early.locator('.run-switch .rs-list').getByText('Local changes').waitFor()

  // Escape closes an open row wherever the focus was, and gives the focus back.
  await early.keyboard.press('Escape')
  await openTable(early, 'pipeline.tlane:nums')
  await early.locator('.side-filter input').focus()
  await early.locator('.dgrid:visible .tr[data-i="0"] .td[data-j="0"]').dispatchEvent('dblclick')
  await early.locator('.peek .rec-head').waitFor()
  await early.keyboard.press('Escape')
  await early.locator('.peek-back').waitFor({ state: 'hidden' })
  assert.equal(await early.evaluate(() => document.activeElement?.matches('.side-filter input')), true)
  await early.close()

  // The whole pipeline is in view at first.
  const page = await open(home)
  await page.locator('.graph .card').first().waitFor()
  await page.waitForFunction(() => {
    const view = document.querySelector('.viewport').getBoundingClientRect()
    return [...document.querySelectorAll('.graph .card')].map(c => c.getBoundingClientRect())
      .every(r => r.width && r.left >= view.left && r.right <= view.right && r.bottom <= view.bottom)
  })

  // Opened tabs are named, are one Tab stop, and answer to the arrow keys.
  assert.deepEqual(await page.locator('.side-nav button').allInnerTexts(), ['Lineage', 'Views', 'Apps'])
  await openTab(page, 'views')
  const tabs = page.locator('#tabsbar [role=tab]')
  assert.deepEqual(await tabs.allInnerTexts(), ['Lineage', 'Views'])
  assert.deepEqual(await tabs.evaluateAll(all => all.map(t => [t.tabIndex, t.ariaSelected])), [[-1, 'false'], [0, 'true']])
  await tabs.last().focus()
  await page.keyboard.press('ArrowLeft')
  await page.keyboard.press('Enter')
  await page.waitForFunction(() => document.activeElement?.dataset.tab === 'lineage' && document.activeElement.ariaSelected === 'true')
  assert.match(await page.locator('.cmd kbd').innerText(), process.platform === 'darwin' ? /⌘K/ : /^Ctrl\+K$/)

  // Block statistics follow a jump.
  await openTable(page, 'pipeline.tlane:nums')
  await page.locator('.tbar input.jump').fill('1')
  await page.locator('.tbar input.jump').press('Enter')
  await page.waitForFunction(() => document.querySelector('.dgrid .tr[data-i="0"] .td')?.textContent.trim() === '1')
  await page.locator('#stats').click()
  await page.locator('#dialog #columns tbody tr').first().waitFor()
  await page.keyboard.press('Escape')

  // SQL starts from the shown table and its filter; an edited query stays through a look at a table.
  await page.locator('.tbar input.where').fill('value > 1')
  await page.locator('.tbar input.where').press('Enter')
  await page.locator('.tfoot').filter({ hasText: '2 matching rows' }).waitFor()
  await tableSql(page)
  const query = page.locator('.sqlview:visible textarea.sqlin'), info = page.locator('.sql-info:visible')
  const tabOf = id => page.locator(`#tabsbar [data-tab="${id}"]`).click()
  const mode = name => tabOf(name === 'Table' ? 'tbl:pipeline.tlane:nums' : 'sql:2')
  await info.filter({ hasText: /^2 rows/ }).waitFor()
  assert.equal(await query.inputValue(), 'SELECT * FROM "pipeline.tlane:nums"\nWHERE value > 1\nLIMIT 100')
  await tableSql(page)   // the same button leads back
  assert.equal(await page.locator('.tbar input.where').inputValue(), 'value > 1')
  await openTable(page, 'pipeline.tlane:more')
  await tableSql(page)
  await info.filter({ hasText: /^1 row,/ }).waitFor()
  assert.equal(await query.inputValue(), 'SELECT * FROM "pipeline.tlane:more" LIMIT 100')
  // The editor fits its text: small for a line, taller for more, never most of the page.
  const height = () => page.locator('.sqled:visible').evaluate(e => e.offsetHeight)
  const small = await height()
  assert.ok(small < 100, `one line takes ${small} px`)
  await query.fill(Array(8).fill('-- line').join('\n'))
  assert.ok(await height() > small + 80)
  await query.fill(Array(200).fill('-- line').join('\n'))
  assert.ok(await height() < 420)
  await query.fill('SELECT 1 FROM ')
  await (await explorerTable(page, 'nums')).getByTitle('Insert into the query').click()
  await openTable(page, 'pipeline.tlane:nums')
  await mode('SQL')
  assert.equal(await query.inputValue(), 'SELECT 1 FROM "pipeline.tlane:nums"')

  // The panel holds the shown run's record beside Errors, Logs and Calls.
  await page.locator('[data-tool="panel"]').click()
  await page.locator('#drawer .dtab').filter({ hasText: 'Info' }).click()
  await page.locator('#drawer .meta-row').filter({ hasText: 'Commit' }).filter({ hasText: commit }).waitFor()
  assert.deepEqual((await page.locator('#drawer .dtab').allInnerTexts()).map(t => t.split(/\s/)[0]), ['Info', 'Logs', 'Errors', 'Calls'])
  await page.locator('[data-tool="panel"]').click()
  await page.locator('#drawer').waitFor({ state: 'hidden' })

  // A double click opens the row, from a table and from SQL results alike.
  for (const name of ['Table', 'SQL']) {
    await mode(name)
    if (name === 'SQL') { await query.fill('SELECT value, value * 2 AS twice FROM "pipeline.tlane:nums" ORDER BY value'); await page.locator('.sql-bar:visible .btn.primary').click()
      await info.filter({ hasText: /^3 rows/ }).waitFor() }
    await page.locator('.dgrid:visible .tr[data-i="0"] .td[data-j="0"]').dblclick()
    await page.locator('.peek .rec-head').filter({ hasText: 'Row ' + (name === 'SQL' ? 1 : '') }).waitFor()
    if (name === 'SQL') assert.match(await page.locator('.peek').innerText(), /SQL result[\s\S]*twice/)
    await page.keyboard.press('ArrowDown')
    await page.locator('.peek .rec-head').filter({ hasText: 'Row ' + (name === 'SQL' ? 2 : '') }).waitFor()
    await page.keyboard.press('Escape')
    await page.locator('.peek-back').waitFor({ state: 'hidden' })
  }

  // Every control of the Data toolbar has one height in both modes; Compare picks runs with the header's picker.
  for (const name of ['Table', 'SQL']) {
    await mode(name)
    assert.deepEqual(await page.locator('.data-bar:visible').evaluate(bar => [...new Set([...bar.querySelectorAll('.btn, .field:not(.where), .wherewrap, .tpick, .seg')]
      .filter(e => e.offsetParent).map(e => e.offsetHeight))]), [28], name)
  }
  await page.locator('#switch-run').click()
  await page.locator('.run-switch .rs-item').first().waitFor()
  await page.keyboard.press('Escape')
  await page.locator('[data-view="compare"]').click()
  // The graph marks what changed: the first run made both tables, the checkout adds one.
  await page.locator('.chg-graph .card[class*=mark-]').nth(1).waitFor()
  assert.equal(await page.locator('.chg-graph .card').count(), 2)
  const edits = await open(home + '#c=local&v=compare')
  await edits.locator('.chg-graph .card[class*=mark-]').filter({ hasText: 'extra' }).waitFor()
  assert.equal(await edits.locator('.chg-graph .card[class*=mark-]').count(), 1)
  await edits.close()
  // Changes follows the shown run, an open file included, until A or B is picked; an old tab link opens it too.
  await page.locator('.chg-side [title*="pipeline.tlane"]').first().click()
  await page.waitForFunction(() => /cf=pipeline.tlane/.test(location.hash) && !/c[ab]=/.test(location.hash))
  const link = await open(home + '#tab=changes')
  await link.locator('.act.active[data-view="compare"]').waitFor()
  await link.locator('.chg-side [title*="pipeline.tlane"]').first().waitFor()
  assert.doesNotMatch(new URL(link.url()).hash, /c[ab]=/)
  await link.close()
  await page.locator('.chg-pick').first().click()
  await page.locator('.run-switch .rs-item').filter({ hasText: 'Before the first run' }).click()
  await page.locator('.chg-pick').first().filter({ hasText: 'Before the first run' }).waitFor()
  await page.waitForFunction(() => /ca=none/.test(location.hash))
  await page.locator('[data-view="compare"]').click()
  await page.waitForFunction(() => !/c[ab]=/.test(location.hash))

  // SQL names the stored type, not a guess from the values.
  await runSql(page, "SELECT arrow_cast('a', 'Binary') AS raw, CAST(1 AS DOUBLE) AS whole, 'x' AS word")
  await page.locator('.sqlres .dgrid:visible').waitFor()
  assert.match((await page.locator('.sqlres .dgrid:visible').innerText()).replace(/\s+/g, ' '), /raw bytes whole float word str/)

  // The branch list and the run list give one run one name.
  await page.locator('[data-view="history"]').click()
  const title = await page.locator(`tr[data-commit="${commit}"] .t`).innerText()
  await page.locator('.hist-branches .desc').filter({ hasText: title }).waitFor()
  await page.close()

  // An upstream opened at its pinned run says so; only a missing run gets the note.
  for (const [extra, note] of [['&commit=' + commit, /Pinned abcdef12/], ['&norun=1', /No run of abcdef12 here/]]) {
    const pinned = await open(home + '&from=other&pin=abcdef1234' + extra)
    await pinned.waitForFunction(() => new URL(location.href).searchParams.get('branch') && !new URL(location.href).searchParams.has('commit'))
    await pinned.locator('#switch-run .mo-title').waitFor()
    assert.match(await pinned.locator('.dep-back').innerText(), note)
    await pinned.close()
  }

  // Removing data takes a menu and then a confirmation.
  const projects = await open(origin + '/?projects')
  await projects.getByRole('button', { name: 'More actions for orchard' }).click()
  await projects.getByRole('menuitem', { name: 'Remove data…' }).click()
  await projects.locator('dialog').getByText('to confirm').waitFor()
  await projects.close()

  // On a laptop the run keeps its name; on a phone every control stays on screen.
  const laptop = await open(home, { width: 1100, height: 700 })
  await laptop.locator('#switch-run .mo-title').waitFor()
  assert.ok(await laptop.locator('#switch-run .mo-title').evaluate(e => e.scrollWidth <= e.clientWidth + 1), 'the run name is cut')
  await laptop.close()
  const phone = await open(home, { width: 390, height: 844 })
  await phone.locator('#switch-run').waitFor()
  assert.equal(await phone.locator('#side').isVisible(), false)
  const outside = () => phone.evaluate(() => [...document.querySelectorAll('#top button, #tabsbar .tab, .side-nav button')]
    .filter(e => { const r = e.getBoundingClientRect(); return r.width && (r.left < 0 || r.right > innerWidth) }).map(e => e.title || e.textContent))
  assert.deepEqual(await outside(), [])
  await phone.locator('#top button').first().click()
  await phone.locator('#side .group').filter({ hasText: 'pipeline.tlane' }).first().click()
  await phone.locator('.sourceview').waitFor()
  assert.equal(await phone.locator('#side').isVisible(), false, 'opening a file closes the Explorer')

  assert.deepEqual(errors, [])
  console.log('Workbench pages passed')
} finally {
  alone?.kill()
  await browser?.close()
  session?.kill()
  rmSync(root, { recursive: true, force: true })
}
